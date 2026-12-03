# Campaign telemetry and output layout

Status: draft for review. Nothing here is implemented yet.

## Motivation

After-the-fact analysis of a campaign currently means scraping what the run
left behind:

| Question                         | Today                                                        |
|----------------------------------|--------------------------------------------------------------|
| How long did tasks/phases take?  | `collect_task_times.py` mmaps millions of `.out`/`.err` files |
| How many events / POT?           | `count_events.py` crawls every `*.root.json`                 |
| How many node-hours?             | `pbs_usage.py` re-derives PBS job IDs from submit-script names (parsl only logs them in `parsl.log`, which is off) |
| What was the cluster doing?      | `Progress:` lines grepped out of driver stdout               |

All of these facts were known while the job ran. This design writes them down
at that point, in a few small, structured places, so that analysis never has
to touch per-task log files.

It also cleans up the output directory, where thousands of subrun run
directories currently sit next to the stage output directories.

## Constraints

- **The driver is usually killed, not stopped.** Campaigns are run with
  walltimes that cover 95-99% of tasks, and the stragglers are made up with
  smaller follow-up jobs. Nothing may depend on a clean driver exit, and a
  SIGKILL at any moment must lose at most a few seconds of records and never
  corrupt or double-count anything.
- **Nothing may depend on a later invocation.** A campaign's records must be
  complete without running the driver again (no "fill in the previous run at
  startup" steps).
- **Scale.** Typical campaigns are millions of tasks. Anything per-task in a
  database must be a few tens of bytes per row.
- **Run directories stay.** Each task's run directory is its working directory
  and absorbs whatever LArSoft writes; `.out`/`.err` stay in it.
- **Not LArSoft-only.** Phase timing must work for any template (SPINE and
  future apps), without prescribing which phases a template has.
- **No backwards compatibility.** This lands on a new branch; in-flight
  campaigns (e.g. 1e9 filter-gen) finish on the old code.
- **Out of scope:** a `sbn-parsl report` CLI, including PBS usage lookups.
  The databases ship with SQL views and record the PBS job IDs a future CLI
  needs.

## Overview

```
<output>/
  <stage>/000001/000012/...                 # data, unchanged
  <stream|var>/<stage>/...                  # data, unchanged
  work/[<stream|var>/]000001/000012/subrun_XXXXXX/   # task cwd + .out/.err   (NEW location)
  runinfo/
    NNN/                                    # parsl run dirs, unchanged
    cmd/file_cache_<hash>.db                # resume cache, unchanged
    telemetry.db                            # NEW: driver-side records
    telemetry/
      format_NNN.json                     # NEW: describes the JSONL files
      <pbs_jobid>/
        tasks_<host>.jsonl                  # NEW: one line per task start/end
        node_mon_<host>.jsonl               # lar_mon output, moved here
```

Three sources of records:

1. **Driver -> `telemetry.db`**: invocations, PBS job IDs, parsl-side
   failures, a progress time series, and the output catalog.
2. **Each task -> `tasks_<host>.jsonl`**: start/end, phase timings, exit
   status, peak RSS, and what it produced.
3. **Each node -> `node_mon_<host>.jsonl`**: `lar_mon` resource sampling, as
   today.

`format_NNN.json` documents (2) and (3).

## 1. Layout: run directories under `work/`

Today `get_run_dir`/`get_caf_dir` (`workflow.py`) root run directories at
`output_dir`, and several workflows bypass them and call
`utils.get_subrun_dir`/`get_caf_dir` directly with `output_dir` or
`output_dir / <stream|var>` as the prefix:

- `workflows/sbnd_filter_gen.py` (`stream_dir = output_dir / stream`)
- `workflows/sbnd_mc_detsys_vars.py` (`var_dirs[var] = output_dir / var`)
- `workflows/sbnd_mc_dentvar.py`
- `workflows/aurora_test/sbnd_mc.py`

Change:

- One executor method owns run-dir placement:
  `self.run_dir(iteration, kind="subrun" | "caf", ns=None) -> output/work/[ns/]...`
  `get_run_dir`/`get_caf_dir` become thin wrappers or are removed.
- All workflows go through it; the `utils` helpers become private building
  blocks (tests updated accordingly).
- `.out`/`.err` paths (`components.py`, built from `run_dir`) are unchanged.
- Dry-run test per workflow asserting no run directory is created outside
  `work/`.

The name `work/` is used rather than `runs/`, since "run" already means a
parsl invocation (`runinfo/NNN`).

## 2. `telemetry.db` (driver)

A separate sqlite file next to the resume cache. The cache stays small and
loads quickly on resume; telemetry grows over the campaign and is read only
for analysis. It uses its own connection on the existing batched writer thread
(`_backup_db_loop`) with the same Lustre pragmas.

Nothing here is per attempt: per-task detail lives in the task JSONL (section
3). The only table that grows with task count is `outputs`, one row per
produced file.

### Schema

```sql
-- lookups: keep text out of the large tables
CREATE TABLE stage_types (id INTEGER PRIMARY KEY, name TEXT UNIQUE);
CREATE TABLE errors      (id INTEGER PRIMARY KEY, hash BLOB UNIQUE, text TEXT);  -- truncated ~2 KB

-- one row per driver start (runinfo/NNN)
CREATE TABLE invocations (
  id           INTEGER PRIMARY KEY,              -- = NNN
  pbs_jobid    TEXT,                             -- driver's own job (local mode)
  started      INTEGER,
  heartbeat    INTEGER,                          -- updated ~60 s; last value ~= end
  ended        INTEGER, exit_reason TEXT,        -- NULL if killed
  git_sha TEXT, version TEXT, argv TEXT,
  config       TEXT,                             -- resolved config
  science_hash TEXT
);

-- one row per PBS job running workers: what was asked for, and the job ID a
-- future CLI uses for qstat/sbank lookups
CREATE TABLE blocks (
  id            INTEGER PRIMARY KEY,
  invocation_id INTEGER REFERENCES invocations,
  parsl_block   TEXT,
  pbs_jobid     TEXT UNIQUE,
  nodes_req     INTEGER, walltime_req INTEGER, submitted INTEGER
);

-- failures the task itself never sees: dependency failures, lost
-- managers/workers, missing inputs, exceptions before the job runs.
-- Expected thousands of rows, not millions.
CREATE TABLE failures (
  invocation_id INTEGER, workflow_id INTEGER, stage_path TEXT,
  stage_type_id INTEGER, try INTEGER, t INTEGER,
  kind          TEXT,                            -- 'dep_fail' | 'manager_lost' | 'exception' | ...
  error_id      INTEGER REFERENCES errors
);

-- time series from the progress monitor, one row per stage type per sample
CREATE TABLE progress (
  invocation_id INTEGER, t INTEGER, stage_type_id INTEGER,
  launched INTEGER,                              -- running/handed to executor
  ok_total INTEGER, failed_total INTEGER,        -- cumulative in this invocation
  outstanding INTEGER, connected_workers INTEGER -- executor-wide, repeated per row
);

-- one row per produced output file, filled from the task JSONL
CREATE TABLE outputs (
  workflow_id INTEGER, stage_path TEXT,
  file TEXT,
  stage_type_id INTEGER, invocation_id INTEGER,
  t_done INTEGER,                                -- epoch s the producing task ended
  bytes INTEGER, nev INTEGER, pot REAL,
  PRIMARY KEY (workflow_id, stage_path, file)
) WITHOUT ROWID;

-- read position in each task JSONL file
CREATE TABLE jsonl_offsets (path TEXT PRIMARY KEY, offset INTEGER);
```

`stage_path` is the stage_id tuple joined by `_` (the part of
`stage_id_str` after the workflow id).

### Views

Shipped in the DB so that `sqlite3 telemetry.db 'select * from v_...'` or
pandas is enough for the common questions:

- `v_output_totals`: files, events, POT and bytes per stage type.
- `v_output_timeline`: per stage type, cumulative files, events and POT
  against `t_done`, for the integrated production-rate plots.
- `v_blocks`: blocks per invocation with requested node-hours.
- `v_failures_by_stage`: failure counts by stage type and kind.
- `v_progress_latest`: last progress sample per invocation.

### Writing it so a kill doesn't matter

- Every write goes through the batched writer (<= 5 s window).
- `invocations.heartbeat` is updated from the progress monitor. A row with
  `ended IS NULL` was killed, and `heartbeat` is its end time to within one
  interval.
- PBS sends SIGTERM shortly before SIGKILL at walltime. A SIGTERM handler
  does a best-effort flush (including a final `outputs` ingest pass) and sets
  `exit_reason = 'sigterm'`; nothing depends on it running.

### Filling `outputs` from the task JSONL

A driver thread runs every ~5 min. For each `tasks_*.jsonl` it reads from the
stored offset to the last complete line, upserts one `outputs` row per entry
in `out` of each successful `end` line, and commits the new offset **in the
same transaction**. Consequences:

- A kill never corrupts or double-counts: the committed offset and rows
  always agree.
- No double counting across re-runs either: a task that finished but was
  re-run because the cache never recorded it writes the same
  `(workflow_id, stage_path, file)` key, and `INSERT OR REPLACE` keeps one
  row.
- After a kill, up to one interval of finished tasks is in the JSONL but not
  yet in `outputs`. The ingest is a standalone function, so the future CLI
  (or a one-liner until then) catches up without starting the driver. The
  JSONL remains the complete record either way.

### PBS job IDs

Recorded when known; usage (walltime used, node-hours charged) is **not**
looked up by the driver. A future CLI runs the `qstat -x -f` / `sbank`
logic of `tools/pbs_usage.py` on the recorded IDs, which removes that tool's
name-matching step.

- **Local mode** (driver in the same job, `LocalProvider`): the driver
  records `$PBS_JOBID` as both the invocation's and the single block's job.
- **Provider mode** (`PBSProProvider`): the driver records each block's job
  ID from the provider as it's submitted.

### Size

At 5M produced files, `outputs` is ~30 B/row plus the file name. Storing the
file name dominates (~45 B), so ~375 MB in total; the other tables are
negligible (thousands to tens of thousands of rows).

File names can't be dropped by recomputing them: they come from the fcl name,
a salt and `stage_id_str` for first MC stages, and from input file names
for downstream and data stages (`output_filepath_generic` in
`components.py`), so they aren't derivable in SQL. The fallback, if size
matters, is one row per `(workflow_id, stage_path)` with `nfiles` and summed
`bytes`/`nev`/`pot` (~150 MB at 5M); totals and de-duplication are unchanged,
and the per-file names stay in the task JSONL. Decision: keep `file` for now.

## 3. Task telemetry

### Marks: a generic marker block

Templates have no fixed set of phases. `templates.py` provides one bash
fragment, and a template inserts it wherever it wants a phase boundary, under
any name:

```python
def mark(name: str, host: bool = False, escape: bool = False) -> str:
    """One bash line marking the start of phase `name`.

    escape=True for use inside an unquoted heredoc that another shell runs
    (e.g. the container), so $(date) is evaluated there, at run time.
    """
```

which expands to, for `mark("EXE")`:

```bash
echo "__MARK__EXE $(date +%s)" | tee -a "$SBN_TLM"
```

and for `mark("ENV", host=True, escape=True)` inside the container heredoc:

```bash
echo "__MARK__ENV \$(date +%s) \$(hostname)" | tee -a "$SBN_TLM"
```

- **One line, two destinations.** The marker still lands in `.out` for
  humans, and `tee` appends it to `$SBN_TLM`, a small per-task scratch file
  next to the task's `.out` (`<stem>.tlm`; tasks of one subrun share a run
  dir). In the escaped form `$SBN_TLM` is deliberately left unescaped: the
  outer shell substitutes the path when it builds the heredoc, so the
  container needs no extra environment. The fragment contains no braces, so
  it embeds safely in templates that are later run through `str.format`.
- **Names** are `[A-Z0-9_]+`, chosen by the template author. `START` and
  `END` are reserved and emitted by the shared start block and EXIT trap.
  `hostname` is optional per marker.
- **No marks, no phases.** A template without marks records only START and
  END (plus `rc`, `rss`, `out`).
- **Repeated markers:** if a name fires more than once in an attempt (e.g.
  inside the container retry loop), the last occurrence wins.
- **Discovery is generic, in two places:**
  - At run time, the end line's `ph` is built from every `__MARK__<NAME>
    <epoch>` line in `$SBN_TLM` (truncated at `START`, so only this attempt's
    markers). Nothing in the telemetry code knows the names.
  - At startup, the driver scans each template string for `__MARK__(\w+)`
    and lists the names per template in `format_NNN.json`, as documentation.

`HOOK` stays a mark name in the LArSoft templates (it times `pre_job_hook`);
with the `__MARK__` prefix it no longer collides with anything.

Default marks after this change (FHICL folds into ENV, LAR becomes EXE,
the `CONTAINTER` typo becomes `CONTAINER`):

| Template                  | Marks between START and END            |
|---------------------------|----------------------------------------|
| `CMD_TEMPLATE_CONTAINER`  | CONTAINER, ENV, HOOK, EXE, CLEAN       |
| `CMD_TEMPLATE_SPACK`      | ENV, HOOK, EXE, CLEAN                  |
| `SPINE_TEMPLATE`          | none to start with; add when wanted     |

Anything finer, such as one mark per lar command in a combined task, is a
template change only.

### The helper: `sbn_parsl/task_telemetry.py`

Building JSON and appending it safely is done by one small, stdlib-only
Python file, run **by path** with the worker's own interpreter:
`"$SBN_PYTHON" "$SBN_TLM_HELPER" <command>`.

- By path, because `import sbn_parsl` imports parsl (far too slow to pay
  twice per task); the file imports nothing from the package.
- It's always present on workers: they already import `sbn_parsl` to
  unpickle the bash apps.
- `SBN_PYTHON` (the worker's `sys.executable`) and `SBN_TLM_HELPER` are
  exported by `worker_init`, so a template that sources its own environment
  (e.g. spack) can't swap the interpreter out from under it.
- Locking uses `fcntl.flock` inside the helper, so there's no dependency on
  `flock(1)` or `jq`.

Commands:

| Command          | Does                                                                 |
|------------------|----------------------------------------------------------------------|
| `start`          | appends the `start` line, using the START mark's time from `$SBN_TLM` |
| `end RC`         | builds the `end` line from `$SBN_TLM` (marks, RSS, outputs) and RC, appends it, deletes `$SBN_TLM` |
| `timed CMD ...`  | runs CMD, records its peak RSS, exits with CMD's status               |

Templates don't call the helper directly; the start block defines two shell
functions for them (prefixed, so they can't collide with anything in a
sourced environment):

- `sbn_timed CMD ...`: the `timed` command above.
- `sbn_output PATH`: records a produced file (appends `__OUT__ PATH` to
  `$SBN_TLM`).

### Start block and EXIT trap

The shared start block (in `JOB_PRE`):

```bash
export SBN_TLM={tlm} SBN_INV={inv} SBN_WF={wf} SBN_STAGE={stage} SBN_TYPE={stage_type}
: > "$SBN_TLM"
sbn_output() ( echo "__OUT__ $1" >> "$SBN_TLM" )
sbn_timed() ( "$SBN_PYTHON" "$SBN_TLM_HELPER" timed "$@" )
{mark("START", host=True)}
"$SBN_PYTHON" "$SBN_TLM_HELPER" start
trap '__rc=$?; {mark("END", host=True)}; "$SBN_PYTHON" "$SBN_TLM_HELPER" end $__rc' EXIT
```

The end line repeats the start time as `t`, and END is an offset in `ph`
like any other mark, so an end line is readable on its own. Because it's a
trap, failed tasks get an `end` line too; only SIGKILL (e.g. walltime) leaves
a `start` line without an `end` line. A killed task's `.tlm` file is left
behind in its run dir (small, and useful when debugging).

The JSONL path, `$SBN_TELEMETRY_DIR/$PBS_JOBID/tasks_$(hostname).jsonl`, is
computed once per node by `worker_init` and exported as `SBN_TASKS_JSONL`.

### Peak memory, measured outside the container

`sbn_timed` wraps the outermost command of the work, e.g. the whole
`singularity run ... <<EOF` in `CMD_TEMPLATE_CONTAINER`, or the `eval` of the
lar commands in `CMD_TEMPLATE_SPACK`. It runs the command as a child and,
when it exits, reads `getrusage(RUSAGE_CHILDREN).ru_maxrss`: the peak RSS of
the largest single process in the child's tree, provided each level waits for
its children (shells do). So `rss` is effectively the peak of the biggest lar
(or python, for SPINE) process the task ran, and nothing from other tasks on
the node.

- No GNU `time` needed, inside or outside the container.
- Checked locally: a 300 MB allocation two levels down (python -> bash ->
  python) is reported as ~330 MB.
- **To verify on Aurora:** that apptainer's starter reaps its children so the
  value propagates out of the container (expected, since `singularity run`
  waits for the contained shell).
- Exit status is preserved; a command killed by signal N exits 128+N.
- `stdin` passes through, so the container heredoc works unchanged.

### Outputs: `sbn_output PATH`

A template's stage-out calls `sbn_output PATH` for each file it produces. At END
each recorded file becomes an `out` entry: `b` from `stat`, plus `nev`/`pot`
from a sibling `.root.json` if there is one (same patterns as
`count_events.py`). Files without metadata (SPINE `.h5`) get just `f` and
`b`. Hists files aren't passed to `sbn_output`.

### Attempts without a try number

Lines carry no parsl try number: getting it into the job would need a
DFK patch (app arguments are fixed at submission and reused on every retry),
and nothing needs it. An attempt is identified by `(inv, wf, stage, t)`,
where `t` is its START time, written identically in its start and end lines:

- A retry starts later, so it's a new key. Only the markers after the most
  recent START count, because `$SBN_TLM` is truncated at START.
- A start line with no end line of the same key was SIGKILLed.
- Retry counts, if ever wanted: start lines per `(wf, stage)`.
- `outputs` doesn't use this key (it de-duplicates on
  `(workflow_id, stage_path, file)`), so two attempts of one stage starting in
  the same second (a sub-second failure and immediate retry) would collide
  harmlessly.

The driver-side `failures` table keeps `try`, read from
`task_record['try_id']`, which needs no patch.

### JSONL lines

```json
{"ev":"start","t":1764800000,"inv":3,"wf":123456,"stage":"0_1","type":"reco1-detsim-g4"}
{"ev":"end","t":1764800000,"inv":3,"wf":123456,"stage":"0_1","type":"reco1-detsim-g4","rc":0,"ph":{"CONTAINER":4,"ENV":31,"HOOK":55,"EXE":61,"CLEAN":3088,"END":3127},"rss":3145728,"out":[{"f":"reco1-detsim-g4-gen-82b2-d61e-4167-5bb0.root","b":1834123456,"nev":50,"pot":2.5e17}]}
```

A failed task has only the marks it reached (plus END) and no `out`:

```json
{"ev":"end","t":1764800090,"inv":3,"wf":123457,"stage":"0_1","type":"reco1-detsim-g4","rc":65,"ph":{"CONTAINER":3,"ENV":29,"HOOK":53,"EXE":58,"END":1120},"rss":2811904}
```

`ph` maps mark name to seconds after the start `t`. Since names are
template-defined, it's an object rather than a positional array; that costs
~50 B per end line.

Host and PBS job are not in the lines; they come from the file path.
`type` (the stage type) is, even though the driver could derive it from
`wf` + `stage`: a standalone ingest has no workflow graph to derive it from,
and it lets `outputs` and killed-task counts be grouped by stage type.

Size: ~70 B start + ~270 B end ~= 340 B per attempt, ~1.9 GB for 5.5M
attempts. For typical 30-60 min tasks this is +5-10% on top of `lar_mon`.

## 4. `format_NNN.json`

Written by the driver at startup to `runinfo/telemetry/format_NNN.json`,
before any task runs. Every task line carries `inv`, so each line is
interpreted with the format of the invocation that wrote it; old lines stay
readable after the format changes, without a version field in each line.

```json
{
  "invocation": 3,
  "created": 1764799000,
  "sbn_parsl": {"version": "0.4.0", "git_sha": "46fd74f"},

  "tasks": {
    "path": "<pbs_jobid>/tasks_<host>.jsonl",
    "attempt_key": ["inv", "wf", "stage", "t"],
    "fields": {
      "ev":    {"start": "job started", "end": "job exited (EXIT trap); absent if SIGKILLed, e.g. at walltime"},
      "t":     "epoch s of START; identical in an attempt's start and end lines",
      "inv":   "invocation (runinfo/NNN)",
      "wf":    "workflow id",
      "stage": "stage path within the workflow (stage_id tuple joined by _)",
      "type":  "stage type",
      "rc":    "job script exit status",
      "ph":    "mark name -> s after t, from __MARK__ lines after the most recent START (END included); last occurrence wins",
      "rss":   "peak RSS of the largest process run under sbn_timed, kB (getrusage RUSAGE_CHILDREN)",
      "out":   {"f": "output file name", "b": "bytes", "nev": "event_count (if .root.json)", "pot": "mc.pot (if .root.json)"}
    },
    "marks": {
      "CMD_TEMPLATE_CONTAINER": ["START", "CONTAINER", "ENV", "HOOK", "EXE", "CLEAN", "END"],
      "CMD_TEMPLATE_SPACK":     ["START", "ENV", "HOOK", "EXE", "CLEAN", "END"]
    }
  },

  "node_mon": {
    "path": "<pbs_jobid>/node_mon_<host>.jsonl",
    "interval_s": 30,
    "fields": {
      "timestamp": "epoch s",
      "lar":  "per lar pid on the node: fcl, cpu (%), rss (kB)",
      "cpu":  "busy % per logical core",
      "mem":  "node memory: total, used, free (kB)",
      "gpu":  "per GPU bus id: name, gpu (util %), mem, total_mem (MiB)"
    }
  }
}
```

`marks` is generated by scanning the templates, so it can't drift from them.
`interval_s` is taken from `site.monitor_cmd`. The `node_mon` field
descriptions follow what `tools/lar_mon.sh` emits and change with it.

## 5. `lar_mon` placement

`worker_init` currently starts `lar_mon` from `runinfo/NNN`
(`monitor_setup` in `parsl_setup.py`), so `node_mon_<host>.jsonl` lands
there. It moves to `runinfo/telemetry/$PBS_JOBID/`, next to the task files.
Content is unchanged. `plot_node_log.py` takes the new path.

## Demo

`docs/design/demo/` builds an output directory in this layout with real
telemetry: the job scripts are built from prototype fragments
(`fragments.py`), `task_telemetry.py` writes the JSONL, and
`telemetry_db.py` holds the schema, views and ingest. Parsl, PBS, the
container and lar are simulated. See `docs/design/demo/README.md`.

## Implementation plan

Order is by dependency; each step is a separate PR-sized change with tests.
Branches start from `main` (which now includes `feature/filter-gen`).

1. **Layout.** `run_dir(...)` executor method, `work/` root, migrate all
   workflows off direct `utils` calls, dry-run tests per workflow.
2. **`telemetry.db` core.** Schema, writer integration, `invocations`
   (with heartbeat and SIGTERM handler), `blocks` with PBS job IDs,
   `failures`, `progress`, views.
3. **Template telemetry.** `mark` fragment, `task_telemetry.py` helper
   (`start`/`end`/`timed`), `sbn_timed`/`sbn_output`; shared start block and EXIT trap;
   marks for the container and spack templates; `SBN_TELEMETRY_DIR`,
   `SBN_TASKS_JSONL`, `SBN_PYTHON`, `SBN_TLM_HELPER` in `worker_init`;
   `lar_mon` relocation; `format_NNN.json` with template scanning.
4. **`outputs` ingest.** Offset-tracked reader thread, standalone entry
   point, `v_output_totals`.

Afterwards `tools/collect_task_times.py` and `tools/count_events.py` are
retired (the `__MARK__` prefix also changes the markers they parse).
`tools/pbs_usage.py` stays until the CLI absorbs it; reading job IDs from
`telemetry.db` instead of submit-script names is a small optional change.

## Open questions

1. **Verify on Aurora** that peak RSS measured around `singularity run`
   reflects the contained lar processes.
2. **Repeated marks.** "Last occurrence wins" fits the container retry loop;
   is there a case where the first occurrence (or all of them) matters?
3. **Deferred, not on this branch:** `set -e` in `CMD_TEMPLATE_CONTAINER`
   is active when `singularity run` is called inside the retry loop, so a
   failing run likely exits the script before `exit_code=$?` and the retry on
   exit code 255 never happens.
