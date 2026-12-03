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
      format_<inv>.json                     # NEW: describes the JSONL files
      <pbs_jobid>/
        tasks_<host>.jsonl                  # NEW: one line per task start/end
        node_mon_<host>.jsonl               # lar_mon output, moved here
```

Three sources of records:

1. **Driver -> `telemetry.db`**: invocations, PBS job IDs, parsl-side
   failures, a progress time series, and the output catalog.
2. **Each task -> `tasks_<host>.jsonl`**: start/end, hook timings, exit
   status, peak RSS, and what it produced.
3. **Each node -> `node_mon_<host>.jsonl`**: `lar_mon` resource sampling, as
   today.

`format_<inv>.json` documents (2) and (3).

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

At 5M produced files, `outputs` is ~25 B/row plus the file name. Storing the
file name dominates (~45 B), so ~350 MB in total; the other tables are
negligible (thousands to tens of thousands of rows).

File names can't be dropped by recomputing them: they come from the fcl name,
a salt and `stage_id_str` for first MC stages, and from input file names
for downstream and data stages (`output_filepath_generic` in
`components.py`), so they aren't derivable in SQL. The fallback, if size
matters, is one row per `(workflow_id, stage_path)` with `nfiles` and summed
`bytes`/`nev`/`pot` (~150 MB at 5M); totals and de-duplication are unchanged,
and the per-file names stay in the task JSONL. Decision: keep `file` for now.

## 3. Task telemetry

### Hooks: a generic marker block

Templates no longer have a fixed set of phases. `templates.py` provides one
bash fragment, and any template inserts it wherever it wants a phase boundary,
under any name:

```python
def hook(name: str, host: bool = False, escape: bool = False) -> str:
    """One bash line marking the start of phase `name`.

    escape=True for use inside an unquoted heredoc that another shell runs
    (e.g. the container), so $(date) is evaluated there, at run time.
    """
```

which expands to, for `hook("EXE")`:

```bash
echo "__HOOK__EXE $(date +%s)" | tee -a "${SBN_HOOKS:-/dev/null}"
```

and for `hook("ENV", host=True, escape=True)` inside the container heredoc:

```bash
echo "__HOOK__ENV \$(date +%s) \$(hostname)" | tee -a "${SBN_HOOKS:-/dev/null}"
```

- **One line, two destinations.** The marker still lands in `.out` for
  humans, and `tee` appends it to `$SBN_HOOKS`, a small per-task file in the
  run dir. In the escaped form `${SBN_HOOKS}` is deliberately left
  unescaped: the outer shell substitutes the path when it builds the heredoc,
  so the container needs no extra environment.
- **Names** are `[A-Z0-9_]+`, chosen by the template author. `START` and
  `END` are reserved and emitted by the shared start block and EXIT trap.
  `hostname` is optional per marker.
- **Repeated markers:** if a name fires more than once in a try (e.g. inside
  the container retry loop), the last occurrence wins.
- **Discovery is generic, in two places:**
  - At run time, the EXIT trap reads every `__HOOK__<NAME> <epoch>` line in
    `$SBN_HOOKS` (truncated at `START`, so only this try's markers) into the
    `ph` object of the end line. Nothing in the telemetry code knows the
    names.
  - At startup, the driver scans each template string for `__HOOK__(\w+)`
    and lists the names per template in `format_<inv>.json`, as
    documentation.

Default hook sets after this change (FHICL folds into ENV, LAR becomes EXE,
the `CONTAINTER` typo becomes `CONTAINER`):

| Template                  | Hooks between START and END            |
|---------------------------|----------------------------------------|
| `CMD_TEMPLATE_CONTAINER`  | CONTAINER, ENV, HOOK, EXE, CLEAN       |
| `CMD_TEMPLATE_SPACK`      | ENV, HOOK, EXE, CLEAN                  |
| `SPINE_TEMPLATE`          | to be chosen, e.g. CONTAINER, EXE, CLEAN (and LITIFY if wanted) |

Anything finer, such as one marker per lar command in a combined task, is a
template change only.

### Start block and EXIT trap

`JOB_PRE` becomes the shared start block:

1. Truncate `$SBN_HOOKS`, emit `hook("START", host=True)`.
2. Append the `start` line to the JSONL.
3. Install the EXIT trap.

The EXIT trap (the shared end block) emits `hook("END", host=True)`, builds
the `end` line from `$?`, `$SBN_HOOKS`, the RSS file and the outputs file,
and appends it. Because it's a trap, failed tasks get an `end` line too; only
SIGKILL (e.g. walltime) leaves a `start` line without an `end` line.

Appends are done under `flock` on the JSONL file (the per-node flock
pattern from `46fd74f` already works on these filesystems). Each line is
built in a shell variable first, so the locked section is a single
`printf >>`.

The JSONL path is `$SBN_TELEMETRY_DIR/$PBS_JOBID/tasks_$(hostname).jsonl`,
with `SBN_TELEMETRY_DIR` exported by `worker_init`. `inv`, `wf` and `stage`
are template format arguments; `try` comes from the environment (below).

### Other shared blocks

Two more fragments, for the same reason as `hook`: templates opt in, and
the telemetry code stays generic.

- **`timed(cmd)`**: wraps an executable with GNU `time`
  (`/usr/bin/time -a -o "$SBN_RSS" -f %M cmd`). `rss` in the end line is the
  maximum over everything a task wrapped, in kB: for LArSoft, its sequential
  lar commands; for SPINE, the python process. It never includes other
  tasks' processes. If nothing was wrapped, or GNU `time` is missing in the
  container, `rss` is omitted.
- **`output(path)`**: called by a template's stage-out for each file it
  produces; appends the path to `$SBN_OUTS`. At END each recorded file
  becomes an `out` entry: `b` from `stat`, plus `nev`/`pot` from a sibling
  `.root.json` if there is one (same patterns as `count_events.py`). Files
  without metadata (SPINE `.h5`) get just `f` and `b`. Hists files aren't
  passed to `output()`.

### `try`

In parsl 2025.12.8 the try number exists only on the driver
(`task_record['try_id']`, incremented on retry in `dflow.py:359`) and is
passed to the worker only through `monitor_wrapper` when parsl monitoring is
on, which it isn't here. App arguments can't carry it: they're fixed at
submission and reused on every retry. But the HTEX worker exports every key
of a task's resource specification into its environment as `PARSL_<KEY>`
(`process_worker_pool.py:609-612`, called for every task at line 780), and
the job script inherits that environment. We already send
`{"priority": ...}`.

So, in `dfk_hacks.apply_hacks`:

- Wrap `dfk.launch_task` so that, before the original runs, it **replaces**
  `task_record['resource_specification']` with a copy that adds
  `"try": task_record['try_id']`. It must be a copy: the original dict is the
  same object as the app's `parsl_resource_specification` kwarg, which feeds
  the memo hash.
- Allow `try` in `HighThroughputExecutor.validate_resource_spec`, which only
  accepts `priority` (`executor.py:386-397`). The interchange reads only
  `priority` from the spec (`interchange.py:335-336`), so the extra key
  doesn't affect scheduling.

The job script reads `$PARSL_TRY`. Every task sets it again, so a stale
value from the worker's previous task can't leak through. Both patches depend
on parsl internals and belong next to the other version-pinned hacks.

### JSONL lines

```json
{"ev":"start","t":1764800000,"inv":3,"wf":123456,"stage":"0_1","try":0}
{"ev":"end","t":1764803127,"inv":3,"wf":123456,"stage":"0_1","try":0,"rc":0,"ph":{"CONTAINER":4,"ENV":31,"HOOK":55,"EXE":61,"CLEAN":3088},"rss":3145728,"out":[{"f":"reco1-detsim-g4-gen-82b2-d61e-4167-5bb0.root","b":1834123456,"nev":50,"pot":2.5e17}]}
```

A failed task has only the hooks it reached and no `out`:

```json
{"ev":"end","t":1764801210,"inv":3,"wf":123457,"stage":"0_1","try":1,"rc":65,"ph":{"CONTAINER":3,"ENV":29,"HOOK":53,"EXE":58},"rss":2811904}
```

`ph` maps hook name to seconds after the start `t`. Since names are
template-defined, it's an object rather than a positional array; that costs
~50 B per end line.

Host and PBS job are not in the lines; they come from the file path.

Size: ~60 B start + ~250 B end ~= 310 B per attempt, ~1.7 GB for 5.5M
attempts. For typical 30-60 min tasks this is +5-10% on top of `lar_mon`.

## 4. `format_<inv>.json`

Written by the driver at startup to `runinfo/telemetry/format_<inv>.json`,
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
    "fields": {
      "ev":    {"start": "job started", "end": "job exited (EXIT trap); absent if SIGKILLed, e.g. at walltime"},
      "t":     "epoch s; job start for ev=start, job end for ev=end",
      "inv":   "invocation (runinfo/NNN)",
      "wf":    "workflow id",
      "stage": "stage path within the workflow (stage_id tuple joined by _)",
      "try":   "parsl try number",
      "rc":    "job script exit status",
      "ph":    "hook name -> s after the start t, from __HOOK__ markers reached in this try; last occurrence wins",
      "rss":   "peak RSS over the commands this task ran under timed(), kB (GNU time)",
      "out":   {"f": "output file name", "b": "bytes", "nev": "event_count (if .root.json)", "pot": "mc.pot (if .root.json)"}
    },
    "hooks": {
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

`hooks` is generated by scanning the templates, so it can't drift from them.
`interval_s` is taken from `site.monitor_cmd`. The `node_mon` field
descriptions follow what `tools/lar_mon.sh` emits and change with it.

## 5. `lar_mon` placement

`worker_init` currently starts `lar_mon` from `runinfo/NNN`
(`monitor_setup` in `parsl_setup.py`), so `node_mon_<host>.jsonl` lands
there. It moves to `runinfo/telemetry/$PBS_JOBID/`, next to the task files.
Content is unchanged. `plot_node_log.py` takes the new path.

## Implementation plan

Order is by dependency; each step is a separate PR-sized change with tests.
Branches start from `main` (which now includes `feature/filter-gen`).

1. **Layout.** `run_dir(...)` executor method, `work/` root, migrate all
   workflows off direct `utils` calls, dry-run tests per workflow.
2. **`telemetry.db` core.** Schema, writer integration, `invocations`
   (with heartbeat and SIGTERM handler), `blocks` with PBS job IDs,
   `failures`, `progress`, views.
3. **Template telemetry.** `hook`/`timed`/`output` fragments; shared start
   block and EXIT trap; flock append; hook sets for container, spack and
   SPINE templates; `try` via the resource spec; `SBN_TELEMETRY_DIR`;
   `lar_mon` relocation; `format_<inv>.json` with template scanning.
4. **`outputs` ingest.** Offset-tracked reader thread, standalone entry
   point, `v_output_totals`.

Afterwards `tools/collect_task_times.py` and `tools/count_events.py` are
retired (the `__HOOK__` prefix also changes the markers they parse).
`tools/pbs_usage.py` stays until the CLI absorbs it; reading job IDs from
`telemetry.db` instead of submit-script names is a small optional change.

## Open questions

1. **GNU `time` in the containers.** Needs checking on the SBND and ICARUS
   images (and SPINE's).
2. **SPINE hook set.** Which markers make sense for `SPINE_TEMPLATE`?
3. **Repeated markers.** "Last occurrence wins" fits the container retry
   loop; is there a case where the first occurrence (or all of them) matters?
4. **Deferred, not on this branch:** `set -e` in `CMD_TEMPLATE_CONTAINER`
   is active when `singularity run` is called inside the retry loop, so a
   failing run likely exits the script before `exit_code=$?` and the retry on
   exit code 255 never happens.
