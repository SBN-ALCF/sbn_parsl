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
- **Scale.** Typical campaigns are millions of tasks. Anything per-task in a
  database must be a few tens of bytes per row.
- **Run directories stay.** Each task's run directory is its working directory
  and absorbs whatever LArSoft writes; `.out`/`.err` stay in it.
- **No backwards compatibility.** This lands on a new branch; in-flight
  campaigns (e.g. 1e9 filter-gen) finish on the old code.
- **Out of scope:** a `sbn-parsl report` CLI. The databases ship with SQL
  views instead; a report tool can come later on top of them.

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

1. **Driver -> `telemetry.db`**: invocations, PBS blocks, parsl-side failures,
   a progress time series, and the output catalog.
2. **Each task -> `tasks_<host>.jsonl`**: start/end, phase timings, exit
   status, peak RSS, and what it produced.
3. **Each node -> `node_mon_<host>.jsonl`**: `lar_mon` resource sampling, as
   today.

`format_<inv>.json` documents (2) and (3).

## 1. Layout: run directories under `work/`

Today `get_run_dir`/`get_caf_dir` (`workflow.py:1450`) root run directories
at `output_dir`, and several workflows bypass them and call
`utils.get_subrun_dir`/`get_caf_dir` directly with `output_dir` or
`output_dir / <stream|var>` as the prefix:

- `workflows/sbnd_mc_detsys_vars.py` (`var_dirs[var] = output_dir / var`)
- `workflows/sbnd_mc_dentvar.py`
- `workflows/aurora_test/sbnd_mc.py`
- `workflows/sbnd_filter_gen.py` on `feature/filter-gen` (`stream_dir = output_dir / stream`)

Change:

- One executor method owns run-dir placement:
  `self.run_dir(iteration, kind="subrun" | "caf", ns=None) -> output/work/[ns/]...`
  `get_run_dir`/`get_caf_dir` become thin wrappers or are removed.
- All workflows go through it; the `utils` helpers become private building
  blocks (tests updated accordingly).
- `.out`/`.err` paths (`components.py:516`) are unchanged: they already follow
  `run_dir`.
- Dry-run test per workflow asserting no run directory is created outside
  `work/`.

The name `work/` is used rather than `runs/`, since "run" already means a
parsl invocation (`runinfo/NNN`).

## 2. `telemetry.db` (driver)

A separate sqlite file next to the resume cache. The cache stays small and
loads quickly on resume; telemetry grows over the campaign and is read only
for analysis. It uses its own connection on the existing batched writer thread
(`_backup_db_loop`, `workflow.py:1237`) with the same Lustre pragmas.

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

-- one row per PBS job running workers
CREATE TABLE blocks (
  id            INTEGER PRIMARY KEY,
  invocation_id INTEGER REFERENCES invocations,
  parsl_block   TEXT,
  pbs_jobid     TEXT UNIQUE,
  nodes_req     INTEGER, walltime_req INTEGER, submitted INTEGER,
  -- resolved later, see "PBS accounting"
  nodes_used INTEGER, t_start INTEGER, t_end INTEGER,
  walltime_used INTEGER, node_hours_charged REAL,
  acct_source   TEXT                             -- 'qstat' | 'sbank' | NULL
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
`stage_id_str`, `workflow.py:442`, after the workflow id).

### Views

Shipped in the DB so that `sqlite3 telemetry.db 'select * from v_...'` or
pandas is enough for the common questions:

- `v_output_totals`: files, events, POT and bytes per stage type.
- `v_node_hours`: per block and per invocation, requested vs. used vs. charged.
- `v_failures_by_stage`: failure counts by stage type and kind.
- `v_progress_latest`: last progress sample per invocation.

### Writing it so a kill doesn't matter

- Every write goes through the batched writer (<= 5 s window).
- `invocations.heartbeat` is updated from the progress monitor. A row with
  `ended IS NULL` was killed, and `heartbeat` is its end time to within one
  interval.
- PBS sends SIGTERM shortly before SIGKILL at walltime. A SIGTERM handler
  does a best-effort flush and sets `exit_reason = 'sigterm'`; nothing depends
  on it running.

### Filling `outputs` from the task JSONL

A driver thread runs every ~5 min. For each `tasks_*.jsonl` it reads from the
stored offset to the last complete line, upserts one `outputs` row per entry
in `out` of each successful `end` line, and commits the new offset **in the
same transaction**. Consequences:

- A kill loses nothing: the next invocation resumes from the committed offset.
- No double counting: a task that finished but was re-run because the cache
  never recorded it writes the same `(workflow_id, stage_path, file)` key, and
  `INSERT OR REPLACE` keeps one row.

The same code is callable at startup and as a standalone function, so a
campaign whose last invocation was killed can be finished off without
starting the driver.

### PBS accounting

Job IDs are recorded when known; usage is resolved later, because the driver
usually isn't around when its jobs end.

- **Local mode** (driver in the same job, `LocalProvider`,
  `parsl_setup.py:163`): the driver records `$PBS_JOBID` as both the
  invocation's and the single block's job.
- **Provider mode** (`PBSProProvider`, `parsl_setup.py:174`): the driver
  records each block's job ID from the provider as it's submitted.
- **Resolution:** at startup, each invocation runs one `qstat -x -f` on all
  `blocks` with `acct_source IS NULL`, and falls back to `sbank-list-jobs`
  for jobs that have aged out of PBS history. This is the logic in
  `tools/pbs_usage.py`, moved into the package. There is always a follow-up
  invocation (the straggler jobs), so this runs reliably; it is also
  callable standalone.

### Size

At 5M produced files, `outputs` is ~25 B/row plus the file name. Storing the
file name dominates (~45 B), so ~350 MB in total; the other tables are
negligible (thousands to tens of thousands of rows).

File names can't be dropped by recomputing them: they come from the fcl name,
a salt and `stage_id_str` for first MC stages, and from input file names
for downstream and data stages (`components.py:109`), so they aren't
derivable in SQL. The fallback, if size matters, is one row per
`(workflow_id, stage_path)` with `nfiles` and summed `bytes`/`nev`/`pot`
(~150 MB at 5M); totals and de-duplication are unchanged, and the per-file
names stay in the task JSONL. Decision: keep `file` for now.

## 3. Task JSONL: `tasks_<host>.jsonl`

### Lines

Each task appends two lines to the file for its node and PBS job:

```json
{"ev":"start","t":1764800000,"inv":3,"wf":123456,"stage":"0_1","try":0}
{"ev":"end","t":1764803127,"inv":3,"wf":123456,"stage":"0_1","try":0,"rc":0,"ph":[4,31,52,55,61,3088],"rss":3145728,"out":[{"f":"reco1-detsim-g4-gen-82b2-d61e-4167-5bb0.root","b":1834123456,"nev":50,"pot":2.5e17}]}
```

A failed task's `ph` is truncated at the last phase it reached and it has no
`out`:

```json
{"ev":"end","t":1764801210,"inv":3,"wf":123457,"stage":"0_1","try":1,"rc":65,"ph":[3,29,50,53,58],"rss":2811904}
```

A task SIGKILLed (e.g. at walltime) has a `start` line and no `end` line.

Host and PBS job are not in the lines; they come from the file path. Field
definitions are in `format_<inv>.json` (section 4).

Size: ~60 B start + ~200 B end ~= 260 B per attempt, ~1.4 GB for 5.5M
attempts. For typical 30-60 min tasks this is +5-10% on top of `lar_mon`.

### Phases

The markers already printed by `CMD_TEMPLATE_CONTAINER`
(`templates.py:248`) define the phases:

| Phase     | Starts at    | Covers                                                    |
|-----------|--------------|-----------------------------------------------------------|
| (start)   | `START`      | `t` of the start line                                      |
| container | `CONTAINTER` | module load, 0-30 s jitter sleep, apptainer start          |
| env       | `ENV`        | sourcing setup / `env_file`, package-variable rewrites    |
| fhicl     | `FHICL`      | fcl lookup and copy                                        |
| hook      | `HOOK`       | `pre_job_hook` (e.g. the merge command)                    |
| lar       | `LAR`        | all lar commands of the task                               |
| clean     | `CLEAN`      | stage-out of ROOT/JSON, buffer save, post hook              |
| (end)     | `END`        | `t` of the end line                                        |

`CMD_TEMPLATE_SPACK` (`templates.py:193`) only has `START`/`END` today; it
gains `FHICL`, `HOOK`, `LAR`, `CLEAN` and writes `null` for `container`/`env`.
`SPINE_TEMPLATE` (`templates.py:130`) gets the same treatment where it
applies (phase set to be defined).

### Mechanism in the templates

- A `mark PHASE` shell function replaces the bare `echo "PHASE $(date +%s)
  $(hostname)"`. It still echoes the same line, so `.out` reads the same, and
  it appends `PHASE <epoch>` to a small marks file in the run dir. The run dir
  is the container's cwd, so marks from inside the container land in the same
  file.
- `JOB_PRE` writes the `start` line.
- An `EXIT` trap (installed in `JOB_PRE`) builds the `end` line from the marks
  file, `$?`, the `rss` value and the outputs, and appends it. Using a trap
  means failed tasks get an `end` line too.
- Appends are done under `flock` on the JSONL file (the per-node flock pattern
  from 46fd74f already works on these filesystems). Lines are built in a shell
  variable first, so the locked section is a single `printf >>`.
- `inv`, `wf` and `stage` are passed into the template as format arguments.
  `try` can't be: app arguments are fixed at submission and reused on
  every retry. It comes from the environment instead, see below.
- The JSONL path is `$SBN_TELEMETRY_DIR/$PBS_JOBID/tasks_$(hostname).jsonl`,
  with `SBN_TELEMETRY_DIR` exported by `worker_init`.

### `try`

In parsl 2025.12.8 the try number exists only on the driver
(`task_record['try_id']`, incremented on retry in `dflow.py:359`) and is
passed to the worker only through `monitor_wrapper` when parsl monitoring is
on, which it isn't here. But the HTEX worker exports every key of a task's
resource specification into its environment as `PARSL_<KEY>`
(`process_worker_pool.py:609-612`, called for every task at line 780), and
the job script inherits that environment. We already send
`{"priority": ...}` (`components.py:514`).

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

The job script then reads `$PARSL_TRY`. Each task sets the variable again, so
a stale value from the worker's previous task can't leak through. Both patches
depend on parsl internals and belong next to the other version-pinned hacks.

### `rss`

Each lar command is run under GNU `time` (`/usr/bin/time -f %M`). `rss` is
the maximum over the task's own sequential lar commands, in kB. It never
includes other tasks' processes on the node. If GNU `time` is unavailable in
the container, the field is omitted and `lar_mon` remains the memory source.

### `out`

In the `CLEAN` phase, for each ROOT file staged out that has a
`.root.json` (so hists files are excluded): `b` from `stat`, `nev`
and `pot` from its `.root.json` using the same patterns as
`count_events.py` (`"event_count"`, `"mc.pot"`). A missing `pot` (e.g. data)
is omitted.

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
      "ph":    "phase start times, s after the start t, in 'phases' order; truncated at last phase reached; null = phase not in template",
      "rss":   "peak RSS of this task's lar processes, kB (max over its sequential lar commands, from GNU time)",
      "out":   {"f": "output file name", "b": "bytes", "nev": "event_count", "pot": "mc.pot"}
    },
    "phases": ["container", "env", "fhicl", "hook", "lar", "clean"],
    "phase_sets": {
      "container": ["container", "env", "fhicl", "hook", "lar", "clean"],
      "spack":     [null, null, "fhicl", "hook", "lar", "clean"]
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

`interval_s` is taken from `site.monitor_cmd`. The `node_mon` field
descriptions follow what `tools/lar_mon.sh` emits and change with it.

## 5. `lar_mon` placement

`worker_init` currently starts `lar_mon` from `runinfo/NNN`
(`parsl_setup.py:134`), so `node_mon_<host>.jsonl` lands there. It moves to
`runinfo/telemetry/$PBS_JOBID/`, next to the task files. Content is
unchanged. `plot_node_log.py` takes the new path.

## Implementation plan

Order is by dependency; each step is a separate PR-sized change with tests.

1. **Layout.** `run_dir(...)` executor method, `work/` root, migrate all
   workflows off direct `utils` calls, dry-run tests per workflow.
2. **`telemetry.db` core.** Schema, writer integration, `invocations`
   (with heartbeat and SIGTERM handler), `blocks` (job IDs only),
   `failures`, `progress`, views.
3. **PBS accounting.** Move `pbs_usage.py` logic into the package; resolve
   at startup and standalone.
4. **Template telemetry.** `mark`, start line, EXIT trap, flock append, GNU
   `time`, `out` extraction; spack and spine phases; `SBN_TELEMETRY_DIR`;
   `lar_mon` relocation; `format_<inv>.json`.
5. **`outputs` ingest.** Offset-tracked reader thread, startup and
   standalone entry points, `v_output_totals`.

`tools/collect_task_times.py`, `tools/count_events.py` and
`tools/pbs_usage.py` are retired or reduced to thin readers once 3-5 land.

### Branch sequencing

`feature/filter-gen` (with `sbn_parsl/progress.py` and
`workflows/sbnd_filter_gen.py`) merges into `main` first; implementation
branches start from `main` after that.

## Open questions

1. ~~`try` in the task~~: resolved, via the resource specification
   (section 3, `try`).
2. **GNU `time` in the containers.** Needs checking on the SBND and ICARUS
   images.
3. **Per-lar-command phases** for combined tasks (e.g. `reco1-detsim-g4`):
   worth adding a marker between commands, or is one `lar` span enough?
4. **Deferred, not on this branch: `set -e` and the retry loop on exit code 255.** `set -e` (`templates.py:270`)
   is active when `singularity run` is called inside the `while` loop
   (`templates.py:278`), so a failing run likely exits the script before
   `exit_code=$?`, and the retry never happens.
5. **`outputs` ingest timing.** Live thread every ~5 min (as above), or only
   at startup / standalone?
6. ~~`file` in the `outputs` key~~: keep (section 2, Size).
7. **SPINE phases.** Which markers make sense for `SPINE_TEMPLATE`?
