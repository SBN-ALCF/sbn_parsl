# Telemetry demo

Builds an output directory in the layout proposed in `../telemetry.md`, with
telemetry produced by the proposed mechanisms, so the result can be poked at
before anything is built into sbn_parsl.

```bash
python docs/design/demo/make_demo.py /path/to/telemetry_demo [--workflows 120] [--force]
```

Takes about three minutes and ~25 MB. Python 3 stdlib only; `sqlite3` CLI
handy for looking around.

## Real vs. simulated

| Real (prototype code that moves into sbn_parsl)                              | Simulated |
|-------------------------------------------------------------------------------|-----------|
| job scripts built from `fragments.py` (`mark`, start block, EXIT trap, `sbn_timed`, `sbn_output`) | parsl and PBS (a small scheduler in `make_demo.py`) |
| `task_telemetry.py` writing `tasks_<host>.jsonl`, peak RSS via `RUSAGE_CHILDREN` | the container (`bash <<EOF` stands in for `singularity run ... <<EOF`) |
| `.out`/`.err` appended per attempt, `.tlm` scratch files                     | lar / SPINE (`fake_lar.py`: memory, sleep, output + `.root.json`) |
| `telemetry.db` schema and views, offset-tracked `outputs` ingest (`telemetry_db.py`) | `node_mon_<host>.jsonl` (lar_mon's format, values synthesized) |
| `format_NNN.json` with marks found by scanning the templates                  | `runinfo/NNN/driver.log` (stands in for driver stdout) |

## The campaign

120 workflows of `gen -> g4 -> reco1-detsim -> spine`:

- **Invocation 0**: PBS job `5123456`, 4 worker nodes x 4 workers. When 95%
  of tasks are done, the driver and all running tasks are SIGKILLed, like a
  walltime chosen to cover 95-99% of tasks. No final ingest, no `ended`.
- **Invocation 1**: PBS job `5124011`, 1 node x 4 workers, resumes from the
  cache, runs the stragglers and exits cleanly.

Injected on purpose:

- ~5% of tasks fail once with rc 65 and are retried.
- Workflow 42's reco1-detsim is killed by SIGKILL in its reco1 step on the
  first try (rc 137, like an OOM kill), then succeeds.
- Workflow 17's g4 always fails, so its reco1-detsim and spine are
  dependency failures, in both invocations.
- A few g4 tasks run 15 s (stragglers), so some are running at the kill.
- The resume cache is flushed every 5 s, so tasks that finished just before
  the kill aren't cached, run again in invocation 1, and produce a second
  successful end line for the same stage.

Templates: reco1-detsim adds its own mark, `EXE_RECO1`, between its two
fake lar commands (finer marks are a template change only). The SPINE
stand-in has no marks at all, so its lines have only `"ph":{"END":...}`.

## Things to look at

```
telemetry_demo/
  gen/ g4/ reco1-detsim/ spine/ 000000/00000N/     data (+ .root.json, hists_*.root)
  work/000000/00000N/subrun_NNNNNN/                 run dirs: .out/.err per task
  runinfo/
    000/ 001/                                       per-invocation dirs
    cmd/file_cache_<hash>.db                        resume cache
    telemetry.db
    telemetry/format_000.json, format_001.json
    telemetry/<pbs_jobid>/tasks_<host>.jsonl, node_mon_<host>.jsonl
```

Queries:

```bash
cd telemetry_demo/runinfo
sqlite3 -header -column telemetry.db 'select * from v_invocations'
sqlite3 -header -column telemetry.db 'select * from v_output_totals'
sqlite3 -header -column telemetry.db 'select * from v_failures_by_stage'
sqlite3 -header -column telemetry.db 'select * from v_blocks'
# integrated production vs. time (what the rate plots would use)
sqlite3 -header -column telemetry.db \
  "select stage_type, t_done, files, events, pot from v_output_timeline where stage_type = 'gen'"
```

Task lines:

```bash
cd telemetry_demo/runinfo/telemetry
cat format_000.json
# killed at walltime: start lines with no end line of the same (inv, wf, stage, t)
# retried: several attempts of one (wf, stage), each with its own t
grep -h '"wf":17,' */tasks_*.jsonl          # the permanent failure
grep -h '"rc":137' */tasks_*.jsonl          # the OOM-style kill
# setup vs. EXE time for g4
grep -h '"type":"g4"' */tasks_*.jsonl | grep '"ev":"end"' | head
```

Standalone ingest (what a future CLI would run after a killed final
invocation; a no-op here since invocation 1 exited cleanly):

```bash
python docs/design/demo/telemetry_db.py ingest telemetry_demo
```

## Known differences from production

- Marks are 1 s resolution, as designed; demo tasks are seconds long, so
  some phases read 0.
- Hostnames come from the fake node names; real tasks use `$(hostname)`.
- `walltime_req` in `blocks` is nominal; invocation 0 ends at 95% completion
  rather than at a clock time.
- `nodes_req` counts the driver's node (local mode), so it's one more than the
  worker nodes.
