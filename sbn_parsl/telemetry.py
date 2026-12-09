"""
Driver-side campaign telemetry: runinfo/telemetry.db.

See docs/design/telemetry.md. The driver records what only it can see
(invocations, PBS job IDs, parsl-side failures, a progress time series) and
folds the per-task JSONL written by task_telemetry.py into one `outputs` row
per produced file. Nothing here may depend on a clean driver exit: the driver
is usually SIGKILLed at walltime, so every write is incremental and every
table can be read at any point in the campaign.

Two classes: TelemetryDB is the database file (schema and every write,
including the JSONL ingest); Telemetry is the live recorder for one
invocation. During a run all database access happens on Telemetry's writer
thread; other threads hand it events through a SimpleQueue, which is also
safe to use from the SIGTERM handler.

Standalone ingest, e.g. after the last invocation was killed:

    python -m sbn_parsl.telemetry ingest OUTPUT_DIR
"""

import argparse
import hashlib
import json
import os
import pathlib
import queue
import re
import signal
import socket
import sqlite3
import subprocess
import sys
import threading
import time
from importlib import metadata
from typing import Any, Callable, Dict, Iterable, List, Optional

from parsl.app.errors import BashExitFailure
from parsl.dataflow.errors import DependencyError
from parsl.executors.high_throughput.errors import ManagerLost
from parsl.providers import LocalProvider

from sbn_parsl.progress import invocation_number, live_executors
from sbn_parsl.templates import TELEMETRY_DEFAULTS, template_marks
from sbn_parsl.validation import parse_walltime_to_seconds

SCHEMA = """
CREATE TABLE IF NOT EXISTS stage_types (id INTEGER PRIMARY KEY, name TEXT UNIQUE);
-- distinct error texts, with numbers and hex ids replaced by N so that one kind
-- of failure is one row (TelemetryDB.error_id)
CREATE TABLE IF NOT EXISTS errors      (id INTEGER PRIMARY KEY, hash BLOB UNIQUE, text TEXT);

-- one row per driver start (runinfo/NNN)
CREATE TABLE IF NOT EXISTS invocations (
  id           INTEGER PRIMARY KEY,
  pbs_jobid    TEXT,
  host         TEXT,
  started      INTEGER,
  heartbeat    INTEGER,
  ended        INTEGER,
  exit_reason  TEXT,
  git_sha      TEXT,
  version      TEXT,
  argv         TEXT,
  config       TEXT,
  science_hash TEXT
);

-- one row per PBS job running workers; the job ID is what a later
-- qstat/sbank lookup needs
CREATE TABLE IF NOT EXISTS blocks (
  id            INTEGER PRIMARY KEY,
  invocation_id INTEGER REFERENCES invocations,
  parsl_block   TEXT,
  pbs_jobid     TEXT UNIQUE,
  nodes_req     INTEGER,
  walltime_req  INTEGER,
  submitted     INTEGER
);

-- failures the task itself never sees (dependency failures, lost managers,
-- exceptions outside the job script); job-script failures are in the JSONL
CREATE TABLE IF NOT EXISTS failures (
  invocation_id INTEGER,
  workflow_id   INTEGER,
  stage_path    TEXT,
  stage_type_id INTEGER,
  t             INTEGER,
  kind          TEXT,
  error_id      INTEGER REFERENCES errors
);

-- progress monitor samples, one row per stage type per sample
CREATE TABLE IF NOT EXISTS progress (
  invocation_id     INTEGER,
  t                 INTEGER,
  stage_type_id     INTEGER,
  launched          INTEGER,
  ok_total          INTEGER,
  failed_total      INTEGER,
  outstanding       INTEGER,
  connected_workers INTEGER
);

-- one row per produced output file, from the task JSONL
CREATE TABLE IF NOT EXISTS outputs (
  workflow_id   INTEGER,
  stage_path    TEXT,
  file          TEXT,
  stage_type_id INTEGER,
  invocation_id INTEGER,
  t_done        INTEGER,
  bytes         INTEGER,
  nev           INTEGER,
  pot           REAL,
  PRIMARY KEY (workflow_id, stage_path, file)
) WITHOUT ROWID;

-- read position in each task JSONL file, relative to runinfo/telemetry; done
-- files (fully read, from a job that is over) are not looked at again
CREATE TABLE IF NOT EXISTS jsonl_offsets (
  path   TEXT PRIMARY KEY,
  offset INTEGER,
  done   INTEGER NOT NULL DEFAULT 0
);

CREATE VIEW IF NOT EXISTS v_invocations AS
  SELECT id, pbs_jobid, host, started,
         coalesce(ended, heartbeat) AS end_approx,
         ended IS NULL AS killed, exit_reason,
         round((coalesce(ended, heartbeat) - started) / 60.0, 1) AS minutes
  FROM invocations;

CREATE VIEW IF NOT EXISTS v_output_totals AS
  SELECT st.name AS stage_type, count(*) AS files, sum(o.nev) AS events,
         sum(o.pot) AS pot, sum(o.bytes) AS bytes
  FROM outputs o JOIN stage_types st ON st.id = o.stage_type_id
  GROUP BY st.name;

CREATE VIEW IF NOT EXISTS v_output_timeline AS
  SELECT st.name AS stage_type, o.t_done,
         count(*)   OVER w AS files,
         sum(o.nev) OVER w AS events,
         sum(o.pot) OVER w AS pot
  FROM outputs o JOIN stage_types st ON st.id = o.stage_type_id
  WINDOW w AS (PARTITION BY o.stage_type_id
               ORDER BY o.t_done, o.workflow_id, o.file ROWS UNBOUNDED PRECEDING);

CREATE VIEW IF NOT EXISTS v_blocks AS
  SELECT invocation_id, parsl_block, pbs_jobid, nodes_req, walltime_req,
         round(nodes_req * walltime_req / 3600.0, 2) AS node_hours_req
  FROM blocks;

CREATE VIEW IF NOT EXISTS v_failures_by_stage AS
  SELECT st.name AS stage_type, f.kind, count(*) AS n
  FROM failures f JOIN stage_types st ON st.id = f.stage_type_id
  GROUP BY st.name, f.kind;

CREATE VIEW IF NOT EXISTS v_progress_latest AS
  SELECT st.name AS stage_type, p.*
  FROM progress p
  JOIN (SELECT invocation_id, max(t) AS t FROM progress GROUP BY invocation_id) last
    USING (invocation_id, t)
  JOIN stage_types st ON st.id = p.stage_type_id;
"""

# telemetry.db lives on Lustre next to the resume cache. Unlike the cache it
# keeps normal locking, so it can be queried while a run is live; writes are
# batched, so the lock traffic stays low.
_PRAGMAS = (
    "PRAGMA journal_mode = PERSIST",
    "PRAGMA synchronous = NORMAL",
    "PRAGMA busy_timeout = 30000",
)

ERROR_TEXT_MAX = 2000

# a task JSONL file of a job that is not this invocation's counts as finished
# once it is fully read and has not changed for this long (covers a previous
# invocation's workers still writing their last end lines)
DONE_AFTER_S = 600

# rows per ingest transaction: one commit per pass, not one per file, but a
# large backlog (standalone ingest after a long run) still commits as it goes
INGEST_BATCH_ROWS = 100_000

# parsl task numbers, manager ids, ...: any token of hex digits with a digit in
# it. Hostnames like x4310c5s2b0n0 have other letters, so they are kept.
_VARYING = re.compile(r"\b[0-9a-f]*[0-9][0-9a-f]*\b")


# --- the database ---------------------------------------------------------------


class TelemetryDB:
    """
    runinfo/telemetry.db: the connection, the schema, and every statement
    that writes to it. Each write method is one transaction.

    Used by the live recorder (from its writer thread only) and on its own by
    the standalone ingest, which must not register an invocation.
    """

    def __init__(self, path):
        self.path = pathlib.Path(path)
        self.conn = sqlite3.connect(str(self.path), check_same_thread=False)
        for pragma in _PRAGMAS:
            self.conn.execute(pragma)
        self.conn.executescript(SCHEMA)
        cols = {r[1] for r in self.conn.execute("PRAGMA table_info(jsonl_offsets)")}
        if "done" not in cols:
            self.conn.execute(
                "ALTER TABLE jsonl_offsets ADD COLUMN done INTEGER NOT NULL DEFAULT 0")
        self.conn.commit()
        self._types: Dict[str, int] = {}

    def close(self) -> None:
        self.conn.close()

    # --- lookup tables (no commit of their own; used inside the writes below)

    def stage_type_id(self, name: str) -> int:
        sid = self._types.get(name)
        if sid is None:
            self.conn.execute("INSERT OR IGNORE INTO stage_types (name) VALUES (?)", (name,))
            sid = self.conn.execute("SELECT id FROM stage_types WHERE name = ?",
                                    (name,)).fetchone()[0]
            self._types[name] = sid
        return sid

    def error_id(self, text: str) -> int:
        """Row of `text` in errors, after replacing what varies per task by N."""
        text = _VARYING.sub("N", text)[:ERROR_TEXT_MAX]
        h = hashlib.sha256(text.encode("utf-8", "replace")).digest()
        self.conn.execute("INSERT OR IGNORE INTO errors (hash, text) VALUES (?, ?)", (h, text))
        return self.conn.execute("SELECT id FROM errors WHERE hash = ?", (h,)).fetchone()[0]

    # --- invocations

    def start_invocation(self, invocation: int, started: int, info: Dict[str, Any]) -> None:
        """info: pbs_jobid, host, git_sha, version, argv, config, science_hash."""
        with self.conn:
            self.conn.execute(
                "INSERT OR REPLACE INTO invocations (id, pbs_jobid, host, started, heartbeat, "
                "git_sha, version, argv, config, science_hash) VALUES (?,?,?,?,?,?,?,?,?,?)",
                (invocation, info.get("pbs_jobid"), info.get("host"), started, started,
                 info.get("git_sha"), info.get("version"), info.get("argv"),
                 info.get("config"), info.get("science_hash")),
            )

    def heartbeat(self, invocation: int, t: int) -> None:
        with self.conn:
            self.conn.execute("UPDATE invocations SET heartbeat = ? WHERE id = ?", (t, invocation))

    def end_invocation(self, invocation: int, t: int, reason: Optional[str]) -> None:
        with self.conn:
            self.conn.execute(
                "UPDATE invocations SET heartbeat = ?, ended = ?, exit_reason = ? WHERE id = ?",
                (t, t, reason, invocation))

    # --- driver-side records

    def add_blocks(self, invocation: int, blocks: Iterable) -> None:
        """blocks: (parsl_block, pbs_jobid, nodes_req, walltime_req, submitted)."""
        with self.conn:
            self.conn.executemany(
                "INSERT OR IGNORE INTO blocks (invocation_id, parsl_block, pbs_jobid, "
                "nodes_req, walltime_req, submitted) VALUES (?,?,?,?,?,?)",
                [(invocation, *b) for b in blocks])

    def add_failures(self, invocation: int, failures: Iterable) -> None:
        """failures: (workflow_id, stage_path, stage_type, t, kind, text)."""
        with self.conn:
            self.conn.executemany(
                "INSERT INTO failures VALUES (?,?,?,?,?,?,?)",
                [(invocation, wf, path, self.stage_type_id(stype), t, kind, self.error_id(text))
                 for wf, path, stype, t, kind, text in failures])

    def add_progress(self, invocation: int, samples: Iterable) -> None:
        """samples: (t, rows, outstanding, connected_workers), rows as in
        Telemetry.record_progress."""
        with self.conn:
            self.conn.executemany(
                "INSERT INTO progress VALUES (?,?,?,?,?,?,?,?)",
                [(invocation, t, self.stage_type_id(stype), launched, ok, failed,
                  outstanding, workers)
                 for t, rows, outstanding, workers in samples
                 for stype, launched, ok, failed in rows])

    # --- task JSONL

    def ingest(self, telemetry_dir, live_jobs: Iterable[str] = (), full: bool = False,
               now: Optional[float] = None) -> int:
        """
        Fold new complete lines of the tasks_*.jsonl files into `outputs`.

        One `outputs` row per `out` entry of each successful end line, keyed
        by (workflow_id, stage_path, file), so a stage that ran twice
        (finished just before a kill, then re-run because the cache never
        heard) is counted once. A file's rows and its new offset are always
        committed in the same transaction, so an interrupted ingest neither
        loses nor double-counts anything.

        Cost per pass, for campaigns of many jobs: a file is marked done once
        it is fully read, idle for DONE_AFTER_S, and not from one of
        `live_jobs` (job directory names, i.e. PBS job ids); a job directory
        whose files are all done is not even listed again. full=True looks at
        every file regardless (the final pass at close, standalone ingest).
        Files whose size equals the stored offset cost one stat. All new rows
        go in one transaction per INGEST_BATCH_ROWS. Returns the number of
        rows upserted.
        """
        telemetry_dir = pathlib.Path(telemetry_dir)
        now = time.time() if now is None else now
        live = set(live_jobs)
        state = {path: (offset, bool(done)) for path, offset, done in
                 self.conn.execute("SELECT path, offset, done FROM jsonl_offsets")}
        done_dirs = self._done_dirs(state, full)

        batch: List[tuple] = []         # outputs rows
        marks: List[tuple] = []         # (path, offset, done) for jsonl_offsets
        total = 0

        def commit():
            with self.conn:
                self.conn.executemany(
                    "INSERT OR REPLACE INTO outputs VALUES (?,?,?,?,?,?,?,?,?)", batch)
                self.conn.executemany("INSERT OR REPLACE INTO jsonl_offsets VALUES (?, ?, ?)",
                                      marks)
            batch.clear()
            marks.clear()

        try:
            job_dirs = sorted(d for d in telemetry_dir.iterdir() if d.is_dir())
        except OSError:
            return 0
        for job_dir in job_dirs:
            if job_dir.name in done_dirs:
                continue
            for path in sorted(job_dir.glob("tasks_*.jsonl")):
                key = f"{job_dir.name}/{path.name}"
                offset, done = state.get(key, (0, False))
                if done and not full:
                    continue
                try:
                    st = path.stat()
                    data = b""
                    if st.st_size > offset:
                        with open(path, "rb") as f:
                            f.seek(offset)
                            data = f.read()
                except OSError:
                    continue
                complete = data[: data.rfind(b"\n") + 1]  # never a half-written line
                new_offset = offset + len(complete)
                finished = (job_dir.name not in live and new_offset == st.st_size
                            and now - st.st_mtime >= DONE_AFTER_S)
                if not complete and finished == done:
                    continue
                rows = self._output_rows(complete) if complete else []
                batch.extend(rows)
                marks.append((key, new_offset, int(finished)))
                total += len(rows)
                if len(batch) >= INGEST_BATCH_ROWS:
                    commit()
        if batch or marks:
            commit()
        return total

    def _done_dirs(self, state, full: bool) -> set:
        """Job directories none of whose known files is still being read."""
        if full:
            return set()
        by_dir: Dict[str, bool] = {}
        for path, (_, done) in state.items():
            d = path.partition("/")[0]
            by_dir[d] = by_dir.get(d, True) and done
        return {d for d, all_done in by_dir.items() if all_done}

    def _output_rows(self, lines: bytes) -> List[tuple]:
        rows = []
        for line in lines.splitlines():
            try:
                rec = json.loads(line)
            except ValueError:
                continue
            if rec.get("ev") != "end" or rec.get("rc") != 0 or not rec.get("out"):
                continue
            try:
                t_done = rec["t"] + rec.get("ph", {}).get("END", 0)
                st = self.stage_type_id(rec.get("type") or "?")
                for o in rec["out"]:
                    rows.append((rec["wf"], rec["stage"], o["f"], st, rec["inv"], t_done,
                                 o.get("b"), o.get("nev"), o.get("pot")))
            except (KeyError, TypeError):
                continue
        return rows


# --- what an invocation records about itself -------------------------------------


def _git_sha() -> str:
    here = pathlib.Path(__file__).resolve().parent
    try:
        out = subprocess.run(["git", "-C", str(here), "rev-parse", "--short", "HEAD"],
                             capture_output=True, text=True, timeout=10)
        return out.stdout.strip() or "unknown"
    except (OSError, subprocess.SubprocessError):
        return "unknown"


def _package_version() -> str:
    try:
        return metadata.version("sbn_parsl")
    except Exception:
        return "unknown"


def _config_json(cfg) -> Optional[str]:
    try:
        return json.dumps(cfg.to_dict(), default=str)
    except Exception:
        return None


def _science_hash(cfg) -> Optional[str]:
    try:
        return cfg.get_science_hash()
    except Exception:
        return None


def _invocation_info(cfg) -> Dict[str, Any]:
    """The invocations row, apart from id and times."""
    return {
        "pbs_jobid": os.environ.get("PBS_JOBID"),
        "host": socket.gethostname(),
        "git_sha": _git_sha(),
        "version": _package_version(),
        "argv": " ".join(sys.argv),
        "config": _config_json(cfg),
        "science_hash": _science_hash(cfg),
    }


def _monitor_interval(monitor_cmd: str) -> Optional[int]:
    m = re.search(r"(?:--interval|-i)\s+(\d+)", monitor_cmd or "")
    return int(m.group(1)) if m else None


def _format_description(invocation: int, cfg, info: Dict[str, Any]) -> Dict[str, Any]:
    """format_NNN.json: what the task and node JSONL lines of this invocation mean."""
    return {
        "invocation": invocation,
        "created": int(time.time()),
        "sbn_parsl": {"version": info["version"], "git_sha": info["git_sha"]},
        "tasks": {
            "path": "<pbs_jobid>/tasks_<host>.jsonl",
            "attempt_key": ["inv", "wf", "stage", "t"],
            "fields": {
                "ev": {"start": "job started",
                       "end": "job exited (EXIT trap); absent if SIGKILLed, e.g. at walltime"},
                "t": "epoch s of START; identical in an attempt's start and end lines",
                "inv": "invocation (runinfo/NNN)",
                "wf": "workflow id",
                "stage": "stage path within the workflow (stage_id tuple joined by _)",
                "type": "stage type",
                "rc": "job script exit status",
                "ph": "mark name -> s after t, from __MARK__ lines after the most recent "
                      "START (END included); last occurrence wins",
                "rss": "peak RSS of the largest process run under sbn_timed, kB "
                       "(getrusage RUSAGE_CHILDREN)",
                "out": {"f": "output file name", "b": "bytes",
                        "nev": "event_count (if .root.json)", "pot": "mc.pot (if .root.json)"},
            },
            "marks": template_marks(),
        },
        "node_mon": {
            "path": "<pbs_jobid>/node_mon_<host>.jsonl",
            "interval_s": _monitor_interval(getattr(cfg.site, "monitor_cmd", "")),
            "fields": {
                "timestamp": "epoch s",
                "lar": "per lar pid on the node: fcl, cpu (%), rss (kB)",
                "cpu": "busy % per logical core",
                "mem": "node memory: total, used, free (kB)",
                "gpu": "per GPU bus id: name, gpu (util %), mem, total_mem (MiB)",
            },
        },
    }


# --- small parsers --------------------------------------------------------------------


def _stage_path(stage_id_str: str) -> str:
    """'123_0_1' (workflow id, then the stage_id tuple) -> '0_1'."""
    return stage_id_str.partition("_")[2]


def _walltime_s(walltime: Any) -> Optional[int]:
    """[DD-]HH:MM:SS -> seconds, or None if unset or unparseable."""
    if walltime is None:
        return None
    try:
        return parse_walltime_to_seconds(str(walltime))
    except ValueError:
        return None


def _pbs_job_nodes(jobid: Optional[str]) -> Optional[int]:
    """Nodes in a running PBS job, from PBS's own node file for it."""
    if not jobid:
        return None
    try:
        with open(f"/var/spool/pbs/aux/{jobid}") as f:
            return len({line.strip() for line in f if line.strip()})
    except OSError:
        return None


# --- the driver-side recorder ---------------------------------------------------


class Telemetry:
    """
    The live recorder for one invocation: registers it in telemetry.db,
    writes format_NNN.json, and runs the writer thread.

    Producer methods (task_failed, record_*) only enqueue and may be called
    from any thread. The writer thread owns the TelemetryDB: it batches
    inserts, updates the heartbeat, polls the executors for new PBS blocks
    and ingests the task JSONL on its own schedule. close() finishes all of
    that and marks the invocation as ended; a SIGKILLed driver simply never
    calls it.

    The executor's whole interface is start(), task_args(), task_failed()
    and close(); with telemetry off, start() returns a NullTelemetry with the
    same methods doing nothing.
    """

    @classmethod
    def start(cls, runinfo_dir, cfg):
        """
        Telemetry for this invocation, or a NullTelemetry for dry runs and
        tests (no parsl loaded) and for run.telemetry = false. Real runs need
        the DFK, whose run_dir (runinfo/NNN) is the invocation number every
        task line carries.
        """
        invocation = invocation_number()
        if invocation is None or not getattr(cfg.run, "telemetry", True):
            return NullTelemetry()
        return cls(runinfo_dir, cfg, invocation, executors=live_executors)

    def __init__(
        self,
        runinfo_dir,
        cfg,
        invocation: int,
        executors: Optional[Callable[[], List[Any]]] = None,
        flush_interval: float = 5.0,
        heartbeat_interval: float = 60.0,
        ingest_interval: float = 300.0,
        install_sigterm: bool = True,
    ):
        runinfo_dir = pathlib.Path(runinfo_dir)
        self.dir = runinfo_dir / "telemetry"
        self.dir.mkdir(parents=True, exist_ok=True)
        self.invocation = invocation
        self.cfg = cfg
        self.executors = executors or (lambda: [])
        self.flush_interval = flush_interval
        self.heartbeat_interval = heartbeat_interval
        self.ingest_interval = ingest_interval

        self._events = queue.SimpleQueue()
        self._stop = threading.Event()
        self._exit_reason = None
        self._blocks_seen = set()
        self._prev_sigterm = None

        info = _invocation_info(cfg)
        self.db = TelemetryDB(runinfo_dir / "telemetry.db")
        self.db.start_invocation(invocation, int(time.time()), info)
        with open(self.dir / f"format_{invocation:03d}.json", "w") as f:
            json.dump(_format_description(invocation, cfg, info), f, indent=2)
            f.write("\n")

        self._thread = threading.Thread(target=self._loop, name="telemetry", daemon=True)
        self._thread.start()
        if install_sigterm and threading.current_thread() is threading.main_thread():
            self._prev_sigterm = signal.signal(signal.SIGTERM, self._on_sigterm)

    # --- the executor's side

    def task_args(self, stage, stdout) -> Dict[str, str]:
        """
        Format values for the telemetry fields every job template has (see
        templates.JOB_PRE): who the task is, and where its scratch file and
        JSONL lines go. The scratch file sits next to the task's stdout
        (<stem>.tlm), since tasks of one subrun share a run directory.
        """
        return dict(
            TELEMETRY_DEFAULTS,
            tlm_dir=str(self.dir),
            tlm=str(pathlib.PurePosixPath(stdout).with_suffix(".tlm")),
            tlm_inv=str(self.invocation),
            tlm_wf=str(stage.workflow_id),
            tlm_stage=_stage_path(stage.stage_id_str),
            tlm_type=stage.stage_type.name,
        )

    def task_failed(self, future, exc) -> None:
        """
        Failures parsl sees but the job script cannot report: the task never
        ran (dependency failure) or its worker vanished. A job script that
        exited non-zero (BashExitFailure) is already in the task JSONL.
        """
        if isinstance(exc, BashExitFailure):
            return
        if isinstance(exc, DependencyError):
            kind = "dep_fail"
        elif isinstance(exc, ManagerLost):
            kind = "manager_lost"
        else:
            kind = "exception"
        try:
            self.record_failure(future.workflow_id, _stage_path(future.stage_id),
                                getattr(future, "stage_type", "?"), kind,
                                f"{type(exc).__name__}: {exc}")
        except Exception as e:  # diagnostics must never take the run down
            print(f"Telemetry failure record error (ignored): {e}")

    # --- producers (any thread)

    def record_failure(self, workflow_id, stage_path, stage_type, kind, text):
        self._events.put(("failure", (workflow_id, stage_path, stage_type,
                                      int(time.time()), kind, str(text))))

    def record_progress(self, rows: Iterable, outstanding, connected_workers):
        """rows: (stage_type, launched, ok_total, failed_total) per stage type."""
        self._events.put(("progress", (int(time.time()), list(rows), outstanding,
                                       connected_workers)))

    # --- shutdown

    def close(self, reason: str = "complete", timeout: Optional[float] = None) -> None:
        """Final flush and ingest, then mark the invocation as ended."""
        if self._exit_reason is None:
            self._exit_reason = reason
        self._stop.set()
        self._thread.join(timeout)

    def _on_sigterm(self, signum, frame):
        # PBS sends SIGTERM shortly before SIGKILL at walltime: best effort
        self.close("sigterm", timeout=30)
        prev = self._prev_sigterm
        if callable(prev):
            prev(signum, frame)
        else:
            signal.signal(signal.SIGTERM, signal.SIG_DFL)
            os.kill(os.getpid(), signal.SIGTERM)

    # --- the writer thread

    def _loop(self):
        pending: List = []
        last_flush = last_beat = last_ingest = time.time()
        while True:
            stopping = self._stop.is_set()
            try:
                pending.append(self._events.get(timeout=1.0))
                while len(pending) < 5000:
                    pending.append(self._events.get_nowait())
            except queue.Empty:
                pass
            now = time.time()
            try:
                if pending and (stopping or len(pending) >= 5000
                                or now - last_flush >= self.flush_interval):
                    self._flush(pending)
                    pending = []
                    last_flush = now
                if stopping or now - last_beat >= self.heartbeat_interval:
                    self._poll_blocks()
                    self.db.heartbeat(self.invocation, int(now))
                    last_beat = now
                if stopping or now - last_ingest >= self.ingest_interval:
                    # this invocation's jobs (and "nojob", runs without PBS) are
                    # never marked done; the last pass reads everything
                    self.db.ingest(self.dir, live_jobs=self._blocks_seen | {"nojob"},
                                   full=stopping)
                    last_ingest = now
            except Exception as e:  # telemetry must never take the run down
                print(f"Telemetry error (ignored): {type(e).__name__}: {e}")
                pending = []
            if stopping and not pending:
                break
        try:
            self.db.end_invocation(self.invocation, int(time.time()), self._exit_reason)
        except Exception as e:
            print(f"Telemetry error at close (ignored): {type(e).__name__}: {e}")
        self.db.close()

    def _flush(self, events):
        failures = [payload for kind, payload in events if kind == "failure"]
        progress = [payload for kind, payload in events if kind == "progress"]
        if failures:
            self.db.add_failures(self.invocation, failures)
        if progress:
            self.db.add_progress(self.invocation, progress)

    def _poll_blocks(self):
        """Record each PBS job running workers, once, as soon as it's known."""
        blocks = []
        now = int(time.time())
        walltime = _walltime_s(getattr(self.cfg.job, "walltime", None))
        for ex in self.executors():
            provider = getattr(ex, "provider", None)
            if provider is None:
                continue
            if isinstance(provider, LocalProvider):
                # local mode: the workers run inside the driver's own PBS job
                jobid = os.environ.get("PBS_JOBID")
                if jobid and jobid not in self._blocks_seen:
                    nodes = _pbs_job_nodes(jobid) or getattr(provider, "nodes_per_block", None)
                    blocks.append(("local", jobid, nodes, walltime, now))
                continue
            for block, jobid in dict(getattr(ex, "blocks_to_job_id", {})).items():
                if jobid and jobid not in self._blocks_seen:
                    blocks.append((str(block), str(jobid),
                                   getattr(provider, "nodes_per_block", None),
                                   _walltime_s(getattr(provider, "walltime", None)) or walltime,
                                   now))
        if blocks:
            self.db.add_blocks(self.invocation, blocks)
            self._blocks_seen.update(b[1] for b in blocks)


class NullTelemetry:
    """Telemetry switched off: job scripts render with TELEMETRY_DEFAULTS
    (no lines written) and every recorder call is a no-op."""

    def task_args(self, stage, stdout) -> Dict[str, str]:
        return dict(TELEMETRY_DEFAULTS)

    def task_failed(self, future, exc) -> None:
        pass

    def record_progress(self, rows, outstanding, connected_workers) -> None:
        pass

    def close(self, reason: str = "complete", timeout: Optional[float] = None) -> None:
        pass


# --- standalone ingest ----------------------------------------------------------------


def _runinfo(path: pathlib.Path) -> pathlib.Path:
    """Accept an output dir, its runinfo/, or telemetry.db itself."""
    path = path.resolve()
    if path.name == "telemetry.db":
        return path.parent
    if (path / "telemetry.db").exists():
        return path
    return path / "runinfo"


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="python -m sbn_parsl.telemetry")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("ingest", help="fold new task JSONL lines into outputs")
    p.add_argument("path", type=pathlib.Path, help="output dir, its runinfo dir, or telemetry.db")
    args = ap.parse_args(argv)

    runinfo = _runinfo(args.path)
    db = TelemetryDB(runinfo / "telemetry.db")
    n = db.ingest(runinfo / "telemetry", full=True)
    db.close()
    print(f"ingested {n} output rows into {db.path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
