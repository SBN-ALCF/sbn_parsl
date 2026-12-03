#!/usr/bin/env python3
"""
telemetry.db schema, views and the offset-tracked `outputs` ingest
(prototype).

Standalone use, e.g. to catch up after a driver was killed:

    python telemetry_db.py ingest OUTPUT_DIR
"""

import json
import pathlib
import sqlite3
import sys

SCHEMA = """
CREATE TABLE IF NOT EXISTS stage_types (id INTEGER PRIMARY KEY, name TEXT UNIQUE);
CREATE TABLE IF NOT EXISTS errors      (id INTEGER PRIMARY KEY, hash BLOB UNIQUE, text TEXT);

CREATE TABLE IF NOT EXISTS invocations (
  id INTEGER PRIMARY KEY, pbs_jobid TEXT,
  started INTEGER, heartbeat INTEGER, ended INTEGER, exit_reason TEXT,
  git_sha TEXT, version TEXT, argv TEXT, config TEXT, science_hash TEXT
);

CREATE TABLE IF NOT EXISTS blocks (
  id INTEGER PRIMARY KEY, invocation_id INTEGER REFERENCES invocations,
  parsl_block TEXT, pbs_jobid TEXT UNIQUE,
  nodes_req INTEGER, walltime_req INTEGER, submitted INTEGER
);

CREATE TABLE IF NOT EXISTS failures (
  invocation_id INTEGER, workflow_id INTEGER, stage_path TEXT,
  stage_type_id INTEGER, try INTEGER, t INTEGER, kind TEXT,
  error_id INTEGER REFERENCES errors
);

CREATE TABLE IF NOT EXISTS progress (
  invocation_id INTEGER, t INTEGER, stage_type_id INTEGER,
  launched INTEGER, ok_total INTEGER, failed_total INTEGER,
  outstanding INTEGER, connected_workers INTEGER
);

CREATE TABLE IF NOT EXISTS outputs (
  workflow_id INTEGER, stage_path TEXT, file TEXT,
  stage_type_id INTEGER, invocation_id INTEGER, t_done INTEGER,
  bytes INTEGER, nev INTEGER, pot REAL,
  PRIMARY KEY (workflow_id, stage_path, file)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS jsonl_offsets (path TEXT PRIMARY KEY, offset INTEGER);

CREATE VIEW IF NOT EXISTS v_invocations AS
  SELECT id, pbs_jobid, started, coalesce(ended, heartbeat) AS end_approx,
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
  SELECT invocation_id, pbs_jobid, nodes_req, walltime_req,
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


def connect(path) -> sqlite3.Connection:
    db = sqlite3.connect(str(path), check_same_thread=False)
    db.executescript(SCHEMA)
    return db


def stage_type_id(db, name: str) -> int:
    db.execute("INSERT OR IGNORE INTO stage_types (name) VALUES (?)", (name,))
    return db.execute("SELECT id FROM stage_types WHERE name = ?", (name,)).fetchone()[0]


def ingest(db: sqlite3.Connection, telemetry_dir) -> int:
    """
    Read new complete lines of every tasks_*.jsonl and upsert one `outputs`
    row per output of each successful end line. Rows and the new offset are
    committed in one transaction per file, so a kill at any point neither
    loses nor double-counts anything. Returns the number of rows upserted.
    """
    telemetry_dir = pathlib.Path(telemetry_dir)
    total = 0
    for path in sorted(telemetry_dir.glob("*/tasks_*.jsonl")):
        key = str(path.relative_to(telemetry_dir))
        row = db.execute("SELECT offset FROM jsonl_offsets WHERE path = ?", (key,)).fetchone()
        offset = row[0] if row else 0
        with open(path, "rb") as f:
            f.seek(offset)
            data = f.read()
        complete = data[: data.rfind(b"\n") + 1]  # never a half-written line
        if not complete:
            continue
        rows = []
        for line in complete.splitlines():
            try:
                rec = json.loads(line)
            except ValueError:
                continue
            if rec.get("ev") != "end" or rec.get("rc") != 0:
                continue
            t_done = rec["t"] + rec.get("ph", {}).get("END", 0)
            st = stage_type_id(db, rec["type"])
            for o in rec.get("out", []):
                rows.append((rec["wf"], rec["stage"], o["f"], st, rec["inv"], t_done,
                             o.get("b"), o.get("nev"), o.get("pot")))
        with db:
            db.executemany("INSERT OR REPLACE INTO outputs VALUES (?,?,?,?,?,?,?,?,?)", rows)
            db.execute("INSERT OR REPLACE INTO jsonl_offsets VALUES (?, ?)",
                       (key, offset + len(complete)))
        total += len(rows)
    return total


if __name__ == "__main__":
    if len(sys.argv) != 3 or sys.argv[1] != "ingest":
        print(__doc__)
        sys.exit(2)
    out = pathlib.Path(sys.argv[2])
    db = connect(out / "runinfo" / "telemetry.db")
    n = ingest(db, out / "runinfo" / "telemetry")
    print(f"ingested {n} output rows")
