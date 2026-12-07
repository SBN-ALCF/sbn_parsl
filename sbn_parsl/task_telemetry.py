#!/usr/bin/env python3
"""
Per-task telemetry helper, run by path from job scripts:

    "$SBN_PYTHON" "$SBN_TLM_HELPER" start
    "$SBN_PYTHON" "$SBN_TLM_HELPER" end RC
    "$SBN_PYTHON" "$SBN_TLM_HELPER" timed CMD [ARGS...]

The job script's start block (templates.TELEMETRY_START) sets everything up
and installs an EXIT trap that calls `end`; templates use the shell functions
sbn_timed and sbn_output rather than calling this file directly.

Stdlib only, and nothing from sbn_parsl: importing the package imports parsl,
which is far too slow to pay twice per task. Keep it that way.

Environment, all set by the start block:

    SBN_TLM            per-task scratch file holding __MARK__/__RSS__/__OUT__ lines
    SBN_TELEMETRY_DIR  runinfo/telemetry; empty disables writing lines
    SBN_INV, SBN_WF, SBN_STAGE, SBN_TYPE   attempt identity
    PBS_JOBID          names the per-job directory (from PBS)
    SBN_TASKS_JSONL    optional override of the JSONL path (tests)

The JSONL path is $SBN_TELEMETRY_DIR/$PBS_JOBID/tasks_<hostname>.jsonl, one
file per node and PBS job, appended under an exclusive flock.

`start` and `end` never fail the job: any error is printed to stderr and the
helper exits 0. `timed` exits with the wrapped command's status (128+N if it
was killed by signal N, as a shell would report it).
"""

import contextlib
import fcntl
import json
import os
import re
import resource
import socket
import subprocess
import sys
import time

MARK_RE = re.compile(r"^__MARK__([A-Z0-9_]+) (\d+)")
RSS_RE = re.compile(r"^__RSS__ (\d+)")
OUT_RE = re.compile(r"^__OUT__ (.+)$")
# same patterns as tools/count_events.py
EVENT_RE = re.compile(rb'"event_count"\s*:\s*"?(\d+)')
POT_RE = re.compile(rb'"mc\.pot"\s*:\s*"?([-+]?[0-9]*\.?[0-9]+(?:[eE][-+]?[0-9]+)?)')

NO_JOB = "nojob"


def jsonl_path():
    override = os.environ.get("SBN_TASKS_JSONL")
    if override:
        return override
    base = os.environ.get("SBN_TELEMETRY_DIR")
    if not base:
        return None
    job = os.environ.get("PBS_JOBID") or NO_JOB
    return os.path.join(base, job, "tasks_%s.jsonl" % socket.gethostname())


def _tlm_lines():
    path = os.environ.get("SBN_TLM")
    if not path:
        return []
    try:
        with open(path, errors="replace") as f:
            return f.read().splitlines()
    except OSError:
        return []


def parse(lines):
    """
    Marks, max RSS and outputs recorded after the most recent START.

    Marks map name -> epoch s; a name seen twice keeps its last time, and the
    dict is ordered by that time.
    """
    last_start = 0
    for i, line in enumerate(lines):
        if line.startswith("__MARK__START "):
            last_start = i
    marks, rss, outs = {}, None, []
    for line in lines[last_start:]:
        m = MARK_RE.match(line)
        if m:
            marks.pop(m.group(1), None)
            marks[m.group(1)] = int(m.group(2))
            continue
        m = RSS_RE.match(line)
        if m:
            rss = max(rss or 0, int(m.group(1)))
            continue
        m = OUT_RE.match(line)
        if m and m.group(1) not in outs:
            outs.append(m.group(1))
    return marks, rss, outs


def _identity(t):
    return {
        "t": t,
        "inv": int(os.environ["SBN_INV"]),
        "wf": int(os.environ["SBN_WF"]),
        "stage": os.environ["SBN_STAGE"],
        "type": os.environ["SBN_TYPE"],
    }


def append(record):
    path = jsonl_path()
    if not path:
        return
    data = (json.dumps(record, separators=(",", ":")) + "\n").encode()
    directory = os.path.dirname(path)
    if directory:
        os.makedirs(directory, exist_ok=True)
    fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        while data:
            data = data[os.write(fd, data):]
    finally:
        os.close(fd)  # also releases the lock


def output_entry(path):
    """`out` entry for one produced file: name, size, and nev/pot from its .json."""
    entry = {"f": os.path.basename(path)}
    try:
        entry["b"] = os.stat(path).st_size
    except OSError:
        return entry
    try:
        with open(path + ".json", "rb") as f:
            meta = f.read()
    except OSError:
        return entry
    m = EVENT_RE.search(meta)
    if m:
        entry["nev"] = int(m.group(1))
    m = POT_RE.search(meta)
    if m:
        entry["pot"] = float(m.group(1))
    return entry


def cmd_start():
    marks, _, _ = parse(_tlm_lines())
    append({"ev": "start", **_identity(marks.get("START", int(time.time())))})


def cmd_end(rc):
    now = int(time.time())
    marks, rss, outs = parse(_tlm_lines())
    t = marks.pop("START", now)
    marks.setdefault("END", now)
    record = {"ev": "end", **_identity(t), "rc": rc,
              "ph": {name: v - t for name, v in marks.items()}}
    if rss is not None:
        record["rss"] = rss
    # a failed task's outputs are partial at best, so only successes list them
    if outs and rc == 0:
        record["out"] = [output_entry(p) for p in outs]
    append(record)
    tlm = os.environ.get("SBN_TLM")
    if tlm and os.path.isfile(tlm):  # never /dev/null (telemetry off)
        with contextlib.suppress(OSError):
            os.remove(tlm)


def cmd_timed(argv):
    if not argv:
        return 0
    rc = subprocess.call(argv)
    if rc < 0:
        rc = 128 - rc
    maxrss = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
    if sys.platform == "darwin":  # bytes on macOS, kB on Linux
        maxrss //= 1024
    tlm = os.environ.get("SBN_TLM")
    if tlm:
        try:
            with open(tlm, "a") as f:
                f.write("__RSS__ %d\n" % maxrss)
        except OSError:
            pass
    return rc


def main(argv):
    if not argv:
        print(__doc__, file=sys.stderr)
        return 2
    cmd, args = argv[0], argv[1:]
    if cmd == "timed":
        return cmd_timed(args)
    try:
        if cmd == "start":
            cmd_start()
        elif cmd == "end":
            cmd_end(int(args[0]) if args else -1)
        else:
            print("task_telemetry: unknown command %s" % cmd, file=sys.stderr)
    except Exception as e:  # never fail the job over telemetry
        print("task_telemetry %s: %s: %s" % (cmd, type(e).__name__, e), file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
