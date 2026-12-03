#!/usr/bin/env python3
"""
Per-task telemetry helper, run by path from job scripts (prototype of
sbn_parsl/task_telemetry.py).

    "$SBN_PYTHON" "$SBN_TLM_HELPER" start
    "$SBN_PYTHON" "$SBN_TLM_HELPER" end RC
    "$SBN_PYTHON" "$SBN_TLM_HELPER" timed CMD [ARGS...]

Stdlib only, and nothing from sbn_parsl: importing the package imports
parsl, which is far too slow to pay twice per task.

Environment (set by the job's start block, or by worker_init):

    SBN_TLM          per-task scratch file: __MARK__/__RSS__/__OUT__ lines
    SBN_TASKS_JSONL  this node's tasks_<host>.jsonl
    SBN_INV, SBN_WF, SBN_STAGE, SBN_TYPE   attempt identity

`start` and `end` never fail the job: any error is printed to stderr and the
helper exits 0. `timed` exits with the wrapped command's status.
"""

import fcntl
import json
import os
import re
import resource
import subprocess
import sys
import time

MARK_RE = re.compile(r"^__MARK__([A-Z0-9_]+) (\d+)")
RSS_RE = re.compile(r"^__RSS__ (\d+)")
OUT_RE = re.compile(r"^__OUT__ (.+)$")
# same patterns as tools/count_events.py
EVENT_RE = re.compile(rb'"event_count"\s*:\s*"?(\d+)')
POT_RE = re.compile(rb'"mc\.pot"\s*:\s*"?([-+]?[0-9]*\.?[0-9]+(?:[eE][-+]?[0-9]+)?)')


def _tlm_lines():
    path = os.environ.get("SBN_TLM")
    if not path:
        return []
    try:
        with open(path, errors="replace") as f:
            return f.read().splitlines()
    except FileNotFoundError:
        return []


def _parse(lines):
    """Marks (last occurrence wins), max RSS and outputs after the last START."""
    last_start = 0
    for i, line in enumerate(lines):
        if line.startswith("__MARK__START "):
            last_start = i
    marks, rss, outs = {}, None, []
    for line in lines[last_start:]:
        m = MARK_RE.match(line)
        if m:
            marks.pop(m.group(1), None)  # re-insert so order follows time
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


def _append(record):
    path = os.environ.get("SBN_TASKS_JSONL")
    if not path:
        return
    data = (json.dumps(record, separators=(",", ":")) + "\n").encode()
    os.makedirs(os.path.dirname(path), exist_ok=True)
    fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        while data:
            data = data[os.write(fd, data):]
    finally:
        os.close(fd)  # also releases the lock


def _output_entry(path):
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
    marks, _, _ = _parse(_tlm_lines())
    _append({"ev": "start", **_identity(marks.get("START", int(time.time())))})


def cmd_end(rc):
    now = int(time.time())
    marks, rss, outs = _parse(_tlm_lines())
    t = marks.pop("START", now)
    marks.setdefault("END", now)
    record = {"ev": "end", **_identity(t), "rc": rc,
              "ph": {name: v - t for name, v in marks.items()}}
    if rss is not None:
        record["rss"] = rss
    if outs:
        record["out"] = [_output_entry(p) for p in outs]
    _append(record)
    tlm = os.environ.get("SBN_TLM")
    if tlm:
        try:
            os.remove(tlm)
        except OSError:
            pass


def cmd_timed(argv):
    rc = subprocess.call(argv)
    if rc < 0:  # killed by signal N: report it the way a shell would
        rc = 128 - rc
    maxrss = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
    if sys.platform == "darwin":  # bytes on macOS, kB on Linux
        maxrss //= 1024
    tlm = os.environ.get("SBN_TLM")
    if tlm:
        with open(tlm, "a") as f:
            f.write(f"__RSS__ {maxrss}\n")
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
            print(f"task_telemetry: unknown command {cmd}", file=sys.stderr)
    except Exception as e:  # never fail the job over telemetry
        print(f"task_telemetry {cmd}: {type(e).__name__}: {e}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
