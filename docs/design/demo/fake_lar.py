#!/usr/bin/env python3
"""Stand-in for `lar` (and SPINE): use memory and time, write an output file
with art-style .root.json metadata, print something log-like."""

import argparse
import json
import os
import signal
import sys
import time

p = argparse.ArgumentParser()
p.add_argument("-c", dest="fcl", required=True)
p.add_argument("-s", dest="source")
p.add_argument("-o", dest="output", required=True)
p.add_argument("--node", help="only so the demo node monitor can attribute processes")
p.add_argument("--mem", type=int, default=100, help="MB to allocate")
p.add_argument("--sec", type=float, default=0.5)
p.add_argument("--nev", type=int, default=50)
p.add_argument("--pot", type=float)
p.add_argument("--kb", type=int, default=40, help="output size")
p.add_argument("--rc", type=int, default=0)
p.add_argument("--sigkill", action="store_true", help="die like an OOM kill")
p.add_argument("--hists", action="store_true")
a = p.parse_args()

print(f"%MSG-i MF_INIT_OK:  Messagelogger initialization complete. fcl={a.fcl}")
if a.source:
    print(f"Opened input file \"{a.source}\"")
buf = bytearray(a.mem * 1024 * 1024)
buf[::4096] = b"x" * len(buf[::4096])  # touch every page so it's resident
for i in range(1, a.nev + 1, max(1, a.nev // 5)):
    print(f"Begin processing the {i}th record. run: 1 subRun: 1 event: {i}")
time.sleep(a.sec)

if a.sigkill:
    print("Killed (demo OOM)", file=sys.stderr)
    sys.stdout.flush()
    os.kill(os.getpid(), signal.SIGKILL)
if a.rc:
    print("%MSG-s ArtException:  Configuration error (demo failure)", file=sys.stderr)
    sys.exit(a.rc)

with open(a.output, "wb") as f:
    f.write(os.urandom(a.kb * 1024))
if not a.output.endswith(".h5"):
    meta = {"file_name": os.path.basename(a.output), "event_count": a.nev}
    if a.pot is not None:
        meta["mc.pot"] = a.pot
    with open(a.output + ".json", "w") as f:
        json.dump(meta, f)
if a.hists:
    with open("hists_" + os.path.basename(a.output), "wb") as f:
        f.write(os.urandom(4096))
print(f"Art has completed and will exit with status 0. output={a.output}")
