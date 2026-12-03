#!/usr/bin/env python3
"""
Build a demo output directory in the proposed layout, with real telemetry.

    python make_demo.py OUTPUT_DIR [--workflows 120] [--seed 1]

What is real: the job scripts (built from fragments.py), task_telemetry.py
writing tasks_<host>.jsonl, the per-task .out/.err/.tlm handling, the
telemetry.db schema/views, and the offset-tracked outputs ingest.

What is simulated: parsl and PBS. A small scheduler here plays the driver
(slots per fake node, retries, dependency failures, the resume cache, the
progress monitor, heartbeat), `bash <<EOF` plays the container, fake_lar.py
plays lar/SPINE, and node_mon_<host>.jsonl is synthesized in lar_mon's format.

Campaign: N workflows of gen -> g4 -> reco1-detsim -> spine.
  invocation 0: 4 nodes x 4 slots; SIGKILLed (driver and tasks) once 95% of
                tasks are done, like a walltime set to cover 95-99%
  invocation 1: 1 node x 4 slots; runs the stragglers and exits cleanly
Injected: ~5% first-attempt failures (rc 65, retried), one simulated OOM
kill (rc 137, retried), one workflow whose g4 always fails (dependency
failures downstream), ~4% long g4 stragglers.
"""

import argparse
import hashlib
import heapq
import itertools
import json
import os
import pathlib
import random
import shutil
import signal
import sqlite3
import subprocess
import sys
import threading
import time

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import fragments as fr  # noqa: E402
import telemetry_db as tdb  # noqa: E402

PY = sys.executable
FAKE = HERE / "fake_lar.py"
HELPER = HERE / "task_telemetry.py"
FL = f"{PY} {FAKE}"

STAGES = ["gen", "g4", "reco1-detsim", "spine"]
# Workflow assigns stage_id tuples from the final stage up: () -> (0,) -> (0, 0) ...
STAGE_PATH = {"spine": "0", "reco1-detsim": "0_0", "g4": "0_0_0", "gen": "0_0_0_0"}
TEMPLATE_OF = {"gen": "CMD_TEMPLATE_CONTAINER", "g4": "CMD_TEMPLATE_CONTAINER",
               "reco1-detsim": "CMD_TEMPLATE_CONTAINER", "spine": "SPINE_TEMPLATE"}
RETRIES = 2
PERM_FAIL_WF = 17
OOM_WF = 42
POT_PER_FILE = 5.0e16
JOBDOMAIN = ".aurora-pbs-0001.hostmgmt.cm.aurora.alcf.anl.gov"


def hash_name(string, maxlen=16, sep="-"):
    """Copy of sbn_parsl.utils.hash_name (importing sbn_parsl pulls in parsl)."""
    h = hashlib.sha256(string.encode("utf-8")).hexdigest()[: max(maxlen, 2)]
    return sep.join(h[i * 4: i * 4 + 4] for i in range(4))


def batch(wf):
    return pathlib.Path(f"{wf // 1000:06d}") / f"{wf // 100:06d}"


class Campaign:
    def __init__(self, out: pathlib.Path, nwf: int, seed: int):
        self.out = out
        self.nwf = nwf
        self.rng = random.Random(seed)
        self.salt = str(out)
        self.runinfo = out / "runinfo"
        self.tel_dir = self.runinfo / "telemetry"
        self.tel_dir.mkdir(parents=True)
        (self.runinfo / "cmd").mkdir()
        self.db = tdb.connect(self.runinfo / "telemetry.db")
        self.db_lock = threading.Lock()
        science_hash = hash_name(f"demo{nwf}{seed}", sep="")
        self.cache = sqlite3.connect(str(self.runinfo / "cmd" / f"file_cache_{science_hash}.db"),
                                     check_same_thread=False)
        self.cache.executescript(
            "CREATE TABLE IF NOT EXISTS stages (stage_id TEXT PRIMARY KEY, status UNSIGNED INT);"
            "CREATE TABLE IF NOT EXISTS workflows (id UNSIGNED INT PRIMARY KEY);")
        self.science_hash = science_hash
        # per-task behaviour, fixed up front so reruns behave the same
        self.flaky = {(wf, s) for wf in range(nwf) for s in STAGES if self.rng.random() < 0.05}
        self.straggler = {wf for wf in range(nwf) if self.rng.random() < 0.04}
        self.straggler.add(3)  # make sure at least one is running at the kill
        self.straggler.discard(PERM_FAIL_WF)
        self.git_sha = subprocess.run(["git", "-C", str(HERE), "rev-parse", "--short", "HEAD"],
                                      capture_output=True, text=True).stdout.strip() or "unknown"

    # --- names and paths, following sbn_parsl conventions ------------------
    def names(self, wf):
        gen = f"gen-{hash_name('prodgenie_sbnd.fcl' + self.salt + f'{wf}_' + STAGE_PATH['gen'])}.root"
        g4 = "g4-" + gen
        reco = "reco1-detsim-" + g4
        spine = reco[: -len(".root")] + "_spine.h5"
        return {"gen": gen, "g4": g4, "reco1-detsim": reco, "spine": spine}

    def data_dir(self, stage, wf):
        return self.out / stage / batch(wf)

    def run_dir(self, wf):
        return self.out / "work" / batch(wf) / f"subrun_{wf:06d}"

    def total_tasks(self):
        return self.nwf * len(STAGES)


class Invocation:
    def __init__(self, camp: Campaign, inv: int, jobnum: int, hosts, slots, kill_fraction=None,
                 walltime_req=None):
        self.c = camp
        self.inv = inv
        self.jobid = f"{jobnum}{JOBDOMAIN}"
        self.hosts = hosts
        self.slots = slots
        self.kill_fraction = kill_fraction
        self.walltime_req = walltime_req
        self.job_dir = camp.tel_dir / self.jobid
        self.job_dir.mkdir()
        self.rundir = camp.runinfo / f"{inv:03d}"
        self.rundir.mkdir()
        self.log = open(self.rundir / "driver.log", "w")
        self.cv = threading.Condition()
        self.ready = []
        self.seq = itertools.count()
        self.running = {}  # (wf, stage) -> Popen
        self.attempts = {}
        self.done = {r[0] for r in camp.cache.execute("SELECT stage_id FROM stages WHERE status = 0")}
        self.pending_cache = []
        self.ok_by_type = {s: 0 for s in STAGES}
        self.fail_by_type = {s: 0 for s in STAGES}
        self.killed = False
        self.finished = False
        self.ok_count = len(self.done)

    # --- helpers -------------------------------------------------------------
    def say(self, msg):
        line = f"[inv {self.inv}] {time.strftime('%H:%M:%S')} {msg}"
        print(line, flush=True)
        self.log.write(line + "\n")
        self.log.flush()

    def sql(self, statement, params=()):
        with self.c.db_lock, self.c.db:
            self.c.db.execute(statement, params)

    def sid(self, wf, stage):
        return f"{wf}_{STAGE_PATH[stage]}"

    def enqueue(self, wf, stage):
        prio = wf + 20 * STAGES.index(stage)
        heapq.heappush(self.ready, (prio, next(self.seq), wf, stage))

    # --- the job script --------------------------------------------------------
    def script(self, wf, stage, host):
        c = self.c
        names = c.names(wf)
        rd = c.run_dir(wf)
        rd.mkdir(parents=True, exist_ok=True)
        stem = names[stage].rsplit(".", 1)[0]
        first_try = self.attempts.get((wf, stage), 0) == 0
        rc = ""
        if (wf, stage) in c.flaky and first_try:
            rc = "--rc 65"
        if wf == PERM_FAIL_WF and stage == "g4":
            rc = "--rc 65"
        common = f"--node {host} --pot {POT_PER_FILE:g}"
        if stage == "gen":
            sec = c.rng.uniform(0.8, 1.6)
            cmd = f"{FL} -c prodgenie_sbnd.fcl -o {names['gen']} --mem 50 --sec {sec:.2f} {common} {rc}"
            hook = ":"
        elif stage == "g4":
            sec = 15 if wf in c.straggler else c.rng.uniform(1.5, 3.0)
            src = c.data_dir("gen", wf) / names["gen"]
            cmd = f"{FL} -c standard_g4_sbnd.fcl -s {src} -o {names['g4']} --mem 200 --sec {sec:.2f} {common} {rc}"
            hook = "echo 'pre_job_hook: nothing to merge'"
        elif stage == "reco1-detsim":
            src = c.data_dir("g4", wf) / names["g4"]
            oom = "--sigkill" if wf == OOM_WF and first_try else ""
            cmd = (f"mkdir -p .tmp && "
                   f"{FL} -c standard_detsim_sbnd.fcl -s {src} -o .tmp/detsim.root --mem 150 "
                   f"--sec {c.rng.uniform(0.8, 1.4):.2f} {common} && "
                   f"{fr.mark('EXE_RECO1', escape=True)} && "
                   f"{FL} -c standard_reco1_sbnd.fcl -s .tmp/detsim.root -o {names['reco1-detsim']} "
                   f"--mem 250 --sec {c.rng.uniform(1.0, 2.0):.2f} --hists {common} {rc} {oom} && "
                   f"rm -rf .tmp")
            hook = "echo 'pre_job_hook: nothing to merge'"
        else:
            src = c.data_dir("reco1-detsim", wf) / names["reco1-detsim"]
            cmd = (f"{FL} -c spine_sbnd_mpvmpr.cfg -s {src} -o {names['spine']} --mem 120 "
                   f"--sec {c.rng.uniform(0.6, 1.2):.2f} --node {host} {rc}")
            hook = ":"
        text = fr.render(fr.TEMPLATES[TEMPLATE_OF[stage]],
                         tlm=rd / f"{stem}.tlm", inv=self.inv, wf=wf, stage=STAGE_PATH[stage],
                         stype=stage, workdir=rd, outdir=c.data_dir(stage, wf),
                         pre_job_hook=hook, cmd=cmd)
        return text, rd / f"{stem}.out", rd / f"{stem}.err"

    # --- worker slots ----------------------------------------------------------
    def slot(self, host):
        env = dict(os.environ, SBN_PYTHON=PY, SBN_TLM_HELPER=str(HELPER), PBS_JOBID=self.jobid,
                   SBN_TELEMETRY_DIR=str(self.c.tel_dir),
                   SBN_TASKS_JSONL=str(self.job_dir / f"tasks_{host}.jsonl"))
        while True:
            with self.cv:
                while not self.ready and not self.killed and not self.finished:
                    self.cv.wait()
                if self.killed or self.finished:
                    return
                _, _, wf, stage = heapq.heappop(self.ready)
                text, out, err = self.script(wf, stage, host)
                with open(out, "a") as o, open(err, "a") as e:  # parsl appends, too
                    p = subprocess.Popen(["bash", "-c", text], stdout=o, stderr=e, env=env,
                                         start_new_session=True)
                self.running[(wf, stage)] = p
            rc = p.wait()
            with self.cv:
                self.running.pop((wf, stage), None)
                if self.killed:
                    return
                self.complete(wf, stage, rc)
                self.cv.notify_all()

    def complete(self, wf, stage, rc):
        key = (wf, stage)
        if rc == 0:
            self.ok_by_type[stage] += 1
            self.ok_count += 1
            self.pending_cache.append(self.sid(wf, stage))
            self.done.add(self.sid(wf, stage))
            i = STAGES.index(stage)
            if i + 1 < len(STAGES):
                self.enqueue(wf, STAGES[i + 1])
            return
        self.fail_by_type[stage] += 1
        self.attempts[key] = self.attempts.get(key, 0) + 1
        if self.attempts[key] <= RETRIES:
            self.enqueue(wf, stage)
            return
        # out of retries: parsl fails every downstream task as a dependency failure
        self.say(f"FAILED {self.sid(wf, stage)} ({stage}) after {self.attempts[key]} tries, rc={rc}")
        for down in STAGES[STAGES.index(stage) + 1:]:
            text = f"Dependency failure for task {self.sid(wf, down)}: {self.sid(wf, stage)} failed"
            h = hashlib.sha256(text.encode()).digest()
            with self.c.db_lock, self.c.db:
                self.c.db.execute("INSERT OR IGNORE INTO errors (hash, text) VALUES (?, ?)", (h, text))
                eid = self.c.db.execute("SELECT id FROM errors WHERE hash = ?", (h,)).fetchone()[0]
                self.c.db.execute("INSERT INTO failures VALUES (?,?,?,?,?,?,?,?)",
                                  (self.inv, wf, STAGE_PATH[down], tdb.stage_type_id(self.c.db, down),
                                   0, int(time.time()), "dep_fail", eid))

    # --- driver threads --------------------------------------------------------
    def every(self, interval, fn):
        def loop():
            while not (self.killed or self.finished):
                time.sleep(interval)
                if self.killed or self.finished:
                    return
                fn()
        t = threading.Thread(target=loop, daemon=True)
        t.start()
        return t

    def flush_cache(self):
        with self.cv:
            batch_ids, self.pending_cache = self.pending_cache, []
        if batch_ids:
            with self.c.cache:
                self.c.cache.executemany("INSERT OR REPLACE INTO stages VALUES (?, 0)",
                                         [(s,) for s in batch_ids])

    def monitor(self):
        now = int(time.time())
        with self.cv:
            launched = {s: 0 for s in STAGES}
            for (_, s) in self.running:
                launched[s] += 1
            outstanding = len(self.running) + len(self.ready)
            ok, fail = dict(self.ok_by_type), dict(self.fail_by_type)
        with self.c.db_lock, self.c.db:
            for s in STAGES:
                self.c.db.execute("INSERT INTO progress VALUES (?,?,?,?,?,?,?,?)",
                                  (self.inv, now, tdb.stage_type_id(self.c.db, s), launched[s],
                                   ok[s], fail[s], outstanding, self.slots * len(self.hosts)))
            self.c.db.execute("UPDATE invocations SET heartbeat = ? WHERE id = ?", (now, self.inv))
        shown = ", ".join(f"{s.upper()}={n}" for s, n in launched.items() if n)
        self.say(f"Progress: launched {shown or '-'} | ok {self.ok_count}/{self.c.total_tasks()} "
                 f"| outstanding {outstanding}")
        if self.kill_fraction and self.ok_count >= self.kill_fraction * self.c.total_tasks():
            self.walltime_kill()

    def ingest(self):
        with self.c.db_lock:
            n = tdb.ingest(self.c.db, self.c.tel_dir)
        if n:
            self.say(f"ingested {n} output rows")

    def node_mon(self):
        """Synthesized lar_mon samples, in lar_mon's line format."""
        ps = subprocess.run(["ps", "-axo", "pid=,rss=,%cpu=,command="], capture_output=True,
                            text=True).stdout.splitlines()
        now = int(time.time())
        for host in self.hosts:
            lar = {}
            for line in ps:
                parts = line.split(None, 3)
                if len(parts) < 4:
                    continue
                args = parts[3].split()
                # the process itself, not the job script whose text mentions it
                if len(args) < 2 or not args[1].endswith("fake_lar.py") or f"--node {host}" not in parts[3]:
                    continue
                fcl = args[args.index("-c") + 1] if "-c" in args else "?"
                lar[parts[0]] = {"fcl": fcl, "cpu": float(parts[2]), "rss": float(parts[1])}
            busy = len(lar)
            cpu = [round(min(100.0, max(0.0, random.gauss(95 if i < busy else 2, 3))), 2)
                   for i in range(16)]
            used = 20_000_000 + int(sum(v["rss"] for v in lar.values()))
            rec = {"timestamp": now, "lar": lar, "cpu": cpu,
                   "mem": {"total": 1_056_000_000, "used": used, "free": 1_056_000_000 - used},
                   "gpu": {}}
            with open(self.job_dir / f"node_mon_{host}.jsonl", "a") as f:
                f.write(json.dumps(rec, separators=(",", ":")) + "\n")

    def walltime_kill(self):
        with self.cv:
            if self.killed:
                return
            self.killed = True
            n = len(self.running)
            for p in self.running.values():
                try:
                    os.killpg(p.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            lost = len(self.pending_cache)
            self.pending_cache = []  # the driver dies before its next cache flush
            self.cv.notify_all()
        self.say(f"WALLTIME: SIGKILL to driver and {n} running tasks "
                 f"({lost} finished tasks not yet in the resume cache)")

    def format_file(self):
        marks = {name: fr.scan_marks(t) for name, t in fr.TEMPLATES.items()}
        fmt = {
            "invocation": self.inv,
            "created": int(time.time()),
            "sbn_parsl": {"version": "0.4.0.dev0 (demo)", "git_sha": self.c.git_sha},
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
                    "ph": "mark name -> s after t, from __MARK__ lines after the most recent START "
                          "(END included); last occurrence wins",
                    "rss": "peak RSS of the largest process run under sbn_timed, kB "
                           "(getrusage RUSAGE_CHILDREN)",
                    "out": {"f": "output file name", "b": "bytes",
                            "nev": "event_count (if .root.json)", "pot": "mc.pot (if .root.json)"},
                },
                "marks": marks,
            },
            "node_mon": {
                "path": "<pbs_jobid>/node_mon_<host>.jsonl",
                "interval_s": 2,
                "fields": {
                    "timestamp": "epoch s",
                    "lar": "per lar pid on the node: fcl, cpu (%), rss (kB)",
                    "cpu": "busy % per logical core",
                    "mem": "node memory: total, used, free (kB)",
                    "gpu": "per GPU bus id: name, gpu (util %), mem, total_mem (MiB)",
                },
            },
        }
        with open(self.c.tel_dir / f"format_{self.inv:03d}.json", "w") as f:
            json.dump(fmt, f, indent=2)
            f.write("\n")

    # --- run -----------------------------------------------------------------------
    def run(self):
        now = int(time.time())
        argv = f"workflows/sbnd_mc.py settings/sbnd/sbnd_mc.toml --local -o {self.c.out}"
        config = {"demo": True, "workflows": self.c.nwf, "stages": STAGES, "retries": RETRIES,
                  "nodes": len(self.hosts), "workers_per_node": self.slots}
        self.sql("INSERT INTO invocations (id, pbs_jobid, started, heartbeat, git_sha, version, argv, "
                 "config, science_hash) VALUES (?,?,?,?,?,?,?,?,?)",
                 (self.inv, self.jobid, now, now, self.c.git_sha, "0.4.0.dev0", argv,
                  json.dumps(config), self.c.science_hash))
        # local mode: the driver's own job is the single block
        self.sql("INSERT INTO blocks (invocation_id, parsl_block, pbs_jobid, nodes_req, walltime_req, "
                 "submitted) VALUES (?,?,?,?,?,?)",
                 (self.inv, "0", self.jobid, len(self.hosts) + 1, self.walltime_req, now))
        self.format_file()

        for wf in range(self.c.nwf):
            for stage in STAGES:
                if self.sid(wf, stage) not in self.done:
                    if stage == "gen" or self.sid(wf, STAGES[STAGES.index(stage) - 1]) in self.done:
                        self.enqueue(wf, stage)
                    break
        self.say(f"start: {len(self.done)} stages cached, {len(self.ready)} ready, "
                 f"{len(self.hosts)} nodes x {self.slots} workers")

        slots = [threading.Thread(target=self.slot, args=(h,), daemon=True)
                 for h in self.hosts for _ in range(self.slots)]
        for t in slots:
            t.start()
        self.every(5.0, self.flush_cache)  # the real writer batches for up to 5 s
        self.every(2.0, self.monitor)
        self.every(2.0, self.node_mon)
        self.every(5.0, self.ingest)

        while True:
            with self.cv:
                if self.killed:
                    break
                if not self.ready and not self.running:
                    self.finished = True
                    self.cv.notify_all()
                    break
                self.cv.wait(timeout=0.5)
        for t in slots:
            t.join()
        if self.killed:
            self.say("driver killed: no final ingest, no 'ended' in invocations")
            return
        self.flush_cache()
        self.ingest()
        self.sql("UPDATE invocations SET heartbeat = ?, ended = ?, exit_reason = ? WHERE id = ?",
                 (int(time.time()), int(time.time()), "complete", self.inv))
        self.say("clean exit")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("output")
    ap.add_argument("--workflows", type=int, default=120)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--force", action="store_true", help="replace an existing output dir")
    a = ap.parse_args()
    out = pathlib.Path(a.output).resolve()
    if out.exists():
        if not a.force:
            sys.exit(f"{out} exists; pass --force to replace it")
        shutil.rmtree(out)
    out.mkdir(parents=True)
    camp = Campaign(out, a.workflows, a.seed)

    hosts0 = ["x4102c5s3b0n0", "x4102c5s4b0n0", "x4102c5s5b0n0", "x4102c5s6b0n0"]
    Invocation(camp, 0, 5123456, hosts0, slots=4, kill_fraction=0.95, walltime_req=120).run()
    time.sleep(2)  # the straggler job sits in the queue for a bit
    Invocation(camp, 1, 5124011, ["x4415c2s1b0n0"], slots=4, walltime_req=60).run()

    # what a later CLI (or this one-liner) would do; a no-op here, since
    # invocation 1 exited cleanly and ingested everything itself
    n = tdb.ingest(camp.db, camp.tel_dir)
    print(f"standalone ingest after the campaign: {n} new rows")
    print(f"\nDemo output: {out}")


if __name__ == "__main__":
    main()
