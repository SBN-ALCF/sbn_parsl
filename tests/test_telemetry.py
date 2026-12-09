"""Campaign telemetry: job-script side (templates + task_telemetry) and driver side."""

import json
import os
import pathlib
import signal
import sqlite3
import subprocess
import sys
import time
import types

import pytest
from parsl.app.errors import BashExitFailure
from parsl.dataflow.errors import DependencyError
from parsl.executors.high_throughput.errors import ManagerLost
from parsl.providers import LocalProvider

from sbn_parsl import telemetry as tlm
from sbn_parsl import templates
from sbn_parsl.telemetry import NullTelemetry, Telemetry, TelemetryDB
from sbn_parsl.templates import JOB_POST, JOB_PRE, TELEMETRY_DEFAULTS, mark
from sbn_parsl.workflow import LArSoftExecutor

PY = sys.executable


# --- job-script side ------------------------------------------------------------


def _script(tmp_path, body, wf=7, stage="0_0", stype="g4", inv=3, off=False):
    """JOB_PRE (rendered as fcl_future would) followed by a template body."""
    values = dict(TELEMETRY_DEFAULTS)
    if not off:
        values.update(tlm_dir=str(tmp_path / "telemetry"), tlm=str(tmp_path / "run" / "x.tlm"),
                      tlm_inv=str(inv), tlm_wf=str(wf), tlm_stage=stage, tlm_type=stype)
    return JOB_PRE.format(**values) + "\n" + body


def _run(tmp_path, script):
    (tmp_path / "run").mkdir(exist_ok=True)
    env = dict(os.environ, PBS_JOBID="123.pbs")
    env.pop("SBN_TASKS_JSONL", None)
    return subprocess.run(["bash", "-c", script], cwd=tmp_path / "run", env=env,
                          capture_output=True, text=True)


def _lines(tmp_path):
    files = list((tmp_path / "telemetry" / "123.pbs").glob("tasks_*.jsonl"))
    assert len(files) == 1, files
    return [json.loads(line) for line in files[0].read_text().splitlines()]


ALLOC = f"{PY} -c 'b = bytearray(150 * 1024 * 1024); b[::4096] = b\"x\" * len(b[::4096])'"


def test_successful_task_lines(tmp_path):
    out = tmp_path / "data" / "g4-x.root"
    body = f"""
{mark('ENV', host=True)}
sleep 1
{mark('EXE')}
sbn_timed {ALLOC}
mkdir -p {out.parent} && echo data > {out}
echo '{{"event_count": 50, "mc.pot": 2.5e17}}' > {out}.json
{mark('CLEAN')}
sbn_output "{out}"
"""
    r = _run(tmp_path, _script(tmp_path, body))
    assert r.returncode == 0, r.stderr
    start, end = _lines(tmp_path)
    key = {"inv": 3, "wf": 7, "stage": "0_0", "type": "g4"}
    assert start == {"ev": "start", "t": start["t"], **key}
    assert end["ev"] == "end" and end["t"] == start["t"] and end["rc"] == 0
    assert {k: end[k] for k in key} == key
    assert list(end["ph"]) == ["ENV", "EXE", "CLEAN", "END"]
    assert end["ph"]["EXE"] >= 1
    assert 140_000 < end["rss"] < 400_000  # kB, the 150 MB child, not the node
    assert end["out"] == [{"f": "g4-x.root", "b": 5, "nev": 50, "pot": 2.5e17}]
    # markers still reach .out for humans, and the scratch file is gone
    assert "__MARK__START" in r.stdout and "__MARK__EXE" in r.stdout
    assert not (tmp_path / "run" / "x.tlm").exists()


def test_failed_task_keeps_its_exit_code_and_lists_no_outputs(tmp_path):
    out = tmp_path / "x.root"
    body = f"""
{mark('EXE')}
set -e
echo data > {out}
sbn_output "{out}"
sbn_timed {PY} -c 'import sys; sys.exit(65)'
{mark('CLEAN')}
"""
    r = _run(tmp_path, _script(tmp_path, body))
    assert r.returncode == 65
    _, end = _lines(tmp_path)
    assert end["rc"] == 65
    assert list(end["ph"]) == ["EXE", "END"]  # stopped before CLEAN
    assert "out" not in end
    assert "rss" in end


def test_signal_killed_command_reports_128_plus_n(tmp_path):
    body = f"""
set -e
sbn_timed {PY} -c 'import os, signal; os.kill(os.getpid(), signal.SIGKILL)'
"""
    r = _run(tmp_path, _script(tmp_path, body))
    assert r.returncode == 137
    assert _lines(tmp_path)[1]["rc"] == 137


@pytest.mark.parametrize("payload", ["sleep 30", "sbn_timed sleep 30"])
def test_killed_at_walltime_is_not_a_success(tmp_path, payload):
    """PBS signals the whole job at walltime: the end line must say 143, not 0."""
    (tmp_path / "run").mkdir()
    env = dict(os.environ, PBS_JOBID="123.pbs")
    env.pop("SBN_TASKS_JSONL", None)
    body = f"set -e\n{mark('EXE')}\n{payload}\n{mark('CLEAN')}\n"
    proc = subprocess.Popen(["bash", "-c", _script(tmp_path, body)], cwd=tmp_path / "run",
                            env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            start_new_session=True)
    tlm_file = tmp_path / "run" / "x.tlm"
    deadline = time.time() + 10
    while "__MARK__EXE" not in (tlm_file.read_text() if tlm_file.exists() else ""):
        assert time.time() < deadline, "task never reached EXE"
        time.sleep(0.05)
    time.sleep(0.3)
    os.killpg(proc.pid, signal.SIGTERM)
    proc.wait(timeout=10)
    assert proc.returncode == 143
    _, end = _lines(tmp_path)
    assert end["rc"] == 143
    assert list(end["ph"]) == ["EXE", "END"]
    assert "out" not in end


def test_escaped_mark_inside_a_heredoc_shell(tmp_path):
    """The container case: marks evaluated by the inner shell, at run time."""
    body = f"""
sbn_timed bash <<EOF
    sleep 1
    {mark('ENV', host=True, escape=True)}
    {mark('EXE', escape=True)}
EOF
"""
    r = _run(tmp_path, _script(tmp_path, body))
    assert r.returncode == 0, r.stderr
    _, end = _lines(tmp_path)
    assert list(end["ph"]) == ["ENV", "EXE", "END"]
    assert end["ph"]["ENV"] >= 1


def test_only_marks_after_the_most_recent_start_count(tmp_path):
    """A retry appends to the same .out; its .tlm starts afresh at START."""
    stale = tmp_path / "run" / "x.tlm"
    stale.parent.mkdir()
    stale.write_text("__MARK__START 1\n__MARK__EXE 2\n__OUT__ /old\n")
    r = _run(tmp_path, _script(tmp_path, f"{mark('CLEAN')}\n"))
    assert r.returncode == 0, r.stderr
    _, end = _lines(tmp_path)
    assert list(end["ph"]) == ["CLEAN", "END"]


def test_telemetry_off_writes_nothing_and_still_runs(tmp_path):
    body = f"""
{mark('EXE')}
sbn_timed true
sbn_output /nowhere
exit 4
"""
    r = _run(tmp_path, _script(tmp_path, body, off=True))
    assert r.returncode == 4
    assert not (tmp_path / "telemetry").exists()


@pytest.mark.parametrize("ending", ["true", "exit 3"])
def test_local_buffer_removed_by_the_telemetry_trap(tmp_path, ending):
    body = 'echo "BUF=$SBN_LOCAL_BUFFER"\n' + ending
    r = _run(tmp_path, _script(tmp_path, body))
    buffer = pathlib.Path(r.stdout.split("BUF=")[1].split()[0])
    assert buffer.name.startswith("sbn_local_buffer.")
    assert not buffer.exists()
    assert _lines(tmp_path)[1]["rc"] == (3 if ending != "true" else 0)


def test_mark_names_are_validated():
    with pytest.raises(ValueError):
        mark("lar")
    with pytest.raises(ValueError):
        mark("EXE ME")


def test_scan_marks_of_the_shipped_templates():
    assert templates.scan_marks(templates.CMD_TEMPLATE_CONTAINER) == [
        "START", "CONTAINER", "ENV", "HOOK", "EXE", "CLEAN", "END"]
    assert templates.scan_marks(templates.CMD_TEMPLATE_SPACK) == [
        "START", "ENV", "HOOK", "EXE", "CLEAN", "END"]
    assert templates.scan_marks(templates.SPINE_TEMPLATE) == ["START", "END"]
    assert set(templates.template_marks()) >= {
        "CMD_TEMPLATE_CONTAINER", "CMD_TEMPLATE_SPACK", "SPINE_TEMPLATE"}


def test_templates_contain_no_unformatted_telemetry_fields():
    for name in ("CMD_TEMPLATE_CONTAINER", "CMD_TEMPLATE_SPACK", "SPINE_TEMPLATE"):
        text = getattr(templates, name)
        for field in TELEMETRY_DEFAULTS:
            assert "{" + field + "}" in text, (name, field)


# --- ingest and views -------------------------------------------------------------


def _write_jsonl(path, records):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a") as f:
        for r in records:
            f.write(json.dumps(r) + "\n")


def _end(wf, stage, stype, t, rc=0, out=None, inv=0, end=10):
    r = {"ev": "end", "t": t, "inv": inv, "wf": wf, "stage": stage, "type": stype,
         "rc": rc, "ph": {"EXE": 1, "END": end}}
    if out is not None:
        r["out"] = out
    return r


def test_ingest_dedupes_reruns_and_tracks_offsets(tmp_path):
    tdir = tmp_path / "telemetry"
    a = tdir / "job1" / "tasks_n1.jsonl"
    b = tdir / "job2" / "tasks_n2.jsonl"
    f = lambda name, nev=50: [{"f": name, "b": 100, "nev": nev, "pot": 1e16}]  # noqa: E731
    _write_jsonl(a, [
        {"ev": "start", "t": 100, "inv": 0, "wf": 1, "stage": "0_0", "type": "gen"},
        _end(1, "0_0", "gen", 100, out=f("gen-1.root")),
        _end(2, "0_0", "gen", 100, rc=65),                       # failed: ignored
        _end(3, "0_0", "gen", 100, out=f("gen-3.root")),
    ])
    # wf 3 finished just before a kill, so invocation 1 ran it again
    _write_jsonl(b, [_end(3, "0_0", "gen", 200, out=f("gen-3.root"), inv=1)])
    db = TelemetryDB(tmp_path / "telemetry.db")
    assert db.ingest(tdir) == 3
    assert db.conn.execute("SELECT files, events FROM v_output_totals").fetchone() == (2, 100)
    # the rerun replaced the first row: its invocation and completion time win
    assert db.conn.execute("SELECT invocation_id, t_done FROM outputs WHERE workflow_id = 3"
                      ).fetchone() == (1, 210)

    # nothing new: no rows, offsets unchanged; a half-written line waits
    assert db.ingest(tdir) == 0
    line = json.dumps(_end(4, "0_0", "gen", 300, out=f("gen-4.root")))
    with open(a, "a") as fh:
        fh.write(line[:-5])
    assert db.ingest(tdir) == 0
    with open(a, "a") as fh:
        fh.write(line[-5:] + "\n")
    assert db.ingest(tdir) == 1
    assert db.conn.execute("SELECT files FROM v_output_totals").fetchone() == (3,)


def _age(path, seconds):
    t = time.time() - seconds
    os.utime(path, (t, t))


def _out(name):
    return [{"f": name, "b": 1, "nev": 1, "pot": 1.0}]


def test_finished_job_dirs_are_skipped_until_a_full_pass(tmp_path):
    tdir = tmp_path / "telemetry"
    old = tdir / "100.pbs" / "tasks_a.jsonl"
    cur = tdir / "200.pbs" / "tasks_b.jsonl"
    _write_jsonl(old, [_end(1, "0", "gen", 1, out=_out("gen-1.root"))])
    _write_jsonl(cur, [_end(2, "0", "gen", 1, out=_out("gen-2.root"))])
    _age(old, 3600)
    _age(cur, 3600)                      # idle, but its job is live: never done
    db = TelemetryDB(tmp_path / "telemetry.db")
    assert db.ingest(tdir, live_jobs={"200.pbs"}) == 2
    done = dict(db.conn.execute("SELECT path, done FROM jsonl_offsets"))
    assert done == {"100.pbs/tasks_a.jsonl": 1, "200.pbs/tasks_b.jsonl": 0}

    # a straggler line in the finished job: normal passes do not look...
    _write_jsonl(old, [_end(3, "0", "gen", 1, out=_out("gen-3.root"))])
    _write_jsonl(cur, [_end(4, "0", "gen", 1, out=_out("gen-4.root"))])
    assert db.ingest(tdir, live_jobs={"200.pbs"}) == 1
    # ...the final (full) pass does
    assert db.ingest(tdir, live_jobs={"200.pbs"}, full=True) == 1
    assert db.conn.execute("SELECT files FROM v_output_totals").fetchone() == (4,)


def test_a_file_is_done_only_after_it_has_been_idle(tmp_path):
    tdir = tmp_path / "telemetry"
    path = tdir / "100.pbs" / "tasks_a.jsonl"
    _write_jsonl(path, [_end(1, "0", "gen", 1, out=_out("gen-1.root"))])
    db = TelemetryDB(tmp_path / "telemetry.db")
    db.ingest(tdir)                                        # just written: not done
    assert db.conn.execute("SELECT done FROM jsonl_offsets").fetchone() == (0,)
    db.ingest(tdir, now=time.time() + tlm.DONE_AFTER_S + 1)
    assert db.conn.execute("SELECT done FROM jsonl_offsets").fetchone() == (1,)


def test_ingest_commits_once_per_pass_and_each_file_exactly_once(tmp_path, monkeypatch):
    tdir = tmp_path / "telemetry"
    for n in range(40):
        _write_jsonl(tdir / "1.pbs" / f"tasks_h{n}.jsonl",
                     [_end(n * 10 + k, "0", "gen", 1, out=_out(f"gen-{n}-{k}.root"))
                      for k in range(5)])
    db = TelemetryDB(tmp_path / "telemetry.db")
    commits = []
    db.conn.set_trace_callback(lambda sql: commits.append(sql) if sql == "COMMIT" else None)
    assert db.ingest(tdir) == 200
    assert len(commits) == 1

    # small batches: several commits, still every row once and every offset at the end
    db2 = TelemetryDB(tmp_path / "small.db")
    monkeypatch.setattr(tlm, "INGEST_BATCH_ROWS", 7)
    assert db2.ingest(tdir) == 200
    assert db2.ingest(tdir) == 0
    assert db2.conn.execute("SELECT count(*) FROM outputs").fetchone() == (200,)


def test_databases_from_before_the_done_column_are_upgraded(tmp_path):
    old = sqlite3.connect(tmp_path / "telemetry.db")
    old.execute("CREATE TABLE jsonl_offsets (path TEXT PRIMARY KEY, offset INTEGER)")
    old.execute("INSERT INTO jsonl_offsets VALUES ('1.pbs/tasks_a.jsonl', 10)")
    old.commit()
    old.close()
    db = TelemetryDB(tmp_path / "telemetry.db")
    assert db.conn.execute("SELECT path, offset, done FROM jsonl_offsets").fetchall() == [
        ("1.pbs/tasks_a.jsonl", 10, 0)]


def test_output_timeline_is_cumulative_per_stage_type(tmp_path):
    tdir = tmp_path / "telemetry"
    out = lambda n: [{"f": n, "b": 1, "nev": 10, "pot": 1.0}]  # noqa: E731
    _write_jsonl(tdir / "j" / "tasks_h.jsonl", [
        _end(1, "0_0", "gen", 100, out=out("a"), end=0),
        _end(2, "0_0", "gen", 50, out=out("b"), end=0),
        _end(1, "0", "g4", 300, out=out("c"), end=0),
    ])
    db = TelemetryDB(tmp_path / "telemetry.db")
    db.ingest(tdir)
    rows = db.conn.execute("SELECT stage_type, t_done, files, events, pot FROM v_output_timeline "
                      "ORDER BY stage_type, t_done").fetchall()
    assert rows == [("g4", 300, 1, 10, 1.0), ("gen", 50, 1, 10, 1.0), ("gen", 100, 2, 20, 2.0)]


def test_standalone_ingest_cli(tmp_path):
    runinfo = tmp_path / "out" / "runinfo"
    _write_jsonl(runinfo / "telemetry" / "j" / "tasks_h.jsonl",
                 [_end(1, "0", "gen", 1, out=[{"f": "x", "b": 1}])])
    assert tlm.main(["ingest", str(tmp_path / "out")]) == 0
    db = sqlite3.connect(runinfo / "telemetry.db")
    assert db.execute("SELECT count(*) FROM outputs").fetchone() == (1,)


# --- the driver-side recorder -------------------------------------------------------


def _cfg(walltime="01:00:00", monitor_cmd="lar_mon.sh --interval 30 -o x"):
    return types.SimpleNamespace(
        job=types.SimpleNamespace(walltime=walltime, nodes_per_block=4),
        site=types.SimpleNamespace(monitor_cmd=monitor_cmd),
        to_dict=lambda: {"run": {"output": "x"}},
        get_science_hash=lambda: "abc",
    )


class _FakeProvider:
    nodes_per_block = 8
    walltime = "02:00:00"


def test_telemetry_lifecycle(tmp_path):
    executor = types.SimpleNamespace(provider=_FakeProvider(), blocks_to_job_id={})
    t = tlm.Telemetry(tmp_path, _cfg(), invocation=2, executors=lambda: [executor],
                      flush_interval=0.1, heartbeat_interval=0.1, ingest_interval=0.1,
                      install_sigterm=False)
    executor.blocks_to_job_id["0"] = "777.pbs"
    t.record_failure(5, "0_0", "reco1", "dep_fail", "DependencyError: x")
    t.record_progress([("gen", 3, 10, 1), ("g4", 2, 4, 0)], outstanding=7, connected_workers=None)
    _write_jsonl(tmp_path / "telemetry" / "777.pbs" / "tasks_h.jsonl",
                 [_end(5, "0_0_0", "gen", 1, out=[{"f": "gen-5.root", "b": 1, "nev": 50}], inv=2)])
    time.sleep(1.5)

    db = sqlite3.connect(tmp_path / "telemetry.db")
    # live: readable while the writer runs, not ended yet
    inv = db.execute("SELECT id, killed, exit_reason FROM v_invocations").fetchone()
    assert inv == (2, 1, None)
    assert db.execute("SELECT pbs_jobid, nodes_req, walltime_req FROM blocks").fetchall() == [
        ("777.pbs", 8, 7200)]
    assert db.execute("SELECT stage_type, kind, n FROM v_failures_by_stage").fetchall() == [
        ("reco1", "dep_fail", 1)]
    assert db.execute("SELECT count(*) FROM progress").fetchone() == (2,)
    assert db.execute("SELECT files FROM v_output_totals").fetchone() == (1,)

    t.close("complete")
    assert db.execute("SELECT killed, exit_reason FROM v_invocations").fetchone() == (0, "complete")

    fmt = json.loads((tmp_path / "telemetry" / "format_002.json").read_text())
    assert fmt["invocation"] == 2
    assert fmt["tasks"]["attempt_key"] == ["inv", "wf", "stage", "t"]
    assert fmt["tasks"]["marks"]["CMD_TEMPLATE_CONTAINER"][-1] == "END"
    assert fmt["node_mon"]["interval_s"] == 30


def test_local_mode_records_the_drivers_own_job(tmp_path, monkeypatch):
    monkeypatch.setenv("PBS_JOBID", "555.pbs")
    executor = types.SimpleNamespace(provider=LocalProvider(nodes_per_block=3))
    t = tlm.Telemetry(tmp_path, _cfg(), invocation=0, executors=lambda: [executor],
                      install_sigterm=False)
    t.close("complete")
    db = sqlite3.connect(tmp_path / "telemetry.db")
    assert db.execute("SELECT pbs_jobid FROM invocations").fetchone() == ("555.pbs",)
    assert db.execute("SELECT parsl_block, pbs_jobid, nodes_req, walltime_req FROM blocks"
                      ).fetchall() == [("local", "555.pbs", 3, 3600)]


def test_helpers():
    assert tlm._walltime_s("01:02:03") == 3723
    assert tlm._walltime_s("1-00:00:00") == 86400
    assert tlm._walltime_s(None) is None and tlm._walltime_s("soon") is None
    assert tlm._monitor_interval("lar_mon.sh -i 10 -o f") == 10
    assert tlm._monitor_interval("") is None
    assert tlm._stage_path("123_0_1") == "0_1"
    assert tlm._stage_path("123_") == ""


# --- executor integration -------------------------------------------------------------


def _bare_executor(output):
    ex = LArSoftExecutor.__new__(LArSoftExecutor)
    ex.output_dir = pathlib.Path(output)
    return ex


def test_run_dirs_live_under_work(tmp_path):
    ex = _bare_executor(tmp_path)
    assert ex.get_run_dir(1234) == tmp_path / "work" / "000001" / "000012" / "subrun_001234"
    assert ex.get_caf_dir(1234) == tmp_path / "work" / "000001" / "caf" / "subrun_001234"
    kaon, sce = tmp_path / "work" / "kaon", tmp_path / "work" / "sce"
    assert ex.get_run_dir(5, ns="kaon") == kaon / "000000" / "000000" / "subrun_000005"
    assert ex.get_caf_dir(5, ns="sce") == sce / "000000" / "caf" / "subrun_000005"


def _stage():
    return types.SimpleNamespace(workflow_id=12, stage_id_str="12_0_1",
                                 stage_type=types.SimpleNamespace(name="reco1"))


def test_executor_without_init_has_telemetry_off(tmp_path):
    ex = _bare_executor(tmp_path)
    assert ex.telemetry.task_args(_stage(), "/run/x.out") == TELEMETRY_DEFAULTS
    ex.telemetry.task_failed(None, RuntimeError("x"))
    ex.telemetry.close("complete")


def test_start_without_parsl_or_when_disabled_is_off(tmp_path, monkeypatch):
    cfg = types.SimpleNamespace(run=types.SimpleNamespace(telemetry=True))
    assert isinstance(Telemetry.start(tmp_path, cfg), NullTelemetry)  # no DFK loaded
    monkeypatch.setattr("sbn_parsl.telemetry.invocation_number", lambda: 3)
    cfg.run.telemetry = False
    assert isinstance(Telemetry.start(tmp_path, cfg), NullTelemetry)
    assert not (tmp_path / "telemetry.db").exists()


def test_start_with_a_dfk(tmp_path, monkeypatch):
    monkeypatch.setattr("sbn_parsl.telemetry.invocation_number", lambda: 3)
    cfg = _cfg()
    cfg.run = types.SimpleNamespace(telemetry=True)
    t = Telemetry.start(tmp_path, cfg)
    try:
        assert isinstance(t, Telemetry) and t.invocation == 3
    finally:
        t.close("complete")


def test_task_args(tmp_path):
    t = tlm.Telemetry(tmp_path / "runinfo", _cfg(), invocation=4, install_sigterm=False)
    try:
        args = t.task_args(_stage(), "/run/reco1-x.out")
    finally:
        t.close("complete")
    assert args["tlm"] == "/run/reco1-x.tlm"
    assert (args["tlm_inv"], args["tlm_wf"], args["tlm_stage"], args["tlm_type"]) == (
        "4", "12", "0_1", "reco1")
    assert args["tlm_dir"] == str(tmp_path / "runinfo" / "telemetry")
    assert set(args) == set(TELEMETRY_DEFAULTS)


def test_task_failed_classifies_parsl_errors(tmp_path):
    t = tlm.Telemetry(tmp_path, _cfg(), invocation=0, install_sigterm=False)
    future = types.SimpleNamespace(workflow_id=5, stage_id="5_0_1", stage_type="reco1")
    t.task_failed(future, BashExitFailure("reco1", 65))        # already in the JSONL
    t.task_failed(future, DependencyError([], "tid"))
    t.task_failed(future, ManagerLost(b"m", "host"))
    t.task_failed(future, RuntimeError("boom"))
    t.task_failed(object(), RuntimeError("no stage attrs"))    # ignored, not raised
    t.close("complete")
    db = sqlite3.connect(tmp_path / "telemetry.db")
    assert db.execute("SELECT workflow_id, stage_path, kind FROM failures ORDER BY rowid"
                      ).fetchall() == [(5, "0_1", "dep_fail"), (5, "0_1", "manager_lost"),
                                       (5, "0_1", "exception")]


def test_one_errors_row_per_kind_of_failure(tmp_path):
    db = TelemetryDB(tmp_path / "telemetry.db")
    ids = {db.error_id(f"DependencyError: Dependency failure for task {n}. The representative "
                       f"cause is via DataFuture from task {n - 90}") for n in range(800, 900)}
    lost = {db.error_id(f"ManagerLost: Task failure due to loss of manager {m} "
                        "on host x4310c5s2b0n0")
            for m in ("2fdc616ff9a4", "8e01bb2c77d0")}
    other_host = db.error_id("ManagerLost: Task failure due to loss of manager 2fdc616ff9a4 "
                             "on host x4502c7s3b0n0")
    assert len(ids) == 1 and len(lost) == 1 and other_host not in lost
    assert db.conn.execute("SELECT text FROM errors WHERE id = ?", (lost.pop(),)).fetchone() == (
        "ManagerLost: Task failure due to loss of manager N on host x4310c5s2b0n0",)


# --- the recipe in templates' module docstring -----------------------------------------

BUFFER_PAYLOAD = (
    'mkdir -p "$SBN_LOCAL_BUFFER/keep/sub" && echo hi > "$SBN_LOCAL_BUFFER/keep/sub/a.txt"'
    " && echo data > out.root"
)

MY_TEMPLATE = rf"""
{JOB_PRE}
cd {{workdir}}
set -e
{mark('EXE')}
sbn_timed sh -c '{BUFFER_PAYLOAD}'
mv out.root {{output}}
sbn_output "{{output}}"
{JOB_POST}
"""


def test_the_module_docstring_recipe(tmp_path):
    """A user template built as templates' docstring says gets telemetry and the buffer."""
    root = tmp_path / "out"
    (root / "g4").mkdir(parents=True)
    script = MY_TEMPLATE.format(
        **dict(TELEMETRY_DEFAULTS, tlm_dir=str(tmp_path / "telemetry"),
               tlm=str(tmp_path / "run" / "x.tlm"), tlm_wf="1", tlm_stage="0", tlm_type="g4"),
        workdir=tmp_path / "run", output=root / "g4" / "x.root", rootdir=root,
    )
    r = _run(tmp_path, script)
    assert r.returncode == 0, r.stderr
    _, end = _lines(tmp_path)
    assert list(end["ph"]) == ["EXE", "END"]
    assert "rss" in end
    assert end["out"] == [{"f": "x.root", "b": 5}]
    assert (root / "sub" / "a.txt").read_text() == "hi\n"
