"""Restart handling in the funnel workflow (workflows/sbnd_filter_gen.py): a
successful filter deletes its GEN inputs, so a cached GEN may have no file."""

import importlib.util
import pathlib
from types import SimpleNamespace

import pytest

from sbn_parsl.workflow import DefaultStageTypes

_SCRIPT = pathlib.Path(__file__).parent.parent / "workflows" / "sbnd_filter_gen.py"
_spec = importlib.util.spec_from_file_location("sbnd_filter_gen", _SCRIPT)
filter_gen = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(filter_gen)

FCL = "prodgenie.fcl"


class FakeExecutor:
    def __init__(self, output_dir, cached, require_success=True):
        self.output_dir = output_dir
        self.name_salt = str(output_dir)
        self.dry_run = False
        self.cfg = SimpleNamespace(
            run=SimpleNamespace(require_success=require_success, output=str(output_dir)),
            larsoft=SimpleNamespace(nevts=10, nskip=0),
        )
        self.db = dict(cached)  # stage_id -> status
        self.marked = []

    def stage_in_db(self, stage_id, require_success=False):
        if stage_id not in self.db:
            return False
        return self.db[stage_id] == 0 if require_success else True

    def mark_stage_in_db(self, stage_id, status=0):
        self.marked.append((stage_id, status))
        self.db[stage_id] = status


def _gen_stage():
    return SimpleNamespace(
        stage_type=DefaultStageTypes.GEN,
        is_first=lambda: True,
        workflow_id=0,
        stage_id=(0, 0),
        stage_id_str="0_0_0",
    )


FILTER = SimpleNamespace(stage_id_str="0_0")


@pytest.fixture
def run_gen(monkeypatch, tmp_path):
    """Call gen_runfunc with mc_runfunc_sbnd stubbed out; return what the
    stub saw in the cache when it was called."""
    seen = {}

    def fake_mc_runfunc(stage, fcl, parent_result, run_dir, executor, **kwargs):
        seen["skipped"] = executor.stage_in_db(stage.stage_id_str, require_success=True)
        return "result"

    monkeypatch.setattr(filter_gen, "mc_runfunc_sbnd", fake_mc_runfunc)

    def _run(executor, gen_file_exists):
        stage = _gen_stage()
        if gen_file_exists:
            ctx = filter_gen.RunContext(
                stage=stage, cfg=executor.cfg, out_dir=executor.output_dir,
                fcl=pathlib.PurePosixPath(FCL), lar_args=executor.cfg.larsoft,
                salt=executor.name_salt,
            )
            path = pathlib.Path(filter_gen.output_filepath(ctx))
            path.parent.mkdir(parents=True)
            path.touch()
        out = filter_gen.gen_runfunc(
            stage, FCL, None, tmp_path, executor=executor, filter_stage=FILTER
        )
        assert out == "result"
        return seen["skipped"]

    return _run


def test_cached_gen_with_missing_file_and_unfinished_filter_reruns(run_gen, tmp_path):
    ex = FakeExecutor(tmp_path, cached={"0_0_0": 0})
    assert run_gen(ex, gen_file_exists=False) is False
    assert ex.marked == [("0_0_0", 1)]


def test_cached_gen_with_file_present_is_skipped(run_gen, tmp_path):
    ex = FakeExecutor(tmp_path, cached={"0_0_0": 0})
    assert run_gen(ex, gen_file_exists=True) is True
    assert ex.marked == []


def test_finished_filter_means_missing_gen_file_is_expected(run_gen, tmp_path):
    ex = FakeExecutor(tmp_path, cached={"0_0_0": 0, "0_0": 0})
    assert run_gen(ex, gen_file_exists=False) is True
    assert ex.marked == []


def test_uncached_gen_is_not_checked(run_gen, tmp_path):
    ex = FakeExecutor(tmp_path, cached={})
    assert run_gen(ex, gen_file_exists=False) is False
    assert ex.marked == []


def test_stream_path():
    assert str(filter_gen.stream_path("/a/b/filter-gen-x.root", "eta")) == "/a/b/filter-gen-x_eta.root"


def test_filter_slots_spread_consecutive_workflows():
    """A backlog arrives as consecutive workflow IDs; they must not share slots."""
    n = filter_gen.MAX_FILTERS_PER_NODE
    burst = [filter_gen.filter_slot_lock(1000 + i) for i in range(n)]
    assert len(set(burst)) == n
    assert all(p.startswith("/tmp/sbn_filter_slot.") for p in burst)
    # the cap: workflow 1000 + n waits on the same slot as workflow 1000
    assert filter_gen.filter_slot_lock(1000 + n) == burst[0]


def _filter_cmd(tmp_path, workflow_id):
    stage = SimpleNamespace(
        stage_type=filter_gen.FILTER,
        workflow_id=workflow_id,
        stage_id=(0,),
        stage_id_str=f"{workflow_id}_0",
        is_first=lambda: False,
    )
    cfg = SimpleNamespace(
        run=SimpleNamespace(output=str(tmp_path)),
        larsoft=SimpleNamespace(nskip=0),
    )
    ctx = filter_gen.RunContext(
        stage=stage, cfg=cfg, out_dir=tmp_path,
        fcl=pathlib.PurePosixPath("run_sbnd_gen2_rare_signal_filter.fcl"),
        lar_args=cfg.larsoft, salt=str(tmp_path),
        input_files=[tmp_path / "gen" / f"gen_{i}.root" for i in range(3)],
    )
    ctx.output_file = tmp_path / "filter" / "filter-x.root"
    return filter_gen.build_larsoft_cmd_filter(ctx, streams=["eta", "kaon"])


def test_filter_command_holds_slot_lock_only_around_lar(tmp_path):
    cmd = _filter_cmd(tmp_path, workflow_id=1234)
    lock = filter_gen.filter_slot_lock(1234)
    lar_line = next(line for line in cmd.splitlines() if " lar -c " in line)
    # flock wraps lar alone, so the placeholder touch and GEN cleanup still
    # depend on lar's exit status and run after the slot is released
    assert lar_line.startswith(f"flock {lock} lar -c ")
    assert " && touch " in lar_line and " && rm -f " in lar_line
    # pasted into an unquoted heredoc and an echo "..." in the job template:
    # nothing that the outer shell would expand or that breaks the quoting
    assert "$" not in lar_line.replace("$SBN_LOCAL_BUFFER", "")
    assert '"' not in cmd


@pytest.mark.skipif(
    __import__("shutil").which("flock") is None, reason="flock(1) not installed"
)
def test_flock_slot_caps_concurrency(tmp_path):
    """Two filters on the same slot run one after the other; another slot does not wait."""
    import subprocess
    import time

    lock_a = tmp_path / "slot.0"
    lock_b = tmp_path / "slot.1"
    log = tmp_path / "log"

    def start(lock, name):
        return subprocess.Popen(
            ["flock", str(lock), "sh", "-c",
             f"echo start {name} $(date +%s.%N) >> {log}; sleep 1; echo end {name} $(date +%s.%N) >> {log}"]
        )

    procs = [start(lock_a, "a1"), start(lock_a, "a2"), start(lock_b, "b1")]
    t0 = time.time()
    for p in procs:
        assert p.wait(timeout=30) == 0
    events = {}
    for line in log.read_text().split("\n"):
        if line:
            kind, name, t = line.split()
            events[(kind, name)] = float(t)
    first, second = sorted(["a1", "a2"], key=lambda n: events[("start", n)])
    # the second holder of slot 0 starts only after the first has finished
    assert events[("start", second)] >= events[("end", first)]
    # slot 1 ran alongside, not after both slot-0 filters
    assert events[("start", "b1")] < events[("end", second)]
    assert time.time() - t0 < 10
