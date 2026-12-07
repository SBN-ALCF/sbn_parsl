"""
Progress reporting for the workflow executor.

Two layers:

- Read-only views of parsl's own state (live executors, the invocation
  number, outstanding tasks, connected workers, launched tasks by stage
  type). These reach into semi-private parsl internals -- dfk.executors,
  dfk.run_dir, task_record["status"], the
  HTEX outstanding/connected_workers accessors -- and are the place to check
  when the pinned parsl version changes. They never modify parsl; the DFK
  monkeypatches live in dfk_hacks.

- ProgressTracker, which owns the per-stage-type counts and the monitor thread
  that prints a "Progress:" line every interval, plus the formatting shared
  with the executor's per-batch SUCCESS/FAILED line and end-of-run summary.
"""

import pathlib
import threading
from collections import Counter
from typing import Any, Callable, Dict, List, Mapping, Optional, Tuple

import parsl
from parsl.dataflow.states import States


# --- parsl introspection ----------------------------------------------------


def live_executors() -> List[Any]:
    """Live parsl executors, or [] when parsl is not loaded (dry runs, tests)."""
    try:
        dfk = parsl.dfk()
    except Exception:
        return []
    return [
        ex
        for label, ex in getattr(dfk, "executors", {}).items()
        if not label.startswith("_")
    ]


def invocation_number() -> Optional[int]:
    """
    This invocation's number, from parsl's run_dir (runinfo/NNN), or None when
    parsl is not loaded (dry runs, tests).
    """
    try:
        run_dir = parsl.dfk().run_dir
    except Exception:
        return None
    try:
        return int(pathlib.Path(run_dir).name)
    except (TypeError, ValueError):
        return 0


def read_attr(executor, name):
    """Read an executor attribute that may be a plain value or a method."""
    attr = getattr(executor, name, None)
    if attr is None:
        return None
    return attr() if callable(attr) else attr


def outstanding_total(executors) -> Optional[int]:
    """
    Tasks parsl has handed to an executor, i.e. whose dependencies are met.

    This is the number that matters: the executor's futures set counts
    everything submitted, most of which may still be blocked behind a parent
    stage. Returns None when there are no executors (parsl not loaded).
    """
    if not executors:
        return None
    total = 0
    for ex in executors:
        n = read_attr(ex, "outstanding")
        if isinstance(n, int):
            total += n
    return total


def connected_workers(executors) -> Optional[int]:
    """
    Worker count reported by the interchange.

    Costs a ZMQ round trip that rides the interchange's main event loop and
    has no client-side timeout, so this is sampled on a slow cadence only.
    """
    for ex in executors:
        n = read_attr(ex, "connected_workers")
        if isinstance(n, int):
            return n
    return None


def launched_by_type(futures) -> Counter:
    """
    Submitted tasks whose dependencies are met, split by stage type.

    A task counts once parsl has launched it to an executor (its DFK record
    stays "launched" while it runs), which is what the executor's outstanding
    count measures as a total. Walks every live future, so it is for the
    monitor thread only, never the submit loop.
    """
    counts = Counter()
    # list() snapshots the set in one C call, so the submit loop adding
    # futures meanwhile cannot break the iteration
    for f in list(futures):
        app_fu = getattr(f, "parent", None)
        record = getattr(app_fu, "task_record", None)
        if record is not None and record.get("status") == States.launched:
            counts[getattr(f, "stage_type", "?")] += 1
    return counts


# --- formatting -------------------------------------------------------------


def format_by_type(counts: Mapping[str, int], ranks: Mapping[str, int]) -> str:
    """
    "GEN=1, RECO1=8" from a stage type name -> count mapping, in stage order
    (ranks), leaving out zeros. Types without a known rank sort last by name.
    Names are upper-cased for display only; counts and ranks keep the
    StageType's own (lower-case) names as keys.
    """
    names = sorted(
        (n for n, c in counts.items() if c),
        key=lambda n: (ranks.get(n, float("inf")), n),
    )
    return ", ".join(f"{n.upper()}={counts[n]}" for n in names)


def batch_breakdown(ok, fail, ranks) -> str:
    """Suffix like ' (GEN=50, FILTER=1 | fail: G4=1)'; '' if both are empty."""
    sections = [format_by_type(ok, ranks)]
    fail_str = format_by_type(fail, ranks)
    if fail_str:
        sections.append(f"fail: {fail_str}")
    sections = [x for x in sections if x]
    return f" ({' | '.join(sections)})" if sections else ""


# --- tracker ----------------------------------------------------------------


class ProgressTracker:
    """
    Per-stage-type counts and the periodic progress report.

    The executor keeps its own total success/fail counters (other code reads
    them) and passes them in through `totals`; `futures` is the executor's live
    futures set. Call start() to run the monitor thread and stop() when the
    run is done.
    """

    def __init__(
        self,
        cfg,
        futures,
        totals: Callable[[], Tuple[int, int]],
        executors: Callable[[], List[Any]] = live_executors,
        interval: float = 60.0,
        worker_interval: int = 5,
    ):
        self.futures = futures
        self.totals = totals
        # how to find parsl's executors; swappable so tests can fake them
        self.executors = executors

        self.max_futures = cfg.site.max_futures
        self.future_limit = self.max_futures >= 0

        # the same counts as the executor's totals, split by stage type
        self.success_by_type = Counter()
        self.fail_by_type = Counter()
        # stage type name -> position in its workflow's stage_order, so the
        # per-type breakdowns print in pipeline order
        self.type_rank: Dict[str, int] = {}

        # Worker slots this job asked for, used as the denominator when
        # reporting how much of the machine is actually being fed. Mirrors the
        # sizing in parsl_setup.create_executor_by_hostname. Best-effort: config
        # may be mocked or incomplete, in which case we simply do not report it.
        self.slot_estimate = 0
        workers = None
        try:
            workers = cfg.job.max_workers_per_node or cfg.site.cpus_per_node
            self.slot_estimate = int(cfg.job.nodes_per_block) * int(workers)
        except (AttributeError, TypeError, ValueError):
            self.slot_estimate = 0

        if (
            self.future_limit
            and self.slot_estimate
            and self.max_futures < self.slot_estimate
        ):
            print("=" * 60)
            print(
                f"WARNING: site.max_futures ({self.max_futures}) is below the "
                f"{self.slot_estimate} worker slots this job requested "
                f"({cfg.job.nodes_per_block} nodes x {workers} workers)."
            )
            print(
                "Even if every outstanding future were immediately runnable, "
                "the workers cannot all be kept busy. Raise site.max_futures."
            )
            print("=" * 60)

        self.interval = interval
        # sample the interchange for its worker count every Nth tick; 0 disables
        self.worker_interval = worker_interval
        # optional receiver of each sample, e.g. Telemetry.record_progress:
        # sink(rows, outstanding, connected_workers) with rows of
        # (stage_type, launched, ok_total, failed_total)
        self.sink: Optional[Callable] = None
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True)

    # --- bookkeeping, called from the executor's main thread

    def note_rank(self, stage_type: str, rank: int) -> None:
        self.type_rank.setdefault(stage_type, rank)

    def record(self, stage_type: str, success: bool) -> None:
        """Count one retired future. Call it where the executor bumps its own
        total, so the monitor never sees the two disagree."""
        if success:
            self.success_by_type[stage_type] += 1
        else:
            self.fail_by_type[stage_type] += 1

    def breakdown(self, ok, fail) -> str:
        return batch_breakdown(ok, fail, self.type_rank)

    def totals_breakdown(self) -> str:
        return self.breakdown(self.success_by_type, self.fail_by_type)

    # --- the monitor thread

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()

    def log(self, with_workers: bool = False) -> None:
        """Print one line of submitted-vs-runnable-vs-slots progress."""
        executors = self.executors()
        runnable = outstanding_total(executors)
        if runnable is None:
            return

        submitted = len(self.futures)
        ok_total, fail_total = self.totals()
        # snapshots: the main thread updates these counters while we read them
        ranks = dict(self.type_rank)
        ok_by_type = dict(self.success_by_type)
        fail_by_type = dict(self.fail_by_type)
        launched = launched_by_type(self.futures)

        runnable_str = f"runnable={runnable}"
        by_type = format_by_type(launched, ranks)
        if by_type:
            runnable_str += f" ({by_type})"
        parts = [f"submitted={submitted}", runnable_str]
        if self.slot_estimate:
            parts.append(f"slots={self.slot_estimate}")
            parts.append(f"fed={100.0 * runnable / self.slot_estimate:.0f}%")
        ok_str = f"ok={ok_total}"
        by_type = format_by_type(ok_by_type, ranks)
        if by_type:
            ok_str += f" ({by_type})"
        parts.append(ok_str)
        parts.append(f"fail={fail_total}")
        line = "Progress: " + "  ".join(parts)

        # the failure mode that is otherwise invisible: the future budget is
        # full, so the submit loop is blocked, yet most of those futures are
        # waiting on a parent stage and the workers sit idle
        if (
            self.future_limit
            and self.slot_estimate
            and submitted >= self.max_futures
            and runnable < self.slot_estimate
        ):
            line += (
                "  [STARVED: future budget full but most of it is blocked on"
                " dependencies; raise site.max_futures or shorten the chain]"
            )
        print(line)

        workers = None
        if with_workers:
            workers = connected_workers(executors)
            if workers is not None:
                print(
                    f"Progress: connected_workers={workers}"
                    f" (requested {self.slot_estimate})"
                )

        if self.sink is not None:
            names = set(ranks) | set(launched) | set(ok_by_type) | set(fail_by_type)
            rows = [
                (n, launched.get(n, 0), ok_by_type.get(n, 0), fail_by_type.get(n, 0))
                for n in sorted(names, key=lambda n: (ranks.get(n, float("inf")), n))
            ]
            self.sink(rows, runnable, workers)

    def _loop(self) -> None:
        """
        Report progress every interval seconds until stop().

        Reads shared state directly instead of going through a queue: what it
        needs is a set length, int counters and snapshots of small dicts, all
        safe to take from another thread. Routing it through the database
        thread's queue would make the report queue behind sqlite writes and
        Lustre backups, which is exactly when it is most worth having. It runs
        off the submit loop so that the one expensive sample -- the interchange
        round trip for the worker count -- never stalls task submission.
        """
        ticks = 0
        while not self._stop.wait(self.interval):
            ticks += 1
            with_workers = bool(self.worker_interval) and (
                ticks % self.worker_interval == 0
            )
            try:
                self.log(with_workers=with_workers)
            except Exception as e:
                # diagnostics must never take the run down
                print(f"Progress monitor error (ignored): {e}")
