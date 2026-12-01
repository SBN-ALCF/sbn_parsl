import re
import socket
import pathlib
import os
import sys
import time
from typing import Optional
from parsl.config import Config as ParslConfig
from parsl.dataflow.memoization import BasicMemoizer
from parsl.addresses import address_by_interface
from parsl.utils import get_all_checkpoints
from parsl.providers import PBSProProvider, LocalProvider
from parsl.launchers import MpiExecLauncher
from parsl.executors.high_throughput.executor import DEFAULT_LAUNCH_CMD

from sbn_parsl.config import Config

# seconds a worker pool waits for the interchange to answer its address probe
WORKER_ADDRESS_PROBE_TIMEOUT = 120


def detect_active_env() -> Optional[str]:
    """Detect current virtualenv or conda environment path on the submit host."""
    # 1. Check for standard virtual environment environment variable
    if "VIRTUAL_ENV" in os.environ:
        return os.environ["VIRTUAL_ENV"]
    # 2. Check for conda environment variable
    if "CONDA_PREFIX" in os.environ:
        return os.environ["CONDA_PREFIX"]
    # 3. Fallback: parse sys.executable to find virtual environment path
    exe = sys.executable
    if "/bin/" in exe:
        prefix = exe.split("/bin/")[0]
        # Filter out standard system paths to avoid false activation attempts
        if prefix not in ("", "/usr", "/usr/local", "/bin"):
            return prefix
    return None


def aurora_affinity(per_worker: int = 1, ncpus: int = -1):
    """Return parsl CPU affinity list for aurora, pairing physical & virtual cores and excluding CPUs 0 and 52."""
    if per_worker < 1:
        per_worker = 1

    cpus = [i for i in range(1, 104) if i != 52]
    if ncpus > 0:
        cpus = cpus[0:ncpus]
    cpu_groups = [cpus[i : i + per_worker] for i in range(0, len(cpus), per_worker)]

    return "list:" + ":".join(
        [",".join([f"{cpu},{cpu + 104}" for cpu in group]) for group in cpu_groups]
    )


def _worker_init(cfg: Config, mps: bool = True):
    """Return list of worker init commands based on the Config."""
    cmds = []

    # 1. Determine environment path to activate
    # Option A: explicitly configured virtual_env
    # Option B: automatically detected active environment
    env_path = None
    if cfg.site.virtual_env is not None:
        env_path = cfg.site.virtual_env or None
    else:
        env_path = detect_active_env()

    # Prepend env activation first
    if env_path:
        cmds.append(f"source {env_path}/bin/activate")

    # 2. Add custom worker init from site config
    if cfg.site.worker_init:
        if isinstance(cfg.site.worker_init, list):
            cmds.extend(cfg.site.worker_init)
        else:
            cmds.extend(
                [
                    line.strip()
                    for line in cfg.site.worker_init.split("\n")
                    if line.strip()
                ]
            )
    else:
        hostname = socket.gethostname()
        if (
            cfg.site.name == "polaris"
            or "polaris" in hostname
            or hostname.startswith("x3")
        ):
            cmds.append("export TMPDIR=/tmp/")
        elif (
            cfg.site.name == "aurora"
            or "aurora" in hostname
            or hostname.startswith("x4")
        ):
            cmds += [
                "export TMPDIR=/tmp/",
                "module load frameworks",
            ]

    if mps and cfg.site.name == "polaris":
        cmds += [
            "export CUDA_MPS_PIPE_DIRECTORY=/tmp/nvidia-mps",
            "export CUDA_MPS_LOG_DIRECTORY=/tmp/nvidia-log",
            "CUDA_VISIBLE_DEVICES=0,1,2,3 nvidia-cuda-mps-control -d",
            'echo "start_server -uid $( id -u )" | nvidia-cuda-mps-control',
        ]
    return "&&".join(cmds)


def create_provider_by_hostname(cfg: Config, local: bool = False):
    mps = cfg.site.name == "polaris"
    worker_init = _worker_init(cfg, mps=mps)

    # extra command to change directory to run_dir (prevent home from filling up with junk temp files)
    run_dir = cfg.run.runinfo or cfg.run.output
    rundir_path = pathlib.Path(run_dir) / "runinfo" / "cmd"

    daos_cmd = ""
    if cfg.run.daos:
        daos_pool = cfg.job.daos_pool
        daos_cont = cfg.job.daos_cont
        if not daos_pool or not daos_cont:
            raise ValueError("run.daos requires job.daos_pool and job.daos_cont")
        daos_cmds = [
            "module use /soft/modulefiles",
            "module load daos",
            f"launch-dfuse.sh {daos_pool}:{daos_cont}",
        ]
        daos_cmd = "&&".join(daos_cmds) + "&&"
    cwd_cmd = f"{daos_cmd}mkdir -p {rundir_path}&&cd {rundir_path}"

    monitor_cmd = ""
    if cfg.site.monitor_cmd:
        cmd_base = cfg.site.monitor_cmd.split()[0]
        cmd_name = pathlib.Path(cmd_base).name
        monitor_setup = (
            'PARSL_RUN_NUM="" && '
            'for run_dir in ../[0-9][0-9][0-9]; do '
            'if [ -d "$run_dir" ]; then '
            'PARSL_RUN_NUM=$(basename "$run_dir"); '
            'fi; '
            'done'
        )
        monitor_cmd = (
            f'{monitor_setup} && '
            f'if [ -n "$PARSL_RUN_NUM" ]; then mkdir -p "$PARSL_RUN_NUM" && cd "$PARSL_RUN_NUM"; fi && '
            f'if ! pgrep -f "{cmd_name}" >/dev/null 2>&1; then '
            'NUM_NODES="$PBS_NUM_NODES" && '
            'if [ -z "$NUM_NODES" ] && [ -f "$PBS_NODEFILE" ]; then NUM_NODES=$(sort -u "$PBS_NODEFILE" | wc -l); fi && '
            'if [ -n "$NUM_NODES" ] && [ "$NUM_NODES" -gt 0 ]; then '
            f'mpiexec -n "$NUM_NODES" --ppn 1 {cfg.site.monitor_cmd} > lar_mon_startup.log 2>&1 </dev/null & '
            'else '
            f'{cfg.site.monitor_cmd} > lar_mon_startup.log 2>&1 </dev/null & '
            'fi; '
            f'fi && '
            f'if [ -n "$PARSL_RUN_NUM" ]; then cd ..; fi'
        )

    provider_worker_init = [cwd_cmd, worker_init, "export PATH=/opt/cray/pals/1.4/bin:${PATH}"]
    if monitor_cmd:
        provider_worker_init.append(monitor_cmd)

    if local:
        # user has allocated the job. Just launch
        return LocalProvider(
            nodes_per_block=cfg.job.nodes_per_block,
            init_blocks=1,
            max_blocks=1,
            launcher=MpiExecLauncher(
                bind_cmd="--cpu-bind", overrides="--ppn 1"
            ),
            worker_init="&&".join(provider_worker_init),
        )

    # let parsl allocate the job
    return PBSProProvider(
        account=cfg.job.allocation,
        queue=cfg.job.queue,
        nodes_per_block=cfg.job.nodes_per_block,
        cpus_per_node=cfg.site.cpus_per_node,
        init_blocks=1,
        max_blocks=1,
        walltime=cfg.job.walltime,
        cmd_timeout=240,
        scheduler_options=cfg.site.scheduler_options,
        launcher=MpiExecLauncher(
            bind_cmd="--cpu-bind", overrides=cfg.site.launcher_options
        ),
        worker_init="&&".join(provider_worker_init),
    )


def startup_tolerant_launch_cmd(
    launch_cmd: str,
    fail_dir: str,
    max_failed_nodes: int,
    tries: int,
    startup_window: int,
) -> str:
    """
    Wrap the worker-pool launch so nodes that fails at startup do not kill the
    entire block until the node count is > max_failed_nodes

    The result is passed through str.format by parsl (see DEFAULT_LAUNCH_CMD
    {{block_id}}), so the shell code should not contain literal braces. Every
    variable that must be evaluated on the node is therefore written as \\$
    below. Only $PBS_JOBID is left unescaped: it is the same for every node.
    """
    script = "\n".join(
        [
            f"SBN_FAIL_DIR={fail_dir}/@PBS_JOBID",
            "SBN_TRY=0",
            "while true; do",
            "  SBN_TRY=$((SBN_TRY + 1))",
            "  SBN_START=$(date +%s)",
            "  SBN_RC=0",
            f"  {launch_cmd} || SBN_RC=$?",
            '  if [ "$SBN_RC" -eq 0 ]; then exit 0; fi',
            f'  if [ $(( $(date +%s) - SBN_START )) -ge {startup_window} ]; then exit "$SBN_RC"; fi',
            f'  if [ "$SBN_TRY" -lt {tries} ]; then',
            '    echo "worker pool on $(hostname) failed at startup (attempt $SBN_TRY, rc=$SBN_RC); retrying" >&2',
            "    sleep $(( $(od -An -N2 -tu2 /dev/urandom) % 60 ))",
            "    continue",
            "  fi",
            '  mkdir -p "$SBN_FAIL_DIR" && touch "$SBN_FAIL_DIR/$(hostname)"',
            '  SBN_NFAILED=$(ls "$SBN_FAIL_DIR" | wc -l)',
            f'  echo "worker pool on $(hostname) failed to start after $SBN_TRY attempts; $SBN_NFAILED node(s) failed, {max_failed_nodes} allowed" >&2',
            f'  if [ "$SBN_NFAILED" -gt {max_failed_nodes} ]; then exit "$SBN_RC"; fi',
            "  exit 0",
            "done",
        ]
    )
    # escape for the heredoc; @PBS_JOBID marks the one write-time expansion
    return script.replace("$", "\\$").replace("@PBS_JOBID", "$PBS_JOBID")


def create_executor_by_hostname(cfg: Config, provider):
    from parsl import HighThroughputExecutor

    max_workers_per_node = cfg.job.max_workers_per_node or cfg.site.cpus_per_node
    cpu_affinity = cfg.site.cpu_affinity

    if cpu_affinity == "aurora":
        cpu_affinity = aurora_affinity(
            per_worker=cfg.site.cores_per_worker, ncpus=max_workers_per_node
        )

    run_dir = cfg.run.runinfo or cfg.run.output
    working_dir = str(pathlib.Path(run_dir) / "runinfo" / "cmd")

    init_cmds = []
    # copy larsoft tarballs to the node
    if cfg.larsoft and cfg.larsoft.tarballs:
        init_cmds.append(f"mkdir -p {working_dir} && cd {working_dir}")
        for pkg_name, pkg_path in cfg.larsoft.tarballs.items():
            pkg_path = pathlib.Path(pkg_path)
            if not pkg_path.is_file():
                raise RuntimeError(
                    f"LArSoft package {pkg_name} has invalid path {pkg_path}"
                )
            dest_path = pathlib.PurePosixPath("/tmp")
            tarball_path = pathlib.PurePosixPath("/tmp", pkg_path.name)
            if pkg_name == "root":
                init_cmds.append("mkdir -p /tmp/root_lib")
                dest_path = pathlib.PurePosixPath("/tmp", "root_lib")
            init_cmds.append(
                f"cp {pkg_path} /tmp && tar -xf {tarball_path} -C {dest_path} && rm -f {tarball_path}"
            )

    # one directory per driver launch, so markers from an earlier run of the
    # same workflow are never counted; $PBS_JOBID separates blocks within it
    fail_dir = pathlib.PurePosixPath(working_dir) / "startup_failures" / (
        f"{time.strftime('%Y%m%dT%H%M%S')}_{os.getpid()}"
    )
    max_failed_nodes = int(cfg.job.max_failed_node_fraction * cfg.job.nodes_per_block)

    launch_cmds = []
    if init_cmds:
        launch_cmds.append("\n".join(init_cmds))
    launch_cmds.append(
        startup_tolerant_launch_cmd(
            DEFAULT_LAUNCH_CMD,
            fail_dir=str(fail_dir),
            max_failed_nodes=max_failed_nodes,
            tries=cfg.job.worker_start_tries,
            # the pool's own address probe waits up to address_probe_timeout
            startup_window=WORKER_ADDRESS_PROBE_TIMEOUT + 180,
        )
    )

    exec_kwargs = {
        "label": "htex",
        "heartbeat_period": 15,
        "heartbeat_threshold": 120,
        "worker_debug": True,
        "launch_cmd": "\n".join(launch_cmds),
        "max_workers_per_node": max_workers_per_node,
        "cores_per_worker": cfg.site.cores_per_worker,
        "address": address_by_interface("hsn0"),
        "address_probe_timeout": WORKER_ADDRESS_PROBE_TIMEOUT,
        "cpu_affinity": cpu_affinity,
        "prefetch_capacity": 0,
        "provider": provider,
        "block_error_handler": False,
        "working_dir": working_dir,
    }
    if cfg.site.available_accelerators is not None:
        exec_kwargs["available_accelerators"] = cfg.site.available_accelerators

    return HighThroughputExecutor(**exec_kwargs)


DAOS_FILESYSTEM = "daos_user_fs"


def add_daos_filesystem(cfg: Config):
    """Request the DAOS filesystem from PBS. Updates both pbs_filesystems (used
    by the --local submit script) and the filesystems directive inside
    scheduler_options (used by the PBS provider). Safe to call repeatedly."""
    fs = [f for f in cfg.site.pbs_filesystems.split(":") if f]
    if DAOS_FILESYSTEM not in fs:
        fs.append(DAOS_FILESYSTEM)
    cfg.site.pbs_filesystems = ":".join(fs)

    pattern = re.compile(r"^(#PBS\s+-l\s+filesystems=)(\S*)", re.MULTILINE)

    def _add(match):
        existing = [f for f in match.group(2).split(":") if f]
        if DAOS_FILESYSTEM not in existing:
            existing.append(DAOS_FILESYSTEM)
        return match.group(1) + ":".join(existing)

    opts, nsub = pattern.subn(_add, cfg.site.scheduler_options)
    if nsub == 0:
        directive = f"#PBS -l filesystems={cfg.site.pbs_filesystems}"
        opts = f"{opts}\n{directive}" if opts else directive
    cfg.site.scheduler_options = opts


def create_parsl_config(cfg: Config, local: bool = False):
    if cfg.run.daos:
        add_daos_filesystem(cfg)

    provider = create_provider_by_hostname(cfg, local)
    executor = create_executor_by_hostname(cfg, provider)

    run_dir = cfg.run.runinfo or cfg.run.output
    run_dir_path = str(pathlib.Path(run_dir) / "runinfo")

    checkpoints = get_all_checkpoints(run_dir_path)

    config = ParslConfig(
        memoizer=BasicMemoizer(
            checkpoint_mode=None,
            checkpoint_files=checkpoints,
        ),
        executors=[executor],
        run_dir=run_dir_path,
        strategy=cfg.job.strategy,
        retries=cfg.job.retries,
        initialize_logging=cfg.job.initialize_logging,
    )

    return config
