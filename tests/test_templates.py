import os
import pathlib
import subprocess

import pytest

from sbn_parsl.templates import (
    CMD_TEMPLATE_CONTAINER,
    CMD_TEMPLATE_SPACK,
    JOB_POST,
    JOB_PRE,
    TELEMETRY_DEFAULTS,
)


def _bash(script, **kwargs):
    return subprocess.run(["bash", "-c", script], capture_output=True, text=True, **kwargs)


def _save(rootdir):
    return "set -e\n" + JOB_POST.format(rootdir=rootdir)


@pytest.mark.parametrize("ending", ["true", "exit 3"])
def test_buffer_is_created_and_always_removed(ending):
    """JOB_PRE makes the buffer for every template; its EXIT trap removes it."""
    result = _bash(
        JOB_PRE.format(**TELEMETRY_DEFAULTS)
        + 'test -d "$SBN_LOCAL_BUFFER" && echo "BUF=$SBN_LOCAL_BUFFER"\n'
        + ending
    )
    buffer = pathlib.Path(result.stdout.split("BUF=")[1].split()[0])
    assert str(buffer).startswith("/tmp/sbn_local_buffer.")
    assert not buffer.exists()
    assert result.returncode == (3 if ending != "true" else 0)


def _filled_buffer(tmp_path):
    buffer = tmp_path / "buffer"
    (buffer / "keep" / "larcv" / "000000").mkdir(parents=True)
    (buffer / "keep" / "larcv" / "000000" / "larcv_x.root").write_text("larcv")
    (buffer / "discard").mkdir()
    (buffer / "discard" / "hists_x.root").write_text("calib")
    return buffer


def test_keep_copied_to_output_on_success(tmp_path):
    buffer, out = _filled_buffer(tmp_path), tmp_path / "out"
    out.mkdir()
    result = _bash(f"export SBN_LOCAL_BUFFER={buffer}\nexit_code=0\n" + _save(out))
    assert result.returncode == 0, result.stderr
    assert (out / "larcv" / "000000" / "larcv_x.root").read_text() == "larcv"
    assert not (out / "hists_x.root").exists()
    assert not (out / "discard").exists()


def test_nothing_copied_on_failure(tmp_path):
    buffer, out = _filled_buffer(tmp_path), tmp_path / "out"
    out.mkdir()
    _bash(f"export SBN_LOCAL_BUFFER={buffer}\nexit_code=1\n" + _save(out))
    assert list(out.iterdir()) == []


def test_empty_buffer_is_a_no_op(tmp_path):
    (tmp_path / "buffer").mkdir()
    result = _bash(f"export SBN_LOCAL_BUFFER={tmp_path / 'buffer'}\n" + _save(tmp_path / "out"))
    assert result.returncode == 0, result.stderr


def test_failed_copy_fails_the_task(tmp_path):
    buffer = _filled_buffer(tmp_path)
    not_a_dir = tmp_path / "file"
    not_a_dir.write_text("")
    result = _bash(f"export SBN_LOCAL_BUFFER={buffer}\n" + _save(not_a_dir))
    assert result.returncode != 0


@pytest.mark.parametrize("template, payload", [
    (CMD_TEMPLATE_CONTAINER, "singularity run"),
    (CMD_TEMPLATE_SPACK, 'sbn_timed bash -ec "$lar_cmd"'),
])
def test_templates_buffer_around_payload(template, payload):
    init = template.index("SBN_LOCAL_BUFFER=$(mktemp")
    save = template.index('cp -a "$SBN_LOCAL_BUFFER/keep/."')
    assert init < template.index(payload) < save


def test_old_workdir_mirror_is_gone():
    """The /tmp/<workdir> mirror could copy, then delete, all of /tmp."""
    assert "/tmp/{workdir}" not in CMD_TEMPLATE_CONTAINER


# --- the container's start-up retry loop -------------------------------------------

FAKE_SINGULARITY = """#!/bin/bash
# exit 255 (a failed container start) for the first $FAIL_STARTS calls, then
# run the heredoc with bash like the real container would
n=$(cat "$CALLS" 2>/dev/null || echo 0)
echo $((n + 1)) > "$CALLS"
if [ "$n" -lt "$FAIL_STARTS" ]; then
    exit 255
fi
exec bash
"""


def _container_script(tmp_path, cmd):
    return CMD_TEMPLATE_CONTAINER.format(
        **TELEMETRY_DEFAULTS,
        fhicl="x.fcl", workdir=tmp_path / "run", output=tmp_path / "out" / "x.root",
        input="", cmd=cmd, pre_job_hook="", post_job_hook="", rootdir=tmp_path / "out",
        container="img.sif", overlay_str="", experiment="sbnd", env_file="/dev/null",
        larsoft_top="", software="", version="", qual="",
    )


def _run_container(tmp_path, cmd, fail_starts):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name, body in [("singularity", FAKE_SINGULARITY), ("sleep", "#!/bin/sh\n")]:
        (bin_dir / name).write_text(body)
        (bin_dir / name).chmod(0o755)
    (tmp_path / "run").mkdir()
    (tmp_path / "out").mkdir()
    calls = tmp_path / "calls"
    env = dict(os.environ, PATH=f"{bin_dir}:{os.environ['PATH']}",
               CALLS=str(calls), FAIL_STARTS=str(fail_starts))
    result = _bash(_container_script(tmp_path, cmd), env=env, cwd=tmp_path / "run")
    return result, int(calls.read_text())


def test_container_start_is_retried_after_exit_255(tmp_path):
    result, calls = _run_container(tmp_path, "echo payload-ran", fail_starts=2)
    assert result.returncode == 0, result.stderr
    assert calls == 3
    assert result.stdout.count("Caught exit code 255") == 2
    assert "payload-ran" in result.stdout
    assert "__MARK__CLEAN" in result.stdout


def test_container_gives_up_after_max_retries(tmp_path):
    result, calls = _run_container(tmp_path, "echo payload-ran", fail_starts=99)
    assert result.returncode == 255
    assert calls == 3
    assert "payload-ran" not in result.stdout
    assert "__MARK__CLEAN" not in result.stdout


def test_payload_failure_is_not_retried(tmp_path):
    result, calls = _run_container(tmp_path, "exit 7", fail_starts=0)
    assert result.returncode == 7
    assert calls == 1
    assert "Caught exit code" not in result.stdout
    assert "__MARK__CLEAN" not in result.stdout
