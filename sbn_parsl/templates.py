"""
Bash templates for the job scripts parsl runs, and the fragments they share.

Writing a template
==================

A template is a bash script in str.format syntax: the executor fills
{workdir}, {output}, {cmd}, ... per task, so literal braces must be doubled.
The shipped templates are rf-strings that interpolate the fragments below,
which adds a second level ({{workdir}} in the source); see CMD_TEMPLATE_CONTAINER.

For telemetry and the node-local buffer, a template needs:

1. JOB_PRE first and JOB_POST last. JOB_PRE starts the task's telemetry, makes
   the buffer, and installs an EXIT trap that writes the task's end line and
   removes the buffer however the script ends (set -e and failures included).
   JOB_POST copies the buffer's keep/ tree into {rootdir}. Make failures end
   the script (set -e, or an explicit exit) so a failed task never gets
   there, or set exit_code to a non-zero status, which JOB_POST checks.

2. The format fields these use: tlm_* (Telemetry.task_args, over
   TELEMETRY_DEFAULTS, which leave telemetry off) and rootdir (the output
   root that keep/ mirrors). components.fcl_future passes all of them.

3. sbn_timed in front of the command that does the work, to record its peak
   RSS. Wrap the outermost process (`sbn_timed singularity run ...`), not
   something inside the container.

4. sbn_output "{output}" once the output file is in place, so the end line
   lists it with its size, and the events and POT from its .json sidecar if
   there is one. Only successful tasks report outputs.

5. Optionally, mark('NAME') lines at phase boundaries (names [A-Z0-9_]+,
   chosen freely). The end line's `ph` gives each mark's time in seconds
   after START, so a phase lasts from its mark to the next.
   host=True also logs the hostname; escape=True is for marks inside a
   heredoc that another shell runs, e.g. the container. A template without
   marks records START and END only.

Minimal example (an rf-string, so the fragments and marks are interpolated;
tests/test_telemetry.py runs a copy of it):

    MY_TEMPLATE = rf'''
    {JOB_PRE}
    cd {{workdir}}
    set -e
    {mark('EXE')}
    sbn_timed my_program -o $SBN_LOCAL_BUFFER/keep/... {{cmd}}
    mv out.root {{output}}
    sbn_output "{{output}}"
    {JOB_POST}
    '''

Buffer paths come from components.local_buffer_path (keep/, copied on
success) and local_discard_path (discard/, never copied). The format file
of each invocation lists the marks of the templates in this module
(template_marks); task lines carry their own mark names either way.
"""

import pathlib
import re

# --- task telemetry -----------------------------------------------------------
#
# JOB_PRE defines, for the rest of the script:
#
#   sbn_timed CMD     run CMD and record its peak RSS
#   sbn_output PATH   record a produced file for the end line's `out`
#   $SBN_LOCAL_BUFFER node-local buffer (keep/, discard/)
#
# and mark() below writes "__MARK__NAME <epoch>" to stdout and to the task's
# scratch file ($SBN_TLM). Fragments contain no literal braces; {tlm...} and
# {rootdir} are format fields.

TELEMETRY_HELPER = str(pathlib.Path(__file__).with_name("task_telemetry.py"))

# format values that leave telemetry off (no lines written), for callers that
# do not pass any; Telemetry.task_args provides the real ones
TELEMETRY_DEFAULTS = {
    "tlm_helper": TELEMETRY_HELPER,
    "tlm_dir": "",
    "tlm": "/dev/null",
    "tlm_inv": "0",
    "tlm_wf": "0",
    "tlm_stage": "",
    "tlm_type": "",
}

MARK_PREFIX = "__MARK__"
_MARK_SCAN = re.compile(MARK_PREFIX + r"(\w+)")


def mark(name: str, host: bool = False, escape: bool = False) -> str:
    """
    One bash line marking the start of phase `name`.

    escape=True for use inside an unquoted heredoc that another shell runs
    (e.g. the container), so $(date) is evaluated there, at run time.
    "$SBN_TLM" stays unescaped on purpose: the outer shell substitutes the
    path when it builds the heredoc, so the inner shell needs no environment.
    """
    if not re.fullmatch(r"[A-Z0-9_]+", name):
        raise ValueError(f"mark names are [A-Z0-9_]+, got {name!r}")
    d = "\\$" if escape else "$"
    h = f" {d}(hostname)" if host else ""
    return f'echo "{MARK_PREFIX}{name} {d}(date +%s){h}" | tee -a "$SBN_TLM"'


def scan_marks(template: str):
    """Mark names in a template, in order of first appearance, END last."""
    seen = []
    for name in _MARK_SCAN.findall(template):
        if name not in seen:
            seen.append(name)
    if "END" in seen:
        seen.remove("END")
        seen.append("END")
    return seen


def template_marks():
    """Mark names of every job template in this module, by scanning them."""
    return {
        name: scan_marks(value)
        for name, value in sorted(globals().items())
        if name.isupper() and "TEMPLATE" in name and isinstance(value, str)
        and MARK_PREFIX in value
    }


JOB_PRE = f"""
SBN_PYTHON=$(command -v python3 || command -v python)
export SBN_PYTHON SBN_TLM_HELPER="{{tlm_helper}}" SBN_TELEMETRY_DIR="{{tlm_dir}}"
export SBN_TLM="{{tlm}}" SBN_INV="{{tlm_inv}}" SBN_WF="{{tlm_wf}}"
export SBN_STAGE="{{tlm_stage}}" SBN_TYPE="{{tlm_type}}"
mkdir -p "$(dirname "$SBN_TLM")" && : > "$SBN_TLM"
sbn_output() ( echo "__OUT__ $1" >> "$SBN_TLM" )
sbn_timed() ( "$SBN_PYTHON" "$SBN_TLM_HELPER" timed "$@" )
sbn_exit() (
    {mark('END', host=True)}
    "$SBN_PYTHON" "$SBN_TLM_HELPER" end "$1"
    if [ -n "$SBN_LOCAL_BUFFER" ]; then rm -rf "$SBN_LOCAL_BUFFER"; fi
)
{mark('START', host=True)}
"$SBN_PYTHON" "$SBN_TLM_HELPER" start
trap 'sbn_exit $?' EXIT
# a signal (PBS sends SIGTERM at walltime) exits with 128+N, so the EXIT trap
# records the kill rather than the status of the last command that finished
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM
export SBN_LOCAL_BUFFER=$(mktemp -d /tmp/sbn_local_buffer.XXXXXX)
echo "Job starting!"
pwd
date
hostname
"""


# Copies the node-local buffer's keep/ tree into the output root. Not guarded
# with || true: if the copy fails, so does the task, and parsl retries it
# rather than recording outputs that never arrived. The exit_code test covers
# templates that record a failure and carry on to the end.
JOB_POST = r"""
if [ "${{exit_code:-0}}" -eq 0 ] && [ -d "$SBN_LOCAL_BUFFER/keep" ]; then
    cp -a "$SBN_LOCAL_BUFFER/keep/." "{rootdir}/"
fi
echo "Job finishing!"
date
echo "\nJob finished in: $(pwd)"
echo "Available files:"
ls
hostname
"""

# pick the CUDA device with the lowest memory utilization by assigning it to
# CUDA_VISIBLE_DEVICES environment variable
# note: ties broken randomly
NVIDIA_BEST_CUDA = r"""
nvidia-smi
BESTCUDA=$(python3 -c 'import gpustat;import numpy as np;stats=gpustat.GPUStatCollection.new_query();memory=np.array([gpu.memory_used for gpu in stats.gpus]);print(np.random.choice(np.flatnonzero(memory == memory.min())))')
export CUDA_VISIBLE_DEVICES=$BESTCUDA
echo GPU Selected
echo $CUDA_VISIBLE_DEVICES
"""

CONTAINER_INIT = r"""
host=$(hostname -d | sed 's/.*\.\(.*\)\.alcf\.anl\.gov/\1/g')
if [ $host == "polaris" ]; then
    export MNT_ARG="-B /lus/grand -B /lus/eagle"
    module use /soft/spack/gcc/0.6.1/install/modulefiles/Core
fi
module load apptainer
if [ $host == "aurora" ]; then
    export MNT_ARG="-B /lus/flare/projects/neutrinoGPU/larsoft_hpc/envs -B /lus/flare/projects/neutrinoGPU/larsoft_hpc/tools -B /lus/flare/projects/neutrinoGPU/simulation_inputs_striped -B /lus/flare/projects/neutrinoGPU/icarus -B /lus/flare/projects/neutrinoGPU/twester"
    module load fuse-overlayfs
fi
"""

PROXY = r"""
export http_proxy="http://proxy.alcf.anl.gov:3128"
export https_proxy="http://proxy.alcf.anl.gov:3128"
export ftp_proxy="http://proxy.alcf.anl.gov:3128"
export no_proxy="localhost"
"""


# define a function so the job can find the full path to fcl by name
FIND_FCL = r"""
echo "Defining fcl lookup function"
echo "FHICL_FILE_PATH=$FHICL_FILE_PATH"
function find_fcl() {{
    if [ "$1" != "${{1#/}}" ]; then
        # absolute path
        echo $1
        return 0
    fi

    # relative path or filename -- look up in FHICL_FILE_PATH
    echo $(IFS=:; find $FHICL_FILE_PATH -name $(basename "${{1}}") -print -quit)
}}
"""

FIND_FCL_CONTAINER = r"""
echo "Defining fcl lookup function"
echo "FHICL_FILE_PATH=\$FHICL_FILE_PATH"
function find_fcl() {{
    if [ "\$1" != "\${{1#/}}" ]; then
        # absolute path
        echo \$1
        return 0
    fi

    # relative path or filename -- look up in FHICL_FILE_PATH
    echo \$(IFS=:; find \$FHICL_FILE_PATH -name \$(basename "\${{1}}") | head -n 1)
}}
"""

REPLACE_PKG_WITH_TMP = r"""
replace_pkg_env_vars() {{
  # Accepts one or more lower-case package names as arguments
  # e.g., replace_pkg_env_vars sbnd_data sbndcode
  for pkg in "\$@"; do
    upper_pkg=\$(echo "\$pkg" | tr '[:lower:]' '[:upper:]')
    old_pkg_var="\${{upper_pkg}}_DIR"
    new_pkg_var="/tmp/\$pkg/\${{upper_pkg}}_VERSION"

    # Get the current value of PKG_DIR and PKG_VERSION
    old_pkg_val="\${{!old_pkg_var}}"
    pkg_version_var="\${{upper_pkg}}_VERSION"
    pkg_version="\${{!pkg_version_var}}"
    new_pkg_val="/tmp/\$pkg/\$pkg_version"

    # Apply replacement to all environment variables
    while IFS='=' read -r name value; do
      # Replace all occurrences of old_pkg_val with new_pkg_val
      new_value="\${{value//\$old_pkg_val/\$new_pkg_val}}"
      [ "\$new_value" != "\$value" ] && export "\$name=\$new_value"
    done < <(env)
  done
}}
"""


# this template additionally loads sbndata and expects "input" in the form of "-s file1 -s file2 ..."
SPINE_TEMPLATE = rf"""
{JOB_PRE}
cd {{workdir}}
echo "Current directory: "
pwd
echo "Current files: "
ls

{{pre_job_hook}}
echo "Load singularity"
module use /soft/spack/gcc/0.6.1/install/modulefiles/Core
module load apptainer
set -e

# these lines replace hard-coded path in SPINE cfg files from github
# put the changes in a temporary copy
TMP_CFG={{workdir}}/tmp.cfg
cp {{config}} $TMP_CFG
sed -i "s|\(.*num_workers:\).*|\\1 {{cores_per_worker}}|g" $TMP_CFG
sed -i "s|\(.*weight_path:\).*|\\1 {{weights}}|g" $TMP_CFG
sed -i "s|\(.*cfg:\).*\(flashmatch.*\.cfg\).*|\\1 $(dirname {{config}})/\\2|g" $TMP_CFG

# use GPUs from environment, so remove this
sed -i "s|\(.*gpus:\).*||g" $TMP_CFG
echo "Config: $TMP_CFG"

{NVIDIA_BEST_CUDA}

# litify: Run on all output files
LITIFY_LIST=$(dirname {{input}})/litify_list.txt
sed "s|.*/\(.*\)\.root$|\\1_spine\.h5|g" {{input}} > $LITIFY_LIST

sbn_timed singularity run -B /lus/eagle/ -B /lus/grand/ --nv {{container}} <<EOL
    echo "Running in: "
    pwd
    export CUDA_VISIBLE_DEVICES=$CUDA_VISIBLE_DEVICES
    echo "CUDA_VISIBLE_DEVICES=\$CUDA_VISIBLE_DEVICES"
    if [ "{{opt0finder}}x" != "x" ]; then
        source {{opt0finder}}/configure.sh
        echo "using custom OpT0Finder"
        echo \$FMATCH_BASEDIR
        echo \$FMATCH_LIBDIR
    fi
    python {{exe}} -c $TMP_CFG -S {{input}} &&
    {{{{
        if [ "{{litify}}x" != "x" ]; then
            echo "running litify"
            python {{exe}} -c {{litify}} -S $LITIFY_LIST
        fi
    }}}}
EOL
echo "moving files"
if [ "{{litify}}x" != "x" ]; then
    echo "Using lite files"
    rename "_spine_spine.h5" "_spine.h5" *_spine_spine.h5
fi
mv *.h5 $(dirname {{output}}) || true
sbn_output "{{output}}"
{{post_job_hook}}
{JOB_POST}
"""


# execute a custom command
CMD_TEMPLATE_SPACK = rf"""
{JOB_PRE}
cd {{workdir}}
echo "Current directory: "
pwd
echo "Current files: "
ls
{mark('ENV', host=True)}
echo "Move fcl."

{FIND_FCL}
fhicl_from_env=$(find_fcl {{fhicl}})
if [ -f $fhicl_from_env ]; then
    cp $fhicl_from_env {{workdir}}/
else
    echo "Could not find fcl! Expect subsequent commands to fail."
fi
export LOCAL_FCL=$(basename {{fhicl}})

echo "fhicl_from_env=$fhicl_from_env"
echo "LOCAL_FCL=$LOCAL_FCL"

{mark('HOOK')}
{{pre_job_hook}}
set -e
echo "Running in: "
pwd
echo "Sourcing products area"
#setup SBNDCODE:
echo "CUDA_VISIBLE_DEVICES=$CUDA_VISIBLE_DEVICES"
export EXPERIMENT={{experiment}}
echo "Products setup!"
# get the fcls
set -e
# Add an optional input file:
export lar_cmd="{{cmd}}"
echo $lar_cmd
echo "About to run larsoft"
{mark('EXE')}
# a child bash rather than eval, so sbn_timed can measure its peak RSS;
# -e keeps eval-under-set-e behaviour (stop at the first failing command)
sbn_timed bash -ec "$lar_cmd"
set +e

{mark('CLEAN', host=True)}
echo "moving files"
echo "mv *.json $(dirname {{output}}) || true"
mv *.json $(dirname {{output}}) || true

echo "mv  *hist*root "$(dirname {{output}})/hists_$(basename {{output}})" || true"
mv  *hist*root "$(dirname {{output}})/hists_$(basename {{output}})" || true

echo "mv *.root $(dirname {{output}}) || true"
mv *.root $(dirname {{output}}) || true
sbn_output "{{output}}"
{{post_job_hook}}
{JOB_POST}
"""


CMD_TEMPLATE_CONTAINER = rf"""
{JOB_PRE}
cd {{workdir}}
echo "Current directory: "
pwd
echo "Current files: "
ls

# echo "Input file check: "
# if [ "{{input}}x" != "x" ]; then
#     if [ ! -f "{{input}}" ]; then
#         echo "Input file {{input}} not found!"
#         exit 1
#     fi
# fi

echo "Move fcl."

{mark('CONTAINER', host=True)}
echo "Load singularity"
{CONTAINER_INIT}
set -e

# spread out container starts
# sometimes containe can fail to mount with squashfuse_ll
sleep $(( $RANDOM % 30 ))
MAX_RETRIES=3
attempt=0

# set -e is on, so capture the status (|| exit_code=...) rather than let a
# failed start end the script before it can be retried
while [ $attempt -lt $MAX_RETRIES ]; do
    exit_code=0
    sbn_timed singularity run {{overlay_str}} $MNT_ARG {{container}} <<EOF || exit_code=$?
        {mark('ENV', host=True, escape=True)}
        echo "Running in: "
        pwd
        echo "Sourcing products area"
        {PROXY}
        export EXPERIMENT={{experiment}}
        if [ "{{env_file}}x" != "x" ]; then
            echo "Sourcing environment from {{env_file}}"
            source {{env_file}}
        else
            echo "Sourcing environment from {{larsoft_top}}"
            source {{larsoft_top}}/setup && setup {{software}} {{version}} -q {{qual}};
        fi
        export PATH=/lus/flare/projects/neutrinoGPU/scisoft/larsoft/gcc/v12_1_0/Linux64bit+3.10-2.17/libexec/gcc/x86_64-pc-linux-gnu/12.1.0:\$PATH

        {REPLACE_PKG_WITH_TMP}
        replace_pkg_env_vars sbndcode sbnd_data icaruscode icarus_data

        # get the fcls (still part of the ENV phase)
        FCL_LIST=\$(sed -n -e 's/.*-c\ \(.*fcl\).*/\\1/p' <( echo "{{cmd}}" ))
        echo \${{{{FCL_LIST[@]}}}}
        {FIND_FCL_CONTAINER}
        for fcl in \${{{{FCL_LIST[@]}}}}; do
            if [ -f ./\$fcl ]; then
                echo "removing local fcl \$fcl"
                rm ./\$fcl
            fi
            fhicl_from_env=\$(find_fcl \$fcl)
            echo "fhicl_from_env=\$fhicl_from_env"
            if [ -f \$fhicl_from_env ]; then
                cp \$fhicl_from_env {{workdir}}/
            else
                echo "Could not find fcl \$fcl! Expect subsequent commands to fail."
            fi
        done


        {mark('HOOK', escape=True)}
        {{pre_job_hook}}

        set -e
        echo "About to run larsoft"
        {mark('EXE', escape=True)}
        {{cmd}}
        set +e
EOF

    if [ $exit_code -eq 255 ]; then
        attempt=$((attempt + 1))

        sleep_time=$(( (2 ** attempt) * 5 + (RANDOM % 10) ))

        echo "Caught exit code 255. Retry $attempt/$MAX_RETRIES in $sleep_time s..."
        sleep $sleep_time
    else
        break
    fi
done
# a failure that was not retried, or 255 on every attempt, fails the task
if [ $exit_code -ne 0 ]; then
    exit $exit_code
fi

{mark('CLEAN', host=True)}
echo "cp *.root $(dirname {{output}}) || true"
cp *.root $(dirname {{output}}) && rm -f *.root || true

echo "cp *.json $(dirname {{output}}) || true"
cp *.json $(dirname {{output}}) && rm -f *.json || true
sbn_output "{{output}}"

{{post_job_hook}}
{JOB_POST}
"""
