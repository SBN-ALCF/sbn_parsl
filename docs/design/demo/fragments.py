"""
Shell fragments for task telemetry (prototype of the templates.py additions),
plus two demo templates built from them.

The fragments contain no braces, so they can be embedded in templates that
are later run through str.format. The demo templates use @@name@@
placeholders instead of str.format, to keep the bash readable here.
"""

import re


def mark(name: str, host: bool = False, escape: bool = False) -> str:
    """One bash line marking the start of phase `name`.

    escape=True for use inside an unquoted heredoc that another shell runs
    (e.g. the container), so $(date) is evaluated there, at run time.
    "$SBN_TLM" is left unescaped on purpose: the outer shell substitutes the
    path when it builds the heredoc.
    """
    d = "\\$" if escape else "$"
    h = f" {d}(hostname)" if host else ""
    return f'echo "__MARK__{name} {d}(date +%s){h}" | tee -a "$SBN_TLM"'


# Shared start block (JOB_PRE). Defines the two template-facing helpers:
#   sbn_output PATH   record a produced file
#   sbn_timed CMD...  run CMD and record its peak RSS
JOB_START = "\n".join([
    'export SBN_TLM="@@tlm@@" SBN_INV=@@inv@@ SBN_WF=@@wf@@ SBN_STAGE="@@stage@@" SBN_TYPE="@@stype@@"',
    ': > "$SBN_TLM"',
    'sbn_output() ( echo "__OUT__ $1" >> "$SBN_TLM" )',
    'sbn_timed() ( "$SBN_PYTHON" "$SBN_TLM_HELPER" timed "$@" )',
    mark("START", host=True),
    '"$SBN_PYTHON" "$SBN_TLM_HELPER" start',
    "trap '__rc=$?; " + mark("END", host=True) + '; "$SBN_PYTHON" "$SBN_TLM_HELPER" end $__rc' + "' EXIT",
])

# stage-out shared by the LArSoft-style template: data files are recorded,
# hists files are moved but not recorded
STAGE_OUT_ROOT = """mkdir -p "@@outdir@@"
for f in *.root; do
    [ -e "$f" ] || continue
    case "$f" in
        hists_*) mv "$f" "@@outdir@@/" ;;
        *)  mv "$f" "@@outdir@@/"
            [ -e "$f.json" ] && mv "$f.json" "@@outdir@@/"
            sbn_output "@@outdir@@/$f" ;;
    esac
done"""


# Stand-in for CMD_TEMPLATE_CONTAINER: `bash <<EOF` plays `singularity run
# ... <<EOF`, so the escaped marks are exercised exactly as in a container.
CMD_TEMPLATE_CONTAINER = f"""#!/bin/bash
{JOB_START}
cd "@@workdir@@"
echo "Current directory: $(pwd)"

{mark("CONTAINER", host=True)}
echo "Load singularity (demo: plain bash stands in for the container)"
sleep $(( RANDOM % 3 ))  # start jitter, as in the real template
set -e
sbn_timed bash <<EOF
    set -e
    {mark("ENV", host=True, escape=True)}
    echo "Sourcing products area (demo)"
    sleep 1
    {mark("HOOK", escape=True)}
    @@pre_job_hook@@
    {mark("EXE", escape=True)}
    @@cmd@@
EOF
set +e

{mark("CLEAN", host=True)}
{STAGE_OUT_ROOT}
"""

# Stand-in for SPINE_TEMPLATE: no marks at all, so only START/END are recorded.
SPINE_TEMPLATE = f"""#!/bin/bash
{JOB_START}
cd "@@workdir@@"
set -e
sbn_timed @@cmd@@
set +e
mkdir -p "@@outdir@@"
for f in *.h5; do
    [ -e "$f" ] || continue
    mv "$f" "@@outdir@@/"
    sbn_output "@@outdir@@/$f"
done
"""

TEMPLATES = {
    "CMD_TEMPLATE_CONTAINER": CMD_TEMPLATE_CONTAINER,
    "SPINE_TEMPLATE": SPINE_TEMPLATE,
}

MARK_SCAN = re.compile(r"__MARK__(\w+)")


def scan_marks(template: str):
    """Mark names in a template, in order of first appearance."""
    seen = []
    for name in MARK_SCAN.findall(template):
        if name not in seen:
            seen.append(name)
    # START/END are emitted by the start block and trap; put END last
    if "END" in seen:
        seen.remove("END")
        seen.append("END")
    return seen


def render(template: str, **values) -> str:
    def repl(m):
        return str(values[m.group(1)])
    return re.sub(r"@@(\w+)@@", repl, template)
