#!/usr/bin/env bash
# run_benchmark_pipeline.sh — launch mooncake_benchmark_client.py processes for
# pipeline (精排/召排) scenarios on the server.
#
# Usage: run_benchmark_pipeline.sh MODE LOG_FILE [client args...]
#   MODE: generate-data | remove-keys | pipeline
#
# MODE semantics:
#   - stage modes (generate-data / remove-keys): single foreground process;
#     all extra args are passed through.
#   - pipeline: single process; --role/--client-id/--listen-port/--peers etc.
#     are passed through (writer: --client-id is the global writer id;
#     reader: --client-id is the reader index). There are NO script-level
#     flags — everything is forwarded to the client.
#
# All scenario/cluster configuration comes from env.sh (sourced here), then
# env.mooncake.sh (hand-editable mooncake store/SDK tuning defaults; same-name
# vars in env.mooncake.sh win). Python output (RESULT/META/SUMMARY + run
# narrative) is written DIRECTLY to LOG_FILE (live while the process runs);
# the C++ SDK glog stream (stderr) goes to $LOG_FILE.glog so Python-side and
# SDK-side logs never mix; ylt easylog goes to $LOG_FILE.ylt.log.

set -u
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
ENV_FILE="$SCRIPT_DIR/env.sh"

usage() { echo "usage: $0 MODE LOG_FILE [client args...]" >&2; exit 2; }

[ $# -ge 2 ] || usage
MODE=$1
LOG_FILE=$2
shift 2

case "$MODE" in
  generate-data|remove-keys|pipeline) ;;
  *) echo "[FATAL] unknown MODE: $MODE" >&2; usage ;;
esac

if [ ! -f "$ENV_FILE" ]; then
  echo "[FATAL] env.sh not found in $SCRIPT_DIR" >&2
  exit 1
fi
source "$ENV_FILE"
# Hand-editable mooncake tuning defaults (git-tracked, pushed by deploy_scripts).
# Sourced AFTER env.sh: same-name vars here override the generated env.sh.
# -f guard keeps the script working without the file (local ad-hoc runs).
# Command-line inline env (e.g. MC_YLT_LOG_PATH) still wins over both.
if [ -f "$SCRIPT_DIR/env.mooncake.sh" ]; then
  source "$SCRIPT_DIR/env.mooncake.sh" || exit 1
fi

# All logs for this instance belong in the hostPath-mounted per-pod directory
# (<host_log_root>/<run_id>/<pod>/ on the node). MC_LOG_DIR points at a
# per-process subdirectory: the SDK initializes glog from it (glog_compat), so
# the FULL glog (INFO/WARN/ERROR, rotated segments included) lands there — the
# report parses <MC_LOG_DIR>/*.INFO.* directly and does not rely on stderr.
# One subdirectory per process/size keeps rotated files and multi-size pod
# reuse from mixing. env.mooncake.sh may still override (sourced above).
export MC_LOG_DIR="${MC_LOG_DIR:-$(dirname "$LOG_FILE")/$(basename "$LOG_FILE" .log).glog.d}"
mkdir -p "$MC_LOG_DIR"

print_client_env() {
  printf '[client-env] %s POD_IP=%s NODE_NAME=%s LD_LIBRARY_PATH=%s SETUP_FABRIC_IP=%s MC_FABRIC_IP=%s MC_TCP_BIND_ADDRESS=%s MOONCAKE_LOCAL_HOSTNAME=%s SETUP_UB_DEVICE=%s MC_URMA_TRANS_MODE=%s SETUP_PROTOCOL=%s MC_LOG_DIR=%s\n' \
    "$1" \
    "${POD_IP:-<unset>}" "${NODE_NAME:-<unset>}" "${LD_LIBRARY_PATH:-<unset>}" \
    "${SETUP_FABRIC_IP:-<unset>}" "${MC_FABRIC_IP:-<unset>}" \
    "${MC_TCP_BIND_ADDRESS:-<unset>}" "${MOONCAKE_LOCAL_HOSTNAME:-<unset>}" \
    "${SETUP_UB_DEVICE:-<unset>}" \
    "${MC_URMA_TRANS_MODE:-<unset>}" "${SETUP_PROTOCOL:-<unset>}" \
    "${MC_LOG_DIR:-<unset>}"
}

PYTHON="${ORCH_VENV:-python3}"
CLIENT="$SCRIPT_DIR/mooncake_benchmark_client.py"
mkdir -p "$(dirname "$LOG_FILE")"

# Environment snapshot only for the actual benchmark run (the C++ kvtest
# runner has no such line at all); stage modes (remove-keys / generate-data /
# prepare-store) keep the console quiet.
if [ "$MODE" = "pipeline" ]; then
  print_client_env "mode=$MODE"
fi
# Three-stream separation (read / writer / client-glog): the client writes its
# Python stream (RESULT/META/SUMMARY/progress) DIRECTLY into MC_WRITER_LOG
# (dual readers additionally use MC_READER_LOG, both exported by the
# orchestrator), so the OS-level fd 1 stays dedicated to the C++ SDK glog
# stream. fd1 + fd2 (SDK glog + Python fatal tracebacks) are captured
# together into the glog file; the ylt easylog keeps its own file.
export MC_WRITER_LOG="${MC_WRITER_LOG:-$LOG_FILE}"
GLOG="${MC_GLOG_FILE:-${LOG_FILE%.log}.glog}"
MC_YLT_LOG_PATH="$LOG_FILE.ylt.log" \
"$PYTHON" "$CLIENT" --mode "$MODE" "$@" \
  > "$GLOG" 2>&1
rc=$?
# exit-code ledger: the orchestrator reads $LOG_FILE.exitrc after waiting
# for a backgrounded client — a non-zero rc must FAIL the scenario instead
# of silently reporting OK with truncated metrics
echo "$rc" > "$LOG_FILE.exitrc"
exit "$rc"
