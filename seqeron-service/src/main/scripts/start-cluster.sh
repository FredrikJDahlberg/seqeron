#!/usr/bin/env bash
# start-cluster.sh — start the single-node cluster and a co-located consumer replica.
#
# The cluster tier alone, each process to its own log file — this repo builds no product binary and
# names none (the same split start-three-node-cluster.sh makes):
#
#   1. SequencerServer  (Java, single-node Aeron Cluster, member 0, and its Replayer: serves archive
#                        replay to co-located apps over aeron:ipc; apps read the queue directly for live)
#   2. ClusterProbe follow (Java, the edge-neutral consumer replica)
#
# SEQERON_NO_CONSUMERS=1 leaves out the probe replica, for a caller that supplies its own consumer —
# it launches, waits for and stops that itself, and stop-cluster.sh sweeps it through
# SEQERON_EXTRA_PROCESSES.
#
# The cluster refuses everything before its groups are active.
# SEQERON_TOPOLOGY names a topology file to load once the member runs; without it, load one with
# clusterctl.sh load-topology, and the probe replica waits until then. Leave it out when restarting on kept state: the
# topology is part of that state, and load-topology fails once the queue no longer reaches its start.
#
# The probe keeps no snapshot, so on a member restarted after a snapshot round, whose queue no longer reaches its
# start, it exits. The member runs on without it.
#
# Ctrl-C (or kill $$ / kill -- -$$) stops all of them cleanly.
#
# Prerequisites:
#   ./gradlew uberJar                              # build the fat jar
#
# Usage:
#   ./start-cluster.sh

set -euo pipefail

_seqeron_scripts="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${_seqeron_scripts}/paths.sh"
source "${_seqeron_scripts}/seqeron-home.sh"

usage() {
    echo "Usage: $0"
}

if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    usage
    exit 0
fi

# ── Config ────────────────────────────────────────────────────────────────────

seqeron_require_jar
JAR="${SEQERON_JAR}"

JAVA_OPTS=("${SEQERON_SERVER_JAVA_OPTS[@]}")

# 1 = the caller supplies the consumer replica, so don't start the probe follower.
NO_CONSUMERS="${SEQERON_NO_CONSUMERS:-0}"

LOG_DIR="logs"
SEQ_LOG="${LOG_DIR}/sequencer.log"

# SequencerServer (member 0)'s own embedded media driver directory — matches its default when
# -Dsequencer.aeronDir isn't overridden. A consumer co-located with this member shares the directory,
# so archive/replay/ingress use aeron:ipc rather than a standalone driver.

# ── Pre-flight checks ─────────────────────────────────────────────────────────

mkdir -p "${LOG_DIR}"

# ── Launch ────────────────────────────────────────────────────────────────────

echo "[cluster.sh] Starting SequencerServer (member 0) → ${SEQ_LOG}"
java "${JAVA_OPTS[@]}" \
    -Dsequencer.memberId=0 \
    -jar "${JAR}" \
    > "${SEQ_LOG}" 2>&1 &
SEQ_PID=$!

# Give the cluster time to elect a leader and open its archive before clients connect.
echo "[cluster.sh] Waiting for cluster to become ready…"
wait_for_log "${SEQ_LOG}" "Running" 20 || {
    echo "ERROR: SequencerServer did not reach Running state after 20 s" >&2
    kill "${SEQ_PID}" 2>/dev/null
    exit 1
}
echo "[cluster.sh] SequencerServer is running"

if [[ -n "${SEQERON_TOPOLOGY:-}" ]]; then
    echo "[cluster.sh] Loading ${SEQERON_TOPOLOGY}"
    "${_seqeron_scripts}/clusterctl.sh" load-topology "${SEQERON_TOPOLOGY}" > "${LOG_DIR}/load-topology.log" 2>&1 || {
        echo "ERROR: clusterctl load-topology failed — see ${LOG_DIR}/load-topology.log" >&2
        kill "${SEQ_PID}" 2>/dev/null
        exit 1
    }
    echo "[cluster.sh] Waiting for the Replayer to start serving replay…"
    wait_for_log "${SEQ_LOG}" "serving replay" 20 ||
        echo "[cluster.sh] WARN: Replayer not serving after 20s — starting the consumer anyway" >&2
else
    echo "[cluster.sh] No SEQERON_TOPOLOGY: the cluster sequences nothing until clusterctl.sh load-topology <file>"
fi

APP_PID=""
APP_LOG="${LOG_DIR}/ClusterProbe.log"
if [[ "${NO_CONSUMERS}" != "1" ]]; then
    echo "[cluster.sh] Starting ClusterProbe follower (replica on member 0) → ${APP_LOG}"
    java "${JAVA_OPTS[@]}" -Dprobe.memberId=0 -Dprobe.clientId=1 -Dprobe.latencyStats=true \
        -cp "${JAR}" org.limitless.seqeron.tools.ClusterProbe follow > "${APP_LOG}" 2>&1 &
    APP_PID=$!
fi

ALL_PIDS=("${SEQ_PID}")
[[ -n "${APP_PID}" ]] && ALL_PIDS+=("${APP_PID}")

echo "[cluster.sh] All processes started"
echo "  SequencerServer   pid=${SEQ_PID}  log=${SEQ_LOG}"
if [[ -n "${APP_PID}" ]]; then
    echo "  ClusterProbe      pid=${APP_PID}  log=${APP_LOG}"
else
    echo "  ClusterProbe      (none — SEQERON_NO_CONSUMERS=1, the caller supplies its own)"
fi
echo "[cluster.sh] Press Ctrl-C to stop"

# ── Shutdown on Ctrl-C ────────────────────────────────────────────────────────

cleanup() {
    echo ""
    echo "[cluster.sh] Stopping…"
    kill "${ALL_PIDS[@]}" 2>/dev/null
    wait "${ALL_PIDS[@]}" 2>/dev/null
    echo "[cluster.sh] Done"
}
trap cleanup INT TERM

# ── Monitor ───────────────────────────────────────────────────────────────────
# Wait until the member exits, then stop the rest. The probe is only an observer, so its exit is reported and the
# member runs on.

wait_member() {
    while kill -0 "${SEQ_PID}" 2>/dev/null; do
        if [[ -n "${APP_PID}" ]] && ! kill -0 "${APP_PID}" 2>/dev/null; then
            echo "[cluster.sh] WARN: ClusterProbe exited — the member runs on; see ${APP_LOG}" >&2
            APP_PID=""
            ALL_PIDS=("${SEQ_PID}")
        fi
        sleep 1
    done
    echo "[cluster.sh] SequencerServer exited — shutting down"
}

wait_member
cleanup
