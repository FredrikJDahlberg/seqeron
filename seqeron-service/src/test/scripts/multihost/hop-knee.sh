#!/usr/bin/env bash
# hop-knee.sh — the knee of each arm: the rate at which the whole loop saturates, found by
# stepping the rate up in short runs on one fresh cluster per ramp. Each step is a line in <results>/knee-<stamp>.txt, in
# hop-matrix.sh's format, and each ramp ends in a line
#
#   knee mode=<mode> payload=<B> repeat=<n> last_ok=<msg/s> saturated_at=<msg/s> reason=<why>
#
# A step saturates when its p99 exceeds KNEE_P99_US, when it loses a marker or fails, or when the leader moved during
# it. last_ok is the highest rate below the first saturated step; saturated_at is none when KNEE_MAX was reached first.
# Each step line ends in started=<epoch s>. Each member's driver counters are sampled every MULTIHOST_COUNTER_MS
# (default 10, 0 for none) by CounterSampler, into its counter-sampler.log in the ramp's logs, fetched when it ends, and
# each member host's dirty and writeback pages every MULTIHOST_MEMINFO_MS (default 100) into its meminfo-sampler.log.
# node.sh's sample line of each member, before and after each step, goes to <results>/knee-<stamp>.samples: its steal
# tells a step that the setting failed from one that the host did.
#
#   KNEE_START     first rate, msg/s                    (default 20000)
#   KNEE_FACTOR    percent each step raises the rate    (default 125)
#   KNEE_MAX       the last rate tried                  (default 1000000)
#   KNEE_SECONDS   length of a step; each bench drops its first 20%  (default 20)
#   KNEE_P99_US    the p99 that counts as saturated, in microseconds (default 10000)
#   KNEE_RUNS      ramps of each mode and payload       (default 2)
#   KNEE_PAYLOADS  marker lengths in bytes, space-separated (default "18 1024")
#   HOP_MODES      the modes, space-separated           (default "direct hosted-spin")
#
# A bench keeps every sample of a run, so KNEE_MAX times KNEE_SECONDS is its memory: 8 bytes a marker.
# The prerequisites and the pinning variables are hop-matrix.sh's.
#
# Usage:
#   MULTIHOST_MEMBERS=10.0.0.11,10.0.0.12,10.0.0.13 ./hop-knee.sh

set -euo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"
source "${MH_DIR}/hop-common.sh"

START="${KNEE_START:-20000}"
FACTOR="${KNEE_FACTOR:-125}"
MAX="${KNEE_MAX:-1000000}"
STEP_SECONDS="${KNEE_SECONDS:-20}"
P99_LIMIT="${KNEE_P99_US:-10000}"
RUNS="${KNEE_RUNS:-2}"
PAYLOADS="${KNEE_PAYLOADS:-18 1024}"
MODES="${HOP_MODES:-direct hosted-spin}"

if (( FACTOR <= 100 )); then
    echo "ERROR: KNEE_FACTOR must exceed 100" >&2
    exit 2
fi

mkdir -p "${MULTIHOST_RESULTS}"
RESULTS="${MULTIHOST_RESULTS}/knee-$(date -u +%Y%m%dT%H%M%SZ).txt"
SAMPLES="${RESULTS%.txt}.samples"
{
    echo "# hop-knee $(date -u +%Y-%m-%dT%H:%M:%SZ) members=${MULTIHOST_MEMBERS} seconds=${STEP_SECONDS}"
    echo "# start=${START} factor=${FACTOR}% max=${MAX} p99_limit_us=${P99_LIMIT}"
    echo "# MULTIHOST_IDLE=${MULTIHOST_IDLE:-backoff} MULTIHOST_MEMBER_OPTS=${MULTIHOST_MEMBER_OPTS:-}"
    echo "# MULTIHOST_MEMBER_CPUS=${MULTIHOST_MEMBER_CPUS:-} MULTIHOST_HOST_CPUS=${MULTIHOST_HOST_CPUS:-}" \
         "MULTIHOST_BENCH_CPUS=${MULTIHOST_BENCH_CPUS:-}"
} > "${RESULTS}"

trap cluster_down EXIT

# saturated <line> <count> — prints why the step's result line shows saturation, nothing when it does not.
saturated() {
    local line="$1" count="$2" seen p99
    if [[ "${line}" != arm=* ]]; then
        echo "failed"
        return
    fi
    seen="$(sed -n 's/.* seen=\([0-9]*\) .*/\1/p' <<< "${line}")"
    p99="$(sed -n 's/.* p99=\([0-9.]*\) .*/\1/p' <<< "${line}")"
    if [[ -z "${seen}" || -z "${p99}" ]] || (( seen < count )); then
        echo "lost-markers"
    elif awk -v p99="${p99}" -v limit="${P99_LIMIT}" 'BEGIN { exit !(p99 > limit) }'; then
        echo "p99=${p99}us"
    fi
}

for payload in ${PAYLOADS}; do
    for (( run = 1; run <= RUNS; run++ )); do
        for mode in ${MODES}; do
            mh_log "ramp ${mode} payload ${payload} run ${run}: fresh cluster"
            cluster_up "${RESOURCES}/topology-test-hosted-quiet.xml"
            block_leader="$(await_leader 60)"
            if [[ "${MULTIHOST_COUNTER_MS:-10}" != 0 ]]; then
                for id in 0 1 2; do
                    node "${MEMBERS[$id]}" counter-sampler "${id}"
                done
            fi
            for host in $(printf '%s\n' "${MEMBERS[@]}" | sort -u); do
                node "${host}" meminfo-sampler
            done
            rate="${START}"
            last_ok=none
            saturated_at=none
            reason=none
            while (( rate <= MAX )); do
                count=$(( rate * STEP_SECONDS ))
                current="$(leader)" || current=none
                if [[ "${current}" != "${block_leader}" ]]; then
                    saturated_at="${rate}"
                    reason=leader-moved
                    break
                fi
                mh_log "${mode} payload ${payload} run ${run}: ${rate} msg/s (${count} markers)"
                step="rate${rate}-repeat${run}-${mode}-payload${payload}"
                sample_members "${step}" before
                started="$(date +%s)"
                line="$(run_mode "${mode}" "${block_leader}" "${rate}" "${count}" "${payload}")"
                sample_members "${step}" after
                echo "mode=${mode} repeat=${run} leader=${block_leader} ${line} started=${started}" | tee -a "${RESULTS}"
                reason="$(saturated "${line}" "${count}")"
                if [[ -n "${reason}" ]]; then
                    saturated_at="${rate}"
                    break
                fi
                last_ok="${rate}"
                reason=none
                rate=$(( rate * FACTOR / 100 ))
            done
            echo "knee mode=${mode} payload=${payload} repeat=${run} last_ok=${last_ok}" \
                 "saturated_at=${saturated_at} reason=${reason}" | tee -a "${RESULTS}"
            cluster_down
        done
    done
done
trap - EXIT

mh_log "results in ${RESULTS}"
