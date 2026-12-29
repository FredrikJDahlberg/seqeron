#!/usr/bin/env bash
# network-settings.sh — latency and top rate with the members' network settings changed, for the proposal in
# doc/records/plans/network-settings.md. Each round runs every setting in turn, each on fresh clusters, so a socket
# opened under one setting is never measured under another:
#
#   default   the hosts' interrupt delay as it was at the first run, no busy polling
#   irq       no interrupt delay
#   poll      no interrupt delay, and busy polling (net.core.busy_read and net.core.busy_poll at 50)
#
# The results are hop-matrix.sh's and hop-knee.sh's, under <results>/<setting>/round<n>/. The members' settings are put
# back to default at the end. Linux members only, with passwordless sudo.
#
#   NET_SETTINGS       the settings, space-separated             (default "default irq poll")
#   NET_ROUNDS         latency rounds                            (default 3)
#   NET_KNEE_SETTINGS  the settings for the top rate             (default "default poll")
#   NET_KNEE_ROUNDS    rounds of one ramp a setting, 0 for none  (default 5)
#   HOP_*, KNEE_*, MULTIHOST_*   as for hop-matrix.sh and hop-knee.sh
#
# Usage:
#   MULTIHOST_MEMBERS=10.0.0.11,10.0.0.12,10.0.0.13 ./network-settings.sh

set -euo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"

BASE_RESULTS="${MULTIHOST_RESULTS}"

# Runs on a member. The interface's own settings are kept in /run, which a reboot clears along with the changes.
# shellcheck disable=SC2016 # expanded on the member
APPLY='set -eu
interface="$(ip -o route show default | awk "{print \$5; exit}")"
saved=/run/seqeron-coalescing
[ -s "$saved" ] || ethtool -c "$interface" | sudo tee "$saved" > /dev/null
value() { awk -v key="$1" "index(\$0, key) == 1 {sub(key, \"\"); print \$1; exit}" "$saved"; }
case "$1" in
    default) adaptive="$(value "Adaptive RX:")" rx="$(value "rx-usecs:")" tx="$(value "tx-usecs:")" busy=0 ;;
    irq) adaptive=off rx=0 tx=0 busy=0 ;;
    poll) adaptive=off rx=0 tx=0 busy=50 ;;
    *) echo "unknown setting $1" >&2; exit 2 ;;
esac
# ethtool fails when nothing changes, so what holds is read back instead.
sudo ethtool -C "$interface" adaptive-rx "$adaptive" 2> /dev/null || true
[ "$adaptive" = on ] || sudo ethtool -C "$interface" rx-usecs "$rx" 2> /dev/null || true
sudo ethtool -C "$interface" tx-usecs "$tx" 2> /dev/null || true
sudo sysctl -q -w net.core.busy_read="$busy" net.core.busy_poll="$busy"
now="$(ethtool -c "$interface" | awk "/^Adaptive RX:/ {a=\$3} /^rx-usecs:/ {r=\$2} /^tx-usecs:/ {t=\$2}
    END {print a, r, t}")"
set -- $now
[ "$1" = "$adaptive" ] && [ "$3" = "$tx" ] && { [ "$1" = on ] || [ "$2" = "$rx" ]; } ||
    { echo "the interface did not take the setting: $now" >&2; exit 1; }
echo "$(hostname) $interface adaptive-rx=$1 rx-usecs=$2 tx-usecs=$3 busy_read=$(sysctl -n net.core.busy_read)" \
    "busy_poll=$(sysctl -n net.core.busy_poll)"'

# apply <setting> — on every member, printing what then holds.
apply() {
    local host
    for host in $(printf '%s\n' "${MEMBERS[@]}" | sort -u); do
        ${MULTIHOST_SSH} "${host}" "bash -c $(printf '%q' "${APPLY}") apply $1" < /dev/null
    done
}

# run <setting> <round> <script> — a driver under a setting.
run() {
    local setting="$1" round="$2" script="$3"
    export MULTIHOST_RESULTS="${BASE_RESULTS}/${setting}/round${round}"
    mkdir -p "${MULTIHOST_RESULTS}"
    mh_log "== ${setting}, round ${round}, ${script}"
    apply "${setting}" | tee -a "${MULTIHOST_RESULTS}/settings.txt"
    "${MH_DIR}/${script}"
}

trap 'apply default' EXIT

for (( round = 1; round <= ${NET_ROUNDS:-3}; round++ )); do
    for setting in ${NET_SETTINGS:-default irq poll}; do
        run "${setting}" "${round}" hop-matrix.sh
    done
done
for (( round = 1; round <= ${NET_KNEE_ROUNDS:-5}; round++ )); do
    for setting in ${NET_KNEE_SETTINGS:-default poll}; do
        run "${setting}" "${round}" hop-knee.sh
    done
done
mh_log "results in ${BASE_RESULTS}"
