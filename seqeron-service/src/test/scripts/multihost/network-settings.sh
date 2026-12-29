#!/usr/bin/env bash
# network-settings.sh — latency and top rate with the members' network settings changed, for the proposal in
# doc/records/plans/network-settings.md. Each round runs every setting in turn, each on fresh clusters, so a socket
# opened under one setting is never measured under another:
#
#   default   the hosts' interrupt delay as it was at the first run, no busy polling
#   irq       no interrupt delay
#   poll      no interrupt delay, and busy polling (net.core.busy_read and net.core.busy_poll at 50)
#   short     a fixed delay of NET_SHORT_USECS, and busy polling
#
# The results are hop-matrix.sh's and hop-knee.sh's, under <results>/<setting>/round<n>/, where settings.txt has what
# held on each member and interrupts.txt how many interrupts each CPU took from the interface during the run. The
# members' settings are put back at the end. Linux members only, with passwordless sudo.
#
#   NET_SETTINGS       the settings, space-separated             (default "default irq poll")
#   NET_ROUNDS         latency rounds                            (default 3)
#   NET_IRQ_CPUS       CPUs for the interface's interrupts, space-separated: stops irqbalance, which would move them,
#                      and gives each CPU its share       (default none: they are left as they are)
#   NET_SHORT_USECS    the delay of short, microseconds   (default 10)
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
irqs() { awk -v name="$interface" "\$0 ~ name {sub(\":\", \"\", \$1); print \$1}" /proc/interrupts; }
value() { awk -v key="$1" "index(\$0, key) == 1 {sub(key, \"\"); print \$1; exit}" "$saved"; }
case "$1" in
    default) adaptive="$(value "Adaptive RX:")" rx="$(value "rx-usecs:")" tx="$(value "tx-usecs:")" busy=0 ;;
    irq) adaptive=off rx=0 tx=0 busy=0 ;;
    poll) adaptive=off rx=0 tx=0 busy=50 ;;
    short) adaptive=off rx="$2" tx="$2" busy=50 ;;
    *) echo "unknown setting $1" >&2; exit 2 ;;
esac
cpus="$3"
if [ "$cpus" = restore ]; then
    sudo systemctl start irqbalance
elif [ -n "$cpus" ]; then
    sudo systemctl stop irqbalance
    set -- $cpus
    for irq in $(irqs); do
        echo "$1" | sudo tee "/proc/irq/$irq/smp_affinity_list" > /dev/null
        set -- "$@" "$1"
        shift
    done
fi
# ethtool fails when nothing changes, so what holds is read back instead. The delay is set with adaptive off, as it is
# also where the adaptive one starts.
sudo ethtool -C "$interface" adaptive-rx off 2> /dev/null || true
sudo ethtool -C "$interface" rx-usecs "$rx" 2> /dev/null || true
sudo ethtool -C "$interface" tx-usecs "$tx" 2> /dev/null || true
sudo ethtool -C "$interface" adaptive-rx "$adaptive" 2> /dev/null || true
sudo sysctl -q -w net.core.busy_read="$busy" net.core.busy_poll="$busy"
now="$(ethtool -c "$interface" | awk "/^Adaptive RX:/ {a=\$3} /^rx-usecs:/ {r=\$2} /^tx-usecs:/ {t=\$2}
    END {print a, r, t}")"
set -- $now
[ "$1" = "$adaptive" ] && [ "$2" = "$rx" ] && [ "$3" = "$tx" ] ||
    { echo "the interface did not take the setting: $now" >&2; exit 1; }
echo "$(hostname) $interface adaptive-rx=$1 rx-usecs=$2 tx-usecs=$3 busy_read=$(sysctl -n net.core.busy_read)" \
    "busy_poll=$(sysctl -n net.core.busy_poll) irqbalance=$(systemctl is-active irqbalance || true)" \
    "irq_cpus=$(for irq in $(irqs); do cat "/proc/irq/$irq/smp_affinity_list"; done | sort -n | uniq | xargs)"'

# Runs on a member: the interface's interrupts so far, a total for each CPU in order.
# shellcheck disable=SC2016 # expanded on the member
COUNT='interface="$(ip -o route show default | awk "{print \$5; exit}")"
awk -v name="$interface" "NR == 1 {n = NF} \$0 ~ name {for (i = 1; i <= n; i++) total[i] += \$(i + 1)}
    END {for (i = 1; i <= n; i++) printf \"%d \", total[i]; print \"\"}" /proc/interrupts'

# apply <setting> [irq-cpus] — on every member, printing what then holds.
apply() {
    local host cpus="${2-${NET_IRQ_CPUS:-}}"
    for host in $(printf '%s\n' "${MEMBERS[@]}" | sort -u); do
        ${MULTIHOST_SSH} "${host}" \
            "bash -c $(printf '%q' "${APPLY}") apply $1 ${NET_SHORT_USECS:-10} $(printf '%q' "${cpus}")" < /dev/null
    done
}

# count — each member's interrupts so far, a line a member: its address, then a total for each CPU.
count() {
    local host
    for host in $(printf '%s\n' "${MEMBERS[@]}" | sort -u); do
        echo "${host} $(${MULTIHOST_SSH} "${host}" "bash -c $(printf '%q' "${COUNT}")" < /dev/null)"
    done
}

# put_back — the members as they were found.
put_back() {
    if [[ -n "${NET_IRQ_CPUS:-}" ]]; then
        apply default restore
    else
        apply default
    fi
}

# run <setting> <round> <script> — a driver under a setting.
run() {
    local setting="$1" round="$2" script="$3" before
    export MULTIHOST_RESULTS="${BASE_RESULTS}/${setting}/round${round}"
    mkdir -p "${MULTIHOST_RESULTS}"
    mh_log "== ${setting}, round ${round}, ${script}"
    apply "${setting}" | tee -a "${MULTIHOST_RESULTS}/settings.txt"
    before="$(count)"
    "${MH_DIR}/${script}"
    # Both lists have a member a line, so the columns of the second half are the counts after the run.
    paste -d ' ' <(echo "${before}") <(count) | awk -v script="${script}" '{
        half = NF / 2
        printf "%s %s", script, $1
        for (i = 2; i <= half; i++) printf " cpu%d=%d", i - 2, $(i + half) - $i
        print ""
    }' | tee -a "${MULTIHOST_RESULTS}/interrupts.txt"
}

trap put_back EXIT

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
