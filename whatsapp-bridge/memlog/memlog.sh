#!/bin/sh
# Memory sampler for whatsapp-bridge (set up 2026-10-09 after the Oct 7-8 OOM freeze).
#
# Runs every 2 minutes via whatsapp-bridge-memlog.timer (symlinked into
# ~/.config/systemd/user/). See README.md next to this file, and
# ../MEMORY_FREEZE_INCIDENT_2026-10-07.md for the full incident report.
#
#   data/bridge.csv : this service's cgroup memory + host MemAvailable/SwapFree
#   data/top.txt    : top-8 RSS processes, every 10 min
#
# Stop: systemctl --user disable --now whatsapp-bridge-memlog.timer

DIR="$(cd "$(dirname "$0")" && pwd)/data"
CG=/sys/fs/cgroup/user.slice/user-1000.slice/user@1000.service/app.slice/whatsapp-bridge.service
CSV="$DIR/bridge.csv"
TOP="$DIR/top.txt"

mkdir -p "$DIR"
[ -f "$CSV" ] || echo "epoch,iso,bridge_pid,bridge_mem_b,bridge_swap_b,bridge_peak_b,mem_avail_kb,swap_free_kb" > "$CSV"

pid=$(head -n1 "$CG/cgroup.procs" 2>/dev/null)
cur=$(cat "$CG/memory.current" 2>/dev/null)
swp=$(cat "$CG/memory.swap.current" 2>/dev/null)
pk=$(cat "$CG/memory.peak" 2>/dev/null)
avail=$(awk '/^MemAvailable:/{print $2}' /proc/meminfo)
sfree=$(awk '/^SwapFree:/{print $2}' /proc/meminfo)

echo "$(date +%s),$(date -Is),${pid:-NA},${cur:-NA},${swp:-NA},${pk:-NA},${avail:-NA},${sfree:-NA}" >> "$CSV"

case "$(date +%M)" in
  00|10|20|30|40|50)
    {
      echo "=== $(date -Is) ==="
      ps -eo pid,rss,pcpu,etime,args --sort=-rss --no-headers | head -8 | cut -c1-140
    } >> "$TOP"
    ;;
esac
