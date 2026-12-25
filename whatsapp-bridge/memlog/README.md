# memlog — whatsapp-bridge memory sampler

2-minute sampler for debugging the bridge's memory growth (the Oct 7-8 OOM freeze).
Created 2026-10-09. Context and full analysis: **[../MEMORY_FREEZE_INCIDENT_2026-10-07.md](../MEMORY_FREEZE_INCIDENT_2026-10-07.md)**.

## Files

| File | Purpose |
|---|---|
| `memlog.sh` | the sampler (run by the timer; safe to run manually anytime) |
| `whatsapp-bridge-memlog.service` / `.timer` | systemd user units — **symlinked** into `~/.config/systemd/user/` |
| `data/bridge.csv` | git-ignored output: one row per 2 min |
| `data/top.txt` | git-ignored output: top-8 RSS processes every 10 min |

## Data schema (`data/bridge.csv`)

`epoch,iso,bridge_pid,bridge_mem_b,bridge_swap_b,bridge_peak_b,mem_avail_kb,swap_free_kb`

- `bridge_*` columns are in **bytes**, from the service's cgroup (`memory.current`,
  `memory.swap.current`, `memory.peak`); `mem_avail_kb`/`swap_free_kb` are host-wide kB.
- A **change in `bridge_pid`** (or `NA` rows) means the service restarted — e.g. the
  `MemoryMax=2G` cap firing (cgroup OOM → systemd restarts it) or its 3h-idle self-exit.
- Quick view: `column -s, -t < data/bridge.csv | tail -30`

## Management (no sudo needed)

Units live in this folder and are symlinked into `~/.config/systemd/user/`. After editing
them here: re-link if new files, then `systemctl --user daemon-reload`.

```sh
# enable / start
systemctl --user enable --now whatsapp-bridge-memlog.timer

# check
systemctl --user list-timers whatsapp-bridge-memlog.timer
systemctl --user status whatsapp-bridge-memlog.service

# disable
systemctl --user disable --now whatsapp-bridge-memlog.timer
```

## For Claude sessions investigating memory growth

1. Read the incident report first (link above) — it has the full timeline, the
   end-state numbers, and the open leads (holdback.go, bleve index, commit `b5c5001`).
2. Cross the CSV against the bridge's own log:
   `journalctl --user -u whatsapp-bridge --since <t0>` — align stalls/restarts
   (`taking long` warnings, `Successfully authenticated` reconnects) with the memory curve.
3. The service runs capped: `MemoryHigh=1.5G`, `MemoryMax=2G`, `MemorySwapMax=1G`
   (user drop-in `~/.config/systemd/user/whatsapp-bridge.service.d/memory.conf`), so when
   `bridge_mem_b` approaches 2 GiB an automatic kill+restart is expected — that event
   gives a clean leak→cap sample (look for `A process of this unit has been killed by the
   OOM killer` / `Scheduled restart job` in `journalctl --user -u whatsapp-bridge`).
4. True peaks need the curve: `memory.peak` resets on every service restart.
