# Memory-freeze incident — 2026-10-07 → 2026-10-08

**Summary.** The host (8 GB Raspberry Pi 5) was functionally offline for ~20 hours —
but it never went down: RAM **and** both swapfiles were fully consumed, and the machine
thrashed in a coma until the kernel OOM killer fired. The service killed to free memory
was this bridge (the single largest consumer). Recovery happened with **no reboot**.
Root cause is cumulative memory saturation of the whole stack, with the bridge's growth
the largest sustained contributor.

> **Update 2026-10-09 — bridge root cause found and fixed (§9).** The bridge's growth was
> **C heap from ONNX Runtime**: `embedding.go` created one ORT session (a full model copy,
> ~130–200 MB each) per sequence-length bucket, up to 12. It was not a Go leak and not
> holdback. §3 and §7 below are kept as written at the time. §9 corrects them.

---

## 1. What happened (timeline)

All times `-03`. Logs: host journal + `journalctl --user -u whatsapp-bridge`.

### Oct 7 — the slide

| Time | Event |
|---|---|
| 12:25 | Host boots; bridge starts (~PID 2483) |
| all day | Busy but nominal — 0 events meeting the ≥30 s stall threshold until the evening |
| 18:00 | Handlers >20 s jump to 8 in the hour (baseline: ~0–1/h). First anomaly |
| 20:31:16–27 | WhatsDoing scanner (separate project) provider cascade: `deepseek` fails → 4 stacked retries → local `bruno-mint` LLM unreachable → fallback **spawns 2× bundled Claude Code CLI node subprocesses** |
| **20:31:24** | **First ≥30 s bridge stall of the day** (the stuck message started ~20:30:54) |
| 21:02:25–33 | Scanner cascade #2 (same pattern, 2 more Claude CLI spawns); both die 21:04:26 `Control request timeout: initialize` |
| 21:00–21:13 | Collapse: 24 stall warnings in the hour; handlers reach 52 s → **4 m 49 s**; message queue effectively stuck from ~21:05 (last stored message 21:07:15; last log line 21:13:47) |
| 21:13:42 | journald stops making progress (3-min watchdog → killed 21:16:42, restarted 21:17:05) |
| 21:26 onward | Exim 30-min queue runs become late: +52 s → +7 min → +11 min → +12 min; last run Oct 8 00:08 |

### Oct 8 — the coma

| Time | Event |
|---|---|
| 00:01–00:47 | RT starvation spam (`rtkit: canary thread starving`, ~40 s apart) |
| 00:56:48 | Last systemd job completes (`dpkg-db-backup`) |
| 03:58:19 | `nanoclaw-backup` starts → hangs mid-run. **Then total journal silence** |
| **23:50:32** | **OOM killer fires** (swap 99.96% full, 816 kB free of 2.2 GiB; every zone `all_unreclaimable`). Kills bridge PID 2483 |

### 23:50:32–23:55 — thaw (backlog drains instantly, no reboot)

- 23:50:32.9 — NetworkManager re-runs DHCP on eth0 → same IP `192.168.68.107`
- 23:50:35 — tailscaled watchdog-restarted (was stuck; 24 min CPU consumed)
- 23:50:38 — systemd restarts the bridge (back online in ~10 s, re-index skipped)
- 23:50:44 / 23:50:55 → 23:51:24 — the overdue `unattended-upgrade` runs (python3.11, systemd 252.39-1~deb12u2)
- 23:50:34 → 23:55:24 — the hung `nanoclaw-backup` resumes and finishes (503 MB, 2m08s CPU)
- 23:55 — `phpsessionclean`, overdue since the morning, finally finishes — **5m37s CPU for a job that takes seconds**

## 2. The bridge at the moment of the kill

From the kernel OOM task dump (`journalctl -k`):

| Metric | Value |
|---|---|
| process | `whatsapp-bridge` PID 2483, uptime ≈ 35.4 h |
| total-vm | 5.56 GiB |
| anon RSS | **≈ 1.21 GiB** |
| swapped | **≈ 1.26 GiB** (82 656 × 16 KiB pages) |
| total footprint | **≈ 2.5 GiB** — the largest single consumer on the box |
| oom_score_adj | 200 (systemd user-service default — kernel picks it first) |
| CPU consumed | 2 h 05 m (heavy workload, mostly embeddings/transcription) |
| runner-up | `nanoclaw` node ≈ 690 MiB RSS |

## 3. Bridge memory shape (what we know)

No historical RSS curve exists — the host had **no** `sar`/`sysstat`/`atop`/monitoring
(verified). Measurements since:

- Fresh instance (Oct 9, post-reboot): **569 MiB at +26 min → ~995 MiB within ~40 min**
  (a burst of ≈ +425 MiB), then flat. Previous instance: ~990 MiB at 1.5 h.
- End-state growth implies **~45 MiB/h drift** after the initial ramp (2.5 GiB at 35 h).
- Pattern is **bursty steps**, not a smooth leak — the bursts are the thing to catch.

## 4. Structured correlation at onset (Oct 7)

- Baseline (Oct 2–6, healthy, 3.9 d): **5** stalls ≥30 s total; worst handler 28.9 s; 28 reconnects.
- Oct 7: 27 stalls ≥30 s, **all but one between 20:31 and 21:59**; message volume that
  evening was normal (~30 msgs/h); voice-note activity low (14 log mentions, mostly noon).
- The two bridge stall onsets cluster to the minute with the WhatsDoing provider-fallback
  cascades (which spawn several-hundred-MB local Claude CLI processes on an 8 GB box).
  Correlation is tight but **not proof** — the memlog CSV + journal will disambiguate next time.

## 5. Ruled out

- **Reboot/power-down**: continuous uptime Oct 7 12:25 → (no boot entries).
- **Undervoltage/thermal**: `vcgencmd get_throttled` = `0x0` (sticky flags — never an event).
- **Ethernet link**: `macb` link up continuously; zero link flaps.
- **IPv6**: a red herring — IPv4 and IPv6 died together because *all userland was frozen*.
- **Disk/IO**: no I/O errors, no USB resets (root = NVMe in Realtek RTL9210 enclosure).

## 6. Fixes applied 2026-10-09 (host level)

1. **Memory cgroup + PSI enabled** — `cgroup_enable=memory psi=1` appended to
   `/boot/firmware/cmdline.txt`. Background: the stock RPi kernel bakes
   `cgroup_disable=memory` into `/chosen/bootargs` of `bcm2712-rpi-5-b.dtb`; the rpi kernel
   lets a later `cgroup_enable=memory` override it (cmdline order decides), and the
   firmware appends cmdline.txt last. `/proc/cmdline` still *shows* the disable — normal.
   Verified: `/sys/fs/cgroup/cgroup.controllers` = `cpuset cpu io memory pids`, PSI live.
2. **This service capped** — user drop-in `~/.config/systemd/user/whatsapp-bridge.service.d/memory.conf`:
   `MemoryHigh=1536M`, `MemoryMax=2G`, `MemorySwapMax=1G`. Hitting the cap kills only the
   bridge (cgroup OOM) and systemd restarts it (~15 s, re-index skipped).
3. **earlyoom** installed (Debian defaults, `-r 3600`): SIGTERM at ≤10% mem+swap, SIGKILL at
   ≤5%. Host-wide backstop for *any* runaway (tested with `tail /dev/zero`).
4. **memlog sampler** — `memlog/` samples the service cgroup + host memory every 2 min
   (see `memlog/README.md`). This is the missing history, going forward.

## 7. Open leads for the code hunt

1. **`holdback.go` — prime suspect.** Voice notes are *held in memory until transcribed*
   (30-min release windows; `rehold` re-parks them at startup; `ClientRegistry.disconnectedAt`
   also in memory). When transcription stalls (CPU/memory pressure), holds accumulate →
   more memory → worse stalling. Check for an unbounded/lagging hold queue and whether
   held payloads (media bytes?) are retained, not just references.
2. **bleve index growth** (`store/messages.bleve`): 42 118 docs at last startup, grows with
   every message. Profile its RAM share (mmap/page-cache counts toward cgroup
   `memory.current`) — compare `memory.current` growth with doc count.
3. **Commit `b5c5001`** (2026-10-03, "Store broadcast-list messages in the sender's DM chat")
   + `78ec4c5` (2026-09-24, holdback). The running binary was built Oct 3 23:07 — **Oct 7 was
   essentially its first long run, and it ended in the freeze**. Diff these.
4. **Instrument the Go heap**: add `net/http/pprof` (localhost) and diff
   `go tool pprof http://localhost:PORT/debug/pprof/heap` snapshots an hour apart —
   the growing allocation type is the leak. (CGO/C allocations won't show; cross-check
   with the memlog CSV.)
5. **Co-trigger (WhatsDoing, separate project)**: the scanner's provider fallback spawned
   multiple bundled Claude Code CLI node subprocesses that hung at initialize. Cap
   concurrency at 1, add a circuit breaker, avoid retry-stacking under pressure.

## 8. How to observe going forward

```sh
# live curve (bytes)
column -s, -t < ~/git/whatsapp-mcp/whatsapp-bridge/memlog/data/bridge.csv | tail -30

# bridge events to correlate with: stalls, reconnects, restarts, cap kills
journalctl --user -u whatsapp-bridge -f

# host-wide pressure
journalctl -u earlyoom -f
```

When the 2 GiB cap fires (expected within days at the current rate — the bridge sits at
~1 GiB within its first hour), you get a clean leak→kill sample: CSV curve + pid change +
`A process of this unit has been killed by the OOM killer` in the unit log.

## 9. Root cause (found 2026-10-09)

**Live evidence.** The instance started 09:29 on Oct 9 was already at **1.53 GiB RAM (at
`MemoryHigh`) + 1.0 GiB swap (at `MemorySwapMax`)** by 12:45. That is 3 h to the size that
took 35 h before the incident. It was being throttled, with `Node handling took 14.2s`
warnings, the same symptom as the Oct 7 evening. `/proc/PID/smaps` split the ~2.2 GB of
anonymous memory into **~90 MB in Go arenas and ~2.1 GB of C allocations** (glibc arenas
plus 15 anonymous mappings of 90–320 MB each).

**Cause.** `Embedder.getSession` cached one fixed-shape `ort.AdvancedSession` per
`seqLenBuckets` entry (16…256, 12 of them). Each ORT session loads and optimizes its own
copy of `model_qint8_arm64.onnx` (113 MB). A new bucket is first hit when a message or
search query tokenizes to that padded length. Reproduced offline with `TestEmbedderMemory`
on the old code:

| | rss+swap |
|---|---|
| model loaded | 152 MB |
| after bucket 16 → 256 (one text each) | 289 → 416 → 538 → … → **1 965 MB** |
| + 100 mixed batches | 2 061 MB |

**Corrections to §3/§7.**
- The growth is not a "~45 MiB/h drift". It is **step-to-plateau**: one step per first-seen
  bucket. How fast the ceiling arrives depends on how soon long texts show up (hours to
  days). This also explains the "+425 MiB burst" on Oct 9 (about 2–3 sessions).
- `holdback.go` is cleared. The entire Go heap was ~90 MB.
- Lead #4 (Go pprof) would have shown nothing. The memory was native, so `smaps` was the tool.
- The cgroup cap works, but at `MemoryHigh` it throttles the bridge into multi-second
  stalls. That was the right trade-off as a guardrail, but it is not a fix.
- Oct 7 evening: the bridge was probably already near this plateau. The WhatsDoing CLI
  spawns (§4) were the extra load that tipped the host over. Both contributed.

**Fix** (`embedding.go`, `memstats.go`):
1. One `ort.DynamicAdvancedSession` for all shapes, with the CPU arena and mem-pattern
   cache disabled. Old code: 1 965 MB after all buckets. New code: ~330 MB. Vectors are
   unchanged (cosine ≥ 0.9999 vs old code), so no reindex was needed.
2. A second, smaller effect showed up once the arena was off: glibc's dynamic mmap
   threshold let freed multi-MB ORT buffers fragment across per-thread arenas (550–935 MB
   swing over 300 batches). Pinning `M_MMAP_THRESHOLD=128K` and `M_ARENA_MAX=2` via
   `mallopt` at startup makes it **flat at ~260 MB**.
3. Observability: `Embedding: first batch at seqLen=… mem=…` once per bucket, a
   `Memory: anon=… go_sys=… go_heap=… c≈…` (anon = RssAnon+VmSwap; file-mapped cache excluded) log line every 10 min, and opt-in
   `PPROF_ADDR` for Go heap profiles.

Expected steady state after deploying: roughly 400–600 MB for the whole service
(embedder ~260 MB, plus bleve/FAISS, SQLite page cache and whisper-cli while it
transcribes). That is well under `MemoryHigh`.

Side note: the memlog CSV has a gap from 10:14 to 12:21 on Oct 9 (the timer did not fire
or the script failed during that window). Worth a check if it happens again.
