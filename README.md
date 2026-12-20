# FastKV

**A fast, low-RAM, tiered key-value store built from scratch in C++20, Rust, and Go.**

Uses all CPU cores. Keeps values on SSD. Beats Redis on speed, latency, and RAM.

---

## Redis vs Go vs Rust vs C++20 (At a Glance)

*Same architecture across Go, Rust, and C++20. Tested with 5M users (`2.0 GB` data) on a `4`-core, `7.8 GiB` RAM VPS.*

| Metric | Redis `6.0.16` | **Go** | **Rust** | **C++20** |
|---|---:|---:|---:|---:|
| **Peak Reads** (`P=32`) | `173.7k` | `778.4k` | `426.3k` | **`923.8k`** |
| **Peak Writes** (`P=32`) | `238.1k` | **`871.7k`** | `543.2k` | `609.2k` |
| **Seed `5M` Keys** | `31.7s` | **`7.4s`** | `9.0s` | `7.7s` |
| **Zipf 80/20** (`P=16`) | `162.5k` | `521.6k` | **`580.3k`** | `532.7k` |
| **1,000 Clients** (`P=1`) | `27.7k` (`116 ms`) | `63.7k` (`57 ms`) | `53.9k` (`109 ms`) | **`84.1k` (`44 ms`)** |
| **2,000 Clients** (`P=1`) | `30.7k` (`125 ms`) | `46.0k` (`85 ms`) | **`65.0k` (`85 ms`)** | `54.0k` (`187 ms`) |
| **16 KB Reads** (`c=100`) | `15.0k` | `29.0k` | `35.3k` | **`67.1k`** |
| **Heap RAM (`5M` Keys)** | `2,428 MB` | `404.6 MB` | `202.9 MB` | **`191.5 MB`** |
| **Heap RAM (`10M` Keys)** | `~4.85 GB`* | `377.1 MB` | `298.2 MB` | **`297.0 MB`** |
| **Binary Size** | — | `3.2 MB` | `441 KB` | **`38 KB`** |

*\*Estimated on Redis; risks OOM on `7.8 GiB` RAM / `0 B` swap.*

- **C++20:** Fastest overall, lowest RAM, tiniest binary (`38 KB`).
- **Rust:** Best at extreme connections (`2,000` clients) and pipelined Zipf (`P=16`), near-C++ RAM, memory-safe.
- **Go:** Fastest writes (`P=32`) and `5M` seed, easiest to write, still **3–4.5× faster** than Redis.

---

## Quick Start

```bash
git clone https://github.com/Ratul121/fastkv.git
cd fastkv
./fastkv-bench.sh          # Interactive menu
./fastkv-bench.sh --auto   # Install deps → build → full benchmark → report
./fastkv-bench.sh --quick  # Fast ~30s test
```

The script auto-detects CPU/RAM/disk, installs missing tools (`g++`, `go`, `rustc`/`cargo`, `redis-server`, `python3`), runs an **isolated Redis** on port `6399` (never touching production Redis), builds all engines, prints a colorized report, and saves `BENCHMARK_REPORT.md`.

### Repo Layout

| Path | What's inside | Binary Size |
|---|---|---:|
| `fastkv-bench.sh` | [fastkv-bench.sh](fastkv-bench.sh) — CLI runner, installer, builder & report generator | — |
| `cpp/` | [server.cpp](cpp/server.cpp) (`-std=c++20 -O3 -march=native`) | **`38 KB`** |
| `rust/` | [src/main.rs](rust/src/main.rs) · [Cargo.toml](rust/Cargo.toml) (fat LTO, zero crates) | `441 KB` |
| `go/` | [server/main.go](go/server/main.go) · [go.mod](go/go.mod) | `3.2 MB` |
| `bench/` | [main.go](bench/main.go) · [go.mod](bench/go.mod) — unified benchmark client | — |

---

# Deep Dive

> **Test Environment:** Ubuntu 22.04.5 LTS · `4` vCPU cores (`linux/amd64`, kernel `5.15`) · `7.8 GiB` RAM · `0 B` Swap · Virtual SSD (`~5–5.7k` random 4 KB IOPS)  
> **Baseline:** Redis `6.0.16` (`jemalloc-5.2.1`, default `appendonly=no`, `maxmemory=0B`)  
> **Languages (100% Architecture Parity):** C++20 (`g++ 11.4`), Rust (`1.100.1`), Go (`1.23.6`)

---

## 1. What Is FastKV?

**FastKV** is a lightweight, high-throughput, tiered key-value storage engine built to beat Redis on **three axes at once**:

1. **Multi-Core Throughput & Concurrency** — scales automatically across `1`, `4`, `8`, `16+` CPU cores instead of saturating a single command thread.
2. **Storage Beyond RAM** — stores values in per-shard append-only SSD logs (`Bitcask`-style) while keeping only a compact **16-byte/slot pointer-free index** in heap RAM, allowing **10M+ keys** on a small VPS without hitting OOM.
3. **Low Tail Latency (`p99`)** — avoids per-key heap churn, GC index scanning, and global write locks.

---

## 2. Final v3 Architecture

```mermaid
flowchart TD
    Clients["500–2,000+ Concurrent Clients\n(7-Byte Binary Protocol · Pipelined TCP)"] --> ReusePort["SO_REUSEPORT (N = CPU Cores)"]
    ReusePort --> W0["Worker 0 (epoll)"]
    ReusePort --> W1["Worker 1 (epoll)"]
    ReusePort --> WN["Worker N-1 (epoll)"]

    W0 & W1 & WN --> Router["FNV-1a + Murmur3 Finalizer\nhash(key) & 255 → 256 Virtual Shards"]

    Router --> S0["Virtual Shard 0..255 (cache-line padded R/W lock)\n• Flat 16B open-addressing index {hash, offset}\n• 64 KB group-commit write buffer\n• Read-only mmap of shard-NNN.log"]
    S0 -->|"Sequential pwrite (~64 KB batches)"| Disk["Per-Shard SSD Logs (shard-000..255.log)\nOS Page Cache = Evictable Hot Tier"]
```

### Core Design Pillars (Identical Across Go, Rust & C++20)
- **256 Virtual Shards (`hash(key) & 255`):** Fixed logical partitions decoupled from physical CPU count, so upgrading a VPS (`1` → `4` → `8` → `16` cores) requires zero data migration.
- **Pointer-Free 16-Byte Open-Addressing Index:** Each slot is `{uint64 hash, uint64 offset}` (`0` marks empty; keys are verified directly in the log record). Zero per-key heap allocations (~`31 B/key` effective heap at 10M keys in C++/Rust), and Go's GC never has to scan index slots.
- **Per-Shard Append-Only Logs + 64 KB Group-Commit Buffer:** Every shard owns `<data>/shard-NNN.log` and batches writes in RAM before flushing sequentially via `pwrite`—completely eliminating global lock contention on writes.
- **Read-Only `mmap` Tiering:** Reads are a direct `memcpy` from the mapped segment (zero `pread()` syscalls). Linux's page cache automatically keeps the hot working set in RAM and evicts cold pages under memory pressure instead of triggering OOM.
- **Compact Binary Protocol:**
  - **Request:** `[u8 op][u16 klen][u32 vlen][key][value if SET]` (`1=GET`, `2=SET`, `3=INCR`)
  - **Response:** `[u8 status][u32 len][payload]` (`0=OK`, `1=NOT_FOUND`, `2=ERR`)
  - **On-Disk Record:** `[u16 klen][u32 vlen][key][value]`
- **Tight `epoll` Networking (C++20 & Rust):** `SO_REUSEPORT` listener per worker thread, `TCP_NODELAY`, direct connection pointer/FD indexing, and drain-check `recv` that skips redundant `EAGAIN` syscalls.

---

## 3. Engineering Evolution (v1 → v2 → v3)

1. **Redis Discovery & Failure-Point Stress Test:**
   - Baseline `redis-benchmark` (`64 B`, `50` clients): `30.9k` `SET` (`P=1`), `38.8k` `GET` (`P=1`), `316.6k` `GET` (`P=16`).
   - 1M-user social stress test pushed Redis to **`10.95M` keys (`4.36 GiB` used / `4.45 GiB` RSS)**.
   - Found Redis's **concurrency cliff** between `150` (`42.7k` ops/s) and `300` simultaneous bots (`16.4k` ops/s, `p99` spiked **14×** to `131.8 ms`).
   - Demonstrated Redis's `noeviction` OOM failure safely (`(error) OOM command not allowed when used memory > 'maxmemory'`) and calculated the hardware OOM-killer limit on this `7.8 GiB` / `0 B`-swap VPS (`~6.5 GiB` Redis RSS / `~13M` keys).
2. **v1 (Go, In-Memory, 64 Shards):** Beat Redis `1.4×–1.94×` (`613k` pipelined `GET`), proving multi-core sharding + binary framing works—but still RAM-bound.
3. **v2 (Go, Rust, C++ with Single Shared Log + `pread`):**
   - Cut RAM ~3×, and C++20/Rust beat Redis (`1.14M–1.30M` single-key `P=16`), **but** profiling exposed real bottlenecks:
     - Single global `SegmentLog` mutex serialized all `SET`s.
     - Per-key `unordered_map` / `HashMap` heap strings consumed `245–341 MB` for `1.5M` keys.
     - `pread()` syscalls on every cold read + redundant `EAGAIN` `recv()` syscalls.
4. **v3 (Final Parity Rewrite Across Go, Rust & C++20):** Replaced with per-shard logs, 16-byte pointer-free open-addressing index, and read-only `mmap`—cutting heap **3× further** (`76 MB` for 1.5M keys, **11.3× less than Redis**) and boosting seeding **~3×** (`678k` writes/s).

---

## 4. Full Benchmark Results

### A. 4-Round Median Showdown (`1,000,000` Users + `500,000` Posts, `616 MB` Disk)
*Identical neutral client · Op mix: 35% profile `GET`, 25% post `GET`, 15% new post `SET`, 15% like `INCR`, 10% view `INCR`.*

| Metric | Redis `6.0.16` | **Go (`fastkv-go`)** | **Rust (`fastkv-rust`)** | **C++20 (`fastkv-cpp`)** |
|---|---:|---:|---:|---:|
| **Seed `1.5M` records** | `10.17s` (`148k`/s) | **`2.21s`** (`677k`/s) | `2.60s` (`604k`/s) | `2.25s` (**`678k`/s**) |
| **`50` clients** (`P=1`) | `29,982` · `0.94`/`13.7 ms` | `35,297` · `0.72`/`13.6 ms` | `50,540` · `0.41`/`9.4 ms` | **`57,270`** · **`0.41`/`7.6 ms`** |
| **`150` clients** (`P=1`) | `32,958` · `3.07`/`24.5 ms` | `47,378` · `2.21`/`16.7 ms` | `59,307` · `1.10`/`18.7 ms` | **`65,842`** · **`0.77`/`17.1 ms`** |
| **`300` clients** (`P=1`) | `35,908` · `6.99`/`36.9 ms` | `47,168` · `4.10`/`43.5 ms` | `68,268` · `2.24`/`29.7 ms` | **`80,660`** · **`2.08`/`24.1 ms`** |
| **`500` clients** (`P=1`) | `36,401` · `11.80`/`39.6 ms` | `52,488` · `7.30`/`40.6 ms` | **`70,498`** · **`4.66`/`40.8 ms`** | `66,803` · `4.80`/`43.8 ms` |
| **`50` clients (`P=16`)** | `142,269` · `3.89`/`48.4 ms` | `216,684` · `1.90`/`45.1 ms` | **`339,886`** · **`0.85`/`21.2 ms`** | `262,172` · `1.17`/`44.4 ms` |
| **Heap RAM (`RssAnon`)** | `862 MB` *(locked)* | `112 MB` *(7.7× less)* | `78 MB` *(11.1× less)* | **`76 MB`** *(11.3× less)* |

---

### B. Extreme Phase 1 — **5,000,000 Users (`2.0 GB` Dataset) Multi-Workload Suite**
*Unified extreme workload across all 4 engines.*

| Workload | Redis `6.0.16` | **Go (`fastkv-go`)** | **Rust (`fastkv-rust`)** | **C++20 (`fastkv-cpp`)** | Best vs. Redis |
|---|---:|---:|---:|---:|---:|
| **Seed `5M` users** | `31.70s` (`158k`/s) | **`7.36s` (`680k`/s)** | `9.02s` (`555k`/s) | `7.65s` (`654k`/s) | **4.3× faster** |
| **Zipf 80/20 social** (`c=200`, `P=1`) | `26,176` · `5.9`/`46 ms` | `64,330` · `2.0`/`17 ms` | `53,686` · `1.3`/`35 ms` | **`69,662`** · **`1.4`/`20 ms`** | **2.66×** |
| **Zipf 80/20 social** (`c=100`, `P=16`) | `162,501` · `8.5`/`27 ms` | `521,633` · `2.1`/`15 ms` | **`580,329`** · **`1.9`/`15 ms`** | `532,670` · `2.1`/`16 ms` | **3.57×** |
| **Conn storm `500`** (`P=1`) | `27,707` · `12.8`/`73 ms` | `61,082` · `6.5`/`32 ms` | **`80,970`** · **`3.9`/`27 ms`** | `65,726` · `5.6`/`34 ms` | **2.92×** |
| **Conn storm `1,000`** (`P=1`) | `27,655` · `26.8`/`116 ms` | `63,688` · `13.2`/`57 ms` | `53,937` · `12.4`/`109 ms` | **`84,148`** · **`9.5`/`44 ms`** | **3.04×** |
| **Conn storm `2,000`** (`P=1`) | `30,666` · `59.0`/`125 ms` | `45,989` · `40.3`/`85 ms` | **`64,957`** · **`25.7`/`85 ms`** | `54,034` · `28.4`/`187 ms` | **2.12×** |
| **Viral `100` hot `INCR`** (`c=500`) | `39,997` · `10.6`/`53 ms` | `58,325` · `6.9`/`31 ms` | `59,518` · `4.6`/`68 ms` | **`89,173`** · **`3.7`/`28 ms`** | **2.23×** |
| **Peak Read (`P=32`, `c=100`)** | `173,726` ops/s | `778,357` ops/s | `426,264` ops/s | **`923,805` ops/s** | **5.32×** |
| **Peak Write (`P=32`, `c=100`)** | `238,101` ops/s | **`871,687` ops/s** | `543,216` ops/s | `609,164` ops/s | **3.66×** |
| **Large `4 KB` `SET` / `GET`** (`c=100`) | `25.0k` / `42.0k` | `56.6k` / **`67.0k`** | **`59.9k`** / `60.9k` | `46.0k` / `61.1k` | **2.4× / 1.6×** |
| **Large `16 KB` `SET` / `GET`** (`c=100`) | `27.1k` / `15.0k` | `24.6k` / `29.0k` | `25.2k` / `35.3k` | **`36.6k` / `67.1k`** *(~`1.05 GB/s`)* | **1.35× / 4.48×** |
| **Heap RAM (`RssAnon`)** | **`2,428 MB`** *(locked)* | `404.6 MB` *(6.0× less)* | `202.9 MB` *(12.0× less)* | **`191.5 MB`** *(12.7× less)* | **12.7× less** |

---

### C. Extreme Phase 2 — **10,000,000 Users (`3.4 GB` Disk) + True Cold-SSD Eviction Test**
*After seeding `10M` users, OS page cache was explicitly evicted across all 256 shard files via `sync()` + `posix_fadvise(POSIX_FADV_DONTNEED)`.*

| Metric (`10,000,000` users, `3.4 GB` disk) | **Go (`fastkv-go`)** | **Rust (`fastkv-rust`)** | **C++20 (`fastkv-cpp`)** |
|---|---:|---:|---:|
| **Seed `10M` users** | `15.39s` (`650k`/s) | **`14.72s` (`679k`/s)** | `17.96s` (`557k`/s) |
| **100% Cold Random SSD `GET`** (`c=100`) | `5,220` · `14.7`/`97.8 ms` | `4,769` · `16.1`/`113.6 ms` | **`5,689`** · **`13.6`/`67.9 ms`** |
| **Cold → Warm Zipf 80/20** (`c=100`, `P=1`) | `40,500` · `1.73`/`12.5 ms` | `35,199` · `1.63`/`21.3 ms` | **`42,702`** · **`1.42`/`15.9 ms`** |
| **Warmed Zipf 80/20 (`P=16`)** | `195,409` · `4.36`/`51.2 ms` | `98,232` · `8.21`/`115.0 ms` | **`233,059`** · **`4.61`/`44.2 ms`** |
| **Heap RAM (`RssAnon`) for `10M` keys** | `377.1 MB` (`~39 B/key`) | `298.2 MB` (`~31 B/key`) | **`297.0 MB`** (`~31 B/key`) |

*(In Redis, `10M` users would consume `~4.85 GB` of un-evictable RAM—risking OOM on this `7.8 GiB` / `0 B`-swap VPS.)*

---

## 5. Key Takeaways, Caveats & Next Steps

### Language Verdict
- **C++20 (`fastkv-cpp`) — Overall Champion:** Lowest heap (`76 MB` @ 1.5M, `191.5 MB` @ 5M, `297 MB` @ 10M), tiniest binary (`38 KB`), fastest peak reads (`923.8k` ops/s), fastest `1,000`-conn storm (`84.1k` ops/s), fastest viral `INCR` (`89.2k` ops/s), fastest `16 KB` streaming (`1.05 GB/s`), and fastest across all 3 cold-SSD 10M tests.
- **Rust (`fastkv-rust`) — High-Connection & Pipelined Specialist:** Led `2,000`-conn storm (`65k` ops/s), `500`-conn storm (`81k` ops/s), Zipf `P=16` (`580k` ops/s), and fastest 10M seed (`14.7s`), with nearly identical memory efficiency to C++ (`298 MB` @ 10M) plus memory safety.
- **Go (`fastkv-go`) — Best Developer Velocity:** Fast to write, zero GC index scans thanks to the pointer-free `[]slot` slice, fastest `P=32` writes (`871.7k` ops/s) and 5M seed (`7.36s`), beating Redis across almost every test.

### Honest Caveats
1. **Co-located Benchmark Noise:** Load generator and server shared the same 4 cores, creating run-to-run variance on single passes (the 4-round median table is the cleanest comparison).
2. **Page Cache vs. Real Cold Disk:** Phase 1 values (`2.0 GB`) fit inside the VPS's `6.4 GiB` available RAM, so reads hit warm OS page cache; Phase 2 proved that 100% cold random reads drop to the VPS's physical SSD floor (`~5.7k` IOPS, `~14 ms` median) before rebounding to `42.7k+` ops/s on realistic 80/20 traffic.
3. **Production Features Not Yet Implemented:**
   - Startup log replay / crash recovery (rebuilding the 16-byte index from `shard-NNN.log` on boot)
   - `DELETE` tombstones, TTLs, and background segment compaction (reclaiming space from overwritten keys)
   - Configurable durability (`fdatasync` per batch/interval) and checksums (CRC32C)
   - Optional `io_uring`, LZ4 cold compression, and RESP3 wire compatibility for drop-in Redis clients
