#!/usr/bin/env bash
# ==============================================================================
# FastKV Standalone Edge Benchmark CLI
# Clone the repo on any fresh Linux VPS and run: ./fastkv-bench.sh
# Automatically checks/installs dependencies, compiles all engines, pushes the
# machine safely to its edge, prints a live report, and saves BENCHMARK_REPORT.md
# ==============================================================================
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export PATH="/usr/local/go/bin:${HOME}/.cargo/bin:${PATH}"

# Colors (disabled cleanly if not a TTY or NO_COLOR is set)
if [[ -t 1 && -z "${NO_COLOR:-}" ]]; then
  C_RESET=$'\033[0m'; C_BOLD=$'\033[1m'; C_DIM=$'\033[2m'
  C_RED=$'\033[31m'; C_GREEN=$'\033[32m'; C_YELLOW=$'\033[33m'
  C_BLUE=$'\033[34m'; C_MAGENTA=$'\033[35m'; C_CYAN=$'\033[36m'
else
  C_RESET=""; C_BOLD=""; C_DIM=""
  C_RED=""; C_GREEN=""; C_YELLOW=""
  C_BLUE=""; C_MAGENTA=""; C_CYAN=""
fi

FASTKV_PORT=6380
REDIS_PORT=6399
RUN_DIR=""
ACTIVE_PIDS=()

# Selected engines (toggled in interactive menu or CLI flags)
RUN_REDIS=1
RUN_GO=1
RUN_RUST=1
RUN_CPP=1
RUN_COLD=1

# Mode flags
AUTO_MODE=0
QUICK_MODE=0
CUSTOM_USERS=""
CUSTOM_COLD_USERS=""
OP_SCALE="1.0"

cleanup() {
  for p in "${ACTIVE_PIDS[@]:-}"; do
    kill -TERM "$p" 2>/dev/null || true
    wait "$p" 2>/dev/null || true
  done
  rm -rf "$ROOT/cpp/data" "$ROOT/rust/data" "$ROOT/go/data" 2>/dev/null || true
  if [[ -n "${RUN_DIR:-}" && -d "$RUN_DIR" ]]; then
    rm -rf "$RUN_DIR" 2>/dev/null || true
  fi
}
trap cleanup EXIT INT TERM

# ---------------------------- Helpers ----------------------------
info()  { printf "%s[i]%s %s\n" "$C_CYAN" "$C_RESET" "$*"; }
ok()    { printf "%s[✓]%s %s\n" "$C_GREEN" "$C_RESET" "$*"; }
warn()  { printf "%s[!]%s %s\n" "$C_YELLOW" "$C_RESET" "$*"; }
err()   { printf "%s[✗]%s %s\n" "$C_RED" "$C_RESET" "$*" >&2; }

need_sudo() {
  if [[ "${EUID:-$(id -u)}" -eq 0 ]]; then
    echo ""
  elif command -v sudo >/dev/null 2>&1; then
    echo "sudo"
  else
    err "Root privileges or sudo are required to install missing packages."
    exit 1
  fi
}

# ---------------------------- Hardware Detection ----------------------------
detect_hardware() {
  CPU_CORES=$(nproc 2>/dev/null || echo 1)
  CPU_MODEL=$(awk -F: '/model name/{gsub(/^[ \t]+/,"",$2); print $2; exit}' /proc/cpuinfo 2>/dev/null || uname -m)
  OS_NAME=$(awk -F= '/^PRETTY_NAME/{gsub(/"/,"",$2); print $2}' /etc/os-release 2>/dev/null || uname -s)
  KERNEL_VER=$(uname -r)
  HOST_NAME=$(hostname 2>/dev/null || echo "vps")

  RAM_TOTAL_MB=$(awk '/^MemTotal:/{printf "%d", $2/1024}' /proc/meminfo)
  RAM_AVAIL_MB=$(awk '/^MemAvailable:/{printf "%d", $2/1024}' /proc/meminfo)
  SWAP_TOTAL_MB=$(awk '/^SwapTotal:/{printf "%d", $2/1024}' /proc/meminfo)
  DISK_FREE_GB=$(df -BG "$ROOT" | awk 'NR==2{gsub(/G/,"",$4); print $4}')

  # Raise open file descriptor soft limit if possible
  ulimit -n 65536 2>/dev/null || ulimit -n 16384 2>/dev/null || true
  FD_LIMIT=$(ulimit -n)
  if (( FD_LIMIT >= 4096 )); then
    MAX_CONNS=2000
  elif (( FD_LIMIT >= 2048 )); then
    MAX_CONNS=1000
  else
    MAX_CONNS=500
  fi

  # Auto-size safe hardware edge limits from available RAM & disk
  if (( QUICK_MODE == 1 )); then
    FULL_USERS=300000
    COLD_USERS=500000
    OP_SCALE="0.20"
  else
    if   (( RAM_AVAIL_MB < 1500 )); then FULL_USERS=500000;  COLD_USERS=1500000
    elif (( RAM_AVAIL_MB < 3500 )); then FULL_USERS=1500000; COLD_USERS=4000000
    elif (( RAM_AVAIL_MB < 5500 )); then FULL_USERS=3000000; COLD_USERS=6000000
    elif (( RAM_AVAIL_MB < 10000 )); then FULL_USERS=5000000; COLD_USERS=10000000
    else                                  FULL_USERS=8000000; COLD_USERS=16000000
    fi
    # Cap cold dataset so we never use more than 50% of free disk (~360 B/key)
    local max_disk_keys=$(( (DISK_FREE_GB * 1024 * 1024 * 1024 / 2) / 380 ))
    if (( COLD_USERS > max_disk_keys )); then
      COLD_USERS=$max_disk_keys
    fi
    if (( FULL_USERS > COLD_USERS )); then
      FULL_USERS=$COLD_USERS
    fi
    OP_SCALE="1.0"
  fi

  if [[ -n "$CUSTOM_USERS" ]]; then FULL_USERS="$CUSTOM_USERS"; fi
  if [[ -n "$CUSTOM_COLD_USERS" ]]; then COLD_USERS="$CUSTOM_COLD_USERS"; fi
}

dep_status() {
  if command -v "$1" >/dev/null 2>&1; then
    printf "%s✓%s" "$C_GREEN" "$C_RESET"
  else
    printf "%s✗%s" "$C_YELLOW" "$C_RESET"
  fi
}

print_banner() {
  clear 2>/dev/null || true
  printf "%s%s" "$C_BOLD" "$C_CYAN"
  cat <<'EOF'
╔══════════════════════════════════════════════════════════════════════════╗
║                FASTKV — STANDALONE VPS EDGE BENCHMARK CLI                ║
║            C++20  ·  Rust  ·  Go  ·  vs.  Redis  (All-in-One)            ║
╚══════════════════════════════════════════════════════════════════════════╝
EOF
  printf "%s\n" "$C_RESET"

  printf "  %sHost:%s %-24s  %sOS:%s %s (%s)\n" "$C_BOLD" "$C_RESET" "$HOST_NAME" "$C_BOLD" "$C_RESET" "$OS_NAME" "$KERNEL_VER"
  printf "  %sCPU:%s  %d cores (%s)\n" "$C_BOLD" "$C_RESET" "$CPU_CORES" "$CPU_MODEL"
  printf "  %sRAM:%s  %.1f GiB avail / %.1f GiB total (Swap: %d MB)   %sDisk:%s %s GB free   %sFDs:%s %s\n" \
    "$C_BOLD" "$C_RESET" "$(awk "BEGIN{printf \"%.1f\", $RAM_AVAIL_MB/1024}")" "$(awk "BEGIN{printf \"%.1f\", $RAM_TOTAL_MB/1024}")" "$SWAP_TOTAL_MB" \
    "$C_BOLD" "$C_RESET" "$DISK_FREE_GB" "$C_BOLD" "$C_RESET" "$FD_LIMIT"

  printf "  %sDeps:%s g++ %s  go %s  rustc %s  redis-server %s  python3 %s\n\n" \
    "$C_BOLD" "$C_RESET" \
    "$(dep_status g++)" "$(dep_status go)" "$(dep_status rustc)" "$(dep_status redis-server)" "$(dep_status python3)"

  printf "  %sAuto-Tuned Edge Target:%s  Phase 1: %s%'d%s users (all engines)  |  Phase 2 Cold-SSD: %s%'d%s users  |  Max Conns: %s%d%s\n\n" \
    "$C_BOLD" "$C_RESET" "$C_GREEN" "$FULL_USERS" "$C_RESET" "$C_GREEN" "$COLD_USERS" "$C_RESET" "$C_GREEN" "$MAX_CONNS" "$C_RESET"
}

# ---------------------------- Auto-Install Dependencies ----------------------------
install_dependencies() {
  local SUDO; SUDO="$(need_sudo)"
  local need_pkgs=()

  command -v curl         >/dev/null 2>&1 || need_pkgs+=(curl ca-certificates)
  command -v python3      >/dev/null 2>&1 || need_pkgs+=(python3)
  if (( RUN_CPP == 1 )); then
    command -v g++        >/dev/null 2>&1 || need_pkgs+=(g++ make)
  fi
  if (( RUN_REDIS == 1 )); then
    command -v redis-server >/dev/null 2>&1 || need_pkgs+=(redis-server)
  fi

  if (( ${#need_pkgs[@]} > 0 )); then
    info "Installing missing system packages: ${need_pkgs[*]}"
    if command -v apt-get >/dev/null 2>&1; then
      $SUDO apt-get update -qq
      DEBIAN_FRONTEND=noninteractive $SUDO apt-get install -y -qq "${need_pkgs[@]}"
    elif command -v dnf >/dev/null 2>&1; then
      local dnf_pkgs=()
      for p in "${need_pkgs[@]}"; do
        case "$p" in
          g++) dnf_pkgs+=(gcc-c++) ;;
          redis-server) dnf_pkgs+=(redis) ;;
          *) dnf_pkgs+=("$p") ;;
        esac
      done
      $SUDO dnf install -y -q "${dnf_pkgs[@]}"
    elif command -v pacman >/dev/null 2>&1; then
      local pac_pkgs=()
      for p in "${need_pkgs[@]}"; do
        case "$p" in
          g++) pac_pkgs+=(gcc) ;;
          redis-server) pac_pkgs+=(redis) ;;
          *) pac_pkgs+=("$p") ;;
        esac
      done
      $SUDO pacman -Sy --noconfirm "${pac_pkgs[@]}"
    else
      err "Unsupported package manager. Please install manually: ${need_pkgs[*]}"
      exit 1
    fi
    ok "System packages installed."
  fi

  # Go (>= 1.21 needed for fastkv-go and unified bench driver)
  local need_go=0
  if ! command -v go >/dev/null 2>&1; then
    need_go=1
  else
    local go_minor
    go_minor=$(go version | sed -E 's/.*go1\.([0-9]+).*/\1/' || echo 0)
    if [[ "$go_minor" =~ ^[0-9]+$ ]] && (( go_minor < 21 )); then
      need_go=1
    fi
  fi
  if (( need_go == 1 )); then
    local arch; arch=$(uname -m)
    case "$arch" in
      x86_64)  arch="amd64" ;;
      aarch64) arch="arm64" ;;
      *) err "Unsupported architecture for Go auto-install: $arch"; exit 1 ;;
    esac
    local go_ver="1.23.6"
    info "Installing Go ${go_ver} (${arch}) to /usr/local/go..."
    curl -fsSL "https://go.dev/dl/go${go_ver}.linux-${arch}.tar.gz" -o /tmp/go.tar.gz
    $SUDO rm -rf /usr/local/go
    $SUDO tar -C /usr/local -xzf /tmp/go.tar.gz
    rm -f /tmp/go.tar.gz
    export PATH="/usr/local/go/bin:${PATH}"
    ok "Installed $(go version)"
  fi

  # Rust (only if RUN_RUST=1)
  if (( RUN_RUST == 1 )) && ! command -v cargo >/dev/null 2>&1; then
    info "Installing minimal Rust toolchain via rustup..."
    curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal
    export PATH="${HOME}/.cargo/bin:${PATH}"
    ok "Installed $(rustc --version)"
  fi

  ok "All required dependencies are ready."
}

# ---------------------------- Build All Engines ----------------------------
build_all() {
  info "Compiling benchmark harness & selected engines..."
  mkdir -p "$ROOT/bench/bin"
  (cd "$ROOT/bench" && go build -o bin/bench .)
  ok "Built unified benchmark driver (bench/bin/bench)"

  if (( RUN_GO == 1 )); then
    (cd "$ROOT/go" && go build -o fastkv-go ./server)
    ok "Built fastkv-go ($(du -h "$ROOT/go/fastkv-go" | cut -f1))"
  fi
  if (( RUN_CPP == 1 )); then
    g++ -std=c++20 -O3 -march=native -pthread "$ROOT/cpp/server.cpp" -o "$ROOT/cpp/fastkv-cpp"
    ok "Built fastkv-cpp ($(du -h "$ROOT/cpp/fastkv-cpp" | cut -f1))"
  fi
  if (( RUN_RUST == 1 )); then
    (cd "$ROOT/rust" && RUSTFLAGS="-C target-cpu=native" cargo build --release --quiet)
    ok "Built fastkv-rust ($(du -h "$ROOT/rust/target/release/fastkv-rust" | cut -f1))"
  fi
}

# ---------------------------- Execution Helpers ----------------------------
capture_mem_json() {
  local pid=$1 out=$2 disk_mb=${3:-0}
  awk -v dmb="$disk_mb" '
    /^VmRSS/{r=$2} /^RssAnon/{a=$2} /^RssFile/{f=$2}
    END { printf "{\"rss_mb\":%.1f,\"anon_mb\":%.1f,\"file_mb\":%.1f,\"disk_mb\":%.1f}\n", r/1024, a/1024, f/1024, dmb }
  ' "/proc/$pid/status" > "$out"
}

wait_for_port() {
  local port=$1
  for _ in $(seq 1 80); do
    if (echo >"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
      return 0
    fi
    sleep 0.1
  done
  err "Timed out waiting for 127.0.0.1:$port"
  return 1
}

run_redis_phase() {
  printf "\n%s%s━━━ [Phase 1] Redis (isolated port %d, %'d users) ━━━%s\n" "$C_BOLD" "$C_YELLOW" "$REDIS_PORT" "$FULL_USERS" "$C_RESET"
  redis-server --bind 127.0.0.1 --port "$REDIS_PORT" --save "" --appendonly no \
    --maxclients 10000 --dir /tmp --daemonize no >"$RUN_DIR/redis.log" 2>&1 &
  local pid=$!
  ACTIVE_PIDS+=("$pid")
  wait_for_port "$REDIS_PORT"

  "$ROOT/bench/bin/bench" \
    -proto redis -engine redis -addr "127.0.0.1:$REDIS_PORT" \
    -mode full -users "$FULL_USERS" -scale "$OP_SCALE" -max-conns "$MAX_CONNS" \
    -json-out "$RUN_DIR/full_redis.json"

  capture_mem_json "$pid" "$RUN_DIR/mem_full_redis.json" 0
  kill -TERM "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
}

run_fastkv_phase() {
  local name=$1 mode=$2 users=$3 datadir=$4 bin=$5
  local tag="full"
  if [[ "$mode" == "cold" ]]; then tag="cold"; fi

  printf "\n%s%s━━━ [%s] %s (%'d users) ━━━%s\n" \
    "$C_BOLD" "$C_CYAN" "$([[ "$mode" == "cold" ]] && echo "Phase 2 Cold-SSD" || echo "Phase 1")" "$name" "$users" "$C_RESET"

  rm -rf "$datadir"; mkdir -p "$datadir"
  "$bin" --port "$FASTKV_PORT" --threads "$CPU_CORES" --data "$datadir" >"$RUN_DIR/${tag}_${name}.log" 2>&1 &
  local pid=$!
  ACTIVE_PIDS+=("$pid")
  wait_for_port "$FASTKV_PORT"

  local extra=()
  if [[ "$mode" == "cold" ]]; then extra=(-drop-cache-dir "$datadir"); fi

  "$ROOT/bench/bin/bench" \
    -proto fastkv -engine "$name" -addr "127.0.0.1:$FASTKV_PORT" \
    -mode "$mode" -users "$users" -scale "$OP_SCALE" -max-conns "$MAX_CONNS" \
    "${extra[@]}" \
    -json-out "$RUN_DIR/${tag}_${name}.json"

  local disk_mb
  disk_mb=$(du -sm "$datadir" | awk '{print $1}')
  capture_mem_json "$pid" "$RUN_DIR/mem_${tag}_${name}.json" "$disk_mb"

  kill -TERM "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
  rm -rf "$datadir"
}

# ---------------------------- Report Generator (Terminal + Markdown) ----------------------------
render_reports() {
  python3 - "$RUN_DIR" "$ROOT/BENCHMARK_REPORT.md" "$HOST_NAME" "$OS_NAME" "$KERNEL_VER" \
    "$CPU_CORES" "$CPU_MODEL" "$RAM_TOTAL_MB" "$RAM_AVAIL_MB" "$SWAP_TOTAL_MB" "$DISK_FREE_GB" \
    "$FULL_USERS" "$COLD_USERS" "$([[ -t 1 && -z "${NO_COLOR:-}" ]] && echo 1 || echo 0)" <<'PYEOF'
import json, os, sys, datetime

run_dir, md_path, host, os_name, kernel, cores, cpu_model, ram_tot, ram_avail, swap_mb, disk_gb, full_users, cold_users, use_color = sys.argv[1:]
use_color = (use_color == "1")

B = "\033[1m" if use_color else ""
G = "\033[32m" if use_color else ""
C = "\033[36m" if use_color else ""
Y = "\033[33m" if use_color else ""
D = "\033[2m" if use_color else ""
R = "\033[0m" if use_color else ""

ENGINES = ["redis", "fastkv-go", "fastkv-rust", "fastkv-cpp"]
LABELS = {"redis": "Redis", "fastkv-go": "Go", "fastkv-rust": "Rust", "fastkv-cpp": "C++20"}

def load_phase(tag):
    res, mem = {}, {}
    for e in ENGINES:
        p = os.path.join(run_dir, f"{tag}_{e}.json")
        m = os.path.join(run_dir, f"mem_{tag}_{e}.json")
        if os.path.exists(p):
            res[e] = json.load(open(p))
            mem[e] = json.load(open(m)) if os.path.exists(m) else {}
    return res, mem

full_res, full_mem = load_phase("full")
cold_res, cold_mem = load_phase("cold")

active_full = [e for e in ENGINES if e in full_res]
active_cold = [e for e in ENGINES if e in cold_res]

md = []
now = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
md.append(f"# FastKV Edge Benchmark Report\n")
md.append(f"> **Generated:** {now} · **Host:** `{host}` · **OS:** {os_name} (`{kernel}`)  ")
md.append(f"> **Hardware:** `{cores}` vCPU ({cpu_model}) · `{int(ram_tot)/1024:.1f} GiB` RAM (`{int(ram_avail)/1024:.1f} GiB` avail, `{swap_mb} MB` swap) · `{disk_gb} GB` free disk\n")

print(f"\n{B}{C}╔══════════════════════════════════════════════════════════════════════════════╗{R}")
print(f"{B}{C}║                        FINAL EDGE BENCHMARK REPORT                           ║{R}")
print(f"{B}{C}╚══════════════════════════════════════════════════════════════════════════════╝{R}\n")

if active_full:
    w = 22
    col = 15
    print(f"{B}Phase 1 — Full Edge Workload ({int(full_users):,} users){R}")
    hdr = f"  {'Workload':<{w}}" + "".join(f"{LABELS[e]:>{col}}" for e in active_full)
    if "redis" in active_full and len(active_full) > 1:
        hdr += f"  {'Best vs Redis':>14}"
    print(f"{B}{hdr}{R}")
    print("  " + "─" * (len(hdr) - 2))

    md.append(f"## Phase 1 — Full Edge Suite (`{int(full_users):,}` Users)\n")
    md_hdr = "| Workload | " + " | ".join(LABELS[e] for e in active_full) + (" | Best vs. Redis |" if "redis" in active_full and len(active_full) > 1 else " |")
    md_sep = "|---|" + "|".join("---:" for _ in active_full) + ("|---:|" if "redis" in active_full and len(active_full) > 1 else "|")
    md.append(md_hdr)
    md.append(md_sep)

    def emit_row(name, vals, fmt_fn, higher_better=True, ratio_unit="x", suffix=""):
        valid = {e: v for e, v in vals.items() if v is not None}
        best_e = (max if higher_better else min)(valid, key=valid.get) if valid else None
        line = f"  {name:<{w}}"
        md_cells = []
        for e in active_full:
            v = vals.get(e)
            s = fmt_fn(v) if v is not None else "—"
            if e == best_e:
                line += f"{B}{G}{s:>{col}}{R}"
                md_cells.append(f"**{s}**")
            else:
                line += f"{s:>{col}}"
                md_cells.append(s)
        ratio_str = ""
        if "redis" in valid and best_e and best_e != "redis":
            rv, bv = valid["redis"], valid[best_e]
            if rv > 0 and bv > 0:
                r = (bv / rv) if higher_better else (rv / bv)
                ratio_str = f"{r:.2f}{ratio_unit} ({LABELS[best_e]})"
                line += f"  {C}{ratio_str:>14}{R}"
        elif "redis" in valid and best_e == "redis" and len(active_full) > 1:
            ratio_str = "Redis best"
            line += f"  {Y}{ratio_str:>14}{R}"
        print(line)
        if "redis" in active_full and len(active_full) > 1:
            md.append(f"| {name} | " + " | ".join(md_cells) + f" | {ratio_str or '—'} |")
        else:
            md.append(f"| {name} | " + " | ".join(md_cells) + " |")

    emit_row("seed_writes/sec", {e: full_res[e]["seed_wps"] for e in active_full}, lambda v: f"{v:,.0f}/s", True)

    bench_names = [b["name"] for b in full_res[active_full[0]]["benchmarks"]]
    by_name = {e: {b["name"]: b for b in full_res[e]["benchmarks"]} for e in active_full}

    for bn in bench_names:
        emit_row(bn, {e: by_name[e][bn]["ops_sec"] for e in active_full if bn in by_name[e]}, lambda v: f"{v:,.0f}/s", True)

    emit_row("heap_RAM (RssAnon)", {e: full_mem[e].get("anon_mb") for e in active_full}, lambda v: f"{v:,.1f} MB", False, "x less")
    emit_row("disk_usage", {e: full_mem[e].get("disk_mb", 0.0) for e in active_full}, lambda v: f"{v:,.0f} MB" if v > 0 else "0 MB", False)

    # Latency highlights table in MD
    md.append("\n### Phase 1 Latency Breakdown (`p50` / `p99` ms)\n")
    md.append("| Workload | " + " | ".join(LABELS[e] for e in active_full) + " |")
    md.append("|---|" + "|".join("---:" for _ in active_full) + "|")
    for bn in bench_names:
        cells = []
        for e in active_full:
            b = by_name[e].get(bn)
            cells.append(f"`{b['p50_ms']:.2f}` / `{b['p99_ms']:.2f}` ms" if b else "—")
        md.append(f"| {bn} | " + " | ".join(cells) + " |")

if active_cold:
    w = 22
    col = 18
    print(f"\n{B}Phase 2 — Beyond-RAM Cold-SSD Torture Test ({int(cold_users):,} users, page cache evicted){R}")
    hdr = f"  {'Workload':<{w}}" + "".join(f"{LABELS[e]:>{col}}" for e in active_cold)
    print(f"{B}{hdr}{R}")
    print("  " + "─" * (len(hdr) - 2))

    md.append(f"\n## Phase 2 — Beyond-RAM Cold-SSD Test (`{int(cold_users):,}` Users, Page Cache Evicted)\n")
    md.append("| Workload | " + " | ".join(LABELS[e] for e in active_cold) + " |")
    md.append("|---|" + "|".join("---:" for _ in active_cold) + "|")

    def emit_cold(name, vals, fmt_fn, higher_better=True):
        valid = {e: v for e, v in vals.items() if v is not None}
        best_e = (max if higher_better else min)(valid, key=valid.get) if valid else None
        line = f"  {name:<{w}}"
        cells = []
        for e in active_cold:
            v = vals.get(e)
            s = fmt_fn(v) if v is not None else "—"
            if e == best_e:
                line += f"{B}{G}{s:>{col}}{R}"
                cells.append(f"**{s}**")
            else:
                line += f"{s:>{col}}"
                cells.append(s)
        print(line)
        md.append(f"| {name} | " + " | ".join(cells) + " |")

    emit_cold("seed_writes/sec", {e: cold_res[e]["seed_wps"] for e in active_cold}, lambda v: f"{v:,.0f}/s", True)
    c_names = [b["name"] for b in cold_res[active_cold[0]]["benchmarks"]]
    c_by = {e: {b["name"]: b for b in cold_res[e]["benchmarks"]} for e in active_cold}
    for bn in c_names:
        emit_cold(bn, {e: c_by[e][bn]["ops_sec"] for e in active_cold if bn in c_by[e]},
                  lambda v: f"{v:,.0f}/s", True)
    emit_cold("heap_RAM (RssAnon)", {e: cold_mem[e].get("anon_mb") for e in active_cold}, lambda v: f"{v:,.1f} MB", False)
    emit_cold("disk_usage", {e: cold_mem[e].get("disk_mb") for e in active_cold}, lambda v: f"{v:,.0f} MB", False)

with open(md_path, "w") as f:
    f.write("\n".join(md) + "\n")

print(f"\n{G}[✓]{R} Full Markdown report written to: {B}{md_path}{R}\n")
PYEOF
}

# ---------------------------- Main Benchmark Flow ----------------------------
run_suite() {
  install_dependencies
  build_all

  RUN_DIR="$(mktemp -d /tmp/fastkv-run.XXXXXX)"
  local t_start; t_start=$(date +%s)

  if (( RUN_REDIS == 1 )); then run_redis_phase; fi
  if (( RUN_GO    == 1 )); then run_fastkv_phase fastkv-go   full "$FULL_USERS" "$ROOT/go/data"   "$ROOT/go/fastkv-go"; fi
  if (( RUN_RUST  == 1 )); then run_fastkv_phase fastkv-rust full "$FULL_USERS" "$ROOT/rust/data" "$ROOT/rust/target/release/fastkv-rust"; fi
  if (( RUN_CPP   == 1 )); then run_fastkv_phase fastkv-cpp  full "$FULL_USERS" "$ROOT/cpp/data"  "$ROOT/cpp/fastkv-cpp"; fi

  if (( RUN_COLD == 1 )); then
    if (( RUN_GO   == 1 )); then run_fastkv_phase fastkv-go   cold "$COLD_USERS" "$ROOT/go/data"   "$ROOT/go/fastkv-go"; fi
    if (( RUN_RUST == 1 )); then run_fastkv_phase fastkv-rust cold "$COLD_USERS" "$ROOT/rust/data" "$ROOT/rust/target/release/fastkv-rust"; fi
    if (( RUN_CPP  == 1 )); then run_fastkv_phase fastkv-cpp  cold "$COLD_USERS" "$ROOT/cpp/data"  "$ROOT/cpp/fastkv-cpp"; fi
  fi

  local elapsed=$(( $(date +%s) - t_start ))
  render_reports
  ok "Total benchmark elapsed time: ${elapsed}s"
}

# ---------------------------- Interactive Menu ----------------------------
toggle() { [[ "$1" -eq 1 ]] && echo 0 || echo 1; }
mark()   { [[ "$1" -eq 1 ]] && printf "%s[x]%s" "$C_GREEN" "$C_RESET" || printf "%s[ ]%s" "$C_DIM" "$C_RESET"; }

customize_menu() {
  while true; do
    print_banner
    printf "  %sCustomize Engines & Scale:%s\n\n" "$C_BOLD" "$C_RESET"
    printf "    1) %s Redis (isolated temporary instance on :%d)\n" "$(mark "$RUN_REDIS")" "$REDIS_PORT"
    printf "    2) %s fastkv-go\n" "$(mark "$RUN_GO")"
    printf "    3) %s fastkv-rust\n" "$(mark "$RUN_RUST")"
    printf "    4) %s fastkv-cpp (C++20)\n" "$(mark "$RUN_CPP")"
    printf "    5) %s Phase 2: Beyond-RAM Cold-SSD Torture Test\n" "$(mark "$RUN_COLD")"
    printf "    6) Change Phase 1 user count  (current: %'d)\n" "$FULL_USERS"
    printf "    7) Change Cold-SSD user count (current: %'d)\n" "$COLD_USERS"
    printf "    8) %sRun Benchmark Now%s\n" "$C_GREEN" "$C_RESET"
    printf "    0) Back\n\n"
    read -r -p "  Select [0-8]: " ch || exit 0
    case "$ch" in
      1) RUN_REDIS=$(toggle "$RUN_REDIS") ;;
      2) RUN_GO=$(toggle "$RUN_GO") ;;
      3) RUN_RUST=$(toggle "$RUN_RUST") ;;
      4) RUN_CPP=$(toggle "$RUN_CPP") ;;
      5) RUN_COLD=$(toggle "$RUN_COLD") ;;
      6) read -r -p "  Enter Phase 1 user count (e.g. 5000000): " v || true
         if [[ "$v" =~ ^[0-9]+$ ]]; then FULL_USERS="$v"; fi ;;
      7) read -r -p "  Enter Cold-SSD user count (e.g. 10000000): " v || true
         if [[ "$v" =~ ^[0-9]+$ ]]; then COLD_USERS="$v"; fi ;;
      8) run_suite; read -r -p "  Press Enter to return to menu..." _ || true; return ;;
      0) return ;;
    esac
  done
}

interactive_menu() {
  while true; do
    detect_hardware
    print_banner
    printf "  %sChoose an action:%s\n\n" "$C_BOLD" "$C_RESET"
    printf "    %s1)%s Push VPS to the Edge  %s(Auto-install deps → Build → Full %'d + Cold %'d → Report)%s\n" \
      "$C_GREEN" "$C_RESET" "$C_DIM" "$FULL_USERS" "$COLD_USERS" "$C_RESET"
    printf "    %s2)%s Quick Smoke Test      %s(~30s verification run across all engines)%s\n" \
      "$C_CYAN" "$C_RESET" "$C_DIM" "$C_RESET"
    printf "    %s3)%s Customize Engines & Scale\n" "$C_YELLOW" "$C_RESET"
    printf "    %s4)%s Install / Verify Dependencies Only\n" "$C_BLUE" "$C_RESET"
    printf "    %s5)%s Clean Build Artifacts & Temp Files\n" "$C_MAGENTA" "$C_RESET"
    printf "    %s0)%s Exit\n\n" "$C_DIM" "$C_RESET"

    read -r -p "  Select [0-5]: " choice || exit 0
    case "$choice" in
      1)
        QUICK_MODE=0; detect_hardware
        run_suite
        read -r -p "  Press Enter to return to menu..." _ || true
        ;;
      2)
        QUICK_MODE=1; detect_hardware
        run_suite
        QUICK_MODE=0
        read -r -p "  Press Enter to return to menu..." _ || true
        ;;
      3)
        customize_menu
        ;;
      4)
        install_dependencies
        read -r -p "  Press Enter to continue..." _ || true
        ;;
      5)
        rm -rf "$ROOT/cpp/fastkv-cpp" "$ROOT/go/fastkv-go" "$ROOT/rust/target" "$ROOT/bench/bin" \
               "$ROOT/cpp/data" "$ROOT/rust/data" "$ROOT/go/data"
        ok "Cleaned all build artifacts and temp data."
        read -r -p "  Press Enter to continue..." _ || true
        ;;
      0)
        exit 0
        ;;
    esac
  done
}

usage() {
  cat <<EOF
Usage: ./fastkv-bench.sh [OPTIONS]

Run without flags to launch the interactive CLI menu.

Options:
  --auto              Unattended full VPS edge benchmark (auto-installs missing deps)
  --quick             Fast ~30s smoke benchmark across all engines
  --users N           Override Phase 1 user count
  --cold-users N      Override Phase 2 cold-SSD user count
  --no-redis          Skip Redis baseline
  --no-cold           Skip Phase 2 cold-SSD test
  -h, --help          Show this help message
EOF
}

# ---------------------------- Arg Parsing ----------------------------
while [[ $# -gt 0 ]]; do
  case "$1" in
    --auto)       AUTO_MODE=1; shift ;;
    --quick)      AUTO_MODE=1; QUICK_MODE=1; shift ;;
    --users)      CUSTOM_USERS="$2"; shift 2 ;;
    --cold-users) CUSTOM_COLD_USERS="$2"; shift 2 ;;
    --no-redis)   RUN_REDIS=0; shift ;;
    --no-cold)    RUN_COLD=0; shift ;;
    -h|--help)    usage; exit 0 ;;
    *) err "Unknown option: $1"; usage; exit 1 ;;
  esac
done

detect_hardware

if (( AUTO_MODE == 1 )); then
  print_banner
  run_suite
else
  interactive_menu
fi
