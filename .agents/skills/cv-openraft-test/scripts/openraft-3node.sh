#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../../.." && pwd)"

BASE="${BASE:-/tmp/curvine-openraft-3node}"
BIN="${BIN:-${REPO_ROOT}/target/release/curvine-server}"

read -r -a MASTER_RPC_PORTS <<< "${OPENRAFT_MASTER_RPC_PORTS:-18995 19005 19015}"
read -r -a MASTER_WEB_PORTS <<< "${OPENRAFT_MASTER_WEB_PORTS:-19001 19011 19021}"
read -r -a JOURNAL_PORTS <<< "${OPENRAFT_JOURNAL_PORTS:-18996 18997 18998}"
read -r -a WORKER_RPC_PORTS <<< "${OPENRAFT_WORKER_RPC_PORTS:-19101 19102 19103}"
read -r -a WORKER_WEB_PORTS <<< "${OPENRAFT_WORKER_WEB_PORTS:-19201 19202 19203}"

usage() {
  cat <<EOF
Usage: $0 <command> [args]

Commands:
  config                 Generate m1..m3.toml and w1..w3.toml under \$BASE
  start <name>           Start m1..m3 or w1..w3
  start-masters          Start m1, m2, m3
  start-workers          Start w1, w2, w3
  start-all              Start masters, then workers
  stop <name>            Graceful stop, then SIGKILL after 10s
  stop-all               Stop all six processes
  restart <name>         stop then start one process
  kill9 <name>           Send SIGKILL to one process
  status                 Show PID state, master overview and journal metrics
  leader                 Print the active master web address and state
  cleanup                Stop everything and remove \$BASE

Environment:
  BASE                   Default $BASE
  BIN                    Default $BIN
  OPENRAFT_MASTER_RPC_PORTS    Default "18995 19005 19015"
  OPENRAFT_MASTER_WEB_PORTS    Default "19001 19011 19021"
  OPENRAFT_JOURNAL_PORTS       Default "18996 18997 18998"
  OPENRAFT_WORKER_RPC_PORTS    Default "19101 19102 19103"
  OPENRAFT_WORKER_WEB_PORTS    Default "19201 19202 19203"
EOF
}

check_bin() {
  if [ ! -x "$BIN" ]; then
    echo "missing executable: $BIN (cargo build --release -p curvine-server)" >&2
    exit 1
  fi
}

write_common() {
  local file=$1 node=$2
  cat >> "$file" <<EOF
format_master = false
format_worker = false
cluster_id = "openraft3n"

[fault_injection]
enabled = false

[client]
hostname = "127.0.0.1"
master_addrs = ${MASTER_ADDRS}
replicas = 1
conn_timeout_ms = 3000
io_timeout_ms = 10000
rpc_retry_max_duration_ms = 3000
rpc_retry_min_sleep_ms = 100
rpc_retry_max_sleep_ms = 300

[log]
level = "info"
log_dir = "${BASE}/${node}/logs"
file_name = "curvine.log"

[cli]
log = { level = "warn", log_dir = "stdout", file_name = "cli.log" }
EOF
}

write_master() {
  local i=$1 node=$2
  local file="${BASE}/m${i}.toml"
  : > "$file"
  write_common "$file" "$node"
  cat >> "$file" <<EOF

[master]
hostname = "127.0.0.1"
rpc_port = ${MASTER_RPC_PORTS[$((i - 1))]}
web_port = ${MASTER_WEB_PORTS[$((i - 1))]}
meta_dir = "${BASE}/${node}/meta"
io_threads = 4
worker_threads = 2
actor_threads = 2
heartbeat_interval = "1s"
worker_check_interval = "2s"
worker_lost_interval = "30s"
log = { level = "info", log_dir = "${BASE}/${node}/logs", file_name = "master.log" }

[journal]
enable = true
backend = "openraft"
hostname = "127.0.0.1"
rpc_port = ${JOURNAL_PORTS[$((i - 1))]}
journal_dir = "${BASE}/${node}/journal"
group_name = "raft-group"
io_threads = 2
worker_threads = 2
journal_addrs = ${JOURNAL_ADDRS}
leader_create_snapshot = false
snapshot_entries = 10
snapshot_min_interval = "0s"
snapshot_read_chunk_size = 4096
snapshot_download_parallel = ${OPENRAFT_DOWNLOAD_PARALLEL:-1}
openraft_election_timeout_min_ms = 1000
openraft_election_timeout_max_ms = 2000
openraft_heartbeat_interval_ms = 300
openraft_heartbeat_min_interval_ms = 200
openraft_install_snapshot_timeout_ms = 120000
openraft_max_payload_entries = 8
openraft_writer_flush_batch_bytes = 8192
openraft_max_in_snapshot_log_to_keep = 1
openraft_purge_batch_size = 1
openraft_backoff = "100ms"
write_acks = "${OPENRAFT_WRITE_ACKS:-quorum}"
conn_timeout_ms = 3000
io_timeout_ms = 10000
rpc_retry_max_duration_ms = 3000
rpc_retry_min_sleep_ms = 100
rpc_retry_max_sleep_ms = 300
conn_retry_max_duration_ms = 3000
conn_retry_min_sleep_ms = 100
conn_retry_max_sleep_ms = 300
log = { level = "info", log_dir = "${BASE}/${node}/logs", file_name = "journal.log" }

[worker]
hostname = "127.0.0.1"
rpc_port = ${WORKER_RPC_PORTS[$((i - 1))]}
web_port = ${WORKER_WEB_PORTS[$((i - 1))]}
data_dir = ["[DISK]${BASE}/${node}/data"]
log = { level = "info", log_dir = "${BASE}/${node}/logs", file_name = "worker.log" }
EOF
}

write_worker() {
  local i=$1 node=$2
  local file="${BASE}/w${i}.toml"
  : > "$file"
  write_common "$file" "$node"
  cat >> "$file" <<EOF

[master]
hostname = "127.0.0.1"
rpc_port = ${MASTER_RPC_PORTS[$((i - 1))]}
web_port = ${MASTER_WEB_PORTS[$((i - 1))]}
meta_dir = "${BASE}/${node}/meta-master"
log = { level = "info", log_dir = "${BASE}/${node}/logs", file_name = "master.log" }

[journal]
enable = true
backend = "openraft"
hostname = "127.0.0.1"
rpc_port = ${JOURNAL_PORTS[$((i - 1))]}
journal_dir = "${BASE}/${node}/journal"
group_name = "raft-group"
journal_addrs = ${JOURNAL_ADDRS}
leader_create_snapshot = false
snapshot_entries = 10
snapshot_min_interval = "0s"
snapshot_read_chunk_size = 4096
snapshot_download_parallel = ${OPENRAFT_DOWNLOAD_PARALLEL:-1}
openraft_election_timeout_min_ms = 1000
openraft_election_timeout_max_ms = 2000
openraft_heartbeat_interval_ms = 300
openraft_heartbeat_min_interval_ms = 200
openraft_install_snapshot_timeout_ms = 120000
openraft_writer_flush_batch_bytes = 8192
openraft_max_in_snapshot_log_to_keep = 1
openraft_purge_batch_size = 1
openraft_backoff = "100ms"
write_acks = "${OPENRAFT_WRITE_ACKS:-quorum}"
conn_timeout_ms = 3000
io_timeout_ms = 10000
rpc_retry_max_duration_ms = 3000
rpc_retry_min_sleep_ms = 100
rpc_retry_max_sleep_ms = 300
conn_retry_max_duration_ms = 3000
conn_retry_min_sleep_ms = 100
conn_retry_max_sleep_ms = 300
log = { level = "info", log_dir = "${BASE}/${node}/logs", file_name = "journal.log" }

[worker]
hostname = "127.0.0.1"
rpc_port = ${WORKER_RPC_PORTS[$((i - 1))]}
web_port = ${WORKER_WEB_PORTS[$((i - 1))]}
data_dir = ["[DISK]${BASE}/${node}/data"]
log = { level = "info", log_dir = "${BASE}/${node}/logs", file_name = "worker.log" }
EOF
}

gen_configs() {
  if [ "${#MASTER_RPC_PORTS[@]}" -ne 3 ] || [ "${#MASTER_WEB_PORTS[@]}" -ne 3 ] ||
     [ "${#JOURNAL_PORTS[@]}" -ne 3 ] || [ "${#WORKER_RPC_PORTS[@]}" -ne 3 ] ||
     [ "${#WORKER_WEB_PORTS[@]}" -ne 3 ]; then
    echo "all port lists must contain exactly 3 ports" >&2
    exit 1
  fi

  JOURNAL_ADDRS="[
    { id = 1, hostname = \"127.0.0.1\", port = ${JOURNAL_PORTS[0]} },
    { id = 2, hostname = \"127.0.0.1\", port = ${JOURNAL_PORTS[1]} },
    { id = 3, hostname = \"127.0.0.1\", port = ${JOURNAL_PORTS[2]} },
]"
  MASTER_ADDRS="[
    { hostname = \"127.0.0.1\", port = ${MASTER_RPC_PORTS[0]} },
    { hostname = \"127.0.0.1\", port = ${MASTER_RPC_PORTS[1]} },
    { hostname = \"127.0.0.1\", port = ${MASTER_RPC_PORTS[2]} },
]"

  for i in 1 2 3; do
    mkdir -p "${BASE}/m${i}/logs" "${BASE}/w${i}/logs"
    write_master "$i" "m${i}"
    write_worker "$i" "w${i}"
  done
  echo "configs written under ${BASE}"
}

service_of() {
  case "$1" in
    m1|m2|m3) echo master ;;
    w1|w2|w3) echo worker ;;
    *) echo "unknown node: $1" >&2; return 1 ;;
  esac
}

start_node() {
  local name=$1 pid_file="${BASE}/$1/pid"
  local service
  service=$(service_of "$name")
  local conf="${BASE}/${name}.toml"
  local dir="${BASE}/${name}"

  if [ ! -f "$conf" ]; then
    echo "missing config $conf; run: BASE=$BASE $0 config" >&2
    exit 1
  fi
  if [ -f "$pid_file" ] && kill -0 "$(cat "$pid_file")" 2>/dev/null; then
    echo "$name already running (pid $(cat "$pid_file"))"
    return 0
  fi
  check_bin
  mkdir -p "$dir/logs"
  nohup "$BIN" --service "$service" --conf "$conf" > "${dir}/stdout.log" 2>&1 &
  local pid=$!
  echo "$pid" > "$pid_file"
  sleep 0.2
  if ! kill -0 "$pid" 2>/dev/null; then
    echo "$name exited during startup; see ${dir}/stdout.log" >&2
    tail -n 20 "${dir}/stdout.log" >&2 || true
    exit 1
  fi
  echo "started $name ($service) pid=$pid"
}

stop_node() {
  local name=$1 pid_file="${BASE}/$1/pid"
  if [ ! -f "$pid_file" ]; then
    echo "no pid file for $name"
    return 0
  fi
  local pid
  pid=$(cat "$pid_file")
  if kill -0 "$pid" 2>/dev/null; then
    kill "$pid" 2>/dev/null || true
    for _ in $(seq 1 50); do
      kill -0 "$pid" 2>/dev/null || break
      sleep 0.2
    done
    if kill -0 "$pid" 2>/dev/null; then
      kill -9 "$pid" 2>/dev/null || true
    fi
  fi
  rm -f "$pid_file"
  echo "stopped $name (pid $pid)"
}

kill9_node() {
  local name=$1 pid_file="${BASE}/$1/pid"
  if [ ! -f "$pid_file" ]; then
    echo "no pid file for $name"
    return 0
  fi
  local pid
  pid=$(cat "$pid_file")
  if kill -0 "$pid" 2>/dev/null; then
    kill -9 "$pid" 2>/dev/null || true
  fi
  rm -f "$pid_file"
  echo "SIGKILLed $name (pid $pid)"
}

master_overviews() {
  for i in 1 2 3; do
    local port=${MASTER_WEB_PORTS[$((i - 1))]}
    echo "m${i} http://127.0.0.1:${port}/api/overview"
    curl -fsS --max-time 2 "http://127.0.0.1:${port}/api/overview" 2>/dev/null || echo "(unreachable)"
    echo
  done
}

show_leader() {
  local port=${MASTER_WEB_PORTS[0]}
  for i in 1 2 3; do
    port=${MASTER_WEB_PORTS[$((i - 1))]}
    local body
    if body=$(curl -fsS --max-time 2 "http://127.0.0.1:${port}/api/overview" 2>/dev/null); then
      if command -v python3 >/dev/null 2>&1; then
        printf 'm%s ' "$i"
        python3 -c 'import json,sys; d=json.load(sys.stdin); print("state=%s active=%s" % (d.get("master_state"), d.get("active_master_web_addr")))' <<<"$body" 2>/dev/null || echo "$body"
      else
        printf 'm%s %s\n' "$i" "$body"
      fi
    fi
  done
}

status_all() {
  for name in m1 m2 m3 w1 w2 w3; do
    if [ -f "${BASE}/${name}/pid" ] && kill -0 "$(cat "${BASE}/${name}/pid")" 2>/dev/null; then
      echo "$name running pid=$(cat "${BASE}/${name}/pid")"
    else
      echo "$name stopped"
    fi
  done
  echo "--- masters ---"
  master_overviews
  echo "--- journal metrics ---"
  for i in 1 2 3; do
    local port=${MASTER_WEB_PORTS[$((i - 1))]}
    echo "m${i}:"
    curl -fsS --max-time 2 "http://127.0.0.1:${port}/metrics" 2>/dev/null \
      | grep -E '^journal_(committed|term|applied|ufs_applied|ufs\{)' || true
  done
}

cleanup() {
  BASE="${BASE%/}"
  if [ -z "$BASE" ] || [[ "$BASE" == *"/../"* ]] || [[ "$BASE" == *"/.." ]]; then
    echo "refusing unsafe BASE: $BASE" >&2
    exit 1
  fi
  case "$BASE" in
    /tmp/curvine-openraft-*|/var/tmp/curvine-openraft-*) ;;
    *)
      echo "refusing cleanup outside /tmp/curvine-openraft-* or /var/tmp/curvine-openraft-*: $BASE" >&2
      exit 1
      ;;
  esac
  for name in m1 m2 m3 w1 w2 w3; do
    stop_node "$name"
  done
  rm -rf -- "$BASE"
  echo "removed $BASE"
}

cmd="${1:-}"
case "$cmd" in
  config) gen_configs ;;
  start) start_node "${2:?node required}" ;;
  start-masters)
    for name in m1 m2 m3; do start_node "$name"; done
    ;;
  start-workers)
    for name in w1 w2 w3; do start_node "$name"; done
    ;;
  start-all)
    for name in m1 m2 m3 w1 w2 w3; do start_node "$name"; done
    ;;
  stop) stop_node "${2:?node required}" ;;
  stop-all)
    for name in m1 m2 m3 w1 w2 w3; do stop_node "$name"; done
    ;;
  restart)
    name="${2:?node required}"
    stop_node "$name"
    start_node "$name"
    ;;
  kill9) kill9_node "${2:?node required}" ;;
  status) status_all ;;
  leader) show_leader ;;
  cleanup) cleanup ;;
  *)
    usage
    exit 1
    ;;
esac
