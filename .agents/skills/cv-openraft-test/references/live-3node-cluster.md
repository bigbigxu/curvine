# Live Three-Node Cluster

## Directories and Ports

The default script uses the following isolated resources; all ports can be overridden with environment variables:

| Node | Processes | Master RPC | Master Web | Journal RPC | Worker RPC | Worker Web |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | `m1`, `w1` | 18995 | 19001 | 18996 | 19101 | 19201 |
| 2 | `m2`, `w2` | 19005 | 19011 | 18997 | 19102 | 19202 |
| 3 | `m3`, `w3` | 19015 | 19021 | 18998 | 19103 | 19203 |

All data directories live under `BASE`, defaulting to `BASE=/tmp/curvine-openraft-3node`:

- `m1..m3/meta`: master RocksDB metadata.
- `m1..m3/journal`: base `journal_dir` from configuration.
- `m1..m3/journal_openraft`: actual log storage directory used by OpenRaft, i.e. `<journal_dir>_openraft`. If `journal_dir` is changed to another path, the backend directory derives by the same rule rather than a fixed name.
- `m1..m3/meta/checkpoint/ck-*`: metadata snapshot directories.
- `w1..w3/data`: worker data directories.
- `m*/logs`, `w*/logs`: `curvine.log`, `master.log`, `journal.log`, `worker.log`; process stdout is in `<node>/stdout.log`.

If legacy raft-rs logs are found under `journal_dir`, OpenRaft performs a one-way conversion: the result is written to `<journal_dir>_openraft`, and the old directory is retained as `<journal_dir>-raftrs`. Switching back to raft-rs loses writes made after conversion. To reset the cluster, delete the entire node directory; do not delete only `meta` or only `journal`. `format_master=false` rejects startup on dirty directories.

## Generate Configuration and Start/Stop

```bash
SCRIPT=.agents/skills/cv-openraft-test/scripts/openraft-3node.sh
BASE=/tmp/curvine-openraft-3node BIN=./target/release/curvine-server "$SCRIPT" config
BASE=/tmp/curvine-openraft-3node BIN=./target/release/curvine-server "$SCRIPT" start-all
```

Key configuration generated in `m*.toml` and `w*.toml`:

```toml
cluster_id = "openraft3n"
format_master = false
format_worker = false

[fault_injection]
enabled = false

[master]
hostname = "127.0.0.1"
rpc_port = 18995          # differs per node
web_port = 19001          # differs per node
meta_dir = "/tmp/curvine-openraft-3node/m1/meta"
log = { level = "info", log_dir = "/tmp/curvine-openraft-3node/m1/logs", file_name = "master.log" }

[journal]
enable = true
backend = "openraft"
hostname = "127.0.0.1"
rpc_port = 18996
journal_dir = "/tmp/curvine-openraft-3node/m1/journal"
journal_addrs = [
  { id = 1, hostname = "127.0.0.1", port = 18996 },
  { id = 2, hostname = "127.0.0.1", port = 18997 },
  { id = 3, hostname = "127.0.0.1", port = 18998 },
]
leader_create_snapshot = false
snapshot_entries = 10
snapshot_min_interval = "0s"
snapshot_read_chunk_size = 4096
snapshot_download_parallel = 1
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
write_acks = "quorum"
log = { level = "info", log_dir = "/tmp/curvine-openraft-3node/m1/logs", file_name = "journal.log" }

[worker]
hostname = "127.0.0.1"
rpc_port = 19101
web_port = 19201
data_dir = ["[DISK]/tmp/curvine-openraft-3node/m1/data"]
log = { level = "info", log_dir = "/tmp/curvine-openraft-3node/m1/logs", file_name = "worker.log" }
```

The script generates `w1..w3.toml` together with `m1..m3.toml`, including full `[master]`, `[journal]`, and `[worker]` sections and per-node directories; do not generate only master configs. Adjust permissions, ports, or parallelism through script environment variables:

| Variable | Purpose |
| --- | --- |
| `OPENRAFT_MASTER_RPC_PORTS`, `OPENRAFT_MASTER_WEB_PORTS`, `OPENRAFT_JOURNAL_PORTS`, `OPENRAFT_WORKER_RPC_PORTS`, `OPENRAFT_WORKER_WEB_PORTS` | Override the three-node port lists; each must contain exactly 3 ports |
| `OPENRAFT_DOWNLOAD_PARALLEL` | Sets `snapshot_download_parallel`, default 1; use 2 or more for parallel download tests |
| `OPENRAFT_WRITE_ACKS` | `quorum` (default) or `leader` |

After overriding ports or parallelism, include the same environment variables in subsequent `start/status/leader` commands. Before changing configuration, run `stop-all`, then rerun `config` and start again. Running only `config` does not delete existing RocksDB data; use `cleanup` for a clean reset.

Common control commands:

```bash
S=.agents/skills/cv-openraft-test/scripts/openraft-3node.sh
BASE=$BASE "$S" status
BASE=$BASE "$S" leader
BASE=$BASE "$S" restart m2
BASE=$BASE "$S" kill9 m1
BASE=$BASE "$S" stop-all
BASE=$BASE "$S" cleanup
```

`cleanup` only deletes paths under `/tmp/curvine-openraft-*` or `/var/tmp/curvine-openraft-*` and stops all nodes first. If `BASE` does not match those prefixes, the script refuses to delete it. Do not run chaos or crash matrices concurrently against a cluster being used for validation.

## Configuration Notes

| Configuration | Test purpose and constraints |
| --- | --- |
| `leader_create_snapshot = false` | In a three-node cluster, followers create and report periodic snapshots, and the leader only registers and reuses the barrier. Default `None` creates snapshots on single-node clusters and does not create them on multi-node clusters. `curvine snapshot create` is an explicit admin path and is not blocked by this switch; it creates a checkpoint and writes a SnapshotEntry. |
| `snapshot_entries = 10` | A follower triggers after `applied_op_id - last_op_id > snapshot_entries` (strictly greater); set to 0 to disable automatic snapshots |
| `snapshot_min_interval = "0s"` | Disables the minimum snapshot interval to make consecutive snapshots and pin stress testing easier |
| `snapshot_read_chunk_size = 4096` | Forces small-chunk downloads and final-chunk checksum verification |
| `snapshot_download_parallel` | One connection per file; actual parallelism is `min(configured value, file count)`, at least 1 |
| `openraft_max_in_snapshot_log_to_keep = 1` | Shrinks the log retention window to observe logical hiding and physical purge faster |
| `openraft_purge_batch_size = 1` | Advances purge in small batches for easier log observation |
| `write_acks = "quorum"` | Returns after majority acknowledgement; `"leader"` returns after local apply/enqueue on the leader without waiting for majority acknowledgement. Both modes must run. |
| `openraft_election_timeout_min_ms`, `openraft_heartbeat_min_interval_ms`, `openraft_heartbeat_interval_ms` | Must satisfy `heartbeat_min_interval_ms + heartbeat_interval_ms < election_timeout_min_ms`; example: `200 + 300 < 1000` |
| `openraft_quorum_loss_probe_interval_ms` | Must be 0, or at least `2 * openraft_election_timeout_max_ms` |
| `openraft_writer_flush_batch_bytes` | Must be non-zero; 0 is rejected at startup |

## Role, Log, and Watermark Evidence

After startup, use `/api/overview` first to confirm exactly one `master_state = "Active"` and the rest are `Standby`. The `leader` command prints each master's `master_state` and `active_master_web_addr`; `status` also reads `journal_committed`, `journal_term`, `journal_applied`, `journal_ufs_applied`, and `journal_ufs{kind=...}` from `/metrics`.

To determine whether the current leader creates periodic snapshots, do not simply check the full log for `journal snapshot created`, because the node may have created snapshots as a follower before becoming leader. Record the election time and log line position first, then keep writing after election and check:

```bash
logs="$BASE/m1/logs/journal.log $BASE/m2/logs/journal.log $BASE/m3/logs/journal.log"
grep -n 'journal snapshot created' $logs
grep -n 'register snapshot from node id' $logs
grep -n 'journal snapshot created: node <leader_id>' "$BASE/m<leader_id>/logs/journal.log"
```

The expectation is no new `journal snapshot created` with the leader's ID after it becomes leader; meanwhile other followers create new snapshots, and the leader logs `register snapshot from node id ...` and `journal purged:`. If `curvine snapshot create` is run manually, `create leader snapshot, ...` on the leader is expected and is not a periodic-policy failure.

Log files:

- `<node>/logs/master.log`: master metadata and state machine logs, including snapshot report, registration, recovery, install, snapshot creation, and purge logs.
- `<node>/logs/journal.log`: OpenRaft library, download job, and RPC logs.
- `<node>/logs/worker.log`: worker logs.
- `<node>/stdout.log`: process startup and panic/abort output.

When scanning normal paths for `ERROR`, first exclude expected errors allowed by negative scenarios (for example, rejected stale snapshots or injected faults). Do not inspect only the default log directory or a single file.

## Observable Acceptance for Snapshot Download, Install, and Pinning

One remote install should show all of the following:

```bash
grep -h -E 'Snapshot .* download start|Snapshot .* download complete|journal snapshot restored|journal snapshot installed' \
  "$BASE"/m*/logs/journal.log "$BASE"/m*/logs/master.log
grep -h 'snapshot from node' "$BASE"/m*/logs/journal.log
```

Acceptance requirements:

- Download logs include file count, size, parallelism, and owner node; restore and install appear after completion.
- Post-install `journal_applied` converges to the leader, and both old and new data are readable.
- When download parallelism is greater than 1, connection count must not exceed `min(parallel, file count)`. On transfer failure, `DownloadJob` does not retry internally; after the error is returned, the upper-layer snapshot install flow initiates another attempt, and the failed job cleans up its staging directory.
- Deterministic pin evidence is covered by automated tests `a_failed_chunk_releases_the_directory_pin` and `retire_keeps_a_pinned_directory_until_the_last_guard_drops`. Live testing must observe that when concurrent new snapshots and retires are triggered, downloads still complete and logs contain no `snapshot directory is being deleted`, `failed to remove retired snapshot dir`, `verification failed`, or missing-file errors. Do not infer that pinning was never exercised merely from "no errors"; combine it with test results.
