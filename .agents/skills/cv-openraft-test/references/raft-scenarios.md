# Full-Scenario Raft Verification Checklist

Each scenario must include prerequisites, commands or steps, observable evidence, and automated coverage or gaps. Items marked as "gap" cannot be replaced by existing module unit tests when drawing end-to-end conclusions.

## Automated Layers and Per-Item Filtering

```bash
# Static checks and build
cargo fmt --all -- --check
cargo clippy -p curvine-openraft -p curvine-master --all-targets \
  -- --deny=warnings --allow clippy::uninlined-format-args
cargo build --release -p curvine-server -p curvine-cli

# OpenRaft core unit tests for storage/snapshot/state machine
cargo test -p curvine-openraft --lib
cargo test -p curvine-openraft --lib log::rocks_log_storage
cargo test -p curvine-openraft --lib snapshot::snapshot_dir_manager
cargo test -p curvine-openraft --lib snapshot::download_handler
cargo test -p curvine-openraft --lib snapshot::download_job
cargo test -p curvine-openraft --lib state_machine::kv_state_machine
cargo test -p curvine-openraft --lib conf

# Lab integration tests
cargo test -p curvine-openraft --test single_node
cargo test -p curvine-openraft --test three_node

# Master state machine, legacy data conversion, config, and recovery markers
cargo test -p curvine-master --lib journal
cargo test -p curvine-master --lib master::journal::legacy_convert_tests
cargo test -p curvine-master --lib master::journal::tests::journal_system_tests
cargo test -p curvine-master --lib master::journal::journal_loader

# Basic FS paths with three real masters and three workers
cargo test -p curvine-tests --test openraft_fs_test -- --nocapture
```

## Scenario Details

### R1 Three-Node Leader Election and Stable Roles

```bash
S=.agents/skills/cv-openraft-test/scripts/openraft-3node.sh
BASE=/tmp/curvine-openraft-3node "$S" config
BASE=/tmp/curvine-openraft-3node "$S" start-all
BASE=/tmp/curvine-openraft-3node "$S" leader
BASE=/tmp/curvine-openraft-3node "$S" status
```

- Pass criteria: all three masters run durably; `/api/overview` shows exactly one `Active` and the rest `Standby`, with `active_master_web_addr` pointing to the same leader; `journal_term` is consistent or non-decreasing; no sustained election storm.
- Automated coverage: `three_node::three_nodes_elect_one_leader_and_replicate_writes`.

### R2 Metadata CRUD and Three-Node Read Consistency

Use the CLI with three different `--conf` values pointing to `m1/m2/m3.toml` to run mkdir, put, cat, stat, ls, rename, overwrite, delete, recursive delete, chmod/chown, and du/count. Include empty files, deep directories, missing parent directories, delete-then-recreate, and error paths.

```bash
CLI=./target/release/curvine-cli
BASE=/tmp/curvine-openraft-3node
printf 'v1\n' > "$BASE/v1.txt"
printf 'v2\n' > "$BASE/v2.txt"
"$CLI" --conf "$BASE/m1.toml" fs mkdir -p /raft-test/sub
"$CLI" --conf "$BASE/m1.toml" fs put "$BASE/v1.txt" /raft-test/a.txt
for n in m1 m2 m3; do "$CLI" --conf "$BASE/${n}.toml" fs cat /raft-test/a.txt; done
"$CLI" --conf "$BASE/m1.toml" fs put "$BASE/v2.txt" /raft-test/a.txt
for n in m1 m2 m3; do "$CLI" --conf "$BASE/${n}.toml" fs cat /raft-test/a.txt; done
"$CLI" --conf "$BASE/m1.toml" fs mv /raft-test/a.txt /raft-test/sub/a-moved.txt
"$CLI" --conf "$BASE/m2.toml" fs stat /raft-test/sub/a-moved.txt
"$CLI" --conf "$BASE/m3.toml" fs rm /raft-test/sub/a-moved.txt
"$CLI" --conf "$BASE/m1.toml" fs stat /raft-test/sub/a-moved.txt   # expected to fail
```

- Pass criteria: after every write, all three nodes read the same result; overwrites are the complete v1 or v2; old state is invisible after delete/move; no duplicate inodes or ghost paths.
- Automated coverage: `curvine-tests/tests/openraft_fs_test.rs::openraft_cluster_fs_basic_operations`.

### R3 Follower Periodic Snapshots and Reporting

```bash
for i in $(seq -w 1 40); do
  "$CLI" --conf "$BASE/m1.toml" fs mkdir -p "/raft-test/ops/f$i"
done
grep -h 'journal snapshot created' "$BASE"/m*/logs/*.log
grep -h 'report snapshot' "$BASE"/m*/logs/*.log
grep -h 'register snapshot from node id' "$BASE"/m*/logs/*.log
```

- Pass criteria: a non-leader follower creates a snapshot after `applied_op_id - last_op_id > snapshot_entries`; logs contain `journal snapshot created: node ...`, `report snapshot ... accepted`, and the leader logs `register snapshot from node id ...`.
- Automated coverage: `leader_snapshot_entry_saves_snapshot_and_ignores_other_nodes`, `follower_requests_snapshot_after_op_threshold_and_freezes`, `snapshot_round_trip_restores_metadata_and_op_watermark`.

### R4 Leader Does Not Create Periodic Snapshots

First determine the current leader ID and election time/log line number, then run the R3 writes:

```bash
"$S" leader
grep -n 'journal snapshot created' "$BASE/m1/logs/journal.log" "$BASE/m2/logs/journal.log" "$BASE/m3/logs/journal.log"
grep -n 'journal snapshot created: node <leader_id>' "$BASE/m<leader_id>/logs/journal.log"
```

- Pass criteria: after becoming leader, no new `journal snapshot created` appears for the leader itself, while it still registers follower snapshots and advances purge. Do not count follower logs from before election as failures.
- Exception: explicitly running `curvine snapshot create [--force]` produces `create leader snapshot, source ..., dir ..., entries ...` and writes a SnapshotEntry. This is the admin compaction path and is not prohibited by `leader_create_snapshot=false`.
- Automated coverage: `leader_does_not_trigger_the_follower_snapshot_policy`, `leader_snapshot_reuses_the_stored_barrier_snapshot`; config default behavior is covered by `leader_snapshot_default_follows_group_size`.

### R5 Snapshot Download, Restore, and Install (Follower and Old Leader)

Follower catch-up:

```bash
BASE=/tmp/curvine-openraft-3node "$S" stop m2
# Write more than two snapshot cycles, e.g. 60 mkdir calls
BASE=/tmp/curvine-openraft-3node "$S" start m2
grep -h -E 'download start|download complete|journal snapshot restored|journal snapshot installed|snapshot from node' \
  "$BASE"/m*/logs/*.log
```

Leader restart:

```bash
leader_id=$(for i in 1 2 3; do
  port=$((19001 + 10 * (i - 1)))
  state=$(curl -fsS "http://127.0.0.1:${port}/api/overview" \
    | python3 -c 'import json,sys; print(json.load(sys.stdin).get("master_state",""))')
  [ "$state" = "Active" ] && echo "$i"
done)
# Confirm exactly one node ID is printed, then stop it
BASE=$BASE "$S" stop "m${leader_id}"
# Wait for the other two to elect a new leader; keep writing and trigger snapshots; confirm the new leader serves normally
BASE=$BASE "$S" start "m${leader_id}"
grep -h -E 'download start|download complete|journal snapshot restored|journal snapshot installed' \
  "$BASE/m${leader_id}/logs/"*.log
```

- Pass criteria: the restarted node logs `Snapshot ... download start, files ..., size ..., parallel ..., owner node ...`, `Snapshot ... download complete`, `journal snapshot restored`, and `journal snapshot installed`; `journal_applied` catches up to the leader; all writes made while lagging are readable.
- Automated coverage: `three_node::late_follower_downloads_and_installs_the_leaders_snapshot` starts a cold-start follower after the leader creates and purges a snapshot, performs a real remote `DownloadJob` into an independent checkpoint directory and installs it, and asserts data is readable and directory/`node_id` are correct; `single_node` covers the local path, and `OPENRAFT_STARTUP` crash tests cover local startup snapshot recovery. Live testing still needs to cover real three-master startup configuration, old leader restart download, and concurrent snapshot/pin stress.

### R6 Pin Protection and Concurrent Retire

Regenerate configuration with `OPENRAFT_DOWNLOAD_PARALLEL=2` (or higher) and start it, keeping `snapshot_entries=10` and `snapshot_min_interval="0s"`. Stop one follower and create multiple snapshots; restart it and immediately keep writing so the owner continues creating and retiring snapshot directories during download. Repeat 2 to 3 rounds.

- Pass criteria: downloads complete and pass verification; logs contain no `snapshot directory is being deleted`, `failed to remove retired snapshot dir`, `verification failed`, or missing-file errors; preview directories are not deleted while an open transfer has not completed.
- Automated coverage (deterministic internal evidence, cannot be omitted):
  - `snapshot_dir_manager`: `retire_keeps_a_pinned_directory_until_the_last_guard_drops`, `keeping_a_retired_directory_prevents_its_sweep`, `pin_is_refused_while_a_directory_is_being_deleted`, `schedule_sweep_removes_the_directory_without_waiting`, `cleanup_orphans_removes_unreferenced_checkpoints_and_keeps_current`.
  - `download_handler`: `a_failed_chunk_releases_the_directory_pin`, `complete_transfer_streams_chunks_verifies_checksum_and_releases_pin`, `protocol_errors_release_the_pin_and_reject_a_stale_manifest`.

### R7 Log Purge and Watermarks

```bash
grep -h -E 'journal purged:|journal purge reclaimed' "$BASE"/m*/logs/*.log
curl -fsS http://127.0.0.1:19001/metrics | grep -E '^journal_(committed|term|applied|ufs_applied|ufs\{)'
```

- Pass criteria: logical hiding advances to the snapshot safety boundary; physical deletion is constrained by `openraft_max_in_snapshot_log_to_keep` and the durable snapshot's UFS watermark and never crosses the watermark; logs retained while UFS has not advanced are not lost and are reclaimed by later purges.
- Automated coverage: `rocks_log_storage` cases `purge_removes_entries_up_to_the_boundary`, `purge_beyond_the_durable_snapshot_errors`, `purge_retains_entries_above_the_ufs_watermark`, `later_purge_reclaims_replayed_retained_entries`, `truncate_none_preserves_retained_entries`, `restart_preserves_retained_entries_and_physical_floor`, `purge_without_ufs_progress_persists_physical_floor`, `purge_is_idempotent_and_tracks_its_floor`.

### R8 Lagging Follower and Purge Beyond Local Tail

1. Stop a follower.
2. Write enough entries on the leader to trigger multiple snapshot rounds so the leader's registered snapshot index exceeds that node's old tail, and continue advancing purge.
3. After restart, confirm it installs the remote snapshot and catches up.

- Pass criteria: no `RaftCore::main error`, missing logs, or repeated download storms; purge after install may advance beyond the old local tail and logs must not move backward; all three nodes read consistently.
- Automated coverage: `rocks_log_storage` cases `purge_beyond_tail_advances_floor_and_tail`, `purge_after_installing_a_snapshot_beyond_the_local_tail`, `restart_restores_the_purge_floor`; retain download and install logs in live testing.

### R9 Download Failures, No Internal Retries, and Staging Cleanup

After `DownloadJob` fails, it does not perform file-level internal retries: the failed job returns an error, `StagingGuard` cleans up the new directory, and the sender's pin is released with the chunk/connection. The upper layer initiates another install attempt later, restarting the node if necessary.

Automated verification:

```bash
cargo test -p curvine-openraft --lib snapshot::download_job
cargo test -p curvine-openraft --lib snapshot::download_handler a_failed_chunk_releases_the_directory_pin
cargo test -p curvine-openraft --lib snapshot::file_writer
```

`download_job` already has a real RPC download test: `download_job_copies_files_in_parallel_and_restores_metadata` verifies concurrent multi-file transfer and content/mtime restoration; `checksum_mismatch_fails_and_removes_the_staging_directory` injects a bad checksum and verifies `verification failed` with staging cleanup; parallelism calculation tests remain. `fault_snapshot::truncate_and_fetch_fault_points_fire_and_recover` also verifies the `openraft.snapshot.install.before_fetch` `return_error` path. The remaining gap is an automated loop proving the upper layer re-initiates install after failure; live testing can still use `fault-chaos.md` rules to observe failure, staging cleanup, and recovery after clearing rules.

### R10 Parallel Download

Generate configuration with `OPENRAFT_DOWNLOAD_PARALLEL=4` and run R5. Confirm the log reports `parallel` as 4, each snapshot file uses an independent connection, and the final chunk checksum is verified; actual concurrency must not exceed `min(parallel, file_count)`. No files overwrite or miss each other.

- Automated coverage: `download_job_copies_files_in_parallel_and_restores_metadata` uses two files and `parallel=2`, counts simultaneously open download connections, and asserts maximum concurrency is 2 (not 1 and not above the configured value); `effective_parallel` unit tests cover parallelism truncation. Live testing still needs `OPENRAFT_DOWNLOAD_PARALLEL=4` to verify logs and real cluster behavior.

### R11 Stale and Erroneous Snapshot Reports

Implementation is in `handle_report_snapshot`: non-leaders return not leader; when `index < registered`, the leader logs `reject stale snapshot report from node id ..., dir ..., index ...: registered index is ...` and returns `accepted=false`, while the follower logs `report snapshot ... rejected: leader has a newer snapshot`; an erroneous snapshot does not overwrite a newer snapshot already registered by the leader.

- Current status: `stale_snapshot_report_is_rejected_without_overwriting_newer_snapshot` automatically verifies stale reports return `false` without overwriting the newer registered snapshot or deleting the stale directory; `three_node::follower_rejects_snapshot_report_and_leader_accepts_it` verifies over RPC that a follower rejects reports and hints at the leader, while the leader accepts reports. There is still no dedicated automated test for malformed or content-invalid reports.

### R12 Leader Transfer

RPC, codec, server/client dispatch, and `RaftNetworkV2::transfer_leader` exist, but there is currently no CLI/HTTP admin command.

- Pass criteria: after calling `transfer_leader(to)`, the target becomes the new leader and the old leader demotes to follower; the term increases or remains valid; committed data and linearizable reads lose nothing; if the target fails, transfer fails and the original leader remains available.
- Automated coverage: `three_node::leader_transfer_moves_leadership_and_keeps_data` triggers `transfer_leader`, waits for the target to become leader, verifies all three nodes see the new leader, and validates data consistency via leader/follower reads before and after transfer; `proto_utils::transfer_leader_request_round_trip` covers encoding/decoding with and without `last_log_id`. The transfer-target failure path and CLI/HTTP admin entry point remain gaps.

### R13 Log Conflicts, Truncation, and Corruption

Automated coverage:

```bash
cargo test -p curvine-openraft --lib log::rocks_log_storage
```

Key cases: `append_overwrites_the_suffix`, `append_below_purge_marker_errors`, `truncate_keeps_the_boundary_entry`, `truncate_beyond_tail_errors`, `truncate_none_clears_everything`, `non_contiguous_append_errors`, `append_leaving_a_hole_errors`, `concurrent_reads_see_growing_prefixes`, `concurrent_reads_survive_purge_and_truncate`. The scenario where an old leader's log reverts, is truncated, and is overwritten after a network partition is covered by `fault_chaos`; `fault_snapshot::truncate_and_fetch_fault_points_fire_and_recover` verifies `openraft.storage.before_truncate/after_truncate` fire at runtime and log boundaries remain correct after truncation.

### R14 Single-Node Startup, Restart, and Recovery

- Automated coverage: `single_node` cases `submit_write_reports_commit_before_completion`, `single_node_applies_writes_and_serves_reads`, `restarted_node_recovers_committed_state_and_accepts_writes` (restarts in the same directory, reads old data, and continues writing); `kv_state_machine` cases `startup_installs_the_snapshot_and_recovers_progress`, `installed_state_survives_a_restart`, `snapshot_is_checkpointed_and_recorded_in_the_log_storage`, `install_snapshot_rolls_the_state_back_to_the_checkpoint`.
- A live single node is not a substitute for three nodes: use an independent temporary config with 1 journal addr, write, restart, and read again. With default `leader_create_snapshot=None`, a single node creates leader snapshots; trigger with `snapshot_entries` and verify snapshot and log durability.

### R15 Pre-Vote, Reversion, and Configuration Validation

```bash
cargo test -p curvine-openraft --lib conf
cargo test -p curvine-master --lib master::journal::tests::journal_system_tests openraft_backend_requires_journal_enabled
```

`conf` covers: `heartbeat_suppression_must_leave_room_before_election_min` (strictly greater), `quorum_loss_probe_interval_must_cover_lease_and_one_election_timeout`, `zero_openraft_writer_flush_batch_bytes_is_rejected`, `heartbeat_at_the_minimum_election_timeout_is_rejected`, `payload_entries_times_batch_bytes_must_fit_one_frame`; `defaults_map_to_the_openraft_config` confirms `enable_pre_vote = true` and `enable_leader_restore = false`. When configuration is changed to illegal values, the service must reject them during startup validation, not start in a broken state.

- Automated behavior coverage: `fault_chaos::pre_vote_keeps_an_isolated_follower_from_disrupting_the_leader` isolates a follower, records PreVote execution at `openraft.network.before_send`, verifies its term does not increase and the original leader remains available while the majority keeps writing, and verifies all three nodes catch up after recovery.
- Current gaps: runtime behavior for `quorum_loss_probe_interval`, `enable_leader_restore`, and `allow_log_reversion` still has only config validation, with no automated behavior tests.

### R16 Legacy raft-rs Conversion, Dirty Directories, and Recovery Markers

```bash
cargo test -p curvine-master --lib master::journal::legacy_convert_tests
cargo test -p curvine-master --lib master::journal::tests::journal_system_tests
```

- Conversion cases cover logs without snapshots, real snapshots, lagging UFS watermarks, membership configuration, rejecting unsafe snapshot/membership/pending config changes, retaining the old directory and cleaning staging on failure, and OpenRaft replay startup after conversion. Conversion is one-way: new writes go only to `<journal_dir>_openraft`, and the old directory is retained as `<journal_dir>-raftrs`.
- Configuration safety: `require_existing_master_data_refuses_dirty_non_format_dirs` proves `format_master=false` rejects dirty directories; `openraft_backend_requires_journal_enabled`.
- Membership recovery/rebuild: `journal_recovery_marker_is_allowed_but_unknown_entries_are_rejected`, `recovery_marker_is_not_allowed_in_the_meta_directory`, `recovery_refuses_formatting_or_disabled_journal`; the recovery marker is at `<journal_dir>_openraft/member-recovery-in-progress`. These verify only marker and directory safety, not the actual OpenRaft membership change/rebuild/rejoin flow. Live membership rebuild must first stop the node, retain and verify all data that cannot be lost, and must not treat deleting directories as a normal restart. Actual membership recovery is an **end-to-end gap**.

### R17 Ack Modes (quorum and leader)

The same test set must run at least one round under each of `OPENRAFT_WRITE_ACKS=quorum` and `OPENRAFT_WRITE_ACKS=leader`; fault-injection and chaos tests use `CURVINE_WRITE_ACKS` and must run 20 rounds per mode (`failpoint_crash_test` and `chaos_metadata_test`, 2 × 20 = 80 rounds total).

- `quorum`: the leader returns after majority acknowledgement; writes must not be successfully acknowledged when the leader is in a minority/partition.
- `leader`: the leader returns after local apply/enqueue and does not guarantee majority durability when returning; a hard leader crash may lose recently written data that the client saw succeed. Acceptance must follow each mode's semantics: do not report acknowledged data loss under `leader` as a consistency bug, and do not use `leader` where strong acknowledgement is required.
- Current coverage: `check_offline` in the crash matrix and chaos tests check that quorum acknowledged writes are not lost; both modes check restart after crash, replay without fatal errors, unique inodes, no ghost paths, no corruption, and consistent cross-node `sum_hash`; `leader` only allows loss of recently returned writes before a hard crash and does not allow consistency/integrity errors. `JournalConfirm` unit tests `confirm_wakes_a_waiting_ticket`, `confirm_is_monotonic_and_an_already_confirmed_ticket_never_blocks`, `close_fails_unconfirmed_tickets_but_not_confirmed_ones` cover wait wake-up, monotonic watermark, and close semantics. There is still no dedicated test asserting writes on an isolated old leader return errors; live testing also needs "after isolating the leader, writes to the old leader should fail/time out while writes to the majority succeed".

### R18 Network Faults, Partitions, and Reversion

Automatically covered by `fault_chaos`: one-way follower reply loss still commits through the other follower and that follower keeps applying; bidirectional leader isolation lets the other two nodes elect a new leader and serve reads/writes; after network recovery, the old leader reverts and catches up with all three nodes consistent; it also installs an `openraft.network.after_send` record rule and asserts `executions > 0`; `pre_vote_keeps_an_isolated_follower_from_disrupting_the_leader` covers isolated-follower pre-vote stability. See [fault-chaos.md](fault-chaos.md).

### R19 Crash Recovery Matrix

`failpoint_crash_test` covers four OpenRaft matrices: startup, post-startup, single-node snapshots, and multi-node snapshots, and checks acknowledged/unacknowledged semantics and logs after restart for points in the matrix; the gate requires 20 rounds under each of `quorum` and `leader`. Note that points in `OPENRAFT_CATALOG_ONLY` such as vote/truncate/network/remote install fetch only verify linkage into the catalog and do not execute crashes; the install apply points in `OPENRAFT_STARTUP` exercise local snapshot recovery, not remote download. See [fault-chaos.md](fault-chaos.md).

### R20 Chaos Test

`chaos_metadata_test` randomly `SIGKILL`s masters with three real masters + a worker and 40 concurrent clients, then checks content, inode uniqueness, ghost paths, replay logs, and offline `sum_hash` after restart; the gate requires 20 rounds under each of `quorum` and `leader`, with `quorum` not losing acknowledged writes and `leader` allowing only loss of recently returned writes. See [fault-chaos.md](fault-chaos.md).

### R21 Corrupted or Truncated Snapshots

- Automated coverage: `rocks_log_storage::snapshot_without_meta_is_rejected` and `corrupt_snapshot_bytes_are_rejected` cover persisted snapshot data corruption/missing metadata; `download_job::checksum_mismatch_fails_and_removes_the_staging_directory` injects a bad checksum and verifies `verification failed` and staging cleanup. End-to-end rejection of a corrupted downloaded snapshot install still has no automated case.
- Live extension (disposable clusters only): stop a follower, truncate or tamper with files in its `meta/checkpoint/ck-*`, and restart it; observe an explicit rejection/error, never a silent bad-snapshot install. Recovery is to clear all test directories for that node and re-download the snapshot as an empty node, confirming metadata integrity. There is currently no automated case covering an "end-to-end corrupted downloaded file"; record it as a gap.

### R22 UFS Watermark, Replay, and Failover

- Existing `curvine-server/tests/ufs_replay_failover_test.rs` covers only the raft-rs backend and cannot serve as an OpenRaft gate; `curvine-master --lib journal_loader` and `journal_state_machine` cases `lagging_ufs_marker_does_not_regress_applied_op_id` and `automatic_snapshot_does_not_wait_for_ufs_watermark` cover watermark semantics.
- The OpenRaft end-to-end UFS scenario is a **gap**: it requires an independent config with UFS enabled, triggers snapshots and purge while `journal_applied > journal_ufs_applied`, and after failover has the new leader continue replaying until UFS files match Curvine metadata. Do not substitute raft-rs test results.

### R23 Data-Plane and Worker Failures

- Use CLI/FS to write large and small files with multiple replicas. Stop one worker, trigger missing replicas, then restore the worker and verify read content, checksums, replica recovery, and metadata locations.
- Automated coverage: `openraft_fs_test` only verifies basic CRUD with three masters/three workers and does not cover worker failures; existing `fallback_read_test`, `block_checksum_test`, etc. are not part of the OpenRaft-specific gate. Worker failures under OpenRaft are a **gap** requiring live tests or new cases.

### R24 RPC Codec

`proto_utils` unit tests cover round-trips for AppendEntries requests/responses, Vote, ReportSnapshot, SnapshotResponse, TransferLeaderRequest (with and without `last_log_id`), TransferLeaderResponse, and FullSnapshot requests. `download_handler` unit tests cover download Open/chunk response framing, final-chunk headers and additive checksums, ordering errors, duplicate opens, and manifest-change rejection; there is still no separate `SnapshotDownloadRequestProto`/`SnapshotDownloadResponseProto` proto round-trip test, which cannot be replaced by ad-hoc independent codec tests for abnormal fields.

## Suggested Release Gate

Must pass: `cargo fmt`, `clippy`, `curvine-openraft --lib`, `single_node`, `three_node`, `curvine-master --lib journal`, `curvine-tests --test openraft_fs_test`, `fault_snapshot`, `fault_chaos`, 20 rounds each of `failpoint_crash_test` and `chaos_metadata_test` under both `quorum` and `leader` (`quorum` must not lose acknowledged writes; `leader` may only lose recently returned writes; neither may corrupt data, duplicate inodes, create ghost paths, fail replay, or diverge across nodes), plus the core live three-node paths R1–R9 and R18. Current automated gaps include R5 real master restart download and pin stress, R9 upper-layer failure retry loop, R11 malformed/erroneous reports, R12 transfer-target failure and admin entry point, R15 quorum-loss probe/leader restore behavior, R16 actual membership recovery, R17 isolated old-leader write failure, R21 end-to-end corrupted download/install, R22 OpenRaft UFS, R23 data-plane faults, and R24 independent download message boundary encoding/decoding. When changes touch these paths, add tests; do not claim they are verified verbally.
