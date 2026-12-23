---
name: cv-openraft-test
description: End-to-end test guide for Curvine OpenRaft Raft scenarios, covering three-node clusters, metadata reads/writes, snapshot download/install and pinning, log purge, leader/follower snapshot policies, restart catch-up, configuration boundaries, fault injection, and chaos testing. Use when validating Curvine OpenRaft journal changes, running three-node Raft tests, or troubleshooting snapshot/log/failover issues.
---

# cv-openraft-test

Systematically validate the Curvine OpenRaft journal backend. Use a layered approach: run repeatable automated tests first, then use a live three-node cluster for behavior that requires inspecting logs and processes. Reuse the existing standalone fault-injection and chaos suites instead of rewriting their implementations.

## Scope

- Single-node, three-node, and multi-node Raft clusters using `journal.backend = "openraft"`.
- `curvine-openraft` log storage, snapshot directory/pinning, state machine, and RPC paths.
- Master integration for metadata reads/writes, snapshot reporting/registration, log reclamation, restart catch-up, and failover.
- Reuse `curvine-fault`, `failpoint_crash_test`, and `chaos_metadata_test`; do not reimplement them.

## Safety and Hard Rules

1. Run only in isolated environments, temporary directories, and temporary ports. Never run fault injection, crash tests, or chaos tests against shared or production clusters.
2. The OpenRaft backend directory is `<journal_dir>_openraft`, not a fixed directory name. In the default three-node template, `journal_dir=<BASE>/<node>/journal`, so the actual directory is `<BASE>/<node>/journal_openraft`. Legacy raft-rs logs are converted one way, and the old directory is retained as `<journal_dir>-raftrs`. To reset a test cluster, delete the entire node directory; do not delete only `meta` or only `journal`.
3. `format_master=false` rejects startup on dirty directories. For a clean reset, use the script's safe cleanup and verify that `BASE` belongs to the current test run.
4. Installing a rule does not prove the fault fired. Always verify `executions > 0`, the business result, and recovery after cleanup. The HTTP fault control plane has no TLS and must only listen on loopback or a trusted test network; every request must carry a Bearer token.
5. Cleanup must run on both success and failure paths: clear all rules, verify no rules remain, then perform one fault-free recovery verification.
6. Logs are separated by component: `master.log`, `journal.log`, `worker.log`, `curvine.log`; process output goes to `stdout.log`. Before scanning normal paths for `ERROR`, exclude expected errors allowed by negative tests.
7. `leader` and `quorum` have different ack semantics: `leader` returns after local apply/enqueue on the leader, so a hard leader crash may lose recently returned writes; use `quorum` when strong acknowledgement is required. Both modes must be tested. Fault-injection and chaos tests must run 20 rounds per mode and be judged by each mode's contract: `quorum` acknowledged writes must not be lost; `leader` may lose recently returned writes before a hard crash, but must not produce corruption, duplicate inodes, ghost paths, replay failures, or cross-node metadata divergence.

## Quick Start

```bash
S=.agents/skills/cv-openraft-test/scripts/openraft-3node.sh
BASE=/tmp/curvine-openraft-3node BIN=./target/release/curvine-server "$S" config
BASE=/tmp/curvine-openraft-3node "$S" start-all
BASE=/tmp/curvine-openraft-3node "$S" leader
BASE=/tmp/curvine-openraft-3node "$S" status
BASE=/tmp/curvine-openraft-3node "$S" cleanup
```

The script supports `start/stop/restart/kill9 <node>`, `start-masters`, `start-workers`, and `stop-all`, and overrides defaults through `OPENRAFT_*_PORTS`, `OPENRAFT_DOWNLOAD_PARALLEL`, and `OPENRAFT_WRITE_ACKS`. See [live-3node-cluster.md](references/live-3node-cluster.md) for the full configuration, log locations, and pin evidence.

## Automated Tests

```bash
# Basic checks
cargo fmt --all -- --check
cargo clippy -p curvine-openraft -p curvine-master --all-targets \
  -- --deny=warnings --allow clippy::uninlined-format-args
cargo build --release -p curvine-server -p curvine-cli

# OpenRaft core unit tests: log storage, snapshot directory/pin, download jobs, KV state machine, config validation
cargo test -p curvine-openraft --lib log::rocks_log_storage
cargo test -p curvine-openraft --lib snapshot::snapshot_dir_manager
cargo test -p curvine-openraft --lib snapshot::download_handler
cargo test -p curvine-openraft --lib snapshot::download_job
cargo test -p curvine-openraft --lib state_machine::kv_state_machine
cargo test -p curvine-openraft --lib conf

# Single-node/three-node Lab integration and fault tests
cargo test -p curvine-openraft --test single_node --test three_node
cargo test -p curvine-openraft --features fault-injection \
  --test fault_snapshot --test fault_chaos -- --nocapture

# Master state machine, legacy data conversion, recovery markers, configuration safety
cargo test -p curvine-master --lib journal

# Basic FS CRUD with three real masters and three workers
cargo test -p curvine-tests --test openraft_fs_test -- --nocapture
```

Process-level tests are marked ignored and must be run explicitly. Fault-injection and chaos tests must run 20 rounds under each of `quorum` and `leader`, 80 rounds total. Run suites and modes sequentially; do not run in parallel with other process-level tests that share the process list, ports, or temporary directories. Save one log per round and check the exit code. If a round fails, preserve its log for investigation; never overwrite it as a pass:

```bash
LOG_DIR="${LOG_DIR:-/tmp/curvine-20rounds}"
mkdir -p "$LOG_DIR"
for mode in quorum leader; do
  for round in $(seq -w 1 20); do
    CURVINE_FAILPOINT_BACKEND=openraft CURVINE_WRITE_ACKS="$mode" \
      cargo test -p curvine-server --features fault-injection \
      --test failpoint_crash_test -- --ignored --nocapture \
      > "$LOG_DIR/failpoint_${mode}_round-${round}.log" 2>&1 || exit 1
  done
  for round in $(seq -w 1 20); do
    CURVINE_CHAOS_BACKEND=openraft CURVINE_WRITE_ACKS="$mode" \
      cargo test -p curvine-server --test chaos_metadata_test \
      -- --ignored --nocapture \
      > "$LOG_DIR/chaos_${mode}_round-${round}.log" 2>&1 || exit 1
  done
done
```

`quorum` must pass 20/20 with no loss of acknowledged writes; `leader` must pass 20/20 and may only lose recently returned writes, with no corruption, duplicate inodes, ghost paths, replay errors, or `sum_hash` divergence. See [fault-chaos.md](references/fault-chaos.md) for fault points, startup crash variables, the HTTP control plane, and lifecycle details.

## Scenario Matrix

| ID | Scenario | Entry or evidence | Status |
| --- | --- | --- | --- |
| R1 | Three-node leader election and stable roles | `/api/overview`, `three_node` | Automated + live |
| R2 | Metadata CRUD and three-node read consistency | CLI, `openraft_fs_test` | Automated + live |
| R3 | Follower periodic snapshots and reporting | `journal snapshot created`, `report snapshot ... accepted`, `register snapshot from node id` | Automated + live |
| R4 | Leader does not create periodic snapshots | Check the log range after leader election; explicit `snapshot create` is an exception | Automated + live |
| R5 | Follower/old leader restart download and install | `download start/complete`, `journal snapshot restored/installed` | Automated (`three_node` remote download/install) + live; startup local install has crash matrix |
| R6 | Pin protection and concurrent retire | `snapshot_dir_manager`, `download_handler` unit tests (including full chunked transfer verification and pin release) + no deletion conflicts live | Automated + live |
| R7 | Log purge and watermarks | `rocks_log_storage` purge cases + live `journal purged:` | Automated + live |
| R8 | Lagging follower purge-beyond-tail | `purge_beyond_tail_advances_floor_and_tail`, etc. + live restart | Automated + live |
| R9 | Download failures, no internal retries, and staging cleanup | `download_job` parallel/checksum failure/staging cleanup, `download_handler` pin and protocol errors; live fault injection for upper-layer retries | Automated + live |
| R10 | Parallel download | `download_job` real parallel multi-file connections and concurrency cap | Automated + live verification |
| R11 | Stale and erroneous snapshot reports | Master `stale_snapshot_report_is_rejected...`; `three_node::follower_rejects_snapshot_report_and_leader_accepts_it`; live malformed reports | Automated + live |
| R12 | Leader transfer | `three_node::leader_transfer_moves_leadership_and_keeps_data`; RPC/`transfer_leader`, no CLI/HTTP path | Automated; no admin entry point |
| R13 | Log conflicts, truncation, and corruption | `rocks_log_storage`, `fault_chaos`, `fault_snapshot` truncate/fetch fault points | Automated |
| R14 | Single-node startup, restart, and recovery | `single_node` (including restart recovery), `kv_state_machine`, crash startup | Automated |
| R15 | Pre-vote, reversion, and configuration validation | `conf` validation; `fault_chaos::pre_vote_keeps_an_isolated_follower_from_disrupting_the_leader` covers isolated pre-vote behavior; quorum-loss probe/leader restore behavior gaps | Config and pre-vote automated; other behavior gaps remain |
| R16 | Legacy raft-rs conversion, dirty directories, recovery markers | `legacy_convert_tests`, `journal_system_tests` | Validation automated; actual membership rebuild/recovery flow gap |
| R17 | quorum vs leader ack comparison | Crash/chaos 20 rounds per mode; quorum must not lose acknowledged writes, leader may lose recently returned writes but must not corrupt; `JournalConfirm` unit tests cover confirm watermark/close boundaries | Automated + live |
| R18 | Network faults, partitions, and reversion | `fault_chaos` (network partition, reversion, pre-vote) | Automated |
| R19 | Crash recovery matrix | `failpoint_crash_test` 20 rounds per mode; some points are only checked by the catalog completeness test | Automated, incomplete coverage |
| R20 | Chaos with random master kills | `chaos_metadata_test` 20 rounds per mode + offline replay/hash | Automated |
| R21 | Corrupted/truncated snapshots | `corrupt_snapshot_bytes_are_rejected`, `download_job::checksum_mismatch...`, `download_handler` protocol errors | Automated; end-to-end corrupted download/install gap |
| R22 | OpenRaft UFS replay/failover | Only raft-rs has `ufs_replay_failover_test`; watermark semantics have unit tests | OpenRaft end-to-end gap |
| R23 | Data-plane and worker failures | `openraft_fs_test` only covers basic CRUD | OpenRaft end-to-end gap |
| R24 | RPC codec | `proto_utils` Append/Vote/ReportSnapshot/SnapshotResponse/TransferLeader/FullSnapshot round-trips; `download_handler` chunked protocol transfer and error paths | Automated |

See [raft-scenarios.md](references/raft-scenarios.md) for steps, commands, pass criteria, and exact test names for every scenario.

## Live-Cluster Core Assertions

- Roles: `/api/overview` shows exactly one `Active`; `/metrics` exposes `journal_term`, `journal_applied`, and `journal_ufs_applied`.
- Snapshots: followers log `journal snapshot created`; the leader logs `register snapshot from node id`; restarting nodes log `download start/complete` and `journal snapshot restored/installed`.
- Leader does not create periodic snapshots: record the leader ID and election log position first, and inspect only new logs after election. Do not count snapshots created while the node was a follower before election.
- Pinning: normal and concurrent stress paths must not show `snapshot directory is being deleted`, `failed to remove retired snapshot dir`, `verification failed`, or missing files. Deterministic unit tests prove the internal pin/retire semantics. After `DownloadJob` fails, it does not retry internally; it cleans up staging and releases the pin, and the upper layer initiates another install.
- Normal paths must not contain `RaftCore::main error`, `missing message header`, or genuine `ERROR` lines; negative tests may allow their expected rejection logs.
- If snapshot pin or download evidence is insufficient, supplement it with log line numbers, rule evidence, or automated test results; never just write "looks normal".

## Coverage Completeness

Current automated tests cover RocksDB log storage/truncation/purge, local snapshot creation and crash recovery, directory pinning, basic single/three-node replication and single-node restart, leader transfer, remote snapshot download/install and chunked download protocol, download parallelism and checksum/staging cleanup, network partition reversion and pre-vote isolation, non-leader snapshot report rejection, state machine replay, legacy data conversion, stale snapshot report rejection, `JournalConfirm` confirm boundaries, RPC codec, truncate/fetch/send fault points, and chaos with random master kills. However, **not all Raft scenarios are automated**. Before release, explicitly report the remaining gaps:

- Automated three-node tests cover cold-start follower remote snapshot download/install and follower/leader snapshot report routing, but the real master + worker live path (old leader restart download, concurrent snapshot and pin stress) still requires live log verification.
- Upper-layer re-initiation of an install after download failure and live behavior when parallelism exceeds the file count still rely on manual live fault injection.
- Malformed/erroneous snapshot reports, leader-transfer target failure, quorum-loss probe behavior, and leader restore behavior have no dedicated automated tests.
- `openraft.snapshot.install.before_fetch/after_fetch` are automatically triggered via the local fetch path and `return_error`, but combining remote `DownloadJob` with fault points and resume behavior still requires live or extended tests.
- OpenRaft UFS replay/failover, worker data-plane failures, actual membership rebuild/recovery flow, and end-to-end corrupted downloaded snapshot install have no automated tests.
- There is no dedicated automated assertion for write failure/timeout on an isolated old leader.

## Related Entry Points

- Three-node configuration and script: [live-3node-cluster.md](references/live-3node-cluster.md), `scripts/openraft-3node.sh`
- All scenario steps and gaps: [raft-scenarios.md](references/raft-scenarios.md)
- Fault injection and chaos: [fault-chaos.md](references/fault-chaos.md)
- Code: `crates/metadata/curvine-openraft/`, `curvine-master/src/master/journal/openraft/`, `curvine-master/src/master/journal/legacy_convert.rs`
- Tests: `crates/metadata/curvine-openraft/tests/`, `curvine-server/tests/failpoint_crash_test.rs`, `curvine-server/tests/chaos_metadata_test.rs`, `curvine-tests/tests/openraft_fs_test.rs`
- Fault framework: `crates/core/curvine-fault/README.md`
- Registry: `AGENTS.md`, `.agents/README.md`, `.agents/skills/cv-add-skills/SKILL.md`
