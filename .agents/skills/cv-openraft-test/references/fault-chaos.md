# Fault Injection and Chaos Testing

Details of the fault-injection framework and suites are maintained in `crates/core/curvine-fault/README.md` and the test sources. This document only describes OpenRaft entry points, environment variables, safety boundaries, and acceptance criteria.

## Safety Boundaries and Lifecycle

- Run fault injection and chaos tests only in isolated test environments, temporary directories, and temporary ports. Never run them against shared or production clusters.
- `Crash` calls `std::process::abort()`, and chaos tests send real `SIGKILL` to master processes. Confirm the cluster is disposable.
- The HTTP control plane has no TLS or network policy. Only bind it to loopback or a trusted isolated test network. Inject tokens only through environment variables; never write them into skills, logs, or commits.
- Rules stay in memory with no TTL or generation. Cleanup must run on both success and failure paths.
- Installing a rule does not mean the fault occurred. Always inspect the rule's `evaluations`, `matches`, `executions`, and the business outcome.
- Do not run other process-level tests concurrently if they share the process list, ports, or `testing/` directory.

The distributed test lifecycle is fixed:

1. **Preflight**: confirm the target is reachable and the rule set is empty.
2. **Configure**: install the rule and confirm it appears with the expected initial counters.
3. **Workload**: perform real client, RPC, write, snapshot, or restart actions.
4. **Observe**: assert the business result and that the target rule has `executions > 0`. `evaluations = 0` means the workload did not reach the point; `matches = 0` means the matcher did not match; `executions = 0` means the trigger did not select it.
5. **Cleanup**: stop the workload, clear all rules, confirm none remain, then perform one fault-free recovery verification.

## OpenRaft Lab Fault Tests

```bash
cargo test -p curvine-openraft --features fault-injection \
  --test fault_snapshot --test fault_chaos -- --nocapture
```

- `fault_snapshot::openraft_storage_and_snapshot_fault_points_fire_and_recover`: registers and checks record points for vote/commit/append/snapshot create/save/compact, verifies points actually fire (`executions > 0`) and state recovers correctly; `before_append` delay only affects write latency.
- `fault_snapshot::truncate_and_fetch_fault_points_fire_and_recover`: verifies `openraft.storage.before_truncate/after_truncate` fire at runtime and preserve truncation boundaries; verifies `openraft.snapshot.install.before_fetch/after_fetch` fire through the local `SnapshotFetcher` fetch path and injects `return_error` into `before_fetch`.
- `fault_chaos::openraft_network_faults_keep_quorum_and_fail_over`: when follower-to-leader replies are dropped in one direction, the leader commits through the other follower and that follower keeps applying; after bidirectional isolation of the leader, the other two nodes elect a new leader and continue linearizable reads/writes; after clearing rules, the old leader catches up; also asserts the `openraft.network.after_send` record rule executed.
- `fault_chaos::pre_vote_keeps_an_isolated_follower_from_disrupting_the_leader`: isolates a follower, records and asserts that PreVote RPCs actually execute with `executions > 0`, verifies its term does not increase and the original leader keeps serving writes, then restores and catches up after clearing rules.

## Crash Matrix

```bash
# Catalog completeness: verify every matrix point is linked into the binary (this test is also ignored)
CURVINE_FAILPOINT_BACKEND=openraft \
cargo test -p curvine-server --features fault-injection \
  --test failpoint_crash_test -- --ignored --nocapture \
  failpoint_catalog_links_every_matrix_point

# Full OpenRaft crash matrix
CURVINE_FAILPOINT_BACKEND=openraft \
CURVINE_WRITE_ACKS=quorum \
cargo test -p curvine-server --features fault-injection \
  --test failpoint_crash_test -- --ignored --nocapture
```

Matrix entry points:

- `failpoint_crash_matrix_startup`: crashes during startup recovery, reset, replay, and snapshot install.
- `failpoint_crash_matrix_post_startup`: crashes on write-path enqueue/flush, apply/ack, append/commit, etc.
- `failpoint_crash_matrix_snapshots`: crashes during single-node snapshot creation, save, compact, etc.
- `failpoint_crash_matrix_multi_node_snapshots`: crashes on three-node follower snapshot creation and leader registration paths.

Environment variables:

| Variable | Description |
| --- | --- |
| `CURVINE_FAILPOINT_BACKEND=openraft` | Selects the OpenRaft backend; defaults to raft-rs |
| `CURVINE_WRITE_ACKS=leader\|quorum` | Selects the acknowledgement mode; tests default to `leader` |
| `CURVINE_FAILPOINT_TEST_FILTER=<substring>` or `=<exact_name>` | Debug a single point or subset; the `=` prefix means exact match |
| `CURVINE_FAULT_CRASH_POINT=<point>` | Installs a startup crash rule before the HTTP control plane exists |
| `CURVINE_FAULT_CRASH_AFTER`, `CURVINE_FAULT_CRASH_HITS` | Number of matching evaluations to skip and executions to allow |

If a startup crash point is unknown or cannot execute a crash, the process fails to start. When it actually fires, stderr prints `[curvine-fault] crash action executed for rule <id>` and then aborts. The test itself verifies that the process actually died at the injection point, serves again after restart, state that could not have been durable before the crash is absent, acknowledged state is present, offline log replay has no fatal errors, and inode IDs are unique.

## Chaos Test

```bash
CURVINE_CHAOS_BACKEND=openraft \
CURVINE_WRITE_ACKS=quorum \
cargo test -p curvine-server --test chaos_metadata_test \
  -- --ignored --nocapture
```

`chaos_40_clients_random_master_kills_preserve_metadata` starts three real masters and a worker. Forty concurrent clients run for 30 seconds while a random master is `SIGKILL`ed every 4 seconds. It then restarts every node and checks:

- file contents can be read back;
- inode IDs are unique;
- no ghost paths exist that no writer recorded;
- master logs contain no replay warnings/errors;
- every master's offline replay of its own logs produces the same `sum_hash`.

`CURVINE_CHAOS_BACKEND` defaults to raft-rs; `CURVINE_WRITE_ACKS` defaults to `leader`. `quorum` mode additionally requires every acknowledged write to survive the fault. Both modes must run, but acceptance follows each mode's semantics: `leader` mode does not guarantee that writes returned right before a hard leader crash survive; it still requires no corruption, duplicate inodes, ghost paths, or replay failures.

## 20-Round Stability Regression (Both Modes)

Fault-injection and chaos tests must run 20 rounds under each OpenRaft acknowledgement mode (`quorum` and `leader`): 20 rounds per suite and mode for `failpoint_crash_test` and `chaos_metadata_test`, 80 rounds total. Run modes and suites sequentially; never run tests concurrently that share the process list, ports, or `testing/` directory. Use a separate log per round and preserve exit codes.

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

Acceptance requirements:

- **Every round passes basic checks**: the single-round process exits with code 0; all 5 tests in `failpoint_crash_test` pass (startup, write path, single-node snapshot, and multi-node snapshot matrices); `chaos_metadata_test`'s `chaos_40_clients_random_master_kills_preserve_metadata` passes.
- **Invariants shared by both modes**: no file content corruption/mismatch, duplicate inode IDs, ghost paths, status lookup errors, fatal or unexpected WARN/ERROR replay/apply lines in master logs, or offline replay failures; all three masters must agree on metadata after replay, including `sum_hash` and file/directory counts.
- **`quorum` (majority semantics)**: acknowledged writes must not be lost. In `failpoint_crash_test`, all acknowledged points must exist after restart and offline verification requires `after_restart=true`; in `chaos_metadata_test`, `missing=0`, `final_read_errors=0`, and `truncated_content + partial_content = 0`.
- **`leader` (leader semantics)**: recently returned/acknowledged writes before a hard leader crash may be lost. This shows up as missing targets at `Expected::Either` points in `failpoint_crash_test`, and non-zero `missing`, `immediate_truncated`, `truncated_content`, or `partial_content` counts in `chaos_metadata_test`. These results must still satisfy the shared invariants; never treat corruption, duplicates, ghost paths, replay errors, or cross-node divergence as allowed loss.
- If any of the 20 rounds fails, preserve that round's log and determine the root cause. Do not overwrite the log or silently replace the failed round with a rerun. After fixing, rerun the complete 20 rounds for that suite and mode and record them separately.

## Live HTTP Fault Injection (Optional)

Use only a server built with the `fault-injection` feature, and enable it only in an isolated test cluster:

```bash
cargo build --release -p curvine-server --features fault-injection
```

Configuration:

```toml
[fault_injection]
enabled = true
auth_token_env = "CURVINE_FAULT_TOKEN"
```

Set a non-empty `CURVINE_FAULT_TOKEN` when starting the process. If the binary lacks the feature, or configuration enables fault injection without the token environment variable or with an empty token, the service refuses to start instead of silently disabling fault injection.

The control plane is mounted on the existing master/worker web port:

| Method | Path | Behavior |
| --- | --- | --- |
| GET | `/api/v1/debug/faults` | Status, full catalog, rules, and evidence |
| PUT | `/api/v1/debug/faults/rules/:rule_id` | Install or replace a rule |
| GET | `/api/v1/debug/faults/rules/:rule_id` | Query one rule |
| DELETE | `/api/v1/debug/faults/rules/:rule_id` | Delete one rule |
| DELETE | `/api/v1/debug/faults/rules` | Clear all rules |

Every request must include `Authorization: Bearer ${CURVINE_FAULT_TOKEN}`. Rule fields include required `point` and `action`, plus optional `description`, `matcher`, and `trigger`. Matchers are AND-exact matches. Trigger defaults are `after=0`, `max_hits=null`, `probability=1.0`, and `seed=0`. Common actions: `record`, `return_error` (the call site converts the error message), `delay` (at async points it suspends only the current future), and `crash`.

Live workflow example:

```bash
BASE=/tmp/curvine-openraft-3node
TOKEN="$CURVINE_FAULT_TOKEN"
H="Authorization: Bearer ${TOKEN}"
CT='Content-Type: application/json'
URL="http://127.0.0.1:19001/api/v1/debug/faults"

# 1. Preflight: rules must be empty (rules is [] on first use)
curl -fsS "$URL" -H "$H"

# 2. Configure: drop one message from node 1 to node 2
curl -fsS -X PUT "${URL}/rules/openraft.network.before_send" \
  -H "$H" -H "$CT" -d '{
    "point": "openraft.network.before_send",
    "matcher": {"source": 1, "target": 2},
    "trigger": {"max_hits": 1},
    "action": {"type": "return_error", "error": {"message": "injected network failure"}}
  }'

# 3. Workload: perform real writes/snapshot operations

# 4. Observe: check the business result and executions > 0, last_context
curl -fsS "${URL}/rules/openraft.network.before_send" -H "$H"

# 5. Cleanup: clear and confirm no rules remain, then perform one fault-free recovery verification
curl -fsS -X DELETE "${URL}/rules" -H "$H"
curl -fsS "$URL" -H "$H"
```

Cleanup must be placed where it runs on both normal and error paths; it does not cancel actions that have already started. `delay` duration is unbounded, and `crash` aborts immediately. On live clusters, avoid uncontrolled durations or broad matchers. For more HTTP error codes and response formats, refer to the `curvine-fault` source and README.

## OpenRaft Fault Point List

- Storage: `openraft.storage.before_vote` / `after_vote`, `before_commit` / `after_commit`, `before_append` / `after_append`, `before_truncate` / `after_truncate`, `before_save_snapshot` / `after_save_snapshot`.
- Snapshot creation: `openraft.snapshot.create.before`, `after_app_snapshot`, `before_log_snapshot`, `after_log_snapshot`, `before_compact`, `after_compact`.
- Snapshot install: `openraft.snapshot.install.before_fetch`, `after_fetch`, `before_app_apply`, `after_app_apply`, `before_log_apply`, `after_log_apply`.
- Network: `openraft.network.before_send`, `after_send`.
- Journal apply: `openraft.journal.apply.before_batch`, `before_watermark`, `after_batch`, `before_ack`, `after_ack`.
- Replay and recovery: `openraft.journal.replay.before_entry` / `after_entry`, `openraft.recovery.before_scan` / `after_scan`, `before_install`, `openraft.recovery.no_snapshot.before_reset` / `after_reset`, `openraft.recovery.snapshot.before_apply` / `after_apply`.

Whether `return_error` is supported depends on the call site declaration; points that only support `record`/`delay`/`crash` cannot install `return_error`. Use the catalog returned by GET `/api/v1/debug/faults`; do not assume every point supports every action.

## Actual Fault Point Execution Coverage Boundaries

- `fault_snapshot` actually records vote/commit/append, snapshot create/save/compact, truncate before/after, and install fetch before/after points, and verifies `before_fetch` `return_error`.
- `fault_chaos` uses `openraft.network.before_send` to inject one-way drops, bidirectional leader isolation, and isolated-follower scenarios, asserts `openraft.network.after_send` record execution, and records/asserts that the isolated follower's PreVote RPCs actually fire.
- The post-startup, snapshot, multi-node snapshot, and startup matrices in `failpoint_crash_test` actually trigger most storage, snapshot, apply/ack, replay, recovery, and local startup snapshot install points.
- The fetch record/error points above fire on the local `SnapshotFetcher` fetch path, not during remote three-node downloads; remote downloads are covered by `download_job` unit tests and the `three_node` case.
- `openraft.snapshot.install.before_app_apply` and similar points in crash startup exercise local snapshot recovery, not remote download install.
- `failpoint_catalog_links_every_matrix_point` only proves points are linked into the binary; it does not prove points execute or recovery semantics are verified.
