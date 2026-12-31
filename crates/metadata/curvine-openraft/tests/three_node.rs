// Copyright 2026 OPPO.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use curvine_config::{JournalConf, RaftPeer};
use curvine_net::net::NetUtils;
use curvine_openraft::log::{LogStorage, RocksLogStorage};
use curvine_openraft::rpc::{RaftClientFactory, RaftServer};
use curvine_openraft::snapshot::SnapshotDirManager;
use curvine_openraft::state_machine::{KVStateMachine, KvCommand};
use curvine_openraft::{
    Config, Entry, LabError, LabGroup, LabNode, LabResponse, LogId, RaftNode, SnapshotData,
    SnapshotFileList, StoredSnapshot,
};
use curvine_rocksdb::{DBConf, DBEngine};
use curvine_rpc::handler::LimitConf;
use curvine_rpc::server::ServerStateListener;
use curvine_runtime::common::{FastHashMap, FileUtils, Utils};
use curvine_runtime::runtime::Runtime;
use openraft_core::entry::{EntryPayload, RaftEntry};
use openraft_core::storage::{IOFlushed, RaftLogReader, RaftLogStorage};
use openraft_core::type_config::alias::{LeaderIdOf, SnapshotMetaOf, StoredMembershipOf};
use openraft_core::type_config::async_runtime::WatchReceiver;
use openraft_core::vote::RaftLeaderId;
use openraft_core::{ReadPolicy, ServerState};
use tokio::sync::Notify;

type TestNode = RaftNode<RocksLogStorage, KVStateMachine>;

const TIMEOUT: Duration = Duration::from_secs(30);

/// The ports stay reserved until each server binds, so parallel test binaries
/// cannot take them between selection and startup.
fn test_peers() -> Vec<RaftPeer> {
    (1..=3)
        .map(|id| RaftPeer::new(id, "127.0.0.1", NetUtils::hold_available_port()))
        .collect()
}

fn test_conf(peers: &[RaftPeer], id: u64) -> Arc<JournalConf> {
    let peer = peers.iter().find(|peer| peer.id == id).unwrap();
    let dir = Utils::test_sub_dir(format!("openraft-three-node-{}-{}", id, Utils::rand_id()));
    Arc::new(JournalConf {
        hostname: peer.hostname.clone(),
        rpc_port: peer.port,
        journal_addrs: peers.to_vec(),
        journal_dir: format!("{dir}/journal"),
        openraft_election_timeout_min_ms: 1_000,
        openraft_election_timeout_max_ms: 2_000,
        openraft_heartbeat_interval_ms: 250,
        openraft_heartbeat_min_interval_ms: 500,
        openraft_max_in_snapshot_log_to_keep: 0,
        openraft_purge_batch_size: 1,
        snapshot_read_chunk_size: 1024,
        snapshot_download_parallel: 2,
        ..Default::default()
    })
}

fn test_factory(
    conf: &JournalConf,
    peers: &[RaftPeer],
    source: u64,
    rt: Arc<Runtime>,
) -> RaftClientFactory {
    let mut nodes = FastHashMap::new();
    for peer in peers {
        nodes.insert(
            peer.id,
            LabNode::new(peer.hostname.clone(), peer.port as u32),
        );
    }
    let group = LabGroup::new(nodes);
    RaftClientFactory::new(rt, conf.new_client_conf(), group)
        .unwrap()
        .with_source_node_id(source)
}

/// Builds the node and serves its RPCs, but starts no raft task: a member that
/// runs before the founder initializes the group stays a learner.
async fn start_node_with(
    peer: &RaftPeer,
    peers: &[RaftPeer],
    rt: Arc<Runtime>,
    conf: Arc<JournalConf>,
    kv_dir: String,
    format: bool,
) -> TestNode {
    let factory = test_factory(&conf, peers, peer.id, rt);
    let log_storage = RocksLogStorage::new(conf.db_conf(), format)
        .unwrap()
        .with_node_id(peer.id);
    let db = DBEngine::new(DBConf::new(kv_dir.as_str()), format).unwrap();
    let sm = KVStateMachine::new(db, log_storage.clone(), peer.id);

    let node = RaftNode::build(conf.clone(), log_storage.clone(), sm, factory.clone())
        .await
        .unwrap();

    let mut listener = RaftServer::new(
        node.id(),
        node.raft().clone(),
        log_storage,
        factory,
        SnapshotDirManager::new(),
        conf,
        LimitConf::new(64, 1024),
    )
    .start();
    listener.wait_startup().await.unwrap();

    node
}

async fn start_node(peer: &RaftPeer, peers: &[RaftPeer], rt: Arc<Runtime>) -> TestNode {
    let conf = test_conf(peers, peer.id);
    let kv_dir = Utils::test_sub_dir(format!("openraft-three-node-kv-{}", Utils::rand_id()));
    start_node_with(peer, peers, rt, conf, kv_dir, true).await
}

/// Like `test_conf`, but pins `journal_dir` so a node can be reopened on the
/// same storage after a restart.
fn conf_at(peers: &[RaftPeer], id: u64, journal_dir: &str) -> Arc<JournalConf> {
    let peer = peers.iter().find(|peer| peer.id == id).unwrap();
    Arc::new(JournalConf {
        hostname: peer.hostname.clone(),
        rpc_port: peer.port,
        journal_addrs: peers.to_vec(),
        journal_dir: journal_dir.to_string(),
        openraft_election_timeout_min_ms: 1_000,
        openraft_election_timeout_max_ms: 2_000,
        openraft_heartbeat_interval_ms: 250,
        openraft_heartbeat_min_interval_ms: 500,
        openraft_max_in_snapshot_log_to_keep: 0,
        openraft_purge_batch_size: 1,
        snapshot_read_chunk_size: 1024,
        snapshot_download_parallel: 2,
        ..Default::default()
    })
}

/// A raft node plus the RPC server that serves its peers. The server must be
/// stopped and dropped before its storage directory can be reopened.
struct Serving {
    node: TestNode,
    listener: ServerStateListener,
    stop: Arc<Notify>,
}

async fn start_serving(
    peer: &RaftPeer,
    peers: &[RaftPeer],
    rt: Arc<Runtime>,
    conf: Arc<JournalConf>,
    kv_dir: String,
    format: bool,
) -> Serving {
    let factory = test_factory(&conf, peers, peer.id, rt);
    let log_storage = RocksLogStorage::new(conf.db_conf(), format)
        .unwrap()
        .with_node_id(peer.id);
    let db = DBEngine::new(DBConf::new(kv_dir.as_str()), format).unwrap();
    let sm = KVStateMachine::new(db, log_storage.clone(), peer.id);

    let node = RaftNode::build(conf.clone(), log_storage.clone(), sm, factory.clone())
        .await
        .unwrap();

    let (mut listener, stop) = RaftServer::new(
        node.id(),
        node.raft().clone(),
        log_storage,
        factory,
        SnapshotDirManager::new(),
        conf,
        LimitConf::new(64, 1024),
    )
    .start_with_stop();
    listener.wait_startup().await.unwrap();

    Serving {
        node,
        listener,
        stop,
    }
}

impl Serving {
    /// Stops the server, drops the node, and lets the storage handles release
    /// before a fresh incarnation reopens the same directory.
    async fn shutdown(self) {
        let Serving {
            node,
            mut listener,
            stop,
        } = self;
        stop.notify_one();
        listener.wait_stop().await.unwrap();
        node.shutdown().await.unwrap();
        drop(node);
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

async fn wait_for_leader(nodes: &[&Serving], timeout: Duration) -> u64 {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        for serving in nodes {
            if serving.node.raft().metrics().borrow_watched().state == ServerState::Leader {
                return serving.node.id();
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no leader elected among the rebuilt voters"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn read(node: &TestNode, key: &str) -> Option<Vec<u8>> {
    let key = key.to_string();
    node.with_state_machine(move |sm| Box::pin(async move { sm.get(&key) }))
        .await
        .unwrap()
        .unwrap()
}

/// Submits the write and asserts the leader applied it.
async fn write(leader: &TestNode, command: KvCommand) {
    let response = leader.raft().client_write(command.encode()).await.unwrap();
    assert_eq!(response.data, LabResponse::Applied);
}

/// Leader-side linearizable read: authorize on the node and wait for its own
/// apply barrier before reading locally.
async fn leader_read(node: &TestNode, key: &str) -> Option<Vec<u8>> {
    let auth = node
        .authorize_read(ReadPolicy::ReadIndex, TIMEOUT)
        .await
        .unwrap();
    node.wait_read_ready(auth, TIMEOUT).await.unwrap();
    read(node, key).await
}

/// Leader authorizes a read, the follower waits for its own state machine to
/// reach that boundary, then reads locally. The hand-off is in-process; over
/// RPC it is the application-defined follower-read message.
async fn follower_read(leader: &TestNode, follower: &TestNode, key: &str) -> Option<Vec<u8>> {
    let auth = leader
        .authorize_read(ReadPolicy::ReadIndex, TIMEOUT)
        .await
        .unwrap();
    follower.wait_read_ready(auth, TIMEOUT).await.unwrap();
    read(follower, key).await
}

async fn wait_for_snapshot(node: &TestNode, min_index: u64, timeout: Duration) -> StoredSnapshot {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Some(snapshot) = node.log_storage().read_snapshot().await.unwrap() {
            if snapshot.index() >= min_index {
                return snapshot;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "node {} did not persist snapshot index >= {}",
            node.id(),
            min_index
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_for_purge(node: &TestNode, index: u64, timeout: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let mut log_storage = node.log_storage().clone();
        let state = log_storage.get_log_state().await.unwrap();
        if state
            .last_purged_log_id
            .is_some_and(|purged| purged.index >= index)
        {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "node {} did not purge through index {}, log state: {:?}",
            node.id(),
            index,
            state
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_follower_downloads_and_installs_the_leaders_snapshot() {
    let peers = test_peers();
    let rt = Arc::new(Runtime::new("openraft-three-node", 2, 2));

    let late_peer = peers.iter().find(|peer| peer.id == 2).unwrap();
    let late_conf = test_conf(&peers, 2);
    let late_kv_dir = Utils::test_sub_dir(format!("openraft-three-node-kv-{}", Utils::rand_id()));

    let mut nodes = Vec::new();
    for peer in peers.iter().filter(|peer| peer.id != 2) {
        nodes.push(start_node(peer, &peers, rt.clone()).await);
    }
    for node in nodes.iter().skip(1) {
        node.run();
    }
    let leader_id = nodes[0].start(TIMEOUT).await.unwrap();
    for node in &nodes {
        node.raft()
            .wait(Some(TIMEOUT))
            .current_leader(leader_id, "active nodes see the leader")
            .await
            .unwrap();
    }
    let leader_idx = nodes
        .iter()
        .position(|node| node.id() == leader_id)
        .unwrap();
    nodes[leader_idx].wait_leader_ready(TIMEOUT).await.unwrap();

    for i in 0..6 {
        write(
            &nodes[leader_idx],
            KvCommand::set(format!("k{i}"), format!("v{i}")),
        )
        .await;
    }
    nodes[leader_idx].trigger_snapshot().await.unwrap();
    let leader_snapshot = wait_for_snapshot(&nodes[leader_idx], 6, TIMEOUT).await;
    let snapshot_index = leader_snapshot.index();
    wait_for_purge(&nodes[leader_idx], snapshot_index, TIMEOUT).await;

    let late = start_node_with(late_peer, &peers, rt.clone(), late_conf, late_kv_dir, true).await;
    late.run();
    let installed = wait_for_snapshot(&late, snapshot_index, TIMEOUT).await;

    assert_ne!(
        installed.data.files_data.dir, leader_snapshot.data.files_data.dir,
        "the late follower must install a locally downloaded snapshot copy"
    );
    assert_eq!(installed.data.node_id, late_peer.id);
    assert!(
        FileUtils::exists(&installed.data.files_data.dir),
        "installed snapshot directory {} must exist",
        installed.data.files_data.dir
    );
    for i in 0..6 {
        assert_eq!(
            read(&late, &format!("k{i}")).await,
            Some(format!("v{i}").into_bytes())
        );
    }

    nodes.push(late);
    for node in nodes {
        node.shutdown().await.unwrap();
    }
}

async fn wait_all_see_leader(nodes: &[TestNode], leader_id: u64, timeout: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let mut all = true;
        for node in nodes {
            if node.raft().current_leader().await != Some(leader_id) {
                all = false;
                break;
            }
        }
        if all {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "not all nodes converged on leader {}",
            leader_id
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_leader_is(nodes: &[TestNode], leader_id: u64, timeout: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if nodes
            .iter()
            .find(|node| node.id() == leader_id)
            .is_some_and(|node| {
                node.raft().metrics().borrow_watched().current_leader == Some(leader_id)
            })
        {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "node {} never became leader",
            leader_id
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follower_rejects_snapshot_report_and_leader_accepts_it() {
    let peers = test_peers();
    let rt = Arc::new(Runtime::new("openraft-three-node", 2, 2));

    let mut nodes = Vec::new();
    for peer in &peers {
        nodes.push(start_node(peer, &peers, rt.clone()).await);
    }
    for node in nodes.iter().skip(1) {
        node.run();
    }
    let leader_id = nodes[0].start(TIMEOUT).await.unwrap();
    wait_all_see_leader(&nodes, leader_id, TIMEOUT).await;
    let leader = nodes.iter().find(|node| node.id() == leader_id).unwrap();
    leader.wait_leader_ready(TIMEOUT).await.unwrap();

    write(leader, KvCommand::set("k1", "v1")).await;
    leader.trigger_snapshot().await.unwrap();
    let snapshot = wait_for_snapshot(leader, 1, TIMEOUT).await;

    let follower_id = nodes
        .iter()
        .map(|node| node.id())
        .find(|id| *id != leader_id)
        .unwrap();
    let reporter_conf = test_conf(&peers, follower_id);
    let factory = test_factory(&reporter_conf, &peers, follower_id, rt.clone());

    let err = factory
        .client(follower_id)
        .report_snapshot(&snapshot)
        .await
        .expect_err("a follower must reject snapshot reports");
    assert!(
        matches!(&err, LabError::Other(_)),
        "unexpected error kind: {err:?}"
    );
    let text = err.to_string();
    assert!(text.contains("not leader"), "unexpected error: {text}");
    assert!(
        text.contains(&format!("Some({leader_id})")),
        "error must hint the leader: {text}"
    );

    assert!(
        factory
            .client(leader_id)
            .report_snapshot(&snapshot)
            .await
            .unwrap(),
        "the leader must accept a snapshot report"
    );

    for node in nodes {
        node.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leader_transfer_moves_leadership_and_keeps_data() {
    let peers = test_peers();
    let rt = Arc::new(Runtime::new("openraft-three-node", 2, 2));

    let mut nodes = Vec::new();
    for peer in &peers {
        nodes.push(start_node(peer, &peers, rt.clone()).await);
    }
    for node in nodes.iter().skip(1) {
        node.run();
    }
    let old_leader_id = nodes[0].start(TIMEOUT).await.unwrap();
    wait_all_see_leader(&nodes, old_leader_id, TIMEOUT).await;
    let old_leader = nodes
        .iter()
        .find(|node| node.id() == old_leader_id)
        .unwrap();
    old_leader.wait_leader_ready(TIMEOUT).await.unwrap();

    write(old_leader, KvCommand::set("k1", "v1")).await;
    for follower in nodes.iter().filter(|node| node.id() != old_leader_id) {
        assert_eq!(
            follower_read(old_leader, follower, "k1").await,
            Some(b"v1".to_vec())
        );
    }

    let target_id = nodes
        .iter()
        .map(|node| node.id())
        .find(|id| *id != old_leader_id)
        .unwrap();
    let target = nodes.iter().find(|node| node.id() == target_id).unwrap();
    old_leader
        .raft()
        .trigger()
        .transfer_leader(target_id)
        .await
        .unwrap();

    wait_leader_is(&nodes, target_id, TIMEOUT).await;
    target.wait_leader_ready(TIMEOUT).await.unwrap();
    wait_all_see_leader(&nodes, target_id, TIMEOUT).await;

    write(target, KvCommand::set("k2", "v2")).await;
    assert_eq!(leader_read(target, "k2").await, Some(b"v2".to_vec()));
    for follower in nodes.iter().filter(|node| node.id() != target_id) {
        assert_eq!(
            follower_read(target, follower, "k1").await,
            Some(b"v1".to_vec())
        );
        assert_eq!(
            follower_read(target, follower, "k2").await,
            Some(b"v2".to_vec())
        );
    }

    for node in nodes {
        node.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fetch_log_entries_serves_retained_entries_below_the_purge_floor() {
    let peers = vec![RaftPeer::new(
        1,
        "127.0.0.1",
        NetUtils::hold_available_port(),
    )];
    let conf = test_conf(&peers, 1);
    let rt = Arc::new(Runtime::new("openraft-three-node", 2, 2));
    let factory = test_factory(&conf, &peers, 1, rt.clone());
    let kv_dir = Utils::test_sub_dir(format!("openraft-fetch-retained-kv-{}", Utils::rand_id()));
    let node = start_node_with(&peers[0], &peers, rt.clone(), conf, kv_dir, true).await;
    let mut storage = node.log_storage().clone();

    let leader = <LeaderIdOf<Config> as RaftLeaderId>::new(1, 1);
    let entries: Vec<Entry> = (1..=10)
        .map(|index| <Entry as RaftEntry>::new(LogId::new(leader, index), EntryPayload::Blank))
        .collect();
    storage
        .append(entries.clone(), IOFlushed::noop())
        .await
        .unwrap();
    let snapshot = StoredSnapshot {
        meta: SnapshotMetaOf::<Config> {
            last_log_id: Some(LogId::new(leader, 5)),
            last_membership: StoredMembershipOf::<Config>::default(),
        },
        data: SnapshotData {
            node_id: 1,
            files_data: SnapshotFileList {
                dir: "ck-5".to_string(),
                files: vec![],
            },
            ufs_applied: Some(LogId::new(leader, 3)),
            op_id: 0,
        },
    };
    storage.save_snapshot(snapshot).await.unwrap();
    storage.purge(LogId::new(leader, 5)).await.unwrap();
    assert!(storage
        .try_get_log_entries(..)
        .await
        .unwrap()
        .iter()
        .all(|e| e.log_id().index > 5));

    let fetched = factory.client(1).fetch_log_entries(4, 10).await.unwrap();
    assert_eq!(fetched, entries[3..5]);
    assert_eq!(
        factory.client(1).fetch_log_entries(4, 5).await.unwrap(),
        entries[3..5]
    );
    assert!(factory
        .client(1)
        .fetch_log_entries(6, 10)
        .await
        .unwrap()
        .is_empty());
    assert!(factory
        .client(1)
        .fetch_log_entries(1, 10)
        .await
        .unwrap()
        .is_empty());

    node.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_nodes_elect_one_leader_and_replicate_writes() {
    let peers = test_peers();
    let rt = Arc::new(Runtime::new("openraft-three-node", 2, 2));

    let mut nodes = Vec::new();
    for peer in &peers {
        nodes.push(start_node(peer, &peers, rt.clone()).await);
    }

    for node in nodes.iter().skip(1) {
        node.run();
    }
    let leader_id = nodes[0].start(TIMEOUT).await.unwrap();

    for node in &nodes {
        node.raft()
            .wait(Some(TIMEOUT))
            .current_leader(leader_id, "every node sees the leader")
            .await
            .unwrap();
    }
    let leader = nodes.iter().find(|node| node.id() == leader_id).unwrap();
    leader.wait_leader_ready(TIMEOUT).await.unwrap();

    write(leader, KvCommand::set("k1", "v1")).await;
    assert_eq!(leader_read(leader, "k1").await, Some(b"v1".to_vec()));
    for follower in nodes.iter().filter(|node| node.id() != leader_id) {
        assert_eq!(
            follower_read(leader, follower, "k1").await,
            Some(b"v1".to_vec())
        );
    }

    write(leader, KvCommand::delete("k1")).await;
    assert_eq!(leader_read(leader, "k1").await, None);
    for follower in nodes.iter().filter(|node| node.id() != leader_id) {
        assert_eq!(follower_read(leader, follower, "k1").await, None);
    }

    for node in nodes {
        node.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replace_member_promotes_a_fresh_id_and_drops_the_old_one() {
    let voters = test_peers();
    let new_peer = RaftPeer::new(4, "127.0.0.1", NetUtils::hold_available_port());
    let mut peers = voters.clone();
    peers.push(new_peer.clone());
    let rt = Arc::new(Runtime::new("openraft-three-node", 2, 2));

    let mut nodes = Vec::new();
    for peer in &voters {
        let conf = test_conf(&voters, peer.id);
        let kv_dir = Utils::test_sub_dir(format!("openraft-replace-kv-{}", Utils::rand_id()));
        nodes.push(start_node_with(peer, &peers, rt.clone(), conf, kv_dir, true).await);
    }
    for node in nodes.iter().skip(1) {
        node.run();
    }
    let leader_id = nodes[0].start(TIMEOUT).await.unwrap();
    wait_all_see_leader(&nodes, leader_id, TIMEOUT).await;
    let leader = nodes.iter().find(|node| node.id() == leader_id).unwrap();
    leader.wait_leader_ready(TIMEOUT).await.unwrap();
    assert_eq!(leader.voters(), BTreeSet::from([1, 2, 3]));

    write(leader, KvCommand::set("k1", "v1")).await;

    let new_conf = test_conf(&peers, new_peer.id);
    let new_kv_dir = Utils::test_sub_dir(format!("openraft-replace-kv-{}", Utils::rand_id()));
    let new_node = start_node_with(&new_peer, &peers, rt.clone(), new_conf, new_kv_dir, true).await;
    new_node.run();

    leader
        .replace_member(
            3,
            new_peer.id,
            LabNode::new("127.0.0.1", new_peer.port as u32),
        )
        .await
        .unwrap();
    assert_eq!(leader.voters(), BTreeSet::from([1, 2, 4]));

    write(leader, KvCommand::set("k2", "v2")).await;
    assert_eq!(
        follower_read(leader, &new_node, "k1").await,
        Some(b"v1".to_vec())
    );
    assert_eq!(
        follower_read(leader, &new_node, "k2").await,
        Some(b"v2".to_vec())
    );

    let mut all = nodes;
    all.push(new_node);
    for node in all {
        node.shutdown().await.unwrap();
    }
}

/// The full operator loop: a voter is lost, the operator repoints its
/// `journal_addrs` slot at a fresh id, and the surviving majority self-heals by
/// swapping the lost voter for the fresh one over raft RPC.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fresh_member_self_heals_the_lost_voter_over_rpc() {
    let rt = Arc::new(Runtime::new("openraft-three-node", 2, 2));

    // Founding config {1,2,3}; node 3 is never started, so it is the lost voter.
    let founders = vec![
        RaftPeer::new(1, "127.0.0.1", NetUtils::hold_available_port()),
        RaftPeer::new(2, "127.0.0.1", NetUtils::hold_available_port()),
        RaftPeer::new(3, "127.0.0.1", NetUtils::hold_available_port()),
    ];
    // After the operator reassigns the lost slot to fresh id 4. Nodes 1 and 2
    // keep their original ports: the persisted membership still addresses them
    // there, so rebinding elsewhere would make them unreachable to each other.
    let recovered = vec![
        founders[0].clone(),
        founders[1].clone(),
        RaftPeer::new(4, "127.0.0.1", NetUtils::hold_available_port()),
    ];
    let peer = |peers: &[RaftPeer], id: u64| peers.iter().find(|p| p.id == id).unwrap().clone();

    let dir1 = Utils::test_sub_dir(format!("openraft-heal-n1-{}", Utils::rand_id()));
    let dir2 = Utils::test_sub_dir(format!("openraft-heal-n2-{}", Utils::rand_id()));
    let kv1 = Utils::test_sub_dir(format!("openraft-heal-kv1-{}", Utils::rand_id()));
    let kv2 = Utils::test_sub_dir(format!("openraft-heal-kv2-{}", Utils::rand_id()));

    // Phase one: elect a leader over {1,2,3} and commit one entry.
    let first = vec![
        start_serving(
            &peer(&founders, 1),
            &founders,
            rt.clone(),
            conf_at(&founders, 1, &format!("{dir1}/journal")),
            kv1.clone(),
            true,
        )
        .await,
        start_serving(
            &peer(&founders, 2),
            &founders,
            rt.clone(),
            conf_at(&founders, 2, &format!("{dir2}/journal")),
            kv2.clone(),
            true,
        )
        .await,
    ];
    first[1].node.run();
    let leader_id = first[0].node.start(TIMEOUT).await.unwrap();
    let leader = &first[if leader_id == 1 { 0 } else { 1 }];
    leader.node.wait_leader_ready(TIMEOUT).await.unwrap();
    assert_eq!(leader.node.voters(), BTreeSet::from([1, 2, 3]));
    write(&leader.node, KvCommand::set("k1", "v1")).await;

    // Restart the two survivors on the reassigned config {1,2,4}, reusing their
    // storage so the committed membership {1,2,3} is preserved.
    for serving in first {
        serving.shutdown().await;
    }
    let rebuilt = vec![
        start_serving(
            &peer(&recovered, 1),
            &recovered,
            rt.clone(),
            conf_at(&recovered, 1, &format!("{dir1}/journal")),
            kv1,
            false,
        )
        .await,
        start_serving(
            &peer(&recovered, 2),
            &recovered,
            rt.clone(),
            conf_at(&recovered, 2, &format!("{dir2}/journal")),
            kv2,
            false,
        )
        .await,
    ];
    let dir4 = Utils::test_sub_dir(format!("openraft-heal-n4-{}", Utils::rand_id()));
    let kv4 = Utils::test_sub_dir(format!("openraft-heal-kv4-{}", Utils::rand_id()));
    let fresh = start_serving(
        &peer(&recovered, 4),
        &recovered,
        rt.clone(),
        conf_at(&recovered, 4, &format!("{dir4}/journal")),
        kv4,
        true,
    )
    .await;

    for serving in &rebuilt {
        serving.node.run();
    }
    fresh.node.run();

    let leader_id = wait_for_leader(&[&rebuilt[0], &rebuilt[1]], TIMEOUT).await;
    let leader = if leader_id == 1 { &rebuilt[0] } else { &rebuilt[1] };
    leader.node.wait_leader_ready(TIMEOUT).await.unwrap();
    assert_eq!(leader.node.voters(), BTreeSet::from([1, 2, 3]));

    // A follower must reject the swap; the leader must perform it.
    let factory = test_factory(
        &conf_at(&recovered, 4, &format!("{dir4}/journal")),
        &recovered,
        4,
        rt.clone(),
    );
    let follower_id = if leader_id == 1 { 2 } else { 1 };
    let err = factory
        .client(follower_id)
        .replace_member(4)
        .await
        .expect_err("a follower must reject the replacement");
    assert!(err.to_string().contains("not leader"), "unexpected: {err}");
    assert!(
        factory.client(leader_id).replace_member(4).await.unwrap(),
        "the leader must rewrite the membership"
    );
    assert_eq!(leader.node.voters(), BTreeSet::from([1, 2, 4]));

    write(&leader.node, KvCommand::set("k2", "v2")).await;
    assert_eq!(
        follower_read(&leader.node, &fresh.node, "k1").await,
        Some(b"v1".to_vec())
    );
    assert_eq!(
        follower_read(&leader.node, &fresh.node, "k2").await,
        Some(b"v2".to_vec())
    );

    for serving in rebuilt {
        serving.shutdown().await;
    }
    fresh.shutdown().await;
}

/// The replacement request is validated against the leader's own config: an id
/// already in the voter set is an idempotent no-op, and an id the operator never
/// configured is rejected before any membership change.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replace_member_rejects_invalid_targets() {
    let voters = test_peers();
    let rt = Arc::new(Runtime::new("openraft-three-node", 2, 2));

    let mut nodes = Vec::new();
    for peer in &voters {
        let conf = test_conf(&voters, peer.id);
        let kv_dir = Utils::test_sub_dir(format!("openraft-replace-kv-{}", Utils::rand_id()));
        nodes.push(start_node_with(peer, &voters, rt.clone(), conf, kv_dir, true).await);
    }
    for node in nodes.iter().skip(1) {
        node.run();
    }
    let leader_id = nodes[0].start(TIMEOUT).await.unwrap();
    wait_all_see_leader(&nodes, leader_id, TIMEOUT).await;
    let leader = nodes.iter().find(|node| node.id() == leader_id).unwrap();
    leader.wait_leader_ready(TIMEOUT).await.unwrap();

    let conf = test_conf(&voters, leader_id);
    let client = test_factory(&conf, &voters, leader_id, rt.clone()).client(leader_id);

    let existing = voters.iter().map(|p| p.id).find(|id| *id != leader_id).unwrap();
    assert!(
        !client.replace_member(existing).await.unwrap(),
        "an existing voter must not be treated as a replacement"
    );

    let err = client
        .replace_member(9)
        .await
        .expect_err("an unconfigured id must be rejected");
    assert!(
        err.to_string().contains("not in journal_addrs"),
        "unexpected: {err}"
    );

    for node in nodes {
        node.shutdown().await.unwrap();
    }
}

