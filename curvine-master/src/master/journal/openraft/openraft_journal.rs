use super::journal_recorder::JournalRecorder;
use super::log_gap_fetcher::LogGapFetcher;
use super::openraft_metrics::OpenRaftMetrics;
use crate::common::UfsFactory;
use crate::master::journal::openraft::{JournalStateMachine, SenderTask as OpenRaftSenderTask};
use crate::master::journal::ufs_loader::master_transfer_client;
use crate::master::journal::{
    JournalApplier, JournalBatch, JournalConfirm, JournalEntry, JournalStore, JournalWriter,
    UfsLoader, UfsLogReader,
};
use crate::master::{Master, MountManager, SyncFsDir};
use crate::MasterMonitor;
use curvine_config::{ClusterConf, JournalConf};
use curvine_core_error::err_box;
use curvine_error::FsResult;
use curvine_openraft::log::{LogStorage, RocksLogStorage};
use curvine_openraft::openraft_core::async_runtime::WatchReceiver;
use curvine_openraft::openraft_core::entry::EntryPayload;
use curvine_openraft::openraft_core::storage::{RaftLogReader, RaftLogStorage};
use curvine_openraft::openraft_core::type_config::alias::{SerdeInstantOf, WatchReceiverOf};
use curvine_openraft::openraft_core::vote::RaftTerm;
use curvine_openraft::openraft_core::{Instant, RaftMetrics, ServerState};
use curvine_openraft::rpc::{RaftClientFactory, RaftServer};
use curvine_openraft::snapshot::{SnapshotDirManager, SnapshotFetcher};
use curvine_openraft::{Config, JournalConfExt, RaftNode, StoredSnapshot};
use curvine_raft::proto::raft::FsmState;
use curvine_raft::raft::{FollowerReadinessMonitor, RoleState, RoleStateListener};
use curvine_rpc::handler::LimitConf;
use curvine_runtime::common::Utils;
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use curvine_runtime::sync::AtomicBool;
use log::warn;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant as StdInstant};

const RECOVER_TIMEOUT_SECS: u64 = 60;
const RECOVER_RETRY_INTERVAL_MS: u64 = 500;

#[derive(Clone)]
pub struct OpenRaftShutdown {
    confirm: Option<JournalConfirm>,
    ufs_stopped: Arc<AtomicBool>,
    sender_stopped: Arc<AtomicBool>,
}

impl OpenRaftShutdown {
    pub fn shutdown(&self) {
        if let Some(confirm) = &self.confirm {
            confirm.close();
        }
        self.ufs_stopped.set(true);
        self.sender_stopped.set(true);
    }
}

fn readiness_role(state: ServerState) -> RoleState {
    match state {
        ServerState::Leader => RoleState::Leader,
        ServerState::Follower => RoleState::Follower,
        ServerState::Shutdown => RoleState::Exit,
        ServerState::Learner | ServerState::Candidate => RoleState::Init,
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct ReadinessObservation {
    role: RoleState,
    term: u64,
    leader_id: u64,
    commit_index: u64,
    leader_commit_index: Option<u64>,
    leader_contact: Option<SerdeInstantOf<Config>>,
}

impl ReadinessObservation {
    fn from_metrics(metrics: &RaftMetrics<Config>) -> Self {
        Self {
            role: readiness_role(metrics.state),
            term: metrics.current_term.as_u64().unwrap_or(0),
            leader_id: metrics.current_leader.unwrap_or(0),
            commit_index: metrics.local_committed.as_ref().map_or(0, |id| id.index()),
            leader_commit_index: metrics.cluster_committed.as_ref().map(|id| id.index()),
            leader_contact: metrics.last_leader_contact,
        }
    }
}

struct OpenRaftReadiness {
    rx: WatchReceiverOf<Config, RaftMetrics<Config>>,
    last: Mutex<Option<ReadinessObservation>>,
}

impl OpenRaftReadiness {
    fn new(rx: WatchReceiverOf<Config, RaftMetrics<Config>>) -> Self {
        Self {
            rx,
            last: Mutex::new(None),
        }
    }

    fn refresh(&self, readiness: &FollowerReadinessMonitor) {
        let mut last = self.last.lock().unwrap_or_else(|e| e.into_inner());
        let observation = {
            let metrics = self.rx.borrow_watched();
            ReadinessObservation::from_metrics(&metrics)
        };
        if *last == Some(observation) {
            return;
        }
        let previous = *last;
        *last = Some(observation);
        publish_readiness(readiness, previous, observation);
    }
}

fn publish_readiness(
    readiness: &FollowerReadinessMonitor,
    previous: Option<ReadinessObservation>,
    observation: ReadinessObservation,
) {
    let previous_contact = previous.and_then(|observation| observation.leader_contact);
    let new_contact =
        observation.leader_contact.is_some() && observation.leader_contact != previous_contact;
    if new_contact && observation.role == RoleState::Follower && observation.leader_id != 0 {
        let contact_age = observation
            .leader_contact
            .map(|contact| contact.elapsed())
            .unwrap_or_default();
        readiness.observe_raft_state_with_leader_contact_age(
            observation.role,
            observation.term,
            observation.leader_id,
            observation.commit_index,
            observation.leader_commit_index,
            contact_age,
        );
    } else {
        readiness.observe_raft_state(
            observation.role,
            observation.term,
            observation.leader_id,
            observation.commit_index,
        );
    }
}

/// The openraft stack of one master (log store, state machine and network)
/// and the tasks that observe it.
#[derive(Clone)]
pub struct OpenRaftJournal {
    conf: Arc<JournalConf>,
    node: Arc<RaftNode<RocksLogStorage, JournalStateMachine>>,
    factory: RaftClientFactory,
    snapshot_dirs: SnapshotDirManager,
    monitor: MasterMonitor,
    limit: LimitConf,
    shutdown: OpenRaftShutdown,
}

impl OpenRaftJournal {
    fn load_local_snapshot(
        rt: &Arc<Runtime>,
        node_id: u64,
        conf: &ClusterConf,
        factory: &RaftClientFactory,
        log_storage: &mut RocksLogStorage,
    ) -> FsResult<bool> {
        let Some(snapshot) = rt.block_on(log_storage.read_snapshot())? else {
            return Ok(false);
        };
        if snapshot.data.node_id == node_id {
            return Ok(true);
        }

        let dir = snapshot.data_dir().to_string();
        let source = snapshot.data.node_id;
        // Files copied into this node's own data directory need no download.
        // Another master on the same host is readable too, so the path must
        // resolve under this node's checkpoints.
        let local =
            Self::owns_snapshot_dir(conf, &dir) && snapshot.data.files_data.check_ready().is_ok();
        let mut data = if local {
            snapshot.data
        } else {
            match rt.block_on(async {
                SnapshotFetcher::new(
                    node_id,
                    &conf.journal,
                    factory.clone(),
                    snapshot.data.clone(),
                )?
                .fetch()
                .await
            }) {
                Ok(data) => data,
                Err(e) => {
                    if let Ok(metrics) = Master::get_metrics() {
                        metrics.journal_snapshot_install_failures_total.inc();
                    }
                    return err_box!(
                        "stored snapshot {} from node {} is unavailable: {}; \
                         refusing to start without a usable snapshot",
                        dir,
                        source,
                        e
                    );
                }
            }
        };
        data.node_id = node_id;
        let _ = rt.block_on(log_storage.save_snapshot(StoredSnapshot {
            meta: snapshot.meta,
            data,
        }))?;
        Ok(true)
    }

    fn owns_snapshot_dir(conf: &ClusterConf, dir: &str) -> bool {
        let resolve = |path: &str| {
            std::fs::canonicalize(path).unwrap_or_else(|_| std::path::PathBuf::from(path))
        };
        let dir = resolve(dir);
        [
            conf.db_conf().checkpoint_dir,
            conf.journal.db_conf().checkpoint_dir,
        ]
        .iter()
        .any(|root| dir.starts_with(resolve(root)))
    }

    /// Directories that startup cleanup must keep: the current snapshot and
    /// checkpoints referenced by log entries above it. A committed snapshot
    /// barrier entry may not be applied yet, and replay needs its checkpoint.
    fn referenced_snapshot_dirs(
        rt: &Arc<Runtime>,
        node_id: u64,
        log_storage: &mut RocksLogStorage,
    ) -> FsResult<Vec<String>> {
        let snapshot = rt.block_on(log_storage.read_snapshot())?;
        let mut dirs = Vec::new();
        let mut applied_index = 0;
        if let Some(snapshot) = snapshot {
            applied_index = snapshot.meta.last_log_id.map_or(0, |id| id.index);
            dirs.push(snapshot.data_dir().to_string());
        }

        let pending = rt.block_on(async {
            let state = log_storage
                .get_log_state()
                .await
                .map_err(curvine_openraft::LabError::other)?;
            let Some(last) = state.last_log_id else {
                return Ok::<_, curvine_openraft::LabError>(Vec::new());
            };
            let floor = state.last_purged_log_id.map_or(0, |id| id.index);
            let mut from = floor.max(applied_index).saturating_add(1);
            let mut dirs = Vec::new();
            while from <= last.index {
                let to = from.saturating_add(1023).min(last.index);
                let entries = log_storage
                    .try_get_log_entries(from..=to)
                    .await
                    .map_err(curvine_openraft::LabError::other)?;
                for entry in entries {
                    let EntryPayload::Normal(command) = &entry.payload else {
                        continue;
                    };
                    if command.as_bytes().is_empty() {
                        continue;
                    }
                    let Ok(batch) = JournalBatch::decode(command.as_bytes()) else {
                        continue;
                    };
                    for op in batch.batch.iter() {
                        if let JournalEntry::Snapshot(snapshot) = op {
                            if snapshot.node_id == node_id {
                                dirs.push(snapshot.dir.clone());
                            }
                        }
                    }
                }
                if to == last.index {
                    break;
                }
                from = to.saturating_add(1);
            }
            Ok(dirs)
        })?;
        dirs.extend(pending);
        Ok(dirs)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn build(
        conf: &ClusterConf,
        rt: &Arc<Runtime>,
        fs_dir: SyncFsDir,
        mount_manager: Arc<MountManager>,
        journal_writer: Arc<JournalWriter>,
        monitor: MasterMonitor,
    ) -> FsResult<Self> {
        let fsm_state = Arc::new(Mutex::new(FsmState::default()));
        let applier =
            JournalApplier::new(fs_dir.clone(), mount_manager.clone(), fsm_state.clone())?;

        let session = Utils::unique_id().max(1);
        let journal_conf = Arc::new(conf.journal.clone());
        let node_id = journal_conf.node_id()?;

        if journal_conf.snapshot_entries == 0 {
            warn!(
                "journal.snapshot_entries is zero: automatic snapshots are off, so a lagging \
                 openraft member cannot be caught up from a snapshot"
            );
        }

        crate::fault_point! {
            sync,
            name: "openraft.recovery.before_install",
            description: "Before openraft restores the state machine from stored state",
            context: {"node" => node_id as i64},
        }

        let group = journal_conf.get_group();
        let factory = RaftClientFactory::new(rt.clone(), journal_conf.new_client_conf(), group)?
            .with_source_node_id(node_id);
        let mut log_storage =
            RocksLogStorage::new(journal_conf.db_conf(), conf.format_master)?.with_node_id(node_id);

        // No registered snapshot means there is no trusted base for the metadata
        // store: it is a derived cache that can hold leader-first writes which
        // never committed, and openraft only replays log entries on top of it.
        // Discard it before `RaftNode::build` triggers that replay, matching the
        // raft-rs startup path (`latest_snapshot() == None` => reset + full replay).
        let has_snapshot =
            Self::load_local_snapshot(rt, node_id, conf, &factory, &mut log_storage)?;
        let snapshot_id = if has_snapshot {
            rt.block_on(log_storage.read_snapshot())?
                .map(|stored| stored.index())
                .unwrap_or(0)
        } else {
            0
        };
        let _ = snapshot_id;
        if !has_snapshot {
            crate::fault_point! {
                sync,
                name: "openraft.recovery.no_snapshot.before_reset",
                description: "Before the metadata store is reset because no snapshot is registered",
                context: {"node" => node_id as i64},
            }
            applier.reset_storage()?;
            crate::fault_point! {
                sync,
                name: "openraft.recovery.no_snapshot.after_reset",
                description: "After the metadata store was reset because no snapshot is registered",
                context: {"node" => node_id as i64},
            }
        }
        let keep = Self::referenced_snapshot_dirs(rt, node_id, &mut log_storage)?;
        SnapshotDirManager::cleanup_orphans(
            &[
                conf.db_conf().checkpoint_dir,
                journal_conf.db_conf().checkpoint_dir,
            ],
            &keep,
        );

        let sm = JournalStateMachine::new(
            applier.clone(),
            log_storage.clone(),
            node_id,
            session,
            monitor.clone(),
            &journal_conf,
            factory.clone(),
        )?;
        let raft_slot = sm.raft_slot();
        let snapshot_dirs = sm.snapshot_dirs();

        crate::fault_point! {
            sync,
            name: "openraft.recovery.before_scan",
            description: "Before openraft rebuilds the state machine from its snapshot and log",
            context: {"node" => node_id as i64},
        }
        if has_snapshot {
            crate::fault_point! {
                sync,
                name: "openraft.recovery.snapshot.before_apply",
                description: "Before a stored snapshot is applied during startup recovery",
                context: {"node" => node_id as i64, "snapshot_id" => snapshot_id as i64},
            }
        }

        let node = rt.block_on(RaftNode::build(
            journal_conf.clone(),
            log_storage,
            sm,
            factory.clone(),
        ))?;
        let node = Arc::new(node);

        let readiness = monitor.follower_readiness();
        readiness.observe_applied(applier.get_applied()?.index);
        readiness.set_replay_ready(true);
        let readiness_refresher = OpenRaftReadiness::new(node.metrics_watch());
        monitor.set_follower_readiness_refresher(move |readiness| {
            readiness_refresher.refresh(readiness);
        });

        if has_snapshot {
            crate::fault_point! {
                sync,
                name: "openraft.recovery.snapshot.after_apply",
                description: "After a stored snapshot was applied during startup recovery",
                context: {"node" => node_id as i64, "snapshot_id" => snapshot_id as i64},
            }
        }
        crate::fault_point! {
            sync,
            name: "openraft.recovery.after_scan",
            description: "After openraft rebuilt the state machine from its snapshot and log",
            context: {"node" => node_id as i64},
        }
        let _ = raft_slot.set(Arc::downgrade(&node));

        let receiver = journal_writer
            .take_receiver()
            .expect("journal writer must have a receiver");

        let confirm = journal_writer.clone_confirm();
        let gap_fetcher = LogGapFetcher::new(
            node.id(),
            node.log_storage().clone(),
            factory.clone(),
            journal_conf.as_ref(),
        );
        let log_reader = UfsLogReader::with_gap_fetcher(
            JournalStore::OpenRaft(
                node.log_storage().clone(),
                OpenRaftMetrics::new(node.metrics_watch()),
            ),
            gap_fetcher,
        );
        let ufs_loader = UfsLoader::new(
            mount_manager,
            Arc::new(UfsFactory::with_rt(&conf.client, rt.clone())),
            master_transfer_client(conf, rt.clone())?,
            fs_dir.clone(),
            &journal_conf,
            log_reader,
            journal_writer,
            applier,
        )?;

        let metrics = Master::get_metrics()?;
        let recorder = JournalRecorder::new(monitor.clone(), ufs_loader.clone(), metrics);
        rt.block_on(node.set_metrics_recorder(Arc::new(recorder)))?;

        let sender_task = OpenRaftSenderTask::new(
            node.raft().clone(),
            rt.clone(),
            &journal_conf,
            confirm.clone(),
            session,
        )?;
        let sender_stopped = sender_task.stop_flag();
        sender_task.spawn(receiver)?;

        let run_loader = ufs_loader.clone();
        rt.spawn(async move { run_loader.run().await });

        Ok(Self {
            conf: journal_conf,
            node,
            factory,
            snapshot_dirs,
            monitor,
            limit: LimitConf::new(conf.master.conn_limit, conf.master.global_limit),
            shutdown: OpenRaftShutdown {
                confirm,
                ufs_stopped: ufs_loader.stop_flag(),
                sender_stopped,
            },
        })
    }

    pub(crate) fn log_storage(&self) -> RocksLogStorage {
        self.node.log_storage().clone()
    }

    pub(crate) fn metrics_handle(&self) -> OpenRaftMetrics {
        OpenRaftMetrics::new(self.node.metrics_watch())
    }

    pub(crate) fn state_listener(&self) -> RoleStateListener {
        self.monitor.new_listener().into()
    }

    pub(crate) async fn start(&self) -> FsResult<RoleStateListener> {
        let (mut server, _stop) = RaftServer::new(
            self.node.id(),
            self.node.raft().clone(),
            self.node.log_storage().clone(),
            self.factory.clone(),
            self.snapshot_dirs.clone(),
            self.conf.clone(),
            self.limit.clone(),
        )
        .start_with_stop();

        server.wait_running().await?;

        self.node.run();
        // A recovering id must join the existing group through the leader
        // instead of founding a fresh one, so it never runs initialize().
        if self.conf.recover_from_peers != Some(self.node.id()) {
            self.node.initialize().await?;
        }

        Ok(self.state_listener())
    }

    /// Config-driven startup self-heal. When `recover_from_peers` names this
    /// node it is a brand-new id taking over a slot held by a lost member, so
    /// it asks the current leader to swap the lost voter for this id. Peers are
    /// retried while the leader is still being elected.
    ///
    /// The deadline bounds how long the retry loop waits for a leader to appear;
    /// a single `replace_member` carries its own RPC timeouts and is not
    /// interrupted by it.
    pub(crate) async fn self_heal_member(&self) -> FsResult<()> {
        let self_id = self.node.id();
        if self.conf.recover_from_peers != Some(self_id) {
            return Ok(());
        }

        let peers: Vec<u64> = self.conf.journal_addrs.iter().map(|peer| peer.id).collect();
        if !peers.contains(&self_id) {
            return err_box!("recovering node {} is absent from journal_addrs", self_id);
        }

        let deadline = StdInstant::now() + Duration::from_secs(RECOVER_TIMEOUT_SECS);
        let mut last = String::from("no peer answered");
        loop {
            for target in peers.iter().copied().filter(|id| *id != self_id) {
                match self.factory.client(target).replace_member(self_id).await {
                    Ok(_) => return Ok(()),
                    Err(e) => last = e.to_string(),
                }
            }
            if StdInstant::now() >= deadline {
                return err_box!(
                    "member recovery for node {} timed out after {}s: {}",
                    self_id,
                    RECOVER_TIMEOUT_SECS,
                    last
                );
            }
            tokio::time::sleep(Duration::from_millis(RECOVER_RETRY_INTERVAL_MS)).await;
        }
    }

    pub(crate) fn shutdown_handle(&self) -> OpenRaftShutdown {
        self.shutdown.clone()
    }

    pub(crate) fn shutdown(&self) {
        self.shutdown.shutdown();
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::path::{Path, PathBuf};

    use curvine_config::MasterConf;
    use curvine_openraft::openraft_core::metrics::SerdeInstant;
    use curvine_openraft::openraft_core::type_config::alias::{
        LeaderIdOf, MembershipOf, SnapshotMetaOf, StoredMembershipOf,
    };
    use curvine_openraft::openraft_core::type_config::TypeConfigExt;
    use curvine_openraft::openraft_core::vote::RaftLeaderId;
    use curvine_openraft::{LabNode, LogId, SnapshotData, SnapshotFileList};

    use super::*;

    fn test_conf(name: &str) -> (ClusterConf, PathBuf) {
        let root = std::env::temp_dir().join(format!(
            "curvine-openraft-journal-{}-{}",
            name,
            Utils::rand_id()
        ));
        let conf = ClusterConf {
            testing: true,
            format_master: true,
            master: MasterConf {
                meta_dir: root.join("meta").to_str().unwrap().into(),
                ..Default::default()
            },
            journal: JournalConf {
                journal_dir: root.join("journal").to_str().unwrap().into(),
                io_threads: 1,
                worker_threads: 2,
                conn_retry_max_duration_ms: 0,
                rpc_retry_max_duration_ms: 0,
                ..JournalConf::with_test()
            },
            ..Default::default()
        };
        (conf, root)
    }

    fn open_storage(conf: &ClusterConf, node_id: u64) -> RocksLogStorage {
        RocksLogStorage::new(conf.journal.db_conf(), true)
            .unwrap()
            .with_node_id(node_id)
    }

    fn test_factory(conf: &ClusterConf) -> RaftClientFactory {
        RaftClientFactory::new(
            conf.journal.create_runtime(),
            conf.journal.new_client_conf(),
            JournalConfExt::get_group(&conf.journal),
        )
        .unwrap()
    }

    fn stored_snapshot(owner: u64, dir: &str, scan: bool) -> StoredSnapshot {
        let files_data = if scan {
            SnapshotFileList::scan(dir).unwrap()
        } else {
            SnapshotFileList {
                dir: dir.to_string(),
                files: Vec::new(),
            }
        };
        let log_id = LogId::new(<LeaderIdOf<Config> as RaftLeaderId>::new(1, 1), 5);
        let membership = MembershipOf::<Config>::new(
            vec![BTreeSet::from([1, 2])],
            BTreeMap::from([
                (1, LabNode::new("127.0.0.1", 1)),
                (2, LabNode::new("127.0.0.1", 2)),
            ]),
        )
        .unwrap();
        StoredSnapshot {
            meta: SnapshotMetaOf::<Config> {
                last_log_id: Some(log_id),
                last_membership: StoredMembershipOf::<Config>::new(Some(log_id), membership),
            },
            data: SnapshotData {
                node_id: owner,
                files_data,
                ufs_applied: None,
                op_id: 5,
            },
        }
    }

    fn write_snapshot_file(dir: &Path) {
        std::fs::create_dir_all(dir).unwrap();
        std::fs::write(dir.join("CURRENT"), b"snapshot").unwrap();
    }

    fn claim(
        conf: &ClusterConf,
        rt: &Arc<Runtime>,
        node_id: u64,
        storage: &mut RocksLogStorage,
    ) -> bool {
        OpenRaftJournal::load_local_snapshot(rt, node_id, conf, &test_factory(conf), storage)
            .unwrap()
    }

    #[test]
    fn owns_snapshot_dir_matches_only_own_checkpoint_roots() {
        let (conf, root) = test_conf("roots");
        let meta_ck = format!("{}/ck-1", conf.db_conf().checkpoint_dir);
        let journal_ck = format!("{}/ck-2", conf.journal.db_conf().checkpoint_dir);
        write_snapshot_file(Path::new(&meta_ck));
        write_snapshot_file(Path::new(&journal_ck));

        let lookalike = root.join("meta/checkpoint2/ck-1");
        write_snapshot_file(&lookalike);
        let other_master = root.join("other-master/checkpoint/ck-1");
        write_snapshot_file(&other_master);

        assert!(OpenRaftJournal::owns_snapshot_dir(&conf, &meta_ck));
        assert!(OpenRaftJournal::owns_snapshot_dir(&conf, &journal_ck));
        assert!(!OpenRaftJournal::owns_snapshot_dir(
            &conf,
            lookalike.to_str().unwrap()
        ));
        assert!(!OpenRaftJournal::owns_snapshot_dir(
            &conf,
            other_master.to_str().unwrap()
        ));

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn foreign_snapshot_in_own_data_dir_is_claimed_in_place() {
        let (conf, root) = test_conf("claim");
        let dir = format!("{}/ck-1", conf.db_conf().checkpoint_dir);
        write_snapshot_file(Path::new(&dir));

        let rt = conf.journal.create_runtime();
        let mut storage = open_storage(&conf, 1);
        rt.block_on(storage.save_snapshot(stored_snapshot(2, &dir, true)))
            .unwrap();

        // No server is listening, so any download would fail; the snapshot
        // under this node's own checkpoint dir is reused without one.
        assert!(claim(&conf, &rt, 1, &mut storage));

        let stored = rt.block_on(storage.read_snapshot()).unwrap().unwrap();
        assert_eq!(stored.data.node_id, 1);
        assert_eq!(stored.data_dir(), dir);
        stored.data.files_data.check_ready().unwrap();

        drop(storage);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn foreign_snapshot_in_own_data_dir_must_be_ready() {
        let (conf, root) = test_conf("stale");
        let dir = format!("{}/ck-1", conf.db_conf().checkpoint_dir);
        write_snapshot_file(Path::new(&dir));

        let rt = conf.journal.create_runtime();
        let mut storage = open_storage(&conf, 1);
        rt.block_on(storage.save_snapshot(stored_snapshot(2, &dir, true)))
            .unwrap();
        std::fs::write(Path::new(&dir).join("CURRENT"), b"tampered").unwrap();

        assert!(OpenRaftJournal::load_local_snapshot(
            &rt,
            1,
            &conf,
            &test_factory(&conf),
            &mut storage
        )
        .is_err());
        assert!(rt.block_on(storage.read_snapshot()).unwrap().is_some());

        drop(storage);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn foreign_snapshot_download_failure_refuses_to_clear_local_state() {
        let (conf, root) = test_conf("other-master");
        // Readable on this host, but it belongs to another master.
        let dir = root.join("other-master/checkpoint/ck-1");
        write_snapshot_file(&dir);
        for own in [
            conf.db_conf().checkpoint_dir,
            conf.journal.db_conf().checkpoint_dir,
        ] {
            std::fs::create_dir_all(own).unwrap();
        }
        let dir = dir.to_str().unwrap().to_string();

        let rt = conf.journal.create_runtime();
        let mut storage = open_storage(&conf, 1);
        rt.block_on(storage.save_snapshot(stored_snapshot(2, &dir, true)))
            .unwrap();

        assert!(OpenRaftJournal::load_local_snapshot(
            &rt,
            1,
            &conf,
            &test_factory(&conf),
            &mut storage
        )
        .is_err());
        assert!(rt.block_on(storage.read_snapshot()).unwrap().is_some());
        assert!(Path::new(&dir).join("CURRENT").exists());

        drop(storage);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn own_snapshot_is_trusted_without_local_check() {
        let (conf, root) = test_conf("own");
        let dir = format!("{}/ck-missing", conf.db_conf().checkpoint_dir);

        let rt = conf.journal.create_runtime();
        let mut storage = open_storage(&conf, 1);
        rt.block_on(storage.save_snapshot(stored_snapshot(1, &dir, false)))
            .unwrap();

        assert!(claim(&conf, &rt, 1, &mut storage));
        let stored = rt.block_on(storage.read_snapshot()).unwrap().unwrap();
        assert_eq!(stored.data.node_id, 1);

        drop(storage);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn maps_openraft_server_state_to_role_state() {
        assert_eq!(readiness_role(ServerState::Leader), RoleState::Leader);
        assert_eq!(readiness_role(ServerState::Follower), RoleState::Follower);
        assert_eq!(readiness_role(ServerState::Shutdown), RoleState::Exit);
        assert_eq!(readiness_role(ServerState::Learner), RoleState::Init);
        assert_eq!(readiness_role(ServerState::Candidate), RoleState::Init);
    }

    #[test]
    fn readiness_publish_refreshes_contact_only_for_new_leader_contact() {
        let readiness = FollowerReadinessMonitor::default();
        let first = SerdeInstant::new(Config::now());
        let observation = ReadinessObservation {
            role: RoleState::Follower,
            term: 2,
            leader_id: 1,
            commit_index: 3,
            leader_commit_index: Some(3),
            leader_contact: Some(first),
        };

        publish_readiness(&readiness, None, observation);
        let snapshot = readiness.snapshot();
        assert_eq!(snapshot.leader_contact_sequence, 1);
        assert_eq!(snapshot.leader_commit_index, Some(3));
        assert!(snapshot.leader_contact_age.is_some());

        publish_readiness(&readiness, Some(observation), observation);
        assert_eq!(readiness.snapshot().leader_contact_sequence, 1);

        std::thread::sleep(std::time::Duration::from_millis(2));
        let second = SerdeInstant::new(Config::now());
        assert_ne!(first, second);
        let next = ReadinessObservation {
            commit_index: 4,
            leader_commit_index: Some(4),
            leader_contact: Some(second),
            ..observation
        };
        publish_readiness(&readiness, Some(observation), next);
        let snapshot = readiness.snapshot();
        assert_eq!(snapshot.leader_contact_sequence, 2);
        assert_eq!(snapshot.leader_commit_index, Some(4));
    }
}
