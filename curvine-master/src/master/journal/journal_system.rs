// Copyright 2025 OPPO.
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

use crate::common::UfsFactory;
use crate::master::fs::{MasterFilesystem, WorkerManager};
use crate::master::journal::ufs_loader::{export_transfer_client, JournalLog};
use crate::master::journal::{
    JournalApplier, JournalLoader, JournalWriter, Mutator, ResultSlots, UfsLoader,
};
use crate::master::meta::inode::ttl::TtlBucketList;
use crate::master::meta::store::InodeStore;
use crate::master::meta::FsDir;
use crate::master::openraft::journal_raft::JournalRaft;
use crate::master::openraft::journal_state_machine::JournalStateMachine;
use crate::master::quota::eviction::evictor::{Evictor, LFUEvictor, LRUEvictor};
use crate::master::quota::eviction::types::EvictionPolicy;
use crate::master::quota::eviction::EvictionConf;
use crate::master::{
    Master, MasterMonitor, MetaRaftJournal, MountManager, QuotaManager, SyncFsDir,
    SyncWorkerManager,
};
use curvine_config::{ClusterConf, JournalBackend, JournalConf};
use curvine_core_error::{err_box, CommonResult};
use curvine_error::FsResult;
use curvine_openraft::log::RocksLogStore;
use curvine_openraft::openraft_core::async_runtime::WatchReceiver;
use curvine_openraft::openraft_core::ServerState;
use curvine_openraft::RaftNode;
use curvine_raft::conf::JournalConfExt;
use curvine_raft::proto::raft::{FsmState, SnapshotData};
use curvine_raft::raft::storage::{AppStorage, LogStorage, RocksLogStorage};
use curvine_raft::raft::{
    FollowerReadinessMonitor, RaftClient, RaftResult, RoleMonitor, RoleState, RoleStateListener,
};
use curvine_rpc::handler::LimitConf;
use curvine_rpc::server::ServerConf;
use curvine_runtime::common::{DurationUnit, FileUtils};
use curvine_runtime::runtime::{JoinHandle, RpcRuntime, Runtime};
use curvine_runtime::sync::{AtomicCounter, StateCtl};
use log::{error, info, warn};
use prost::Message;
use raft::eraftpb::Entry;
use raft::Storage;
use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

// Send and replay metadata operation logs based on raft.
pub struct JournalSystem {
    rt: Arc<Runtime>,
    fs: MasterFilesystem,
    worker_manager: SyncWorkerManager,
    backend: Backend,
    master_monitor: MasterMonitor,
    mount_manager: Arc<MountManager>,
    quota_manager: Arc<QuotaManager>,
}

/// The consensus stack that owns `journal_dir`. Both write the same journal
/// entries; a group may not mix them.
enum Backend {
    RaftRs(MetaRaftJournal),
    OpenRaft(OpenRaftJournal),
}

/// The openraft stack and the tasks that observe it.
struct OpenRaftJournal {
    raft: JournalRaft,
    role_monitor: RoleMonitor,
    server_conf: ServerConf,
    limit: LimitConf,
    tasks: Vec<JoinHandle<()>>,
}

/// The journal RocksDB behind whichever stack owns it.
#[derive(Clone)]
pub enum JournalStore {
    RaftRs(RocksLogStorage),
    OpenRaft(RocksLogStore),
}

impl JournalStore {
    pub fn rocksdb_metrics(&self) -> CommonResult<HashMap<String, u64>> {
        match self {
            JournalStore::RaftRs(store) => store.get_rocksdb_metrics(),
            JournalStore::OpenRaft(store) => store.rocksdb_metrics(),
        }
    }
}

impl OpenRaftJournal {
    async fn start(&self) -> FsResult<RoleStateListener> {
        // Peers have to reach this node before it can take part in an election,
        // so the RPC server comes up before the node runs.
        let mut server = self
            .raft
            .serve(self.server_conf.clone(), self.limit.clone());
        server.wait_running().await?;
        self.raft.run().await?;
        Ok(self.role_monitor.new_listener())
    }

    fn shutdown(&self, rt: &Arc<Runtime>) {
        for task in &self.tasks {
            task.abort();
        }
        if let Err(e) = rt.block_on(self.raft.shutdown()) {
            warn!("openraft journal shutdown: {}", e);
        }
    }
}

struct FsInitParts {
    worker_manager: SyncWorkerManager,
    fs_dir: SyncFsDir,
    fs: MasterFilesystem,
    mount_manager: Arc<MountManager>,
    quota_manager: Arc<QuotaManager>,
    client: RaftClient,
}

#[derive(Debug, Eq, PartialEq)]
enum MasterDataDirState {
    RocksDb,
    CleanEmpty,
    Invalid,
}

impl JournalSystem {
    #[allow(clippy::too_many_arguments)]
    fn new(
        rt: Arc<Runtime>,
        fs: MasterFilesystem,
        worker_manager: SyncWorkerManager,
        backend: Backend,
        master_monitor: MasterMonitor,
        mount_manager: Arc<MountManager>,
        quota_manager: Arc<QuotaManager>,
    ) -> Self {
        Self {
            rt,
            fs,
            worker_manager,
            backend,
            master_monitor,
            mount_manager,
            quota_manager,
        }
    }

    fn build_fs_parts(
        conf: &ClusterConf,
        rt: Arc<Runtime>,
        master_monitor: MasterMonitor,
    ) -> FsResult<FsInitParts> {
        let worker_manager = SyncWorkerManager::new(WorkerManager::new(conf)?);
        let client = RaftClient::from_conf(rt.clone(), &conf.journal);
        let journal_writer = Arc::new(JournalWriter::new(
            conf.testing,
            client.clone(),
            &conf.journal,
        )?);

        let ttl_bucket_list = Arc::new(TtlBucketList::new(
            conf.master.ttl_bucket_interval_ms() as i64
        )?);
        let eviction_conf = EvictionConf::from_conf(conf);
        let evictor: Arc<dyn Evictor> = match eviction_conf.policy {
            EvictionPolicy::Lru => Arc::new(LRUEvictor::new(eviction_conf.clone())),
            EvictionPolicy::Lfu => Arc::new(LFUEvictor::new(eviction_conf.clone())),
            //to-do: EvictionPolicy::Arc
        };

        let fs_dir = SyncFsDir::new(FsDir::new(
            conf,
            journal_writer.clone(),
            ttl_bucket_list,
            evictor.clone(),
        )?);

        let fs = MasterFilesystem::new(
            conf,
            fs_dir.clone(),
            worker_manager.clone(),
            master_monitor.clone(),
        );
        let mount_manager = Arc::new(MountManager::new(fs.clone()));
        let quota_manager = QuotaManager::new(
            eviction_conf,
            fs.clone(),
            evictor.clone(),
            rt.clone(),
            conf.testing,
        );

        Ok(FsInitParts {
            worker_manager,
            fs_dir,
            fs,
            mount_manager,
            quota_manager,
            client,
        })
    }

    /// Install on this node without consensus. Used when the journal is off and
    /// by tests, which have no group to propose to.
    fn local_mutator(parts: &FsInitParts) -> Arc<Mutator> {
        Arc::new(Mutator::local(
            parts.fs_dir.clone(),
            JournalApplier::new(
                parts.fs_dir.clone(),
                parts.fs.mount_table.clone(),
                Arc::new(Mutex::new(FsmState::default())),
            ),
        ))
    }

    fn require_existing_master_data(conf: &ClusterConf) -> FsResult<()> {
        if conf.format_master {
            return Ok(());
        }

        let meta_db_conf = conf.db_conf();
        let journal_db_conf = conf.journal.db_conf();
        let meta_state =
            Self::classify_master_data_dir(&meta_db_conf.base_dir, &meta_db_conf.data_dir, None);
        let recovery_marker = conf.journal.recovery_marker();
        let journal_state = Self::classify_master_data_dir(
            &journal_db_conf.base_dir,
            &journal_db_conf.data_dir,
            Some(&recovery_marker),
        );

        if meta_state == MasterDataDirState::RocksDb && journal_state == MasterDataDirState::RocksDb
        {
            return Ok(());
        }

        // An interrupted rebuild already validated the journal and discarded
        // the derived meta store; the journal loader resets and replays it
        // again on this start, so the half-built meta dir is not authoritative.
        if journal_state == MasterDataDirState::RocksDb
            && InodeStore::rebuild_marker_path(&meta_db_conf).try_exists()?
            && meta_state != MasterDataDirState::RocksDb
        {
            return Ok(());
        }

        if meta_state == MasterDataDirState::CleanEmpty
            && journal_state == MasterDataDirState::CleanEmpty
        {
            FileUtils::create_dir(&meta_db_conf.base_dir, true)?;
            FileUtils::create_dir(&journal_db_conf.base_dir, true)?;
            return Ok(());
        }

        let mut invalid_dirs = Vec::new();

        if meta_state != MasterDataDirState::RocksDb {
            invalid_dirs.push(format!("meta={}", meta_db_conf.data_dir));
        }
        if journal_state != MasterDataDirState::RocksDb {
            invalid_dirs.push(format!("journal={}", journal_db_conf.data_dir));
        }

        err_box!(
            "format_master=false found inconsistent or invalid master data directories: {}. Meta and journal must either both be valid RocksDB stores or both be missing/clean empty; non-empty non-RocksDB directories are refused. For replacing an HA master, preseed a consistent meta and journal copy before starting the pod",
            invalid_dirs.join(", ")
        )
    }

    fn classify_master_data_dir(
        base_dir: &str,
        data_dir: &str,
        allowed_entry: Option<&Path>,
    ) -> MasterDataDirState {
        if Self::looks_like_rocksdb_data_dir(data_dir) {
            return MasterDataDirState::RocksDb;
        }

        let base_path = Path::new(base_dir);
        if !base_path.exists() {
            return MasterDataDirState::CleanEmpty;
        }
        if !base_path.is_dir() {
            return MasterDataDirState::Invalid;
        }

        let data_path = Path::new(data_dir);
        if Self::is_clean_empty_master_base(base_path, data_path, allowed_entry) {
            MasterDataDirState::CleanEmpty
        } else {
            MasterDataDirState::Invalid
        }
    }

    fn is_clean_empty_master_base(
        base_path: &Path,
        data_path: &Path,
        allowed_entry: Option<&Path>,
    ) -> bool {
        let Ok(entries) = fs::read_dir(base_path) else {
            return false;
        };

        for entry in entries {
            let Ok(entry) = entry else {
                return false;
            };

            let path = entry.path();
            if allowed_entry.is_some_and(|allowed| path == allowed) {
                continue;
            }
            if path != data_path || !Self::is_empty_dir(&path) {
                return false;
            }
        }

        true
    }

    fn is_empty_dir(path: &Path) -> bool {
        path.is_dir()
            && fs::read_dir(path)
                .map(|mut entries| entries.next().is_none())
                .unwrap_or(false)
    }

    fn looks_like_rocksdb_data_dir(path: &str) -> bool {
        let path = Path::new(path);
        if !path.is_dir() || !path.join("CURRENT").is_file() {
            return false;
        }

        fs::read_dir(path)
            .map(|entries| {
                entries.filter_map(Result::ok).any(|entry| {
                    entry
                        .file_name()
                        .to_str()
                        .is_some_and(|name| name.starts_with("MANIFEST-"))
                })
            })
            .unwrap_or(false)
    }

    pub fn from_conf(conf: &ClusterConf) -> FsResult<Self> {
        // Check the persistent marker before any directory formatting, even if
        // the configuration flag was removed during an interrupted recovery.
        let local_id = conf.journal.node_id()?;
        let recovering = conf.journal.recover_from_peers == Some(local_id)
            || conf.journal.recovery_marker().try_exists()?;
        if recovering && (conf.format_master || !conf.journal.enable) {
            return err_box!(
                "member recovery requires format_master=false and journal.enable=true"
            );
        }
        // When the journal system is used, please note that it is separate from the fs system.
        Self::require_existing_master_data(conf)?;

        let rt = conf.journal.create_runtime();

        let db_conf = conf.db_conf();
        if conf.format_master && FileUtils::exists(&db_conf.data_dir) {
            FileUtils::delete_path(&db_conf.data_dir, true)?;
        }

        let role_monitor = RoleMonitor::new();
        let follower_readiness = role_monitor.follower_readiness();
        let term = Arc::new(AtomicU64::new(0));
        let applied_term = Arc::new(AtomicCounter::new(0));
        let master_monitor = MasterMonitor::with_term_and_follower_readiness(
            role_monitor.read_ctl(),
            StateCtl::new(0),
            term.clone(),
            follower_readiness.clone(),
        )
        .with_applied_term(applied_term.clone());
        let parts = Self::build_fs_parts(conf, rt.clone(), master_monitor.clone())?;

        let backend = if conf.journal.backend == JournalBackend::OpenRaft {
            Backend::OpenRaft(Self::build_openraft(
                conf,
                &rt,
                &parts,
                role_monitor,
                follower_readiness,
                term,
                applied_term,
            )?)
        } else {
            Backend::RaftRs(Self::build_raft_rs(
                conf,
                &rt,
                &parts,
                master_monitor.clone(),
                role_monitor,
                follower_readiness,
                term,
                applied_term,
            )?)
        };

        Ok(Self::new(
            rt,
            parts.fs,
            parts.worker_manager,
            backend,
            master_monitor,
            parts.mount_manager,
            parts.quota_manager,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    fn build_raft_rs(
        conf: &ClusterConf,
        rt: &Arc<Runtime>,
        parts: &FsInitParts,
        master_monitor: MasterMonitor,
        role_monitor: RoleMonitor,
        follower_readiness: FollowerReadinessMonitor,
        term: Arc<AtomicU64>,
        applied_term: Arc<AtomicCounter>,
    ) -> FsResult<MetaRaftJournal> {
        let log_store = RocksLogStorage::from_conf(&conf.journal, conf.format_master);
        let slots = Arc::new(ResultSlots::new());
        let raft_journal = MetaRaftJournal::new(
            rt.clone(),
            log_store.clone(),
            JournalLoader::new(
                rt.clone(),
                parts.fs_dir.clone(),
                parts.mount_manager.clone(),
                &conf.journal,
                conf,
                log_store,
                follower_readiness,
                term,
                applied_term,
                Some(slots.clone()),
            )?,
            conf.journal.clone(),
            role_monitor,
        );

        // The applier the loader replays through is the one that fills the
        // slots, so the proposer and the installer must share them. A testing
        // writer keeps its entries instead of proposing them, so there is no
        // consensus to commit through.
        let mutator = if conf.journal.enable && !conf.testing {
            let handle = rt.block_on(async { tokio::runtime::Handle::current() });
            Arc::new(Mutator::raft_rs(
                parts.fs_dir.clone(),
                parts.client.clone(),
                slots,
                handle,
                master_monitor,
            ))
        } else {
            Self::local_mutator(parts)
        };
        parts.fs.set_mutator(mutator.clone());
        raft_journal.app_store().ufs_loader().set_mutator(&mutator);

        Ok(raft_journal)
    }

    #[allow(clippy::too_many_arguments)]
    fn build_openraft(
        conf: &ClusterConf,
        rt: &Arc<Runtime>,
        parts: &FsInitParts,
        role_monitor: RoleMonitor,
        follower_readiness: FollowerReadinessMonitor,
        term: Arc<AtomicU64>,
        applied_term: Arc<AtomicCounter>,
    ) -> FsResult<OpenRaftJournal> {
        if !conf.journal.enable {
            return err_box!("the openraft journal backend requires journal.enable=true");
        }
        // Replacing a member means rewriting the group membership, which this
        // backend does not implement yet.
        if conf.journal.recover_from_peers.is_some()
            || conf.journal.recovery_marker().try_exists()?
        {
            return err_box!("member recovery is not implemented on the openraft journal backend");
        }

        // The state machine and the UFS replayer share one watermark pair.
        let fsm_state = Arc::new(Mutex::new(FsmState::default()));
        let raft = rt.block_on(JournalRaft::build(
            Arc::new(conf.journal.clone()),
            parts.fs_dir.clone(),
            parts.mount_manager.clone(),
            fsm_state.clone(),
            rt.clone(),
            conf.format_master,
        ))?;

        let ufs_loader = UfsLoader::new(
            parts.mount_manager.clone(),
            Arc::new(UfsFactory::with_rt(&conf.client, rt.clone())),
            export_transfer_client(conf, rt.clone())?,
            parts.fs_dir.clone(),
            &conf.journal,
            JournalLog::OpenRaft(raft.node().log_store().clone()),
            fsm_state.clone(),
        )?;
        ufs_loader.set_mutator(raft.mutator());
        parts.fs.set_mutator(raft.mutator().clone());

        let mut tasks = vec![rt.spawn({
            let ufs_loader = ufs_loader.clone();
            async move { ufs_loader.run().await }
        })];
        tasks.push(spawn_metrics_publisher(
            rt,
            raft.node().clone(),
            role_monitor.clone(),
            follower_readiness,
            ufs_loader,
            fsm_state,
            term,
            applied_term,
        )?);
        if let Some(task) = spawn_snapshot_timer(rt, raft.node().clone(), &conf.journal) {
            tasks.push(task);
        }

        let mut server_conf =
            ServerConf::with_hostname(conf.journal.hostname.to_string(), conf.journal.rpc_port);
        server_conf.name = "curvine-journal".to_string();
        server_conf.enable_splice = false;
        server_conf.enable_send_file = false;
        server_conf.pipe_pool_init_cap = 0;
        server_conf.pipe_pool_max_cap = 0;

        Ok(OpenRaftJournal {
            raft,
            role_monitor,
            server_conf,
            // The openraft service answers requests concurrently, so it needs a
            // shared in-flight budget; the master's knobs are the only ones
            // configured for it.
            limit: LimitConf::new(conf.master.conn_limit, conf.master.global_limit),
            tasks,
        })
    }

    #[doc(hidden)]
    pub fn fs_only_for_test(conf: &ClusterConf) -> FsResult<MasterFilesystem> {
        let rt = conf.journal.create_runtime();
        let master_monitor = MasterMonitor::new(StateCtl::new(0), StateCtl::new(0));
        // Namespace mutations are gated on serving readiness (#2297), so a
        // monitor that was never elected cannot create anything. Tests that need
        // a follower, or a leader still replaying its inherited tail, set the
        // role and term explicitly.
        master_monitor.set_role_for_test(curvine_raft::raft::RoleState::Leader);
        let parts = Self::build_fs_parts(conf, rt, master_monitor)?;
        parts.fs.set_mutator(Self::local_mutator(&parts));
        Ok(parts.fs)
    }

    pub async fn start(self) -> FsResult<RoleStateListener> {
        match self.backend {
            Backend::RaftRs(journal) => Ok(journal.run().await?),
            Backend::OpenRaft(journal) => journal.start().await,
        }
    }

    pub fn start_blocking(self) -> FsResult<RoleStateListener> {
        let rt = self.rt.clone();
        let js = self;
        rt.block_on(async move { js.start().await })
    }

    pub fn shutdown(self) {
        let Self {
            rt,
            fs,
            worker_manager,
            backend,
            master_monitor,
            mount_manager,
            quota_manager,
        } = self;

        match &backend {
            Backend::RaftRs(journal) => {
                let _ = rt.block_on(journal.app_store().shutdown());
            }
            Backend::OpenRaft(journal) => journal.shutdown(&rt),
        }
        drop(fs);
        drop(worker_manager);
        drop(backend);
        drop(master_monitor);
        drop(mount_manager);
        drop(quota_manager);
        match Arc::try_unwrap(rt) {
            Ok(rt) => rt.shutdown_background(),
            Err(rt) => drop(rt),
        }
    }

    pub fn fs(&self) -> MasterFilesystem {
        self.fs.clone()
    }

    pub fn worker_manager(&self) -> SyncWorkerManager {
        self.worker_manager.clone()
    }

    /// The journal RocksDB, whichever stack owns it.
    pub fn journal_store(&self) -> JournalStore {
        match &self.backend {
            Backend::RaftRs(journal) => JournalStore::RaftRs(journal.log_store().clone()),
            Backend::OpenRaft(journal) => {
                JournalStore::OpenRaft(journal.raft.node().log_store().clone())
            }
        }
    }

    // The raft-rs journal, for the tests that drive it directly. The openraft
    // backend keeps its own log format in the same directory, so it has none.
    fn raft_rs(&self) -> &MetaRaftJournal {
        match &self.backend {
            Backend::RaftRs(journal) => journal,
            Backend::OpenRaft(_) => panic!("only the raft-rs journal backend exposes this"),
        }
    }

    // The raft log store, i.e. the journal RocksDB.
    pub fn log_store(&self) -> RocksLogStorage {
        self.raft_rs().log_store().clone()
    }

    #[doc(hidden)]
    pub fn journal_loader(&self) -> JournalLoader {
        self.raft_rs().app_store().clone()
    }

    #[doc(hidden)]
    pub fn append_committed_entry_for_test(&self, entry: Entry) -> RaftResult<()> {
        let index = entry.index;
        let journal = self.raft_rs();
        journal.log_store().append(&[entry])?;
        journal.log_store().set_hard_state_commit(index).map(|_| ())
    }

    pub fn state_listener(&self) -> RoleStateListener {
        match &self.backend {
            Backend::RaftRs(journal) => journal.new_state_listener(),
            Backend::OpenRaft(journal) => journal.role_monitor.new_listener(),
        }
    }

    pub fn master_monitor(&self) -> MasterMonitor {
        self.master_monitor.clone()
    }

    pub fn mount_manager(&self) -> Arc<MountManager> {
        self.mount_manager.clone()
    }

    pub fn quota_manager(&self) -> Arc<QuotaManager> {
        self.quota_manager.clone()
    }

    // Create a snapshot manually, dedicated for testing.
    pub fn create_snapshot(&self) -> RaftResult<()> {
        let journal = self.raft_rs();
        let data = self.rt.block_on(journal.app_store().create_snapshot())?;

        // The test will not generate a raft log. Please modify the status here.
        let entry = Entry {
            index: 1,
            ..Default::default()
        };

        journal.log_store().append(&[entry])?;
        journal.log_store().set_hard_state_commit(1)?;

        journal.log_store().create_snapshot(data)
    }

    // Manually apply a snapshot, dedicated for testing.
    pub fn apply_snapshot(&self) -> RaftResult<()> {
        let journal = self.raft_rs();
        let snapshot = journal.log_store().snapshot(0, 0)?;
        let data = SnapshotData::decode(snapshot.get_data())?;
        self.rt.block_on(journal.app_store().apply_snapshot(data))
    }
}

/// Publish openraft's metrics into the role, term and readiness monitors the
/// master reads, and keep the UFS replayer on the leader only.
#[allow(clippy::too_many_arguments)]
fn spawn_metrics_publisher(
    rt: &Arc<Runtime>,
    node: Arc<RaftNode<RocksLogStore, JournalStateMachine>>,
    role_monitor: RoleMonitor,
    follower_readiness: FollowerReadinessMonitor,
    ufs_loader: UfsLoader,
    fsm_state: Arc<Mutex<FsmState>>,
    term: Arc<AtomicU64>,
    applied_term: Arc<AtomicCounter>,
) -> FsResult<JoinHandle<()>> {
    let metrics = Master::get_metrics()?;
    Ok(rt.spawn(async move {
        let mut watch = node.metrics_watch();
        // The contact instant only moves when a leader message was accepted, so
        // republishing the same instant must not refresh its age.
        let mut contact = None;

        loop {
            let m = (*watch.borrow_and_update()).clone();
            let state = match fsm_state.lock() {
                Ok(state) => state.clone(),
                Err(e) => {
                    error!("openraft metrics: fsm_state lock poisoned: {}", e);
                    return;
                }
            };

            let role = match m.state {
                ServerState::Leader => RoleState::Leader,
                ServerState::Follower => RoleState::Follower,
                _ => RoleState::Init,
            };
            let leader = m.current_leader.unwrap_or(0);
            let committed = m.local_committed.map(|id| id.index).unwrap_or(0);
            let leader_committed = m.cluster_committed.map(|id| id.index).unwrap_or(0);

            term.store(m.current_term, Ordering::Release);
            applied_term.set(state.applied.term);
            metrics.journal_term.set(m.current_term as i64);
            metrics.journal_committed.set(committed as i64);
            metrics.journal_applied.set(state.applied.index as i64);
            metrics
                .journal_ufs_applied
                .set(state.ufs_applied.index as i64);

            follower_readiness.observe_raft_state(role, m.current_term, leader, committed);
            if m.last_leader_contact != contact {
                contact = m.last_leader_contact;
                follower_readiness.observe_leader_contact(
                    m.current_term,
                    leader,
                    Some(leader_committed),
                );
            }
            follower_readiness.observe_applied(state.applied.index);
            follower_readiness.set_replay_ready(state.applied.index >= committed);

            if matches!(role, RoleState::Leader | RoleState::Follower) {
                role_monitor.advance_role_state(role);
            }
            ufs_loader.set_leader(role == RoleState::Leader);

            if watch.changed().await.is_err() {
                break;
            }
        }
        info!("openraft metrics publisher stopped");
    }))
}

/// The time trigger openraft does not have: its own policy counts log entries,
/// so a quiet group would never snapshot the entries it already has.
fn spawn_snapshot_timer(
    rt: &Arc<Runtime>,
    node: Arc<RaftNode<RocksLogStore, JournalStateMachine>>,
    conf: &JournalConf,
) -> Option<JoinHandle<()>> {
    if conf.snapshot_entries == 0 {
        return None;
    }
    let interval = match DurationUnit::from_str(&conf.snapshot_interval) {
        Ok(unit) => unit.as_millis(),
        Err(e) => {
            warn!(
                "invalid journal.snapshot_interval '{}': {}; the openraft snapshot timer is off",
                conf.snapshot_interval, e
            );
            return None;
        }
    };
    if interval == 0 {
        return None;
    }

    Some(rt.spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(interval)).await;
            if let Err(e) = node.trigger_snapshot().await {
                warn!("openraft snapshot trigger failed: {}", e);
            }
        }
    }))
}

#[cfg(test)]
#[path = "tests/journal_system_tests.rs"]
mod journal_system_tests;
