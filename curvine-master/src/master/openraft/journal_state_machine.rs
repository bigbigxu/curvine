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

use std::io;

use curvine_core_error::err_ext;
use curvine_openraft::log::{LogStore, RocksLogStore};
use curvine_openraft::openraft_core::entry::{EntryPayload, RaftEntry};
use curvine_openraft::openraft_core::storage::{
    ApplyResponder, EntryResponder, RaftSnapshotBuilder, RaftStateMachine, Snapshot,
};
use curvine_openraft::openraft_core::type_config::alias::{
    LeaderIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf,
};
use curvine_openraft::openraft_core::vote::RaftLeaderId;
use curvine_openraft::openraft_core::OptionalSend;
use curvine_openraft::state_machine::StateMachine;
use curvine_openraft::{
    ApplyState, Config, Entry, LabError, LabResponse, LabResult, LogId, SnapshotData,
    SnapshotFileList, StoredSnapshot,
};
use curvine_raft::proto::raft::{AppliedIndex, FsmState};
use curvine_runtime::common::LocalTime;
use futures::StreamExt;
use log::{info, warn};
use tokio::task::spawn_blocking;

use crate::master::journal::{JournalApplier, JournalBatch};

/// The master metadata store as an openraft state machine.
///
/// `FsDir` is the state: a committed entry is installed through
/// [`JournalApplier`], the same path the raft-rs loader replays. Nothing here
/// mutates metadata outside `apply`, so a proposal that never commits leaves
/// no trace on the leader.
pub struct JournalStateMachine {
    applier: JournalApplier,
    log_store: RocksLogStore,
    node_id: u64,
    applied: Option<LogId>,
    membership: StoredMembershipOf<Config>,
    snapshot_retain: usize,
}

impl JournalStateMachine {
    const DEFAULT_SNAPSHOT_RETAIN: usize = 3;

    pub fn new(applier: JournalApplier, log_store: RocksLogStore, node_id: u64) -> Self {
        Self {
            applier,
            log_store,
            node_id,
            applied: None,
            membership: StoredMembershipOf::<Config>::default(),
            snapshot_retain: Self::DEFAULT_SNAPSHOT_RETAIN,
        }
    }

    pub fn with_snapshot_retention(mut self, keep: usize) -> Self {
        self.snapshot_retain = keep.max(1);
        self
    }

    /// Install a committed batch.
    ///
    /// A payload the state machine cannot decode is a business failure and is
    /// reported through the responder; only a failure to install an entry that
    /// did decode returns an error, because that leaves the metadata store
    /// behind the log and openraft must stop the node rather than continue.
    fn apply_entries(
        applier: &JournalApplier,
        entries: Vec<(Entry, Option<ApplyResponder<Config>>)>,
        mut applied: Option<LogId>,
    ) -> LabResult<(Option<LogId>, Option<StoredMembershipOf<Config>>)> {
        let mut responses = Vec::with_capacity(entries.len());
        let mut membership = None;
        let mut watermark = applier
            .fsm_state_snapshot()
            .map_err(LabError::other)?
            .applied;

        for (entry, responder) in entries {
            let log_id = entry.log_id();
            if let Some(prev) = &applied {
                if log_id.index <= prev.index {
                    if log_id == *prev {
                        responses.push((responder, LabResponse::Applied));
                        continue;
                    }
                    return err_ext!(LabError::invalid(format!(
                        "apply index {} does not advance past the applied index {}",
                        log_id.index, prev.index
                    )));
                }
            }

            watermark.term = log_id.leader_id.term;
            watermark.index = log_id.index;

            let response = match &entry.payload {
                EntryPayload::Blank => LabResponse::Applied,

                EntryPayload::Membership(next) => {
                    membership.replace(StoredMembershipOf::<Config>::new(
                        Some(log_id),
                        next.clone(),
                    ));
                    LabResponse::Applied
                }

                EntryPayload::Normal(command) => match JournalBatch::decode(command.as_bytes()) {
                    Ok(batch) => {
                        for op in &batch.batch {
                            applier.apply_op(op).map_err(LabError::other)?;
                            watermark.op_id = op.op_id();
                            watermark.rpc_id = op.rpc_id();
                        }
                        LabResponse::Applied
                    }
                    Err(error) => LabResponse::Rejected(error.to_string()),
                },
            };

            applier
                .set_applied(watermark.clone())
                .map_err(LabError::other)?;
            applied.replace(log_id);
            responses.push((responder, response));
        }

        // The effect is visible before the client is told it happened.
        for (responder, response) in responses {
            if let Some(responder) = responder {
                responder.send(response);
            }
        }
        Ok((applied, membership))
    }

    fn create_snapshot0(
        applier: &JournalApplier,
        node_id: u64,
        applied: Option<LogId>,
        membership: StoredMembershipOf<Config>,
    ) -> LabResult<StoredSnapshot> {
        let index = applied.as_ref().map(|log_id| log_id.index).unwrap_or(0);
        let dir = applier.create_checkpoint(index).map_err(LabError::other)?;
        let files_data = SnapshotFileList::scan(&dir)?;
        let state = applier.fsm_state_snapshot().map_err(LabError::other)?;
        let ufs_applied = Self::ufs_log_id(applied, &state.ufs_applied);

        info!(
            "journal snapshot created: node {}, index {}, dir {}, files {}, bytes {}",
            node_id,
            index,
            dir,
            files_data.file_count(),
            files_data.file_bytes()
        );

        Ok(StoredSnapshot {
            last_membership: membership,
            data: SnapshotData {
                node_id,
                create_time: LocalTime::mills(),
                files_data,
                apply_state: ApplyState {
                    applied,
                    ufs_applied,
                    op_id: state.applied.op_id,
                },
            },
        })
    }

    /// The UFS watermark as a log id. The replayer resumes from its index and
    /// never compares leader ids, so the node id of the leader that produced
    /// `applied` stands in while the term is the one the replayer recorded.
    fn ufs_log_id(applied: Option<LogId>, ufs: &AppliedIndex) -> Option<LogId> {
        applied.map(|log_id| {
            LogId::new(
                <LeaderIdOf<Config> as RaftLeaderId>::new(ufs.term, log_id.leader_id.node_id),
                ufs.index,
            )
        })
    }

    /// A log id as the watermark the loader and the replayer read. The snapshot
    /// carries no client rpc id and nothing reads it, so it restarts at 0.
    fn applied_index(log_id: Option<LogId>, op_id: u64) -> AppliedIndex {
        AppliedIndex {
            term: log_id.map(|id| id.leader_id.term).unwrap_or(0),
            index: log_id.map(|id| id.index).unwrap_or(0),
            op_id,
            rpc_id: 0,
        }
    }

    async fn prepare_snapshot(&self) -> LabResult<StoredSnapshot> {
        let applier = self.applier.clone();
        let node_id = self.node_id;
        let applied = self.applied;
        let membership = self.membership.clone();

        spawn_blocking(move || Self::create_snapshot0(&applier, node_id, applied, membership))
            .await
            .map_err(LabError::other)?
    }

    async fn last_snapshot_index(&self) -> LabResult<u64> {
        Ok(self
            .log_store
            .latest_snapshot()
            .await?
            .map(|stored| stored.index())
            .unwrap_or(0))
    }

    async fn install_snapshot0(
        &mut self,
        meta: &SnapshotMetaOf<Config>,
        data: SnapshotData,
    ) -> LabResult<()> {
        if data.apply_state.applied != meta.last_log_id {
            return err_ext!(LabError::invalid(format!(
                "snapshot apply state {:?} does not match its last log id {:?}",
                data.apply_state.applied, meta.last_log_id
            )));
        }
        data.check_ready()?;

        let applied = data.apply_state.applied;
        let apply_state = data.apply_state.clone();
        let dir = data.files_data.dir.clone();
        let bytes = data.files_data.file_bytes();

        self.log_store
            .save_snapshot(&StoredSnapshot {
                last_membership: meta.last_membership.clone(),
                data,
            })
            .await?;

        let applier = self.applier.clone();
        let restored = dir.clone();
        spawn_blocking(move || applier.restore_checkpoint(&restored, bytes))
            .await
            .map_err(LabError::other)??;

        // The checkpoint carries the metadata, not the watermarks: without them
        // the replayer would resume from a stale index and the gauges would
        // report a store that is behind the log.
        self.applier
            .set_fsm_state(FsmState {
                applied: Self::applied_index(applied, apply_state.op_id),
                ufs_applied: Self::applied_index(apply_state.ufs_applied, 0),
            })
            .map_err(LabError::other)?;
        // The entries below `applied` will never be installed again, so the ids
        // they allocated have to be reserved here.
        self.applier.reserve_op_id(apply_state.op_id);

        self.applied = applied;
        self.membership = meta.last_membership.clone();

        info!(
            "journal snapshot installed: node {}, applied {:?}, dir {}",
            self.node_id, applied, dir
        );
        Ok(())
    }
}

impl RaftStateMachine<Config> for JournalStateMachine {
    type SnapshotData = SnapshotData;
    type SnapshotBuilder = JournalSnapshotBuilder;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId>, StoredMembershipOf<Config>), io::Error> {
        Ok((self.applied, self.membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: futures::Stream<Item = Result<EntryResponder<Config>, io::Error>>
            + Unpin
            + OptionalSend,
    {
        let mut batch = vec![];
        while let Some(item) = entries.next().await {
            batch.push(item?);
        }
        if batch.is_empty() {
            return Ok(());
        }

        let applier = self.applier.clone();
        let applied = self.applied;
        let (applied, membership) =
            spawn_blocking(move || Self::apply_entries(&applier, batch, applied))
                .await?
                .map_err(io::Error::other)?;

        self.applied = applied;
        if let Some(membership) = membership {
            self.membership = membership;
        }

        Ok(())
    }

    async fn try_create_snapshot_builder(&mut self, force: bool) -> Option<JournalSnapshotBuilder> {
        // A forced build is openraft repairing a snapshot that does not cover the
        // purged log at startup, and it unwraps the builder, so only the
        // automatic path may be refused.
        if !force {
            let applied = self.applied?;
            let covered = self.last_snapshot_index().await.unwrap_or_else(|e| {
                warn!("cannot inspect the stored snapshot: {}", e);
                0
            });
            if applied.index <= covered {
                return None;
            }

            // A snapshot lets openraft purge the log below it, which would take
            // away the entries the UFS replayer still owes. Defer until it
            // caught up, the way raft-rs pins compaction at
            // `min(applied, ufs_applied)`.
            let state = match self.applier.fsm_state_snapshot() {
                Ok(state) => state,
                Err(e) => {
                    warn!(
                        "cannot read the UFS watermark, refusing the snapshot: {}",
                        e
                    );
                    return None;
                }
            };
            if state.ufs_applied.index < applied.index {
                return None;
            }
        }
        Some(self.get_snapshot_builder().await)
    }

    async fn get_snapshot_builder(&mut self) -> JournalSnapshotBuilder {
        let prepared = self.prepare_snapshot().await;
        JournalSnapshotBuilder {
            log_store: self.log_store.clone(),
            prepared: Some(prepared),
            retain: self.snapshot_retain,
        }
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<Config>,
        snapshot: SnapshotData,
    ) -> curvine_openraft::IoResult<()> {
        self.install_snapshot0(meta, snapshot)
            .await
            .map_err(io::Error::other)?;
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> curvine_openraft::IoResult<Option<SnapshotOf<Config, SnapshotData>>> {
        let Some(stored) = self
            .log_store
            .latest_snapshot()
            .await
            .map_err(io::Error::from)?
        else {
            return Ok(None);
        };

        Ok(Some(Snapshot {
            meta: stored.meta(),
            snapshot: stored.data,
        }))
    }
}

impl StateMachine<RocksLogStore> for JournalStateMachine {
    fn node_id(&self) -> u64 {
        self.node_id
    }

    fn log_store(&self) -> &RocksLogStore {
        &self.log_store
    }

    async fn create_snapshot(&mut self) -> LabResult<StoredSnapshot> {
        let stored = self.prepare_snapshot().await?;
        self.log_store
            .save_snapshot_and_purge(self.snapshot_retain, stored)
            .await
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<Config>,
        data: SnapshotData,
    ) -> LabResult<()> {
        self.install_snapshot0(meta, data).await
    }
}

impl RaftSnapshotBuilder<Config> for JournalStateMachine {
    type SnapshotData = SnapshotData;

    async fn build_snapshot(
        &mut self,
    ) -> curvine_openraft::IoResult<SnapshotOf<Config, SnapshotData>> {
        self.get_snapshot_builder().await.build_snapshot().await
    }
}

pub struct JournalSnapshotBuilder {
    log_store: RocksLogStore,
    prepared: Option<LabResult<StoredSnapshot>>,
    retain: usize,
}

impl RaftSnapshotBuilder<Config> for JournalSnapshotBuilder {
    type SnapshotData = SnapshotData;

    async fn build_snapshot(
        &mut self,
    ) -> curvine_openraft::IoResult<SnapshotOf<Config, SnapshotData>> {
        let prepared = self
            .prepared
            .take()
            .ok_or_else(|| io::Error::other("snapshot builder already consumed"))?;
        let stored = prepared.map_err(io::Error::from)?;

        let stored = self
            .log_store
            .save_snapshot_and_purge(self.retain, stored)
            .await
            .map_err(io::Error::from)?;

        Ok(Snapshot {
            meta: stored.meta(),
            snapshot: stored.data,
        })
    }
}
