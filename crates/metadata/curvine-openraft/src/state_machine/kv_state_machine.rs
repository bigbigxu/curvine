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
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use curvine_core_error::err_ext;
use curvine_rocksdb::{DBEngine, WriteBatch};
use curvine_runtime::common::FileUtils;
use futures::StreamExt;
use openraft_core::entry::{EntryPayload, RaftEntry};
use openraft_core::storage::{
    ApplyResponder, EntryResponder, RaftSnapshotBuilder, RaftStateMachine, Snapshot,
};
use openraft_core::type_config::alias::{SnapshotMetaOf, SnapshotOf, StoredMembershipOf};
use openraft_core::OptionalSend;
use tokio::task::spawn_blocking;

use crate::state_machine::KvCommand;
use crate::types::{ApplyState, LabResponse, SnapshotData, StoredSnapshot};
use crate::{Config, Entry, IoResult, LabError, LabResult, LogId, RocksLogStore};


pub struct RocksStateMachine {
    db: Arc<DBEngine>,
    log_store: RocksLogStore,
    node_id: u64,
    applied: Option<LogId>,
    membership: StoredMembershipOf<Config>,
}

impl RocksStateMachine {
    const KV_CF: &str = "default";

    pub fn new(db: Arc<DBEngine>, log_store: RocksLogStore, node_id: u64) -> LabResult<Self> {
        Ok(Self {
            db,
            log_store,
            node_id,
            applied: None,
            membership: Default::default(),
        })
    }

    pub fn get(&self, key: impl AsRef<[u8]>) -> LabResult<Option<Vec<u8>>> {
        Ok(self.db.get_cf(Self::KV_CF, key)?)
    }

    pub fn delete(&self, key: impl AsRef<[u8]>) -> LabResult<()> {
        self.db.delete_cf(Self::KV_CF, key)?;
        Ok(())
    }


    fn apply_entries(
        db: &DBEngine,
        entries: Vec<(Entry, Option<ApplyResponder<Config>>)>,
        mut applied: Option<LogId>,
    ) -> LabResult<(Option<LogId>, Option<StoredMembershipOf<Config>>)> {
        let mut batch = WriteBatch::new(db);
        let mut responses = Vec::with_capacity(entries.len());
        let mut membership = None;

        for item in entries {
            let (entry, responder) = item;
            let log_id = entry.log_id();
            if let Some(prev) = &applied {
                if log_id.index <= prev.index {
                    return err_ext!(LabError::invalid(format!(
                        "apply index {} does not advance past the applied index {}",
                        log_id.index, prev.index
                    )));
                }
            }

            let response = match &entry.payload {
                EntryPayload::Blank => LabResponse::Applied,

                EntryPayload::Membership(next) => {
                    membership.replace(StoredMembershipOf::<Config>::new(Some(log_id), next.clone()));
                    LabResponse::Applied
                }

                EntryPayload::Normal(command) => match KvCommand::decode(command) {
                    Ok(KvCommand::Set { key, value }) => {
                        batch.put_cf(KV_CF, &key, &value)?;
                        LabResponse::Applied
                    }
                    Ok(KvCommand::Delete { key }) => {
                        batch.delete_cf(KV_CF, &key)?;
                        LabResponse::Applied
                    }

                    Err(error) => LabResponse::Rejected(error.to_string())
                }
            };

            applied.replace(log_id);
            responses.push((responder, response))
        }

        batch.commit_and_flush_wal(true)?;

        for (responder, response) in responses {
            if let Some(responder) = responder {
                responder.send(response);
            }
        }
        Ok((applied, membership))
    }

    fn create_snapshot0(
        db: &DBEngine,
        node_id: u64,
        applied: Option<LogId>,
        membership: StoredMembershipOf<Config>,
    ) -> LabResult<StoredSnapshot> {
        let snapshot_id = applied.as_ref().map(|log_id| log_id.index).unwrap_or(0);
        let dir = db.create_checkpoint(snapshot_id)?;

        let state = ApplyState {
            applied: applied.clone(),
            ufs_applied: applied,
        };
        Ok(StoredSnapshot {
            last_membership: membership,
            data: SnapshotData::with_dir(node_id, dir, state),
        })
    }

    fn install_snapshot0(
        &mut self,
        meta: &SnapshotMetaOf<Config>,
        data: SnapshotData,
    ) -> LabResult<()> {
        let id = meta.last_log_id.map(|x| x.index).unwrap_or(0);
        let checkpoint = self.db.get_checkpoint_path(id);
        if !FileUtils::exists(&checkpoint) {
            return err_ext!(LabError::invalid(format!(
                "snapshot checkpoint is not staged locally: {checkpoint}"
            )));
        }

        let db = Arc::get_mut(&mut self.db).ok_or_else(|| {
            LabError::invalid("state machine db is shared; cannot restore in place")
        })?;
        db.restore(&checkpoint)?;

        self.applied = data.apply_state.applied;
        self.membership = meta.last_membership.clone();
        Ok(())
    }
}

impl RaftStateMachine<Config> for RocksStateMachine {
    type SnapshotData = SnapshotData;
    type SnapshotBuilder = RocksSnapshotBuilder;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId>, StoredMembershipOf<Config>), io::Error> {
        Ok((self.applied(), self.membership.clone()))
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

        let db = self.db.clone();
        let applied = self.applied;
        let (applied, membership) = spawn_blocking(move || {
           Self::apply_entries(&db, batch, applied)
        }).await?.map_err(LabError::other)?;

        self.applied = applied;
        if let Some(membership) = membership {
            self.membership = membership;
        }

        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> RocksSnapshotBuilder {
        let db = self.db.clone();
        let node_id = self.node_id;
        let applied = self.applied.clone();
        let membership = self.membership.clone();

        let prepared = spawn_blocking(move || {
            Self::create_snapshot0(&db, node_id, applied, membership)
        })
        .await
        .map_err(LabError::other)
        .and_then(|prepared| prepared);

        RocksSnapshotBuilder {
            log_store: self.log_store.clone(),
            prepared: Some(prepared),
        }
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<Config>,
        snapshot: SnapshotData,
    ) -> IoResult<()> {
        self.install_snapshot0(meta, snapshot)
            .map_err(io::Error::other)?;
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> IoResult<Option<SnapshotOf<Config, SnapshotData>>> {
        let log_store = self.log_store.clone();
        let stored = spawn_blocking(move || log_store.read_snapshot())
            .await
            .map_err(io::Error::other)??;

        Ok(stored.map(|stored| Snapshot {
            meta: stored.meta(),
            snapshot: stored.data,
        }))
    }
}

pub struct RocksSnapshotBuilder {
    log_store: RocksLogStore,
    prepared: Option<LabResult<StoredSnapshot>>,
}


impl RaftSnapshotBuilder<Config> for RocksSnapshotBuilder {
    type SnapshotData = SnapshotData;

    async fn build_snapshot(&mut self) -> IoResult<SnapshotOf<Config, SnapshotData>> {
        let prepared = self
            .prepared
            .take()
            .ok_or_else(|| io::Error::other("snapshot builder already consumed"))?;
        let stored = prepared.map_err(io::Error::from)?;


        let log_store = self.log_store.clone();
        let stored = spawn_blocking(move || -> LabResult<StoredSnapshot> {
            log_store.write_snapshot(&stored)?;
            Ok(stored)
        })
        .await
        .map_err(io::Error::other)??;

        Ok(Snapshot {
            meta: stored.meta(),
            snapshot: stored.data,
        })
    }
}
