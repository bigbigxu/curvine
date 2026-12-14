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
use std::sync::{Arc, Mutex};

use crate::log::{LogStore, RocksLogStore};
use crate::state_machine::{KvCommand, StateMachine};
use crate::types::{ApplyState, LabResponse, SnapshotData, SnapshotFileList, StoredSnapshot};
use crate::{Config, Entry, IoResult, LabError, LabResult, LogId};
use curvine_core_error::err_ext;
use curvine_rocksdb::{DBEngine, WriteBatch};
use curvine_runtime::common::{ByteUnit, LocalTime, TimeSpent};
use futures::StreamExt;
use log::{info, warn};
use openraft_core::entry::{EntryPayload, RaftEntry};
use openraft_core::storage::{
    ApplyResponder, EntryResponder, RaftSnapshotBuilder, RaftStateMachine, Snapshot,
};
use openraft_core::type_config::alias::{SnapshotMetaOf, SnapshotOf, StoredMembershipOf};
use openraft_core::OptionalSend;
use tokio::task::spawn_blocking;

pub struct KVStateMachine {
    db: Arc<Mutex<DBEngine>>,
    log_store: RocksLogStore,
    node_id: u64,
    applied: Option<LogId>,
    membership: StoredMembershipOf<Config>,
    snapshot_retain: usize,
}

impl KVStateMachine {
    pub const KV_CF: &str = "default";
    const DEFAULT_SNAPSHOT_RETAIN: usize = 3;

    pub fn new(db: DBEngine, log_store: RocksLogStore, node_id: u64) -> Self {
        Self {
            db: Arc::new(Mutex::new(db)),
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

    fn db(&self) -> std::sync::MutexGuard<'_, DBEngine> {
        self.db.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn get(&self, key: impl AsRef<[u8]>) -> LabResult<Option<Vec<u8>>> {
        Ok(self.db().get_cf(Self::KV_CF, key)?)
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

            let response = match &entry.payload {
                EntryPayload::Blank => LabResponse::Applied,

                EntryPayload::Membership(next) => {
                    membership.replace(StoredMembershipOf::<Config>::new(
                        Some(log_id),
                        next.clone(),
                    ));
                    LabResponse::Applied
                }

                EntryPayload::Normal(command) => match KvCommand::decode(command) {
                    Ok(KvCommand::Set { key, value }) => {
                        batch.put_cf(Self::KV_CF, &key, &value)?;
                        LabResponse::Applied
                    }
                    Ok(KvCommand::Delete { key }) => {
                        batch.delete_cf(Self::KV_CF, &key)?;
                        LabResponse::Applied
                    }

                    Err(error) => LabResponse::Rejected(error.to_string()),
                },
            };

            applied.replace(log_id);
            responses.push((responder, response))
        }

        batch.commit()?;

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
        let spend = TimeSpent::new();
        let snapshot_id = applied.as_ref().map(|log_id| log_id.index).unwrap_or(0);
        let dir = db.create_checkpoint(snapshot_id)?;
        let files_data = SnapshotFileList::scan(&dir)?;

        info!(
            "snapshot checkpoint created: node {}, index {}, dir {}, files {}, size {}, cost {} ms",
            node_id,
            snapshot_id,
            dir,
            files_data.file_count(),
            ByteUnit::new(files_data.file_bytes()),
            spend.used_ms()
        );

        Ok(StoredSnapshot {
            last_membership: membership,
            data: SnapshotData {
                node_id,
                create_time: LocalTime::mills(),
                files_data,
                apply_state: ApplyState {
                    applied,
                    ufs_applied: applied,
                    op_id: 0,
                },
            },
        })
    }

    async fn prepare_snapshot(&self) -> LabResult<StoredSnapshot> {
        let db = self.db.clone();
        let node_id = self.node_id;
        let applied = self.applied;
        let membership = self.membership.clone();

        spawn_blocking(move || {
            let db = db.lock().unwrap_or_else(|e| e.into_inner());
            Self::create_snapshot0(&db, node_id, applied, membership)
        })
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

        let id = meta.last_log_id.map(|x| x.index).unwrap_or(0);
        data.check_ready()?;

        let spend = TimeSpent::new();
        info!(
            "install snapshot start: index {}, node {}, bytes {}, dir {}",
            id,
            self.node_id,
            ByteUnit::byte_to_string(data.files_data.file_bytes()),
            data.files_data.dir
        );

        let applied = data.apply_state.applied;
        let dir = data.files_data.dir.clone();
        self.log_store
            .save_snapshot(&StoredSnapshot {
                last_membership: meta.last_membership.clone(),
                data,
            })
            .await?;

        let db = Arc::get_mut(&mut self.db).ok_or_else(|| {
            LabError::invalid("state machine db is shared; cannot restore in place")
        })?;
        db.get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .restore(&dir)?;

        self.applied = applied;
        self.membership = meta.last_membership.clone();

        info!(
            "install snapshot end: index {}, cost {} ms",
            id,
            spend.used_ms()
        );
        Ok(())
    }
}

impl RaftStateMachine<Config> for KVStateMachine {
    type SnapshotData = SnapshotData;
    type SnapshotBuilder = RocksSnapshotBuilder;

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

        let db = self.db.clone();
        let applied = self.applied;
        let (applied, membership) = spawn_blocking(move || {
            let db = db.lock().unwrap_or_else(|e| e.into_inner());
            Self::apply_entries(&db, batch, applied)
        })
        .await?
        .map_err(LabError::other)?;

        self.applied = applied;
        if let Some(membership) = membership {
            self.membership = membership;
        }

        Ok(())
    }

    async fn try_create_snapshot_builder(&mut self, force: bool) -> Option<RocksSnapshotBuilder> {
        if !force {
            let applied = self.applied?;
            let covered = self.last_snapshot_index().await.unwrap_or_else(|e| {
                warn!("cannot inspect the stored snapshot: {}", e);
                0
            });
            if applied.index <= covered {
                return None;
            }
        }
        Some(self.get_snapshot_builder().await)
    }

    async fn get_snapshot_builder(&mut self) -> RocksSnapshotBuilder {
        let prepared = self.prepare_snapshot().await;
        RocksSnapshotBuilder {
            log_store: self.log_store.clone(),
            prepared: Some(prepared),
            retain: self.snapshot_retain,
        }
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<Config>,
        snapshot: SnapshotData,
    ) -> IoResult<()> {
        self.install_snapshot0(meta, snapshot)
            .await
            .map_err(io::Error::other)?;
        Ok(())
    }

    async fn get_current_snapshot(&mut self) -> IoResult<Option<SnapshotOf<Config, SnapshotData>>> {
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

impl StateMachine<RocksLogStore> for KVStateMachine {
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

impl RaftSnapshotBuilder<Config> for KVStateMachine {
    type SnapshotData = SnapshotData;

    async fn build_snapshot(&mut self) -> IoResult<SnapshotOf<Config, SnapshotData>> {
        self.get_snapshot_builder().await.build_snapshot().await
    }
}

pub struct RocksSnapshotBuilder {
    log_store: RocksLogStore,
    prepared: Option<LabResult<StoredSnapshot>>,
    retain: usize,
}

impl RaftSnapshotBuilder<Config> for RocksSnapshotBuilder {
    type SnapshotData = SnapshotData;

    async fn build_snapshot(&mut self) -> IoResult<SnapshotOf<Config, SnapshotData>> {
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

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use curvine_rocksdb::DBConf;
    use curvine_runtime::common::{FileUtils, Utils};
    use futures::stream;
    use openraft_core::type_config::alias::{LeaderIdOf, MembershipOf};
    use openraft_core::vote::RaftLeaderId;
    use tempfile::TempDir;

    use super::*;
    use crate::{LabCommand, LabNode};

    // The returned guards delete the directories on drop, so they must be declared
    // before the state machine: locals drop in reverse declaration order, and on
    // Windows the directories cannot be removed while RocksDB still holds them.
    fn dirs(name: &str) -> (TempDir, TempDir) {
        let base = Utils::cur_dir_sub("../testing");
        FileUtils::create_dir(&base, true).unwrap();
        let new = |prefix: &str| {
            tempfile::Builder::new()
                .prefix(&format!("{prefix}-{name}-"))
                .tempdir_in(&base)
                .unwrap()
        };
        (new("openraft-sm"), new("openraft-sm-log"))
    }

    fn path(dir: &TempDir) -> &str {
        dir.path().to_str().unwrap()
    }

    fn open(name: &str) -> (TempDir, TempDir, KVStateMachine) {
        let (dir, log_dir) = dirs(name);
        let sm = open_at(path(&dir), path(&log_dir), true);
        (dir, log_dir, sm)
    }

    fn open_at(dir: &str, log_dir: &str, format: bool) -> KVStateMachine {
        let log_store = RocksLogStore::new(DBConf::new(log_dir), format).unwrap();
        let db = DBEngine::new(DBConf::new(dir), format).unwrap();
        KVStateMachine::new(db, log_store, 1)
    }

    fn log_id_term(index: u64, term: u64) -> LogId {
        LogId::new(<LeaderIdOf<Config> as RaftLeaderId>::new(term, 1), index)
    }

    fn log_id(index: u64) -> LogId {
        log_id_term(index, 1)
    }

    fn blank(index: u64) -> Entry {
        <Entry as RaftEntry>::new(log_id(index), EntryPayload::Blank)
    }

    fn set_at(index: u64, term: u64, key: &str, value: &str) -> Entry {
        let command = KvCommand::set(key, value).encode();
        <Entry as RaftEntry>::new(log_id_term(index, term), EntryPayload::Normal(command))
    }

    fn set(index: u64, key: &str, value: &str) -> Entry {
        set_at(index, 1, key, value)
    }

    fn delete(index: u64, key: &str) -> Entry {
        let command = KvCommand::delete(key).encode();
        <Entry as RaftEntry>::new(log_id(index), EntryPayload::Normal(command))
    }

    fn membership_config() -> MembershipOf<Config> {
        MembershipOf::<Config>::new(
            vec![BTreeSet::from([1, 2])],
            BTreeMap::from([(1, LabNode::new("a", 1)), (2, LabNode::new("b", 2))]),
        )
        .unwrap()
    }

    fn membership(index: u64) -> Entry {
        <Entry as RaftEntry>::new(log_id(index), EntryPayload::Membership(membership_config()))
    }

    // `ApplyResponder` cannot be constructed outside openraft, so every entry is
    // applied without a waiting client.
    fn batch(entries: Vec<Entry>) -> Vec<Result<EntryResponder<Config>, io::Error>> {
        entries.into_iter().map(|entry| Ok((entry, None))).collect()
    }

    #[tokio::test]
    async fn apply_writes_sets_and_deletes() {
        let (_dir, _log_dir, mut sm) = open("apply-kv");
        sm.apply(stream::iter(batch(vec![
            set(1, "k1", "v1"),
            set(2, "k2", "v2"),
            delete(3, "k1"),
        ])))
        .await
        .unwrap();

        assert_eq!(sm.get("k1").unwrap(), None);
        assert_eq!(sm.get("k2").unwrap(), Some(b"v2".to_vec()));
        assert_eq!(sm.applied_state().await.unwrap().0, Some(log_id(3)));
    }

    #[tokio::test]
    async fn blank_entry_only_advances_applied() {
        let (_dir, _log_dir, mut sm) = open("blank");
        sm.apply(stream::iter(batch(vec![blank(1), blank(2)])))
            .await
            .unwrap();

        let (applied, membership) = sm.applied_state().await.unwrap();
        assert_eq!(applied, Some(log_id(2)));
        assert_eq!(membership, StoredMembershipOf::<Config>::default());
    }

    #[tokio::test]
    async fn membership_entry_is_reported_by_applied_state() {
        let (_dir, _log_dir, mut sm) = open("membership");
        sm.apply(stream::iter(batch(vec![membership(1), blank(2)])))
            .await
            .unwrap();

        let (applied, stored) = sm.applied_state().await.unwrap();
        assert_eq!(applied, Some(log_id(2)));
        assert_eq!(
            stored,
            StoredMembershipOf::<Config>::new(Some(log_id(1)), membership_config())
        );
    }

    #[tokio::test]
    async fn undecodable_payload_advances_without_writing() {
        let (_dir, _log_dir, mut sm) = open("corrupt");
        let corrupt =
            <Entry as RaftEntry>::new(log_id(2), EntryPayload::Normal(LabCommand::new(vec![0xff])));

        sm.apply(stream::iter(batch(vec![set(1, "k", "v"), corrupt])))
            .await
            .unwrap();

        assert_eq!(sm.get("k").unwrap(), Some(b"v".to_vec()));
        assert_eq!(sm.applied_state().await.unwrap().0, Some(log_id(2)));
    }

    #[tokio::test]
    async fn replaying_the_applied_entry_writes_nothing() {
        let (_dir, _log_dir, mut sm) = open("replay");
        sm.apply(stream::iter(batch(vec![set(1, "k", "v1")])))
            .await
            .unwrap();

        sm.apply(stream::iter(batch(vec![set(1, "k", "v2")])))
            .await
            .unwrap();

        assert_eq!(sm.get("k").unwrap(), Some(b"v1".to_vec()));
        assert_eq!(sm.applied_state().await.unwrap().0, Some(log_id(1)));
    }

    #[tokio::test]
    async fn conflicting_entry_at_an_applied_index_is_rejected() {
        let (_dir, _log_dir, mut sm) = open("conflict");
        sm.apply(stream::iter(batch(vec![set(1, "k", "v1")])))
            .await
            .unwrap();

        let err = sm
            .apply(stream::iter(batch(vec![set_at(1, 2, "k", "v2")])))
            .await
            .unwrap_err();

        assert!(
            err.to_string()
                .contains("does not advance past the applied index"),
            "unexpected error: {err}"
        );
        assert_eq!(sm.get("k").unwrap(), Some(b"v1".to_vec()));
        assert_eq!(sm.applied_state().await.unwrap().0, Some(log_id(1)));
    }

    #[tokio::test]
    async fn empty_batch_leaves_the_state_untouched() {
        let (_dir, _log_dir, mut sm) = open("empty");
        sm.apply(stream::iter(batch(vec![]))).await.unwrap();

        let (applied, membership) = sm.applied_state().await.unwrap();
        assert_eq!(applied, None);
        assert_eq!(membership, StoredMembershipOf::<Config>::default());
    }

    #[tokio::test]
    async fn startup_installs_the_snapshot_and_recovers_progress() {
        let (dir, log_dir) = dirs("restart");
        {
            let mut sm = open_at(path(&dir), path(&log_dir), true);
            sm.apply(stream::iter(batch(vec![set(1, "k", "v"), membership(2)])))
                .await
                .unwrap();
            let mut builder = sm.get_snapshot_builder().await;
            builder.build_snapshot().await.unwrap();
        }

        let mut sm = open_at(path(&dir), path(&log_dir), false);
        // A restarted state machine reports no progress; openraft drives the
        // restore from the persisted snapshot.
        assert_eq!(sm.applied_state().await.unwrap().0, None);

        let current = sm.get_current_snapshot().await.unwrap().unwrap();
        RaftStateMachine::install_snapshot(&mut sm, &current.meta, current.snapshot)
            .await
            .unwrap();

        let (applied, stored) = sm.applied_state().await.unwrap();
        assert_eq!(applied, Some(log_id(2)));
        assert_eq!(
            stored,
            StoredMembershipOf::<Config>::new(Some(log_id(2)), membership_config())
        );
        assert_eq!(sm.get("k").unwrap(), Some(b"v".to_vec()));
    }

    #[tokio::test]
    async fn raft_state_is_kept_out_of_the_key_value_database() {
        let (dir, log_dir) = dirs("kv-only");
        {
            let mut sm = open_at(path(&dir), path(&log_dir), true);
            sm.apply(stream::iter(batch(vec![set(1, "k", "v"), membership(2)])))
                .await
                .unwrap();
        }

        // A fresh log store knows nothing, so the progress must come from it.
        let (_unused_dir, other_log_dir) = dirs("kv-only-log");
        let mut sm = open_at(path(&dir), path(&other_log_dir), false);
        let (applied, stored) = sm.applied_state().await.unwrap();
        assert_eq!(applied, None);
        assert_eq!(stored, StoredMembershipOf::<Config>::default());
        assert_eq!(sm.get("k").unwrap(), Some(b"v".to_vec()));
    }

    #[tokio::test]
    async fn installed_state_survives_a_restart() {
        let (dir, log_dir) = dirs("install-restart");
        let snapshot = {
            let mut sm = open_at(path(&dir), path(&log_dir), true);
            sm.apply(stream::iter(batch(vec![set(1, "k", "v1"), membership(2)])))
                .await
                .unwrap();

            let mut builder = sm.get_snapshot_builder().await;
            let snapshot = builder.build_snapshot().await.unwrap();
            drop(builder);

            sm.apply(stream::iter(batch(vec![set(3, "k", "v2")])))
                .await
                .unwrap();
            RaftStateMachine::install_snapshot(&mut sm, &snapshot.meta, snapshot.snapshot.clone())
                .await
                .unwrap();
            snapshot
        };

        let mut sm = open_at(path(&dir), path(&log_dir), false);
        let current = sm.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(current.meta, snapshot.meta);
        RaftStateMachine::install_snapshot(&mut sm, &current.meta, current.snapshot)
            .await
            .unwrap();

        let (applied, stored) = sm.applied_state().await.unwrap();
        assert_eq!(applied, Some(log_id(2)));
        assert_eq!(
            stored,
            StoredMembershipOf::<Config>::new(Some(log_id(2)), membership_config())
        );
        assert_eq!(sm.get("k").unwrap(), Some(b"v1".to_vec()));
    }

    #[tokio::test]
    async fn snapshot_is_checkpointed_and_recorded_in_the_log_store() {
        let (_dir, _log_dir, mut sm) = open("snapshot");
        sm.apply(stream::iter(batch(vec![set(1, "k", "v"), membership(2)])))
            .await
            .unwrap();
        assert!(sm.get_current_snapshot().await.unwrap().is_none());

        let mut builder = sm.get_snapshot_builder().await;
        let snapshot = builder.build_snapshot().await.unwrap();

        assert_eq!(snapshot.meta.last_log_id, Some(log_id(2)));
        assert_eq!(
            snapshot.meta.last_membership,
            StoredMembershipOf::<Config>::new(Some(log_id(2)), membership_config())
        );
        assert_eq!(snapshot.snapshot.apply_state.applied, Some(log_id(2)));
        assert!(snapshot
            .snapshot
            .files_data
            .dir
            .starts_with(&sm.db().conf().checkpoint_dir));
        assert!(FileUtils::exists(&snapshot.snapshot.files_data.dir));
        assert!(snapshot
            .snapshot
            .files_data
            .files
            .iter()
            .any(|file| file.path == "CURRENT"));
        for file in &snapshot.snapshot.files_data.files {
            let path = std::path::Path::new(&snapshot.snapshot.files_data.dir).join(&file.path);
            assert_eq!(FileUtils::metadata(&path).unwrap().len(), file.len);
        }

        let current = sm.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(current.meta, snapshot.meta);
        assert_eq!(current.snapshot, snapshot.snapshot);
    }

    #[tokio::test]
    async fn snapshot_builder_is_single_use() {
        let (_dir, _log_dir, mut sm) = open("builder-once");
        let mut builder = sm.get_snapshot_builder().await;

        builder.build_snapshot().await.unwrap();
        assert!(builder.build_snapshot().await.is_err());
    }

    #[tokio::test]
    async fn snapshot_is_deferred_until_applied_advances() {
        let (_dir, _log_dir, mut sm) = open("defer");
        sm.apply(stream::iter(batch(vec![set(1, "k", "v")])))
            .await
            .unwrap();

        let mut builder = sm.try_create_snapshot_builder(true).await.unwrap();
        builder.build_snapshot().await.unwrap();

        assert!(sm.try_create_snapshot_builder(false).await.is_none());
        assert!(sm.try_create_snapshot_builder(true).await.is_some());

        sm.apply(stream::iter(batch(vec![set(2, "k", "v2")])))
            .await
            .unwrap();
        assert!(sm.try_create_snapshot_builder(false).await.is_some());
    }

    #[tokio::test]
    async fn install_snapshot_rolls_the_state_back_to_the_checkpoint() {
        let (_dir, _log_dir, mut sm) = open("install");
        sm.apply(stream::iter(batch(vec![
            set(1, "k", "v1"),
            set(2, "keep", "yes"),
        ])))
        .await
        .unwrap();

        let mut builder = sm.get_snapshot_builder().await;
        let snapshot = builder.build_snapshot().await.unwrap();
        drop(builder);

        sm.apply(stream::iter(batch(vec![
            set(3, "k", "v2"),
            delete(4, "keep"),
        ])))
        .await
        .unwrap();
        assert_eq!(sm.get("keep").unwrap(), None);

        RaftStateMachine::install_snapshot(&mut sm, &snapshot.meta, snapshot.snapshot)
            .await
            .unwrap();

        assert_eq!(sm.get("k").unwrap(), Some(b"v1".to_vec()));
        assert_eq!(sm.get("keep").unwrap(), Some(b"yes".to_vec()));
        assert_eq!(sm.applied_state().await.unwrap().0, Some(log_id(2)));

        // The pointer readers follow now describes the installed snapshot.
        let current = sm.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(current.meta.last_log_id, Some(log_id(2)));
    }

    #[tokio::test]
    async fn install_snapshot_rejects_a_meta_mismatch() {
        let (_dir, _log_dir, mut sm) = open("install-mismatch");
        let meta = SnapshotMetaOf::<Config> {
            last_log_id: Some(log_id(9)),
            last_membership: StoredMembershipOf::<Config>::default(),
        };
        let data = SnapshotData::with_dir(
            1,
            "missing".to_string(),
            ApplyState {
                applied: Some(log_id(8)),
                ufs_applied: Some(log_id(8)),
                op_id: 0,
            },
        );

        let err = RaftStateMachine::install_snapshot(&mut sm, &meta, data)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("does not match its last log id"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn snapshot_retention_limits_the_generations_kept() {
        let (dir, log_dir) = dirs("retain");
        let mut sm = open_at(path(&dir), path(&log_dir), true).with_snapshot_retention(1);

        sm.apply(stream::iter(batch(vec![set(1, "k", "v1")])))
            .await
            .unwrap();
        let first = {
            let mut builder = sm.get_snapshot_builder().await;
            builder.build_snapshot().await.unwrap()
        };

        sm.apply(stream::iter(batch(vec![set(2, "k", "v2")])))
            .await
            .unwrap();
        {
            let mut builder = sm.get_snapshot_builder().await;
            builder.build_snapshot().await.unwrap();
        }

        let records = sm.log_store.read_snapshots().await.unwrap();
        assert_eq!(
            records
                .iter()
                .map(|stored| stored.index())
                .collect::<Vec<_>>(),
            vec![2]
        );
        assert!(
            !FileUtils::exists(&first.snapshot.files_data.dir),
            "the pruned generation's checkpoint must be deleted"
        );
    }
}
