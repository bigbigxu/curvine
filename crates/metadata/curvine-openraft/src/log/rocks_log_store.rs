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

use std::collections::HashMap;
use std::io;
use std::ops::Bound;
use std::ops::RangeBounds;
use std::sync::Arc;

use crate::codec::LabCodec;
use crate::log::LogStore;
use crate::{Config, Entry, IoResult, LabError, LabResult, LogId, StoredSnapshot, Vote};
use curvine_core_error::{err_ext, CommonResult};
use curvine_rocksdb::DBConf;
use curvine_rocksdb::DBEngine;
use curvine_rocksdb::RocksUtils;
use curvine_rocksdb::WriteBatch;
use curvine_runtime::common::TimeSpent;
use curvine_runtime::sync::ArcRwLock;
use log::{debug, info};
use openraft_core::entry::RaftEntry;
use openraft_core::storage::IOFlushed;
use openraft_core::storage::RaftLogReader;
use openraft_core::storage::RaftLogStorage;
use openraft_core::LogState;
use openraft_core::OptionalSend;
use tokio::task::spawn_blocking;

/// In-memory mirror of the durable log metadata.
///
/// The lock protects only this mirror. DB access relies on [`DBEngine`]'s own
/// synchronization and RocksDB's snapshot iterators, so no lock is held across
/// DB IO.
struct State {
    committed: Option<LogId>,
    last_purged: Option<LogId>,
    last_log: Option<LogId>,
    vote: Option<Vote>,
}

/// Write methods rely on openraft serializing [`RaftLogStorage`] calls (`&mut
/// self`); the lock only makes mirror updates atomic against concurrent
/// [`RaftLogReader`] clones.
#[derive(Clone)]
pub struct RocksLogStore {
    db: Arc<DBEngine>,
    state: ArcRwLock<State>,
}

impl RocksLogStore {
    const META_CF: &str = "meta";
    const LOGS_CF: &str = "logs";

    const VOTE_KEY: &str = "vote";
    const COMMITTED_KEY: &str = "committed";
    const LAST_PURGED_KEY: &str = "last_purged";
    const LAST_LOG_KEY: &str = "last_log";
    const SNAPSHOT_PREFIX: &str = "snapshot/";

    pub fn new(conf: DBConf, format: bool) -> LabResult<Self> {
        let conf = conf
            .add_cf(Self::META_CF)
            .add_cf(Self::LOGS_CF)
            .set_disable_wal(false);

        let db = Arc::new(DBEngine::new(conf, format)?);
        let vote = Self::read_from(&db, Self::VOTE_KEY)?;
        let committed = Self::read_from(&db, Self::COMMITTED_KEY)?;
        let last_purged = Self::read_from(&db, Self::LAST_PURGED_KEY)?;
        let last_log = Self::read_from(&db, Self::LAST_LOG_KEY)?;

        let state = State {
            committed,
            last_purged,
            last_log,
            vote,
        };
        Ok(Self {
            db,
            state: ArcRwLock::new(state),
        })
    }

    pub fn rocksdb_metrics(&self) -> CommonResult<HashMap<String, u64>> {
        self.db.get_rocksdb_metrics()
    }

    fn read_from<T, K>(db: &DBEngine, key: K) -> LabResult<Option<T>>
    where
        T: LabCodec,
        K: AsRef<[u8]>,
    {
        match db.get_cf(Self::META_CF, key)? {
            None => Ok(None),
            Some(bytes) => Ok(Some(T::decode(&bytes)?)),
        }
    }

    fn save_from<T, K>(db: &DBEngine, key: K, value: &T) -> LabResult<()>
    where
        T: LabCodec,
        K: AsRef<[u8]>,
    {
        db.put_cf(Self::META_CF, key, value.encode()?)?;
        db.flush_wal(true)?;
        Ok(())
    }

    pub fn shared_db(&self) -> Arc<DBEngine> {
        self.db.clone()
    }

    fn snapshot_key(index: u64) -> Vec<u8> {
        let mut key = Vec::with_capacity(Self::SNAPSHOT_PREFIX.len() + 8);
        key.extend_from_slice(Self::SNAPSHOT_PREFIX.as_bytes());
        key.extend_from_slice(&RocksUtils::u64_to_bytes(index));
        key
    }

    fn latest_snapshot_from(db: &DBEngine) -> LabResult<Option<StoredSnapshot>> {
        let mut last = None;
        for item in db.prefix_scan(Self::META_CF, Self::SNAPSHOT_PREFIX)? {
            last = Some(item?.1);
        }
        let Some(bytes) = last else {
            return Ok(None);
        };
        let snapshot = StoredSnapshot::decode(&bytes)?;
        Ok(Some(snapshot))
    }

    fn read_snapshots_from(db: &DBEngine) -> LabResult<Vec<StoredSnapshot>> {
        let mut snapshots = vec![];
        for item in db.prefix_scan(Self::META_CF, Self::SNAPSHOT_PREFIX)? {
            snapshots.push(StoredSnapshot::decode(&item?.1)?);
        }
        Ok(snapshots)
    }

    pub(crate) fn save_snapshot_to(db: &DBEngine, snapshot: &StoredSnapshot) -> LabResult<()> {
        Self::save_from(db, Self::snapshot_key(snapshot.index()), snapshot)
    }

    pub(crate) fn purge_snapshots_from(
        db: &DBEngine,
        keep: usize,
    ) -> LabResult<Vec<StoredSnapshot>> {
        let keep = keep.max(1);
        let mut records = Vec::new();
        for item in db.prefix_scan(Self::META_CF, Self::SNAPSHOT_PREFIX)? {
            let (key, value) = item?;
            records.push((key.to_vec(), StoredSnapshot::decode(&value)?));
        }

        let first_kept = records.len().saturating_sub(keep);
        if first_kept == 0 {
            return Ok(Vec::new());
        }

        let mut dropped = Vec::new();
        let mut batch = WriteBatch::new(db);
        for (key, stored) in records.into_iter().take(first_kept) {
            dropped.push(stored);
            batch.delete_cf(Self::META_CF, key)?;
        }
        batch.commit_and_flush_wal(true)?;
        Ok(dropped)
    }

    fn log_key(index: u64) -> [u8; 8] {
        RocksUtils::u64_to_bytes(index)
    }

    fn range_to_key(range: impl RangeBounds<u64>) -> ([u8; 8], [u8; 8]) {
        let start = match range.start_bound() {
            Bound::Included(index) => Self::log_key(*index),
            Bound::Excluded(index) => Self::log_key(index.saturating_add(1)),
            Bound::Unbounded => Self::log_key(0),
        };
        let end = match range.end_bound() {
            Bound::Included(index) => Self::log_key(index.saturating_add(1)),
            Bound::Excluded(index) => Self::log_key(*index),
            Bound::Unbounded => Self::log_key(u64::MAX),
        };
        (start, end)
    }

    fn read_entries(db: &DBEngine, start: &[u8; 8], end: &[u8; 8]) -> LabResult<Vec<Entry>> {
        let mut res = vec![];
        let iter = db.range_scan(Self::LOGS_CF, start, end)?;
        let mut prev_index: Option<u64> = None;

        for item in iter {
            let (key, value) = item?;
            let index = RocksUtils::u64_from_bytes(&key)?;
            let entry = Entry::decode(&value)?;

            if index != entry.log_id_parts().1 {
                return err_ext!(LabError::invalid(format!(
                    "log entry stored under key {} carries index {}",
                    index,
                    entry.log_id_parts().1
                )));
            }
            if let Some(prev) = prev_index.filter(|prev| index != prev.saturating_add(1)) {
                return err_ext!(LabError::invalid(format!(
                    "log gap: index {} does not follow {}",
                    index, prev
                )));
            }
            prev_index = Some(index);
            res.push(entry);
        }
        Ok(res)
    }

    /// Persist in one batch (memtable only, no fsync); the caller's WAL flush
    /// finishes durability.
    fn save_entries(
        db: &DBEngine,
        entries: Vec<Entry>,
        last_purged: Option<LogId>,
        last_log: Option<LogId>,
    ) -> LabResult<Option<LogId>> {
        let mut batch = WriteBatch::new(db);
        let mut first_index: Option<u64> = None;
        let mut prev_index: Option<u64> = None;
        let mut last_log_id: Option<LogId> = None;

        for entry in entries {
            let index = entry.log_id_parts().1;
            if let Some(prev) = prev_index.filter(|prev| index != prev.saturating_add(1)) {
                return err_ext!(LabError::invalid(format!(
                    "non-contiguous append: entry index {} does not follow {}",
                    index, prev
                )));
            }
            first_index.get_or_insert(index);
            prev_index = Some(index);
            batch.put_cf(Self::LOGS_CF, Self::log_key(index), entry.encode()?)?;
            last_log_id = Some(entry.log_id());
        }

        // `append` short-circuits empty batches; keep this as a defensive guard.
        let Some((first_index, last_log_id)) = first_index.zip(last_log_id) else {
            return Ok(None);
        };

        if let Some(purged) = last_purged
            .as_ref()
            .filter(|purged| first_index <= purged.index)
        {
            return err_ext!(LabError::invalid(format!(
                "append rewrites purged entries: index {} is not above the purge marker index {}",
                first_index, purged.index
            )));
        }

        // An append may rewrite the non-purged suffix (idempotent retry or
        // conflict resolution); only the purge marker is a hard floor.
        let stored_last = last_log.or(last_purged);
        if let Some(stored_last) = &stored_last {
            if last_log_id.index < stored_last.index {
                return err_ext!(LabError::invalid(format!(
                    "append ends below the stored tail: last index {} < {}, truncate first",
                    last_log_id.index, stored_last.index
                )));
            }
            let Some(next) = stored_last.index.checked_add(1) else {
                return err_ext!(LabError::invalid("append follows the maximum log index"));
            };
            if first_index > next {
                return err_ext!(LabError::invalid(format!(
                    "append leaves a hole: index {} is beyond the next index {}",
                    first_index, next
                )));
            }
        }

        batch.put_cf(Self::META_CF, Self::LAST_LOG_KEY, last_log_id.encode()?)?;
        batch.commit()?;
        Ok(Some(last_log_id))
    }

    /// Persist the truncate batch and fsync the WAL; the caller updates the
    /// mirror.
    fn save_truncate(
        db: &DBEngine,
        last_log_id: Option<LogId>,
        last_log: Option<LogId>,
        last_purged: Option<LogId>,
    ) -> LabResult<()> {
        if let Some(log_id) = &last_log_id {
            // The tail is the stored last log, or the purge floor while the log is
            // empty; `get_log_state` reports the same value, so validating against
            // `last_log` alone would let a truncate fabricate a tail with no entry.
            let tail = last_log.or(last_purged);
            if let Some(stored_last) = tail.as_ref().filter(|last| log_id.index > last.index) {
                return err_ext!(LabError::invalid(format!(
                    "truncate is beyond the stored tail: index {} > {}",
                    log_id.index, stored_last.index
                )));
            }
            if let Some(purged) = last_purged
                .as_ref()
                .filter(|purged| log_id.index < purged.index)
            {
                return err_ext!(LabError::invalid(format!(
                    "truncate is below the purge marker: index {} < {}",
                    log_id.index, purged.index
                )));
            }
            if let Some(purged) = last_purged.as_ref() {
                if log_id.index == purged.index && purged != log_id {
                    return err_ext!(LabError::invalid(format!(
                        "truncate at the purge marker index {} carries a different log id",
                        log_id.index
                    )));
                }
            }
        }

        let mut batch = WriteBatch::new(db);
        let start = match &last_log_id {
            Some(log_id) => Self::log_key(log_id.index.saturating_add(1)),
            None => Self::log_key(0),
        };
        let end = Self::log_key(u64::MAX);

        batch.delete_range_cf(Self::LOGS_CF, start, end)?;
        match &last_log_id {
            Some(log_id) => batch.put_cf(Self::META_CF, Self::LAST_LOG_KEY, log_id.encode()?)?,
            None => batch.delete_cf(Self::META_CF, Self::LAST_LOG_KEY)?,
        }

        batch.commit_and_flush_wal(true)?;
        Ok(())
    }

    /// Persist the purge batch and fsync the WAL. Returns the new floor and tail
    /// (if it moved), or `None` for a no-op.
    fn save_purge(
        db: &DBEngine,
        log_id: LogId,
        last_purged: Option<LogId>,
        last_log: Option<LogId>,
    ) -> LabResult<Option<(LogId, Option<LogId>)>> {
        // Purging past the stored tail would advance the floor onto a missing
        // entry; reject it rather than fabricate a boundary log id.
        if let Some(stored_last) = last_log.or(last_purged) {
            if log_id.index > stored_last.index {
                return err_ext!(LabError::invalid(format!(
                    "purge is beyond the stored tail: index {} > {}",
                    log_id.index, stored_last.index
                )));
            }
        }

        let target = log_id.index;

        if let Some(purged) = &last_purged {
            if target <= purged.index {
                return Ok(None);
            }
        }

        if let Some(snapshot) = Self::latest_snapshot_from(db)? {
            let covered = snapshot
                .meta()
                .last_log_id
                .map(|log_id| log_id.index)
                .unwrap_or(0);
            if target > covered {
                return err_ext!(LabError::invalid(format!(
                    "purge target {} is beyond the durable snapshot at index {}",
                    target, covered
                )));
            }
        }

        let mut batch = WriteBatch::new(db);
        batch.put_cf(Self::META_CF, Self::LAST_PURGED_KEY, log_id.encode()?)?;
        let moves_last = last_log.is_none_or(|last| last.index < target);
        if moves_last {
            batch.put_cf(Self::META_CF, Self::LAST_LOG_KEY, log_id.encode()?)?;
        }

        let start = match &last_purged {
            Some(purged) => Self::log_key(purged.index),
            None => Self::log_key(0),
        };
        batch.delete_range_cf(
            Self::LOGS_CF,
            start,
            Self::log_key(target.saturating_add(1)),
        )?;

        batch.commit_and_flush_wal(true)?;
        let new_last = if moves_last { Some(log_id) } else { None };
        Ok(Some((log_id, new_last)))
    }
}

impl RaftLogReader<Config> for RocksLogStore {
    async fn try_get_log_entries<RB>(&mut self, range: RB) -> IoResult<Vec<Entry>>
    where
        RB: RangeBounds<u64> + Clone + std::fmt::Debug + OptionalSend,
    {
        let (start, end) = Self::range_to_key(range);
        let db = self.db.clone();
        let res = spawn_blocking(move || Self::read_entries(&db, &start, &end))
            .await
            .map_err(io::Error::other)??;
        Ok(res)
    }

    async fn read_vote(&mut self) -> io::Result<Option<Vote>> {
        Ok(self.state.read().vote)
    }
}

impl RaftLogStorage<Config> for RocksLogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> IoResult<LogState<Config>> {
        let (last_purged_log_id, last_log_id) = {
            let state = self.state.read();
            (state.last_purged, state.last_log)
        };

        Ok(LogState {
            last_purged_log_id,
            last_log_id: last_log_id.or(last_purged_log_id),
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote) -> IoResult<()> {
        let db = self.db.clone();
        let state = self.state.clone();
        let vote = *vote;

        spawn_blocking(move || -> LabResult<()> {
            db.put_cf(Self::META_CF, Self::VOTE_KEY, vote.encode()?)?;
            db.flush_wal(true)?;
            state.write().vote = Some(vote);
            Ok(())
        })
        .await
        .map_err(io::Error::other)??;
        Ok(())
    }

    async fn save_committed(&mut self, committed: Option<LogId>) -> IoResult<()> {
        let db = self.db.clone();
        let state = self.state.clone();
        spawn_blocking(move || -> LabResult<()> {
            match &committed {
                Some(committed) => {
                    db.put_cf(Self::META_CF, Self::COMMITTED_KEY, committed.encode()?)?
                }
                None => db.delete_cf(Self::META_CF, Self::COMMITTED_KEY)?,
            }
            db.flush_wal(true)?;
            state.write().committed = committed;
            Ok(())
        })
        .await
        .map_err(io::Error::other)??;
        Ok(())
    }

    async fn read_committed(&mut self) -> io::Result<Option<LogId>> {
        Ok(self.state.read().committed)
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<Config>) -> IoResult<()>
    where
        I: IntoIterator<Item = Entry> + OptionalSend,
    {
        let entries: Vec<Entry> = entries.into_iter().collect();
        if entries.is_empty() {
            callback.io_completed(Ok(()));
            return Ok(());
        }

        let (last_purged, last_log) = {
            let state = self.state.read();
            (state.last_purged, state.last_log)
        };
        let db = self.db.clone();
        let state = self.state.clone();
        let written = spawn_blocking(move || -> LabResult<()> {
            if let Some(new_last) = Self::save_entries(&db, entries, last_purged, last_log)? {
                state.write().last_log = Some(new_last);
            }
            Ok(())
        })
        .await
        .map_err(io::Error::other)?;

        match written {
            Ok(()) => {
                // Entries are already readable from the memtable, so fsync the
                // WAL on a detached task and report completion only afterwards;
                // a crash before the flush drops un-acked entries, which raft
                // recovers from peers.
                let db = self.db.clone();
                drop(spawn_blocking(move || match db.flush_wal(true) {
                    Ok(()) => callback.io_completed(Ok(())),
                    Err(error) => callback.io_completed(Err(io::Error::other(error))),
                }));
                Ok(())
            }
            Err(error) => {
                callback.io_completed(Err(io::Error::new(error.io_kind(), error.to_string())));
                Err(error.into())
            }
        }
    }

    async fn truncate_after(&mut self, last_log_id: Option<LogId>) -> IoResult<()> {
        let (last_log, last_purged) = {
            let state = self.state.read();
            (state.last_log, state.last_purged)
        };
        let truncate_at = last_log_id.map(|log_id| log_id.index);
        let db = self.db.clone();
        let state = self.state.clone();
        spawn_blocking(move || -> LabResult<()> {
            Self::save_truncate(&db, last_log_id, last_log, last_purged)?;
            state.write().last_log = last_log_id;
            Ok(())
        })
        .await
        .map_err(io::Error::other)??;
        debug!("journal truncated after index {:?}", truncate_at);
        Ok(())
    }

    async fn purge(&mut self, log_id: LogId) -> IoResult<()> {
        let (last_purged, last_log) = {
            let state = self.state.read();
            (state.last_purged, state.last_log)
        };
        let old_floor = last_purged.map(|log_id| log_id.index);
        let db = self.db.clone();
        let state = self.state.clone();
        let spend = TimeSpent::new();
        let purged = spawn_blocking(move || -> LabResult<Option<LogId>> {
            let Some((new_purged, new_last)) =
                Self::save_purge(&db, log_id, last_purged, last_log)?
            else {
                return Ok(None);
            };
            let mut state = state.write();
            state.last_purged = Some(new_purged);
            if let Some(new_last) = new_last {
                state.last_log = Some(new_last);
            }
            Ok(Some(new_purged))
        })
        .await
        .map_err(io::Error::other)??;

        if let Some(new_purged) = purged {
            info!(
                "journal purged: entries {}..={} removed, last_purged -> {}, cost {} ms",
                old_floor.unwrap_or(0),
                new_purged.index,
                new_purged.index,
                spend.used_ms()
            );
        }
        Ok(())
    }
}

impl LogStore for RocksLogStore {
    async fn save_snapshot(&self, snapshot: &StoredSnapshot) -> LabResult<()> {
        let db = self.db.clone();
        let snapshot = snapshot.clone();
        spawn_blocking(move || Self::save_snapshot_to(&db, &snapshot))
            .await
            .map_err(LabError::other)?
    }

    async fn latest_snapshot(&self) -> LabResult<Option<StoredSnapshot>> {
        let db = self.db.clone();
        spawn_blocking(move || Self::latest_snapshot_from(&db))
            .await
            .map_err(LabError::other)?
    }

    async fn read_snapshots(&self) -> LabResult<Vec<StoredSnapshot>> {
        let db = self.db.clone();
        spawn_blocking(move || Self::read_snapshots_from(&db))
            .await
            .map_err(LabError::other)?
    }

    async fn purge_snapshots(&self, keep: usize) -> LabResult<Vec<StoredSnapshot>> {
        let db = self.db.clone();
        spawn_blocking(move || Self::purge_snapshots_from(&db, keep))
            .await
            .map_err(LabError::other)?
    }

    async fn wait_idle(&self) {}
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use super::*;
    use crate::codec::SnapshotProto;
    use crate::log::LogStore;
    use crate::types::ApplyState;
    use crate::types::LabNode;
    use crate::types::SnapshotData;
    use crate::types::SnapshotFileList;
    use curvine_runtime::common::Utils;
    use openraft_core::entry::EntryPayload;
    use openraft_core::type_config::alias::LeaderIdOf;
    use openraft_core::type_config::alias::MembershipOf;
    use openraft_core::type_config::alias::StoredMembershipOf;
    use openraft_core::type_config::TypeConfigExt;
    use openraft_core::vote::RaftLeaderId;

    fn open(name: &str, format: bool) -> RocksLogStore {
        let dir = Utils::test_sub_dir(format!("openraft-log-{}-{}", name, Utils::rand_id()));
        RocksLogStore::new(DBConf::new(dir.as_str()), format).unwrap()
    }

    fn log_id(index: u64) -> LogId {
        log_id_term(index, 1)
    }

    fn blank_entry(index: u64) -> Entry {
        entry_at(index, 1)
    }

    fn blank_entries(range: std::ops::RangeInclusive<u64>) -> Vec<Entry> {
        range.map(blank_entry).collect()
    }

    fn indices(entries: &[Entry]) -> Vec<u64> {
        entries.iter().map(|e| e.log_id_parts().1).collect()
    }

    fn log_id_term(index: u64, term: u64) -> LogId {
        LogId::new(<LeaderIdOf<Config> as RaftLeaderId>::new(term, 1), index)
    }

    fn entry_at(index: u64, term: u64) -> Entry {
        <Entry as RaftEntry>::new(log_id_term(index, term), EntryPayload::Blank)
    }

    fn stored_snapshot(index: u64) -> StoredSnapshot {
        stored_snapshot_term(index, 1)
    }

    fn stored_snapshot_term(index: u64, term: u64) -> StoredSnapshot {
        let membership = MembershipOf::<Config>::new(
            vec![BTreeSet::from([1, 2])],
            BTreeMap::from([(1, LabNode::new("a", 1)), (2, LabNode::new("b", 2))]),
        )
        .unwrap();
        StoredSnapshot {
            last_membership: StoredMembershipOf::<Config>::new(
                Some(log_id_term(index, term)),
                membership,
            ),
            data: SnapshotData {
                node_id: 1,
                create_time: 1_700_000_000_000,
                files_data: SnapshotFileList {
                    dir: format!("ck-{index}"),
                    files: vec![],
                },
                apply_state: ApplyState {
                    applied: Some(log_id_term(index, term)),
                    ufs_applied: Some(log_id_term(index, term)),
                },
            },
        }
    }

    #[tokio::test]
    async fn append_then_read_round_trip() {
        let mut store = open("round-trip", true);
        store
            .append(blank_entries(1..=5), IOFlushed::noop())
            .await
            .unwrap();

        let entries = store.try_get_log_entries(1..=5).await.unwrap();
        assert_eq!(indices(&entries), vec![1, 2, 3, 4, 5]);

        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_log_id.map(|l| l.index), Some(5));
        assert_eq!(state.last_purged_log_id, None);
    }

    #[tokio::test]
    async fn truncate_keeps_the_boundary_entry() {
        let mut store = open("truncate", true);
        store
            .append(blank_entries(1..=10), IOFlushed::noop())
            .await
            .unwrap();

        store.truncate_after(Some(log_id(5))).await.unwrap();

        let entries = store.try_get_log_entries(1..=10).await.unwrap();
        assert_eq!(indices(&entries), vec![1, 2, 3, 4, 5]);
        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_log_id.map(|l| l.index), Some(5));
    }

    #[tokio::test]
    async fn purge_removes_entries_up_to_the_boundary() {
        let mut store = open("purge", true);
        store
            .append(blank_entries(1..=10), IOFlushed::noop())
            .await
            .unwrap();

        store.purge(log_id(10)).await.unwrap();

        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id.map(|l| l.index), Some(10));
        assert_eq!(state.last_log_id.map(|l| l.index), Some(10));

        assert!(store.try_get_log_entries(1..=10).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn restart_reloads_state_from_db() {
        let dir = Utils::test_sub_dir(format!("openraft-log-restart-{}", Utils::rand_id()));

        {
            let mut store = RocksLogStore::new(DBConf::new(dir.as_str()), true).unwrap();
            // Await the append's background flush (the signal fires once the WAL
            // is fsynced) so the entries and the DB handle settle before the drop.
            let (tx, rx) = Config::oneshot::<Result<(), io::Error>>();
            store
                .append(blank_entries(1..=5), IOFlushed::signal(tx))
                .await
                .unwrap();
            rx.await.unwrap().unwrap();
            store.save_committed(Some(log_id(5))).await.unwrap();
            store.save_vote(&Vote::new(1, 1)).await.unwrap();
        }

        let mut store = RocksLogStore::new(DBConf::new(dir.as_str()), false).unwrap();
        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_log_id.map(|l| l.index), Some(5));
        assert_eq!(state.last_purged_log_id, None);
        assert_eq!(
            store.read_committed().await.unwrap().map(|l| l.index),
            Some(5)
        );
        assert_eq!(store.read_vote().await.unwrap(), Some(Vote::new(1, 1)));

        let entries = store.try_get_log_entries(1..=5).await.unwrap();
        assert_eq!(indices(&entries), vec![1, 2, 3, 4, 5]);
    }

    #[tokio::test]
    async fn append_overwrites_the_suffix() {
        let mut store = open("overwrite", true);
        store
            .append(blank_entries(1..=5), IOFlushed::noop())
            .await
            .unwrap();

        let rewrite: Vec<Entry> = (3..=6).map(|i| entry_at(i, 2)).collect();
        store.append(rewrite, IOFlushed::noop()).await.unwrap();

        let entries = store.try_get_log_entries(1..=6).await.unwrap();
        assert_eq!(indices(&entries), vec![1, 2, 3, 4, 5, 6]);
        assert_eq!(entries[0].log_id(), log_id_term(1, 1));
        assert_eq!(entries[2].log_id(), log_id_term(3, 2));
        assert_eq!(
            store
                .get_log_state()
                .await
                .unwrap()
                .last_log_id
                .map(|l| l.index),
            Some(6)
        );
    }

    #[tokio::test]
    async fn append_above_purge_marker_succeeds() {
        let mut store = open("append-after-purge", true);
        store
            .append(blank_entries(1..=10), IOFlushed::noop())
            .await
            .unwrap();
        store.purge(log_id(10)).await.unwrap();

        store
            .append(blank_entries(11..=12), IOFlushed::noop())
            .await
            .unwrap();

        let entries = store.try_get_log_entries(8..=12).await.unwrap();
        assert_eq!(indices(&entries), vec![11, 12]);
    }

    #[tokio::test]
    async fn append_below_purge_marker_errors() {
        let mut store = open("append-below-purge", true);
        store
            .append(blank_entries(1..=10), IOFlushed::noop())
            .await
            .unwrap();
        store.purge(log_id(10)).await.unwrap();

        assert!(store
            .append(blank_entries(5..=6), IOFlushed::noop())
            .await
            .is_err());

        let entries = store.try_get_log_entries(8..=10).await.unwrap();
        assert!(entries.is_empty());
    }

    #[tokio::test]
    async fn empty_append_completes_callback_without_writing() {
        let mut store = open("empty-append", true);
        let (tx, rx) = Config::oneshot::<Result<(), io::Error>>();
        store
            .append(Vec::<Entry>::new(), IOFlushed::signal(tx))
            .await
            .unwrap();
        rx.await.unwrap().unwrap();

        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_log_id, None);
        assert_eq!(state.last_purged_log_id, None);
    }

    #[tokio::test]
    async fn save_committed_none_clears_the_key() {
        let dir = Utils::test_sub_dir(format!("openraft-log-commit-none-{}", Utils::rand_id()));

        {
            let mut store = RocksLogStore::new(DBConf::new(dir.as_str()), true).unwrap();
            store.save_committed(Some(log_id(3))).await.unwrap();
        }
        {
            let mut store = RocksLogStore::new(DBConf::new(dir.as_str()), false).unwrap();
            assert_eq!(
                store.read_committed().await.unwrap().map(|l| l.index),
                Some(3)
            );
            store.save_committed(None).await.unwrap();
            assert_eq!(store.read_committed().await.unwrap(), None);
        }

        let mut store = RocksLogStore::new(DBConf::new(dir.as_str()), false).unwrap();
        assert_eq!(store.read_committed().await.unwrap(), None);
    }

    #[tokio::test]
    async fn snapshot_round_trip() {
        let store = open("snapshot-round-trip", true);
        assert!(store.latest_snapshot().await.unwrap().is_none());

        let snapshot = stored_snapshot(5);
        store.save_snapshot(&snapshot).await.unwrap();

        assert_eq!(store.latest_snapshot().await.unwrap(), Some(snapshot));
    }

    #[tokio::test]
    async fn snapshots_accumulate_by_log_id() {
        let store = open("snapshot-accumulate", true);
        store.save_snapshot(&stored_snapshot(3)).await.unwrap();
        store.save_snapshot(&stored_snapshot(5)).await.unwrap();

        let loaded = store.latest_snapshot().await.unwrap().unwrap();
        assert_eq!(loaded.meta().last_log_id.map(|l| l.index), Some(5));
        assert_eq!(loaded.data.apply_state.applied.map(|l| l.index), Some(5));

        assert_eq!(
            store.read_snapshots().await.unwrap(),
            vec![stored_snapshot(3), stored_snapshot(5)]
        );
    }

    #[tokio::test]
    async fn all_snapshots_are_listed_in_index_order() {
        let store = open("snapshot-list", true);
        assert!(store.read_snapshots().await.unwrap().is_empty());

        store
            .save_snapshot(&stored_snapshot_term(5, 2))
            .await
            .unwrap();
        store.save_snapshot(&stored_snapshot(3)).await.unwrap();

        let listed = store.read_snapshots().await.unwrap();
        let indices: Vec<u64> = listed.iter().map(|s| s.index()).collect();
        assert_eq!(indices, vec![3, 5]);
        assert_eq!(listed[1], stored_snapshot_term(5, 2));
    }

    #[tokio::test]
    async fn the_newest_snapshot_is_the_largest_index() {
        let store = open("snapshot-index-order", true);
        store
            .save_snapshot(&stored_snapshot_term(9, 1))
            .await
            .unwrap();
        store
            .save_snapshot(&stored_snapshot_term(5, 2))
            .await
            .unwrap();

        // Keys hold only the index, so a higher index wins regardless of term.
        let loaded = store.latest_snapshot().await.unwrap().unwrap();
        assert_eq!(loaded.meta().last_log_id, Some(log_id_term(9, 1)));

        // The same index from a newer term overwrites in place.
        store
            .save_snapshot(&stored_snapshot_term(9, 2))
            .await
            .unwrap();
        assert_eq!(
            store
                .latest_snapshot()
                .await
                .unwrap()
                .unwrap()
                .meta()
                .last_log_id,
            Some(log_id_term(9, 2))
        );
    }

    #[tokio::test]
    async fn purge_snapshots_keeps_the_newest_saved_generations() {
        let store = open("snapshot-purge", true);
        for index in [3, 5, 8] {
            store.save_snapshot(&stored_snapshot(index)).await.unwrap();
        }

        let removed = store.purge_snapshots(2).await.unwrap();
        let indices: Vec<u64> = store
            .read_snapshots()
            .await
            .unwrap()
            .iter()
            .map(|s| s.index())
            .collect();
        assert_eq!(indices, vec![5, 8]);
        assert_eq!(removed, vec![stored_snapshot(3)]);
    }

    #[tokio::test]
    async fn snapshot_survives_reopen() {
        let dir = Utils::test_sub_dir(format!("openraft-log-snapshot-{}", Utils::rand_id()));
        {
            let store = RocksLogStore::new(DBConf::new(dir.as_str()), true).unwrap();
            store.save_snapshot(&stored_snapshot(7)).await.unwrap();
        }

        let store = RocksLogStore::new(DBConf::new(dir.as_str()), false).unwrap();
        let loaded = store.latest_snapshot().await.unwrap().unwrap();
        assert_eq!(loaded.meta().last_log_id.map(|l| l.index), Some(7));
    }

    #[tokio::test]
    async fn empty_snapshot_round_trips() {
        let store = open("snapshot-empty", true);
        let snapshot = StoredSnapshot::default();

        store.save_snapshot(&snapshot).await.unwrap();

        assert_eq!(store.latest_snapshot().await.unwrap(), Some(snapshot));
    }

    #[tokio::test]
    async fn snapshot_without_membership_is_rejected() {
        use prost::Message;

        let store = open("snapshot-invalid", true);
        let proto = SnapshotProto {
            last_membership: None,
            data: None,
        };
        store
            .db
            .put_cf(
                RocksLogStore::META_CF,
                RocksLogStore::snapshot_key(5),
                proto.encode_to_vec(),
            )
            .unwrap();

        let err = store.latest_snapshot().await.unwrap_err();
        assert!(
            err.to_string().contains("last membership"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn corrupt_snapshot_bytes_are_rejected() {
        let store = open("snapshot-corrupt", true);
        store
            .db
            .put_cf(
                RocksLogStore::META_CF,
                RocksLogStore::snapshot_key(5),
                b"\xff\xff\xff\xff",
            )
            .unwrap();

        assert!(store.latest_snapshot().await.is_err());
    }

    #[tokio::test]
    async fn save_snapshot_accepts_the_same_snapshot_again() {
        let store = open("snapshot-save-idempotent", true);
        let snapshot = stored_snapshot(5);
        store.save_snapshot(&snapshot).await.unwrap();
        store.save_snapshot(&snapshot).await.unwrap();

        assert_eq!(store.latest_snapshot().await.unwrap(), Some(snapshot));
    }

    #[tokio::test]
    async fn purge_beyond_the_durable_snapshot_errors() {
        let mut store = open("purge-beyond-snapshot", true);
        store
            .append(blank_entries(1..=10), IOFlushed::noop())
            .await
            .unwrap();
        store.save_snapshot(&stored_snapshot(4)).await.unwrap();

        let err = store.purge(log_id(8)).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("purge target 8 is beyond the durable snapshot at index 4"),
            "unexpected error: {err}"
        );

        store.purge(log_id(4)).await.unwrap();
        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id.map(|l| l.index), Some(4));
    }

    #[test]
    fn range_to_key_maps_every_bound() {
        use std::ops::Bound;

        let k = RocksLogStore::log_key;

        assert_eq!(RocksLogStore::range_to_key(..), (k(0), k(u64::MAX)));
        assert_eq!(RocksLogStore::range_to_key(3..5), (k(3), k(5)));
        assert_eq!(RocksLogStore::range_to_key(3..=5), (k(3), k(6)));
        assert_eq!(
            RocksLogStore::range_to_key((Bound::Excluded(3u64), Bound::Unbounded)),
            (k(4), k(u64::MAX))
        );
    }

    #[tokio::test]
    async fn non_contiguous_append_errors() {
        let mut store = open("non-contiguous", true);
        let entries = vec![blank_entry(1), blank_entry(3)];

        assert!(store.append(entries, IOFlushed::noop()).await.is_err());
        assert_eq!(store.get_log_state().await.unwrap().last_log_id, None);
    }

    #[tokio::test]
    async fn append_leaving_a_hole_errors() {
        let mut store = open("hole", true);
        store
            .append(blank_entries(1..=5), IOFlushed::noop())
            .await
            .unwrap();

        assert!(store
            .append(blank_entries(8..=9), IOFlushed::noop())
            .await
            .is_err());
        assert_eq!(
            store
                .get_log_state()
                .await
                .unwrap()
                .last_log_id
                .map(|l| l.index),
            Some(5)
        );
    }

    #[tokio::test]
    async fn truncate_none_clears_everything() {
        let mut store = open("truncate-all", true);
        store
            .append(blank_entries(1..=5), IOFlushed::noop())
            .await
            .unwrap();

        store.truncate_after(None).await.unwrap();

        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_log_id, None);
        assert_eq!(state.last_purged_log_id, None);
        assert!(store.try_get_log_entries(..).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn truncate_above_the_purge_floor_errors() {
        let mut store = open("truncate-above-floor", true);
        store
            .append(blank_entries(1..=10), IOFlushed::noop())
            .await
            .unwrap();
        store.purge(log_id(10)).await.unwrap();
        store.truncate_after(None).await.unwrap();

        // An empty log reports the purge floor as its tail, so a target above it
        // would fabricate a tail with no entry behind it.
        assert!(store.truncate_after(Some(log_id(12))).await.is_err());

        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id.map(|l| l.index), Some(10));
        assert_eq!(state.last_log_id.map(|l| l.index), Some(10));
    }

    #[tokio::test]
    async fn truncate_beyond_tail_errors() {
        let mut store = open("truncate-beyond", true);
        store
            .append(blank_entries(1..=5), IOFlushed::noop())
            .await
            .unwrap();

        assert!(store.truncate_after(Some(log_id(6))).await.is_err());
    }

    #[tokio::test]
    async fn purge_is_idempotent_and_tracks_its_floor() {
        let mut store = open("purge-twice", true);
        store
            .append(blank_entries(1..=10), IOFlushed::noop())
            .await
            .unwrap();

        store.purge(log_id(10)).await.unwrap();
        assert_eq!(
            store
                .get_log_state()
                .await
                .unwrap()
                .last_purged_log_id
                .map(|l| l.index),
            Some(10)
        );

        store.purge(log_id(10)).await.unwrap();
        assert_eq!(
            store
                .get_log_state()
                .await
                .unwrap()
                .last_purged_log_id
                .map(|l| l.index),
            Some(10)
        );

        store
            .append(blank_entries(11..=12), IOFlushed::noop())
            .await
            .unwrap();
        store.purge(log_id(12)).await.unwrap();

        assert_eq!(
            store
                .get_log_state()
                .await
                .unwrap()
                .last_purged_log_id
                .map(|l| l.index),
            Some(12)
        );
        assert!(store.try_get_log_entries(..).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn purge_beyond_tail_errors() {
        let mut store = open("purge-beyond", true);
        store
            .append(blank_entries(1..=5), IOFlushed::noop())
            .await
            .unwrap();

        assert!(store.purge(log_id(6)).await.is_err());
        assert_eq!(
            store.get_log_state().await.unwrap().last_purged_log_id,
            None
        );
    }

    #[tokio::test]
    async fn restart_restores_the_purge_floor() {
        let dir = Utils::test_sub_dir(format!("openraft-log-purge-restart-{}", Utils::rand_id()));

        {
            let mut store = RocksLogStore::new(DBConf::new(dir.as_str()), true).unwrap();
            let (tx, rx) = Config::oneshot::<Result<(), io::Error>>();
            store
                .append(blank_entries(1..=10), IOFlushed::signal(tx))
                .await
                .unwrap();
            rx.await.unwrap().unwrap();
            store.purge(log_id(10)).await.unwrap();
        }

        let mut store = RocksLogStore::new(DBConf::new(dir.as_str()), false).unwrap();
        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id.map(|l| l.index), Some(10));
        assert_eq!(state.last_log_id.map(|l| l.index), Some(10));

        assert!(store.try_get_log_entries(..).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn truncate_none_keeps_the_purge_floor() {
        let mut store = open("truncate-none-after-purge", true);
        store
            .append(blank_entries(1..=10), IOFlushed::noop())
            .await
            .unwrap();
        store.purge(log_id(10)).await.unwrap();

        store.truncate_after(None).await.unwrap();

        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id.map(|l| l.index), Some(10));
        // openraft convention: an empty log reports the floor as its tail.
        assert_eq!(state.last_log_id.map(|l| l.index), Some(10));
        assert!(store.try_get_log_entries(..).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn open_ended_reads() {
        let mut store = open("open-ended", true);
        store
            .append(blank_entries(1..=6), IOFlushed::noop())
            .await
            .unwrap();

        assert_eq!(
            indices(&store.try_get_log_entries(..=3).await.unwrap()),
            vec![1, 2, 3]
        );
        assert_eq!(
            indices(&store.try_get_log_entries(4..).await.unwrap()),
            vec![4, 5, 6]
        );
        assert_eq!(
            indices(&store.try_get_log_entries(..).await.unwrap()),
            vec![1, 2, 3, 4, 5, 6]
        );
        assert_eq!(
            indices(
                &store
                    .try_get_log_entries((Bound::Excluded(3), Bound::Excluded(6)))
                    .await
                    .unwrap()
            ),
            vec![4, 5]
        );
    }

    #[tokio::test]
    async fn read_reports_a_physical_gap() {
        let mut store = open("physical-gap", true);
        for index in [2, 4] {
            store
                .db
                .put_cf(
                    RocksLogStore::LOGS_CF,
                    RocksLogStore::log_key(index),
                    blank_entry(index).encode().unwrap(),
                )
                .unwrap();
        }

        let err = store.try_get_log_entries(2..=4).await.unwrap_err();
        assert!(
            err.to_string().contains("log gap"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn read_reports_a_key_and_entry_index_mismatch() {
        let mut store = open("key-mismatch", true);
        store
            .db
            .put_cf(
                RocksLogStore::LOGS_CF,
                RocksLogStore::log_key(3),
                blank_entry(5).encode().unwrap(),
            )
            .unwrap();

        let err = store.try_get_log_entries(3..=5).await.unwrap_err();
        assert!(
            err.to_string().contains("carries index 5"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_reads_see_growing_prefixes() {
        let mut store = open("concurrent-append", true);
        let mut reader = store.clone();

        let scan = tokio::spawn(async move {
            let mut previous = 0usize;
            for _ in 0..200 {
                let got = indices(&reader.try_get_log_entries(..).await.unwrap());
                let expected: Vec<u64> = (1..=got.len() as u64).collect();
                assert_eq!(got, expected, "scan is not a prefix: {got:?}");
                assert!(
                    got.len() >= previous,
                    "prefix shrank: {previous} -> {}",
                    got.len()
                );
                previous = got.len();
            }
        });

        for index in 1..=100u64 {
            store
                .append(vec![blank_entry(index)], IOFlushed::noop())
                .await
                .unwrap();
        }
        scan.await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_reads_survive_purge_and_truncate() {
        let mut store = open("concurrent-churn", true);
        store
            .append(blank_entries(1..=20), IOFlushed::noop())
            .await
            .unwrap();

        let mut reader = store.clone();
        let scan = tokio::spawn(async move {
            for _ in 0..200 {
                let got = indices(&reader.try_get_log_entries(..).await.unwrap());
                for pair in got.windows(2) {
                    assert_eq!(pair[1], pair[0] + 1, "torn view: {got:?}");
                }
            }
        });

        for round in 0..5u64 {
            let tail = 20 + round;
            store
                .append(vec![blank_entry(tail + 1)], IOFlushed::noop())
                .await
                .unwrap();
            store.purge(log_id(tail + 1)).await.unwrap();
            store
                .append(vec![blank_entry(tail + 2)], IOFlushed::noop())
                .await
                .unwrap();
            store.truncate_after(Some(log_id(tail + 1))).await.unwrap();
        }
        scan.await.unwrap();
    }

    #[tokio::test]
    async fn validation_error_carries_its_location() {
        let mut store = open("err-ctx", true);
        store
            .append(blank_entries(1..=5), IOFlushed::noop())
            .await
            .unwrap();

        let err = store
            .append(blank_entries(8..=9), IOFlushed::noop())
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(
            err.to_string().contains("rocks_log_store.rs"),
            "unexpected error: {err}"
        );
    }
}
