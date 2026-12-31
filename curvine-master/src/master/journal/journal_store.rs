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

use crate::master::journal::openraft::OpenRaftMetrics;
use crate::master::MasterMetrics;
use curvine_core_error::{err_box, CommonResult};
use curvine_openraft::log::RocksLogStorage as OpenRaftLogStorage;
use curvine_openraft::openraft_core::entry::{EntryPayload, RaftEntry};
use curvine_openraft::Entry as OpenRaftEntry;
use curvine_raft::raft::storage::{LogStorage, RocksLogStorage as RaftRsLogStorage};
use raft::eraftpb::{Entry, EntryType};
use std::collections::HashMap;

/// The journal RocksDB behind whichever stack owns it.
#[derive(Clone)]
pub enum JournalStore {
    RaftRs(RaftRsLogStorage),
    OpenRaft(OpenRaftLogStorage, OpenRaftMetrics),
}

impl JournalStore {
    pub fn get_rocksdb_metrics(&self) -> CommonResult<HashMap<String, u64>> {
        match self {
            JournalStore::RaftRs(store) => store.get_rocksdb_metrics(),
            JournalStore::OpenRaft(store, _) => store.get_rocksdb_metrics(),
        }
    }

    pub(crate) fn refresh_metrics(&self, metrics: &MasterMetrics) {
        if let JournalStore::OpenRaft(_, journal_metrics) = self {
            journal_metrics.refresh(metrics);
        }
    }

    /// Both backends hand back the entry at one index or nothing: a missing
    /// index is the hole the replayer must not step over, so the reader never
    /// widens the window.
    pub(crate) async fn entry_at(&self, index: u64) -> CommonResult<Option<Entry>> {
        match self {
            JournalStore::RaftRs(store) => match store.scan_entries(index, index + 1) {
                Ok(mut entries) => Ok(entries.pop().filter(|entry| entry.index == index)),
                Err(e) => err_box!("cannot scan journal entry {}: {}", index, e),
            },
            JournalStore::OpenRaft(store, _) => match store.entry_at_retained(index).await {
                Ok(entry) => Ok(entry.map(to_raft_entry)),
                Err(e) => err_box!("cannot read journal entry {}: {}", index, e),
            },
        }
    }

    /// Read a contiguous page starting at `start`, stopping at `end` or the first hole.
    pub(crate) async fn entries_page(&self, start: u64, end: u64) -> CommonResult<Vec<Entry>> {
        if start == 0 || start > end {
            return Ok(Vec::new());
        }
        match self {
            JournalStore::RaftRs(store) => match store.scan_entries(start, end.saturating_add(1)) {
                Ok(entries) => {
                    let mut page = Vec::new();
                    let mut expected = start;
                    for entry in entries {
                        if entry.index != expected {
                            break;
                        }
                        page.push(entry);
                        expected = expected.saturating_add(1);
                    }
                    Ok(page)
                }
                Err(e) => err_box!("cannot scan journal entries {}..={}: {}", start, end, e),
            },
            JournalStore::OpenRaft(store, _) => match store.entries_page(start, end).await {
                Ok(entries) => Ok(entries.into_iter().map(to_raft_entry).collect()),
                Err(e) => err_box!("cannot read journal entries {}..={}: {}", start, end, e),
            },
        }
    }
}

/// An openraft entry as the raft-rs entry the replay path reads.
fn to_raft_entry(entry: OpenRaftEntry) -> Entry {
    let log_id = entry.log_id();
    let data = match entry.payload {
        EntryPayload::Normal(command) => command.as_bytes().to_vec(),
        // A blank or membership entry carries no metadata op, so the replayer
        // only advances its watermark past it.
        _ => Vec::new(),
    };

    Entry {
        entry_type: EntryType::EntryNormal.into(),
        term: log_id.leader_id.term,
        index: log_id.index,
        data,
        ..Default::default()
    }
}
