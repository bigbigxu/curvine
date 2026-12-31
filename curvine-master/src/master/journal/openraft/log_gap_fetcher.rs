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

use curvine_config::JournalConf;
use curvine_openraft::log::RocksLogStorage;
use curvine_openraft::openraft_core::entry::RaftEntry;
use curvine_openraft::rpc::RaftClientFactory;
use curvine_openraft::{Entry as OpenRaftEntry, LabError, LabResult};
use log::{debug, info, warn};

/// Refills a UFS replay gap from a peer that still retains the entries below
/// its own purge floor.
#[derive(Clone)]
pub struct LogGapFetcher {
    node_id: u64,
    log_storage: RocksLogStorage,
    factory: RaftClientFactory,
    peers: Vec<u64>,
}

impl LogGapFetcher {
    pub fn new(
        node_id: u64,
        log_storage: RocksLogStorage,
        factory: RaftClientFactory,
        conf: &JournalConf,
    ) -> Self {
        let peers = conf
            .journal_addrs
            .iter()
            .map(|peer| peer.id)
            .filter(|id| *id != node_id)
            .collect();
        Self {
            node_id,
            log_storage,
            factory,
            peers,
        }
    }

    /// Fetch one page of the missing range `(from, to]` from a peer and
    /// persist it locally for replay. Returns how many entries were newly persisted.
    pub async fn fill_from(&self, from: u64, to: u64) -> usize {
        if from >= to {
            return 0;
        }
        let ceiling = match self.log_storage.retained_ceiling().await {
            Ok(ceiling) => ceiling,
            Err(e) => {
                warn!(
                    "ufs replay: node {} cannot read the retained ceiling: {}",
                    self.node_id, e
                );
                return 0;
            }
        };
        let end = to.min(ceiling);
        if from >= end {
            return 0;
        }
        let start = from + 1;
        for peer in &self.peers {
            let client = self.factory.client(*peer);
            let entries = match client.fetch_log_entries(start, end).await {
                Ok(entries) => entries,
                Err(e) => {
                    debug!(
                        "ufs replay: node {} cannot fetch journal entries {}..={} from {}: {}",
                        self.node_id, start, end, peer, e
                    );
                    continue;
                }
            };
            if entries.is_empty() {
                continue;
            }
            match self.persist(start, end, entries).await {
                Ok(0) => {
                    debug!(
                        "ufs replay: node {} already holds journal entries from node {}",
                        self.node_id, peer
                    );
                }
                Ok(count) => {
                    info!(
                        "ufs replay: node {} recovered {} journal entries {}..={} from node {}",
                        self.node_id,
                        count,
                        start,
                        start + count as u64 - 1,
                        peer
                    );
                    return count;
                }
                Err(e) => warn!(
                    "ufs replay: node {} rejected journal entries from node {}: {}",
                    self.node_id, peer, e
                ),
            }
        }
        0
    }

    async fn persist(
        &self,
        start: u64,
        end: u64,
        entries: Vec<OpenRaftEntry>,
    ) -> LabResult<usize> {
        let mut expected = start;
        for entry in &entries {
            let index = entry.log_id().index;
            if index != expected {
                return Err(LabError::invalid(format!(
                    "journal entry {} does not follow {}",
                    index,
                    expected - 1
                )));
            }
            if index > end {
                return Err(LabError::invalid(format!(
                    "journal entry {} is beyond the requested end {}",
                    index, end
                )));
            }
            expected += 1;
        }
        self.log_storage.save_retained_entries(entries).await
    }
}
