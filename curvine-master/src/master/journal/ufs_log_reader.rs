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

use crate::master::journal::openraft::LogGapFetcher;
use crate::master::journal::JournalStore;
use curvine_core_error::CommonResult;
use raft::eraftpb::Entry;
use std::sync::{Arc, Mutex};

const PAGE_ENTRIES: u64 = 1000;

struct Page {
    start: u64,
    entries: Vec<Entry>,
}

/// Paged journal reader for UFS replay that refills holes from a peer.
#[derive(Clone)]
pub struct UfsLogReader {
    store: JournalStore,
    gap_fetcher: Option<LogGapFetcher>,
    page: Arc<Mutex<Option<Page>>>,
}

impl UfsLogReader {
    pub fn new(store: JournalStore) -> Self {
        Self {
            store,
            gap_fetcher: None,
            page: Arc::new(Mutex::new(None)),
        }
    }

    pub fn with_gap_fetcher(store: JournalStore, gap_fetcher: LogGapFetcher) -> Self {
        Self {
            store,
            gap_fetcher: Some(gap_fetcher),
            page: Arc::new(Mutex::new(None)),
        }
    }

    /// Read `index`, loading a page or refilling a hole from a peer.
    pub(crate) async fn entry_at(&self, index: u64, to: u64) -> CommonResult<Option<Entry>> {
        if let Some(entry) = self.cached(index) {
            return Ok(Some(entry));
        }
        self.load_page(index, to).await?;
        Ok(self.cached(index))
    }

    pub(crate) async fn has_entry(&self, index: u64) -> bool {
        matches!(self.store.entry_at(index).await, Ok(Some(entry)) if entry.index == index)
    }

    fn cached(&self, index: u64) -> Option<Entry> {
        let page = self.page.lock().ok()?;
        let page = page.as_ref()?;
        let offset = index.checked_sub(page.start)? as usize;
        page.entries.get(offset).cloned()
    }

    async fn load_page(&self, start: u64, to: u64) -> CommonResult<()> {
        let end = start
            .saturating_add(PAGE_ENTRIES - 1)
            .min(to.max(start));
        let mut entries = self.store.entries_page(start, end).await?;
        if entries.is_empty() {
            if let Some(fetcher) = &self.gap_fetcher {
                let fetched = fetcher.fill_from(start.saturating_sub(1), end).await;
                if fetched > 0 {
                    entries = self.store.entries_page(start, end).await?;
                }
            }
        }
        let page = (!entries.is_empty()).then_some(Page { start, entries });
        if let Ok(mut cached) = self.page.lock() {
            *cached = page;
        }
        Ok(())
    }
}
