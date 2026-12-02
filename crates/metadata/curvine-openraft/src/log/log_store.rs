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

use std::future::Future;

use crate::{Config, LabResult, StoredSnapshot};
use curvine_runtime::common::FileUtils;
use log::warn;
use openraft_core::storage::RaftLogStorage;
use openraft_core::OptionalSend;
use openraft_core::RaftLogReader;
use tokio::task::spawn_blocking;

pub trait LogStore: RaftLogReader<Config> + RaftLogStorage<Config> + Clone {
    fn save_snapshot(
        &self,
        snapshot: &StoredSnapshot,
    ) -> impl Future<Output = LabResult<()>> + OptionalSend;

    fn latest_snapshot(
        &self,
    ) -> impl Future<Output = LabResult<Option<StoredSnapshot>>> + OptionalSend {
        async move { Ok(self.read_snapshots().await?.pop()) }
    }

    fn read_snapshots(&self)
        -> impl Future<Output = LabResult<Vec<StoredSnapshot>>> + OptionalSend;

    fn purge_snapshots(
        &self,
        keep: usize,
    ) -> impl Future<Output = LabResult<Vec<StoredSnapshot>>> + OptionalSend;

    fn save_snapshot_and_purge(
        &self,
        keep: usize,
        stored: StoredSnapshot,
    ) -> impl Future<Output = LabResult<StoredSnapshot>> + OptionalSend {
        async move {
            self.save_snapshot(&stored).await?;
            let removed = self.purge_snapshots(keep).await?;

            if !removed.is_empty() {
                let _ = spawn_blocking(move || {
                    for snapshot in removed {
                        if let Err(e) = FileUtils::delete_path(&snapshot.data_dir(), true) {
                            warn!(
                                "failed to remove retired snapshot checkpoint {}: {}",
                                snapshot.data_dir(),
                                e
                            );
                        }
                    }
                })
                .await;
            }
            Ok(stored)
        }
    }

    fn wait_idle(&self) -> impl Future<Output = ()> + OptionalSend {
        async {}
    }
}
