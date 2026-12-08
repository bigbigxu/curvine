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

use openraft_core::storage::RaftLogStorage;
use openraft_core::OptionalSend;
use openraft_core::RaftLogReader;

use crate::{Config, LabResult, StoredSnapshot};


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

    fn read_snapshots(
        &self,
    ) -> impl Future<Output = LabResult<Vec<StoredSnapshot>>> + OptionalSend;

    fn wait_idle(&self) -> impl Future<Output = ()> + OptionalSend {
        async {}
    }
}
