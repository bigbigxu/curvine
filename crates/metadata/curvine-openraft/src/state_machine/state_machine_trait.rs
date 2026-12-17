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

use openraft_core::storage::RaftStateMachine;
use openraft_core::type_config::alias::SnapshotMetaOf;
use openraft_core::OptionalSend;
use openraft_core::RaftSnapshotBuilder;

use crate::log::LogStore;
use crate::{Config, LabResult, SnapshotData, StoredSnapshot};

pub trait StateMachine<T: LogStore>:
    RaftStateMachine<Config> + RaftSnapshotBuilder<Config>
{
    fn node_id(&self) -> u64;

    fn log_store(&self) -> &T;

    fn create_snapshot(&mut self)
        -> impl Future<Output = LabResult<StoredSnapshot>> + OptionalSend;

    fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<Config>,
        data: SnapshotData,
    ) -> impl Future<Output = LabResult<()>> + OptionalSend;
}
