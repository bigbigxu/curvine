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
use curvine_runtime::common::Utils;
use log::info;

use crate::rpc::RaftClientFactory;
use crate::snapshot::DownloadJob;
use crate::types::SnapshotData;
use crate::LabResult;

pub enum SnapshotFetcher {
    Local(SnapshotData),
    Remote(SnapshotData, DownloadJob),
}

impl SnapshotFetcher {
    pub fn new(
        node_id: u64,
        conf: &JournalConf,
        factory: RaftClientFactory,
        data: SnapshotData,
    ) -> LabResult<Self> {
        let dir = conf.get_checkpoint_path(Utils::rand_id());
        let chunk_size = conf.snapshot_read_chunk_size;
        let parallel = conf.snapshot_download_parallel;

        if data.node_id == node_id {
            data.files_data.check_ready()?;
            info!(
                "snapshot from node {} is readable at {}, using it in place",
                data.node_id, data.files_data.dir
            );
            return Ok(Self::Local(data));
        }

        let files = data.files_data.clone();
        let job = DownloadJob::new(data.node_id, dir, files, chunk_size, parallel, factory);
        Ok(Self::Remote(data, job))
    }

    pub async fn fetch(self) -> LabResult<SnapshotData> {
        match self {
            Self::Local(snapshot) => Ok(snapshot),

            Self::Remote(mut data, mut job) => {
                data.files_data.dir = job.run().await?;
                Ok(data)
            }
        }
    }
}
