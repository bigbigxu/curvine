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

use std::path::Path;

use curvine_core_error::err_box;
use curvine_runtime::common::{FileUtils, Utils};
use log::info;
use curvine_config::JournalConf;
use crate::rpc::RaftClientFactory;
use crate::snapshot::DownloadJob;
use crate::types::{SnapshotData, SnapshotFileInfo};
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
            if !Self::local_snapshot_ready(&data.files_data.dir, &data.files_data.files) {
                return err_box!(
                    "local snapshot under {} is incomplete, it cannot be reused",
                    data.files_data.dir
                );
            }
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

    fn staging_dir(root: &str) -> String {
        let dir = Path::new(root).join(format!("ck-{}", Utils::rand_id()));
        format!("{}", dir.display())
    }

    /// The local copy is reusable only when every manifest file exists with the
    /// expected length; mtime/ctime are not compared because copying the
    /// directory legitimately changes them.
    fn local_snapshot_ready(dir: &str, files: &[SnapshotFileInfo]) -> bool {
        files.iter().all(|file| {
            let path = Path::new(dir).join(&file.path);
            matches!(FileUtils::metadata(&path), Ok(meta) if meta.len() == file.len)
        })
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

#[cfg(test)]
mod tests {
    use super::SnapshotFetcher;
    use crate::types::SnapshotFileInfo;
    use curvine_runtime::common::Utils;

    fn file(name: &str, len: u64) -> SnapshotFileInfo {
        SnapshotFileInfo {
            path: name.to_string(),
            mtime: 0,
            ctime: 0,
            len,
            checksum: 0,
        }
    }

    #[test]
    fn local_copy_needs_every_file_at_the_manifest_length() {
        let dir = Utils::test_file();
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(format!("{dir}/CURRENT"), b"abc").unwrap();

        assert!(SnapshotFetcher::local_snapshot_ready(
            &dir,
            &[file("CURRENT", 3)]
        ));
        assert!(!SnapshotFetcher::local_snapshot_ready(
            &dir,
            &[file("CURRENT", 4)]
        ));
        assert!(!SnapshotFetcher::local_snapshot_ready(
            &dir,
            &[file("MISSING", 3)]
        ));

        std::fs::remove_dir_all(&dir).unwrap();
    }
}
