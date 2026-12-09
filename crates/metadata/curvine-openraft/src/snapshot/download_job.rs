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

use std::path::PathBuf;
use std::sync::Arc;

use curvine_core_error::err_box;
use curvine_io::DataSlice;
use curvine_runtime::common::{ByteUnit, FileUtils, TimeSpent};
use log::{debug, error, info};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use crate::codec::SnapshotDownloadResponseProto;
use crate::snapshot::{FileWriter, SnapshotClient};
use crate::types::{SnapshotFileInfo, SnapshotFileList};
use crate::{LabError, LabResult};
use crate::rpc::RaftClientFactory;

/// Downloads every file of one snapshot in parallel into `snapshot_dir`.
///
/// Each file is pulled over its own connection in chunks; the last chunk
/// carries the sender's checksum, which the writer verifies against the bytes
/// it wrote.
pub struct DownloadJob {
    node_id: u64,
    chunk_size: usize,
    parallel: usize,
    snapshot_dir: String,
    files: SnapshotFileList,
    factory: RaftClientFactory,
}

impl DownloadJob {
    pub fn new(
        node_id: u64,
        snapshot_dir: String,
        files: SnapshotFileList,
        chunk_size: usize,
        parallel: usize,
        factory: RaftClientFactory,
    ) -> Self {
        Self {
            node_id,
            chunk_size,
            parallel,
            snapshot_dir,
            files,
            factory,
        }
    }

    pub async fn run(&mut self) -> LabResult<String> {
        let dir = self.snapshot_dir.clone();
        match self.run0().await {
            Ok(_) => Ok(dir),

            Err(e) => {
                let _ = FileUtils::delete_path(dir, true);
                Err(e)
            }
        }
    }

    fn get_write_path(&self, file: &SnapshotFileInfo) -> LabResult<String> {
        let mut path = PathBuf::from(&self.snapshot_dir);
        path.push(&file.path);

        if let Some(p) = path.parent() {
            if !p.exists() {
                FileUtils::create_dir(p, true)?;
            }
        }

        Ok(format!("{}", path.display()))
    }

    fn effective_parallel(parallel: usize, total: usize) -> usize {
        parallel.max(1).min(total.max(1))
    }

    async fn run0(&mut self) -> LabResult<()> {
        let total = self.files.files.len();
        let parallel = Self::effective_parallel(self.parallel, total);
        let spend = TimeSpent::new();
        info!(
            "Snapshot {} download start, files {}, parallel {}, owner node {}",
            self.files.dir, total, parallel, self.node_id
        );

        let semaphore = Arc::new(Semaphore::new(parallel));
        let mut tasks: JoinSet<LabResult<()>> = JoinSet::new();

        for file in self.files.files.iter().cloned() {
            let path = self.get_write_path(&file)?;

            let semaphore = semaphore.clone();
            let factory = self.factory.clone();
            let dir = self.files.dir.clone();
            let node_id = self.node_id;
            let chunk_size = self.chunk_size;

            tasks.spawn(async move {
                let _permit = semaphore
                    .acquire_owned()
                    .await
                    .map_err(|e| LabError::other(format!("Snapshot download cancelled: {}", e)))?;

                let writer = FileWriter::from_file(&path, chunk_size)?;
                let client = factory.create_client(node_id).await?;
                let client = SnapshotClient::new(dir, file, client);

                Self::download_file(client, 0, writer).await
            });
        }

        let mut failure: Option<LabError> = None;
        while let Some(joined) = tasks.join_next().await {
            let err = match joined {
                Ok(Ok(())) => continue,
                Ok(Err(e)) => e,
                Err(e) => LabError::from(e),
            };

            tasks.abort_all();
            if failure.is_none() {
                failure = Some(err);
            }
        }

        match failure {
            Some(e) => Err(e),
            None => {
                info!(
                    "Snapshot {} download complete, files {}, cost {} ms",
                    self.files.dir,
                    total,
                    spend.used_ms()
                );
                Ok(())
            }
        }
    }

    pub async fn download_file(
        client: SnapshotClient,
        offset: u64,
        mut writer: FileWriter,
    ) -> LabResult<()> {
        let mut seq_id = 0;
        let spend = TimeSpent::new();

        let _ = client.open_file(seq_id, offset).await?;
        seq_id += 1;
        loop {
            if writer.write_len() > client.file_len() {
                return err_box!(
                    "Snapshot file {} abnormal read length, expected {}, actual {}",
                    client.file_path(),
                    client.file_len(),
                    writer.write_len()
                );
            }

            let msg = client.read_data(seq_id).await?;
            seq_id += 1;

            // Check whether the read is finished.
            if msg.header_len() > 0 {
                let header: SnapshotDownloadResponseProto = msg.parse_header()?;
                if header.is_last {
                    let receiver_checksum = writer.checksum();
                    let sender_checksum = header.checksum;
                    if writer.write_len() != client.file_len() {
                        error!(
                            "receiver snapshot file {} length mismatch! \
                            written_len: {}, expected_len: {}, \
                            receiver_checksum: {}, sender_checksum: {}",
                            client.file_path(),
                            writer.write_len(),
                            client.file_len(),
                            receiver_checksum,
                            sender_checksum
                        );
                        return err_box!(
                            "Snapshot file {}, length verification failed, \
                            written_len: {}, expected_len: {}",
                            client.file_path(),
                            writer.write_len(),
                            client.file_len()
                        );
                    }
                    if sender_checksum != receiver_checksum {
                        error!(
                            "receiver snapshot file {} checksum mismatch! \
                            receiver_checksum: {}, sender_checksum: {}, \
                            written_len: {}, expected_len: {}",
                            client.file_path(),
                            receiver_checksum,
                            sender_checksum,
                            writer.write_len(),
                            client.file_len()
                        );
                        return err_box!(
                            "Snapshot file {}, checksum verification failed, \
                            receiver_checksum: {}, sender_checksum: {}",
                            client.file_path(),
                            receiver_checksum,
                            sender_checksum
                        );
                    }
                    debug!(
                        "receiver snapshot file {} checksum verified, checksum: {}",
                        client.file_path(),
                        receiver_checksum
                    );
                    break;
                } else {
                    return err_box!("Status Error");
                }
            }

            // Data is written to the file.
            match msg.data {
                DataSlice::Buffer(buf) => writer.write_chunk(&buf[..])?,
                _ => return err_box!("Unsupported data transfer method"),
            }
        }

        info!(
            "Snapshot file {} from {} download complete, len {}, cost {} ms",
            client.file_path(),
            client.remote_addr(),
            ByteUnit::new(client.file_len()),
            spend.used_ms()
        );

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::DownloadJob;

    #[test]
    fn effective_parallel_is_bounded_by_the_file_count() {
        assert_eq!(DownloadJob::effective_parallel(8, 3), 3);
        assert_eq!(DownloadJob::effective_parallel(8, 100), 8);
    }

    #[test]
    fn effective_parallel_never_drops_to_zero() {
        // A zero would create an empty semaphore and block every transfer.
        assert_eq!(DownloadJob::effective_parallel(0, 4), 1);
        assert_eq!(DownloadJob::effective_parallel(8, 0), 1);
    }
}
