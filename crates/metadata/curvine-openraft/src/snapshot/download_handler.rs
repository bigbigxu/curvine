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

use std::path::{Component, Path};

use curvine_core_error::{err_box, try_option_mut};
use curvine_io::DataSlice;
use curvine_rpc::message::{Builder, Message, RequestStatus};
use log::{debug, error};

use crate::codec::{SnapshotDownloadRequestProto, SnapshotDownloadResponseProto};
use crate::snapshot::FileReader;
use crate::{LabError, LabResult};

pub struct SnapshotDownloadHandler {
    reader: Option<FileReader>,
    chunk_size: usize,
}

impl SnapshotDownloadHandler {
    pub fn new(chunk_size: usize) -> Self {
        Self {
            reader: None,
            chunk_size,
        }
    }

    pub fn open(&mut self, msg: &Message) -> LabResult<Message> {
        if self.reader.is_some() {
            return err_box!("The reader has been initialized");
        }

        let req = msg.parse_header::<SnapshotDownloadRequestProto>()?;
        let file = req
            .snapshot_file
            .as_ref()
            .ok_or_else(|| LabError::invalid("snapshot download request has no file"))?;
        let path = Self::snapshot_file_path(&req.dir, &file.path)?;
        let reader = FileReader::from_file(&path, req.offset, self.chunk_size)?;
        if (reader.len() as u64) > file.len {
            return err_box!(
                "Snapshot file {} has an abnormal length, expected {}, actual {}",
                path,
                file.len,
                reader.len()
            );
        }

        debug!(
            "sender opening snapshot file for transfer: {}, len: {}",
            path,
            reader.len()
        );

        self.reader = Some(reader);
        let rep = Builder::success(msg)
            .proto_header(SnapshotDownloadResponseProto::default())
            .build();
        Ok(rep)
    }

    pub fn read_chunk(&mut self, req: &Message) -> LabResult<Message> {
        let reader = try_option_mut!(self.reader);
        let builder = if !reader.has_remaining() {
            let checksum = reader.checksum();
            debug!(
                "sender snapshot file transfer complete, checksum: {}, len: {}",
                checksum,
                reader.len()
            );
            let header = SnapshotDownloadResponseProto {
                is_last: true,
                checksum,
            };
            let _ = self.reader.take();
            Builder::success(req).proto_header(header)
        } else {
            let chunk = reader.read_chunk()?;
            Builder::success(req).data(DataSlice::Buffer(chunk))
        };

        Ok(builder.build())
    }

    pub fn complete(&mut self, msg: &Message) -> LabResult<Message> {
        let _ = self.reader.take();
        Ok(msg.success())
    }

    pub fn handle(&mut self, msg: &Message) -> LabResult<Message> {
        let res = match msg.request_status() {
            RequestStatus::Open => self.open(msg),

            RequestStatus::Running => self.read_chunk(msg),

            RequestStatus::Complete => self.complete(msg),

            _ => err_box!("Unsupported request type"),
        };

        match res {
            Err(e) => {
                error!("handler error: {}", e);
                Ok(msg.error_ext(&e))
            }

            ok => Ok(ok?),
        }
    }

    /// `dir` and `path` come from the peer, so a `..` component could escape
    /// the snapshot directory being served.
    fn snapshot_file_path(dir: &str, path: &str) -> LabResult<String> {
        let path = Path::new(dir).join(path);
        if path
            .components()
            .any(|component| matches!(component, Component::ParentDir))
        {
            return err_box!("snapshot file path escapes its directory: {}", path.display());
        }
        Ok(path.display().to_string())
    }
}
