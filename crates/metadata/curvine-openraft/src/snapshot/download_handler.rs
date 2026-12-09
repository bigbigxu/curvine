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

use curvine_core_error::{err_box, try_option_mut};
use curvine_io::DataSlice;
use curvine_rpc::message::{Builder, Message, RequestStatus};
use log::{debug, error};

use crate::codec::{SnapshotDownloadRequestProto, SnapshotDownloadResponseProto};
use crate::snapshot::FileReader;
use crate::{LabResult, ProtoUtils, RaftUtils};

pub struct SnapshotDownloadHandler {
    reader: Option<FileReader>,
    chunk_size: usize,
    next_seq: i32,
}

impl SnapshotDownloadHandler {
    /// One handler serves one connection, so it also tracks the chunk
    /// sequence: a retried or duplicated read would desynchronize the
    /// additive checksum silently.
    pub fn new(chunk_size: usize) -> Self {
        Self {
            reader: None,
            chunk_size,
            next_seq: 0,
        }
    }

    pub fn open(&mut self, msg: &Message) -> LabResult<Message> {
        if self.reader.is_some() {
            return err_box!("The reader has been initialized");
        }
        Self::expect_seq(msg, 0)?;

        let req = msg.parse_header::<SnapshotDownloadRequestProto>()?;
        let Some(file) = req.snapshot_file.as_ref() else {
            return err_box!("snapshot download request has no file");
        };
        let file = ProtoUtils::snapshot_file_info_from_proto(file.clone());
        file.check_file(&req.dir)?;
        let path = RaftUtils::snapshot_file_path(&req.dir, &file.path)?;
        let reader = FileReader::from_file(&path, req.offset, self.chunk_size)?;

        debug!(
            "sender opening snapshot file for transfer: {}, len: {}, offset: {}",
            path,
            reader.len(),
            req.offset
        );

        self.reader = Some(reader);
        self.next_seq = 1;
        let rep = Builder::success(msg)
            .proto_header(SnapshotDownloadResponseProto::default())
            .build();
        Ok(rep)
    }

    pub fn read_chunk(&mut self, req: &Message) -> LabResult<Message> {
        Self::expect_seq(req, self.next_seq)?;
        self.next_seq += 1;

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

    pub fn handle(&mut self, msg: &Message) -> LabResult<Message> {
        let res = match msg.request_status() {
            RequestStatus::Open => self.open(msg),

            RequestStatus::Running => self.read_chunk(msg),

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

    fn expect_seq(msg: &Message, expected: i32) -> LabResult<()> {
        if msg.seq_id() != expected {
            return err_box!(
                "out-of-order snapshot request: seq {}, expected {}",
                msg.seq_id(),
                expected
            );
        }
        Ok(())
    }
}
