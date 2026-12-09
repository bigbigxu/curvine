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

use std::fmt;
use std::path::Path;

use crate::{LabResult, LogId};
use curvine_runtime::common::{FileUtils, LocalTime};
use openraft_core::type_config::alias::SnapshotMetaOf;
use openraft_core::type_config::alias::StoredMembershipOf;
use serde::Deserialize;
use serde::Serialize;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LabNode {
    pub hostname: String,
    pub port: u32,
}

impl LabNode {
    pub fn new(hostname: impl Into<String>, port: u32) -> Self {
        Self {
            hostname: hostname.into(),
            port,
        }
    }
}

impl fmt::Display for LabNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.hostname, self.port)
    }
}

/// Opaque replicated payload.
///
/// The journal envelope does not interpret the bytes: the state machine
/// decodes them, the same way `curvine-raft` only sees a `data` byte slice.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LabCommand(Vec<u8>);

impl LabCommand {
    pub fn new(bytes: impl Into<Vec<u8>>) -> Self {
        Self(bytes.into())
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl fmt::Display for LabCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} bytes", self.0.len())
    }
}

/// Outcome of applying one replicated payload.
///
/// Mirrors the only thing the journal path reports back: success, or an error
/// the business layer wants the client to see.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum LabResponse {
    #[default]
    Applied,
    Rejected(String),
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ApplyState {
    pub applied: Option<LogId>,
    pub ufs_applied: Option<LogId>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SnapshotFileInfo {
    pub path: String,
    pub mtime: u64,
    pub ctime: u64,
    pub len: u64,
    pub checksum: u64,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SnapshotFileList {
    pub dir: String,
    pub files: Vec<SnapshotFileInfo>,
}

impl SnapshotFileList {
    /// Enumerates a checkpoint directory.
    ///
    /// The recorded length is what a remote member verifies each downloaded
    /// file against; `checksum` is produced by the transfer itself, not here.
    pub fn scan(dir: impl AsRef<str>) -> LabResult<Self> {
        let dir = dir.as_ref();
        let mut files = Vec::new();
        for path in FileUtils::list_files(dir, false)? {
            let meta = FileUtils::metadata(Path::new(dir).join(&path))?;
            files.push(SnapshotFileInfo {
                path,
                mtime: FileUtils::mtime(&meta).unwrap_or(0),
                ctime: FileUtils::ctime(&meta).unwrap_or(0),
                len: meta.len(),
                checksum: 0,
            });
        }

        Ok(Self {
            dir: dir.to_string(),
            files,
        })
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SnapshotData {
    pub node_id: u64,
    pub create_time: u64,
    pub files_data: SnapshotFileList,
    pub apply_state: ApplyState,
}

impl SnapshotData {
    pub fn with_dir(node_id: u64, dir: String, apply_state: ApplyState) -> Self {
        Self {
            node_id,
            create_time: LocalTime::mills(),
            files_data: SnapshotFileList { dir, files: vec![] },
            apply_state,
        }
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct StoredSnapshot {
    pub last_membership: StoredMembershipOf<LabTypeConfig>,
    pub data: SnapshotData,
}

impl StoredSnapshot {
    pub fn meta(&self) -> SnapshotMetaOf<LabTypeConfig> {
        SnapshotMetaOf::<LabTypeConfig> {
            last_log_id: self.data.apply_state.applied,
            last_membership: self.last_membership.clone(),
        }
    }

    pub fn index(&self) -> u64 {
        self.data.apply_state.applied.map(|x| x.index).unwrap_or(0)
    }
}

openraft_core::declare_raft_types!(
    pub LabTypeConfig:
        D = LabCommand,
        R = LabResponse,
        Node = LabNode,
);

#[cfg(test)]
mod tests {
    use super::*;
    use openraft_core::RaftTypeConfig;

    fn assert_lab_config<C>()
    where
        C: RaftTypeConfig<D = LabCommand, R = LabResponse, Node = LabNode>,
    {
    }

    #[test]
    fn type_config_uses_lab_types() {
        assert_lab_config::<LabTypeConfig>();
    }

    #[test]
    fn command_round_trip_preserves_bytes() {
        let command = LabCommand::new(vec![1, 2, 3]);

        let encoded = bincode::serialize(&command).unwrap();
        let decoded: LabCommand = bincode::deserialize(&encoded).unwrap();

        assert_eq!(decoded, command);
        assert_eq!(decoded.as_bytes(), &[1, 2, 3]);
    }

    #[test]
    fn response_round_trip() {
        let responses = [
            LabResponse::Applied,
            LabResponse::Rejected("bad payload".to_string()),
        ];

        for response in responses {
            let encoded = bincode::serialize(&response).unwrap();
            let decoded: LabResponse = bincode::deserialize(&encoded).unwrap();

            assert_eq!(decoded, response);
        }
    }

    #[test]
    fn node_display_is_address() {
        let node = LabNode::new("127.0.0.1", 9000);

        assert_eq!(node.to_string(), "127.0.0.1:9000");
    }

    #[test]
    fn scan_records_every_checkpoint_file() {
        let dir = curvine_runtime::common::Utils::test_sub_dir(format!(
            "openraft-scan-{}",
            curvine_runtime::common::Utils::rand_id()
        ));
        std::fs::write(Path::new(&dir).join("CURRENT"), b"MANIFEST-000001\n").unwrap();
        std::fs::write(Path::new(&dir).join("000005.sst"), b"sst").unwrap();

        let list = SnapshotFileList::scan(&dir).unwrap();

        assert_eq!(list.dir, dir);
        let mut files = list.files;
        files.sort_by(|a, b| a.path.cmp(&b.path));
        assert_eq!(files.len(), 2);
        assert_eq!(files[0].path, "000005.sst");
        assert_eq!(files[0].len, 3);
        assert_eq!(files[1].path, "CURRENT");
        assert_eq!(files[1].len, 16);
    }
}
