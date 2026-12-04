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

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use openraft_core::entry::EntryPayload;
use openraft_core::entry::RaftEntry;
use openraft_core::type_config::alias::LeaderIdOf;
use openraft_core::type_config::alias::MembershipOf;
use openraft_core::type_config::alias::PayloadOf;
use openraft_core::type_config::alias::StoredMembershipOf;
use openraft_core::vote::RaftLeaderId;

use crate::codec::{
    ApplyStateProto, EntryPayloadProto, EntryProto, LeaderIdProto, LogIdProto, MembershipConfig,
    MembershipNode, MembershipProto, SnapshotDataProto, SnapshotFileInfoProto,
    SnapshotFileListProto, SnapshotProto, StoredMembershipProto,
};
use crate::types::ApplyState;
use crate::types::LabCommand;
use crate::types::LabNode;
use crate::types::SnapshotData;
use crate::types::SnapshotFileInfo;
use crate::types::SnapshotFileList;
use crate::types::StoredSnapshot;
use crate::{Config, Entry, LabError, LabResult, LogId};

pub struct ProtoUtils;

impl ProtoUtils {
    pub fn leader_id_to_proto(leader_id: &LeaderIdOf<Config>) -> LeaderIdProto {
        LeaderIdProto {
            term: leader_id.term,
            node_id: leader_id.node_id,
        }
    }

    pub fn leader_id_from_proto(proto: LeaderIdProto) -> LeaderIdOf<Config> {
        <LeaderIdOf<Config> as RaftLeaderId>::new(proto.term, proto.node_id)
    }

    pub fn log_id_to_proto(log_id: &LogId) -> LogIdProto {
        LogIdProto {
            leader_id: Some(Self::leader_id_to_proto(&log_id.leader_id)),
            index: log_id.index,
        }
    }

    pub fn log_id_from_proto(proto: LogIdProto) -> LabResult<LogId> {
        let leader_id = proto
            .leader_id
            .ok_or_else(|| LabError::invalid("log id has no leader id"))?;
        Ok(LogId::new(
            Self::leader_id_from_proto(leader_id),
            proto.index,
        ))
    }

    pub fn entry_to_proto(entry: &Entry) -> EntryProto {
        let (payload_kind, normal, membership) = match &entry.payload {
            EntryPayload::Blank => (EntryPayloadProto::Blank, Vec::new(), None),
            EntryPayload::Normal(command) => {
                (EntryPayloadProto::Normal, command.as_bytes().to_vec(), None)
            }
            EntryPayload::Membership(membership) => (
                EntryPayloadProto::Membership,
                Vec::new(),
                Some(Self::membership_to_proto(membership)),
            ),
        };

        EntryProto {
            log_id: Some(Self::log_id_to_proto(&entry.log_id)),
            payload_kind: payload_kind as i32,
            normal,
            membership,
        }
    }

    pub fn entry_from_proto(proto: EntryProto) -> LabResult<Entry> {
        let log_id = proto
            .log_id
            .ok_or_else(|| LabError::invalid("entry has no log id"))?;
        let log_id = Self::log_id_from_proto(log_id)?;

        let payload_kind = EntryPayloadProto::from_i32(proto.payload_kind).ok_or_else(|| {
            LabError::invalid(format!(
                "unknown entry payload kind: {}",
                proto.payload_kind
            ))
        })?;

        let payload: PayloadOf<Config> = match payload_kind {
            EntryPayloadProto::Blank => {
                if !proto.normal.is_empty() || proto.membership.is_some() {
                    return Err(LabError::invalid("blank entry carries a payload"));
                }
                EntryPayload::Blank
            }
            EntryPayloadProto::Normal => {
                if proto.membership.is_some() {
                    return Err(LabError::invalid("normal entry carries a membership"));
                }
                EntryPayload::Normal(LabCommand::new(proto.normal))
            }
            EntryPayloadProto::Membership => {
                if !proto.normal.is_empty() {
                    return Err(LabError::invalid("membership entry carries a command"));
                }
                let membership = proto
                    .membership
                    .ok_or_else(|| LabError::invalid("membership entry has no membership"))?;
                EntryPayload::Membership(Self::membership_from_proto(membership)?)
            }
            EntryPayloadProto::Unknown => {
                return Err(LabError::invalid("entry payload kind is unset"))
            }
        };

        Ok(<Entry as RaftEntry>::new(log_id, payload))
    }

    pub fn membership_to_proto(membership: &MembershipOf<Config>) -> MembershipProto {
        let configs = membership
            .get_joint_config()
            .iter()
            .map(|config| MembershipConfig {
                node_ids: config.iter().copied().collect(),
            })
            .collect();

        let nodes = membership
            .nodes()
            .map(|(node_id, node)| MembershipNode {
                node_id: *node_id,
                hostname: node.hostname.clone(),
                port: node.port,
            })
            .collect();

        MembershipProto { configs, nodes }
    }

    pub fn membership_from_proto(proto: MembershipProto) -> LabResult<MembershipOf<Config>> {
        let configs: Vec<BTreeSet<u64>> = proto
            .configs
            .into_iter()
            .map(|config| config.node_ids.into_iter().collect())
            .collect();

        let mut nodes: BTreeMap<u64, LabNode> = BTreeMap::new();
        for node in proto.nodes {
            if nodes.contains_key(&node.node_id) {
                return Err(LabError::invalid(format!(
                    "duplicate membership node id: {}",
                    node.node_id
                )));
            }
            nodes.insert(node.node_id, LabNode::new(node.hostname, node.port));
        }

        MembershipOf::<Config>::new(configs, nodes)
            .map_err(|e| LabError::invalid(format!("invalid membership: {e:?}")))
    }

    pub fn stored_membership_to_proto(
        stored: &StoredMembershipOf<Config>,
    ) -> StoredMembershipProto {
        StoredMembershipProto {
            log_id: stored.log_id().as_ref().map(Self::log_id_to_proto),
            membership: Some(Self::membership_to_proto(stored.membership())),
        }
    }

    pub fn stored_membership_from_proto(
        proto: StoredMembershipProto,
    ) -> LabResult<StoredMembershipOf<Config>> {
        let log_id = proto.log_id.map(Self::log_id_from_proto).transpose()?;
        let membership = proto
            .membership
            .ok_or_else(|| LabError::invalid("stored membership has no membership"))?;
        let membership = Self::membership_from_proto(membership)?;
        Ok(StoredMembershipOf::<Config>::new(log_id, membership))
    }

    pub fn apply_state_to_proto(apply_state: &ApplyState) -> ApplyStateProto {
        ApplyStateProto {
            applied: apply_state.applied.as_ref().map(Self::log_id_to_proto),
            ufs_applied: apply_state.ufs_applied.as_ref().map(Self::log_id_to_proto),
        }
    }

    pub fn apply_state_from_proto(proto: ApplyStateProto) -> LabResult<ApplyState> {
        Ok(ApplyState {
            applied: proto.applied.map(Self::log_id_from_proto).transpose()?,
            ufs_applied: proto.ufs_applied.map(Self::log_id_from_proto).transpose()?,
        })
    }

    pub fn snapshot_file_info_to_proto(info: &SnapshotFileInfo) -> SnapshotFileInfoProto {
        SnapshotFileInfoProto {
            path: info.path.clone(),
            mtime: info.mtime,
            ctime: info.ctime,
            len: info.len,
            checksum: info.checksum,
        }
    }

    pub fn snapshot_file_info_from_proto(proto: SnapshotFileInfoProto) -> SnapshotFileInfo {
        SnapshotFileInfo {
            path: proto.path,
            mtime: proto.mtime,
            ctime: proto.ctime,
            len: proto.len,
            checksum: proto.checksum,
        }
    }

    pub fn snapshot_file_list_to_proto(list: &SnapshotFileList) -> SnapshotFileListProto {
        SnapshotFileListProto {
            dir: list.dir.clone(),
            files: list
                .files
                .iter()
                .map(Self::snapshot_file_info_to_proto)
                .collect(),
        }
    }

    pub fn snapshot_file_list_from_proto(proto: SnapshotFileListProto) -> SnapshotFileList {
        SnapshotFileList {
            dir: proto.dir,
            files: proto
                .files
                .into_iter()
                .map(Self::snapshot_file_info_from_proto)
                .collect(),
        }
    }

    pub fn snapshot_data_to_proto(data: &SnapshotData) -> SnapshotDataProto {
        SnapshotDataProto {
            node_id: data.node_id,
            create_time: data.create_time,
            files_data: Some(Self::snapshot_file_list_to_proto(&data.files_data)),
            apply_state: Some(Self::apply_state_to_proto(&data.apply_state)),
        }
    }

    pub fn snapshot_data_from_proto(proto: SnapshotDataProto) -> LabResult<SnapshotData> {
        let apply_state = proto
            .apply_state
            .ok_or_else(|| LabError::invalid("snapshot has no apply state"))?;
        let files_data = proto
            .files_data
            .ok_or_else(|| LabError::invalid("snapshot has no file list"))?;
        Ok(SnapshotData {
            node_id: proto.node_id,
            create_time: proto.create_time,
            files_data: Self::snapshot_file_list_from_proto(files_data),
            apply_state: Self::apply_state_from_proto(apply_state)?,
        })
    }

    pub fn snapshot_to_proto(snapshot: &StoredSnapshot) -> SnapshotProto {
        SnapshotProto {
            last_membership: Some(Self::stored_membership_to_proto(
                &snapshot.last_membership,
            )),
            data: Some(Self::snapshot_data_to_proto(&snapshot.data)),
        }
    }

    pub fn snapshot_from_proto(proto: SnapshotProto) -> LabResult<StoredSnapshot> {
        let last_membership = proto
            .last_membership
            .ok_or_else(|| LabError::invalid("snapshot has no last membership"))?;
        let data = proto
            .data
            .ok_or_else(|| LabError::invalid("snapshot has no data"))?;
        Ok(StoredSnapshot {
            last_membership: Self::stored_membership_from_proto(last_membership)?,
            data: Self::snapshot_data_from_proto(data)?
        })
    }
}
