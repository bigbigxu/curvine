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

use openraft_core::type_config::alias::StoredMembershipOf;
use openraft_core::vote::RaftVote;
use prost::Message;

use crate::proto_utils::ProtoUtils;
use crate::{Config, Entry, LabError, LabResult, LogId, StoredSnapshot, Vote};

include!(concat!(env!("OUT_DIR"), "/protos/openraft_lab.rs"));

pub trait LabCodec: Sized {
    fn encode(&self) -> Vec<u8>;

    fn decode(bytes: &[u8]) -> LabResult<Self>;
}

impl LabCodec for LogId {
    fn encode(&self) -> Vec<u8> {
        ProtoUtils::log_id_to_proto(self).encode_to_vec()
    }

    fn decode(bytes: &[u8]) -> LabResult<Self> {
        let proto = LogIdProto::decode(bytes)?;
        ProtoUtils::log_id_from_proto(proto)
    }
}

impl LabCodec for Vote {
    fn encode(&self) -> Vec<u8> {
        VoteProto {
            leader_id: Some(ProtoUtils::leader_id_to_proto(&self.leader_id)),
            committed: self.committed,
        }
        .encode_to_vec()
    }

    fn decode(bytes: &[u8]) -> LabResult<Self> {
        let proto = VoteProto::decode(bytes)?;
        let leader_id = proto
            .leader_id
            .ok_or_else(|| LabError::invalid("vote has no leader id"))?;
        Ok(<Vote as RaftVote>::from_leader_id(
            ProtoUtils::leader_id_from_proto(leader_id),
            proto.committed,
        ))
    }
}

impl LabCodec for Entry {
    fn encode(&self) -> Vec<u8> {
        ProtoUtils::entry_to_proto(self).encode_to_vec()
    }

    fn decode(bytes: &[u8]) -> LabResult<Self> {
        let proto = EntryProto::decode(bytes)?;
        ProtoUtils::entry_from_proto(proto)
    }
}

impl LabCodec for StoredSnapshot {
    fn encode(&self) -> Vec<u8> {
        ProtoUtils::snapshot_to_proto(self).encode_to_vec()
    }

    fn decode(bytes: &[u8]) -> LabResult<Self> {
        ProtoUtils::snapshot_from_proto(SnapshotProto::decode(bytes)?)
    }
}

impl LabCodec for StoredMembershipOf<Config> {
    fn encode(&self) -> Vec<u8> {
        ProtoUtils::stored_membership_to_proto(self).encode_to_vec()
    }

    fn decode(bytes: &[u8]) -> LabResult<Self> {
        ProtoUtils::stored_membership_from_proto(StoredMembershipProto::decode(bytes)?)
    }
}
