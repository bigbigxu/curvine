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

use openraft_core::type_config::alias::{EntryOf, LogIdOf, VoteOf};

/// The exact openraft this crate is built against. A state machine living in
/// another crate implements these traits through this re-export, so both sides
/// can never resolve two different openraft versions.
pub use openraft_core;

pub mod codec;
pub mod log;
pub mod rpc;
pub mod snapshot;
pub mod state_machine;

mod raft_node;
pub use raft_node::RaftNode;

mod lab_error;
pub use lab_error::LabError;

mod types;
pub use types::*;

mod proto_utils;
pub use self::proto_utils::ProtoUtils;

mod raft_utils;
pub use raft_utils::RaftUtils;

mod lab_group;
pub use lab_group::LabGroup;

mod conf;
pub use conf::JournalConfExt;

pub type LabResult<T> = Result<T, LabError>;
pub type IoResult<T> = Result<T, std::io::Error>;

pub type Config = LabTypeConfig;
pub type Entry = EntryOf<Config>;
pub type LogId = LogIdOf<Config>;
pub type Vote = VoteOf<Config>;

pub type LabRaft<SM> = openraft_core::Raft<Config, SM>;
