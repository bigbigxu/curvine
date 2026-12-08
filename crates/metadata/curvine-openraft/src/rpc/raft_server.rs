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

use crate::codec::{FullSnapshot, LabCodec};
use crate::rpc::RaftCode;
use crate::{Config, LabError, LabRaft, LabResult, SnapshotData};
use curvine_core_error::{err_box, err_ext};
use curvine_net::net::ConnState;
use curvine_rpc::handler::{HandlerService, LimitConf, MessageHandler};
use curvine_rpc::message::Message;
use curvine_rpc::server::{RpcServer, ServerConf, ServerStateListener};
use openraft_core::raft::{
    AppendEntriesRequest, StreamAppendError, StreamAppendResult, TransferLeaderRequest, VoteRequest,
};
use openraft_core::storage::RaftStateMachine;

pub struct RaftServer<SM: RaftStateMachine<Config, SnapshotData = SnapshotData>> {
    server: RpcServer<RaftService<SM>>,
}

impl<SM: RaftStateMachine<Config, SnapshotData = SnapshotData>> RaftServer<SM> {
    pub fn new(raft: LabRaft<SM>, rpc_conf: ServerConf, limit: LimitConf) -> Self {
        let service = RaftService {
            raft,
            limit,
        };
        Self {
            server: RpcServer::new(rpc_conf, service),
        }
    }

    pub fn start(self) -> ServerStateListener {
        RpcServer::run_server(self.server)
    }
}

pub struct RaftService<SM: RaftStateMachine<Config, SnapshotData = SnapshotData>> {
    raft: LabRaft<SM>,
    limit: LimitConf,
}

impl<SM: RaftStateMachine<Config, SnapshotData = SnapshotData>> HandlerService for RaftService<SM> {
    type Item = RaftHandler<SM>;

    fn get_message_handler(&self, _: Option<ConnState>) -> Self::Item {
        RaftHandler {
            raft: self.raft.clone(),
        }
    }

    fn is_stream(&self) -> bool {
        false
    }

    fn get_limit(&self) -> LimitConf {
        self.limit.clone()
    }
}

pub struct RaftHandler<SM: RaftStateMachine<Config, SnapshotData = SnapshotData>> {
    raft: LabRaft<SM>,
}

impl<SM: RaftStateMachine<Config, SnapshotData = SnapshotData>> MessageHandler for RaftHandler<SM> {
    type Error = LabError;

    fn is_sync(&self, _: &Message) -> bool {
        false
    }

    fn handle(&self, msg: &Message) -> LabResult<Message> {
        err_ext!(LabError::invalid(format!(
            "raft rpc {:?} must be handled asynchronously",
            RaftCode::from(msg.code())
        )))
    }

    async fn async_handle(&self, msg: Message) -> LabResult<Message> {
        let code = RaftCode::from(msg.code());
        let raft = &self.raft;

        let Some(header) = &msg.header else {
            return err_box!("missing message header")
        };

        let payload = match code {
            RaftCode::AppendEntries => {
                let req = AppendEntriesRequest::<Config>::decode(header)?;
                let result = raft.append_entries(req).await?;
                let result: StreamAppendResult<Config> = result.map_err(StreamAppendError::from);
                result.encode()?
            }

            RaftCode::Vote => {
                let req = VoteRequest::<Config>::decode(header)?;
                raft.vote(req).await?.encode()?
            }

            RaftCode::PreVote => {
                let req = VoteRequest::<Config>::decode(header)?;
                raft.pre_vote(req).await?.encode()?
            }

            RaftCode::FullSnapshot => {
                let req = FullSnapshot::decode(header)?;
                raft.install_full_snapshot(req.vote, req.snapshot)
                    .await?
                    .encode()?
            }

            RaftCode::TransferLeader => {
                let req = TransferLeaderRequest::<Config>::decode(header)?;
                raft.handle_transfer_leader(req).await?.encode()?
            }

            RaftCode::Unknown => {
                return err_ext!(LabError::invalid(format!(
                    "unsupported raft rpc code {}",
                    msg.code()
                )))
            }
        };

        Ok(msg.success_with_header(payload))
    }
}
