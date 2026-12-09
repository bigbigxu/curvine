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

use std::future::Future;
use crate::snapshot::SnapshotClientFactory;
use crate::{Config, LabError, LabGroup, LabNode, LabResult, SnapshotData};
use curvine_net::net::NodeAddr;
use curvine_rpc::client::{ClientConf, ClusterConnector};
use curvine_runtime::runtime::Runtime;
use std::sync::Arc;
use futures::future::Either;
use log::warn;
use openraft_core::error::{RPCError, ReplicationClosed, StreamingError};
use openraft_core::network::RPCOption;
use openraft_core::{OptionalSend, RaftNetworkFactory, RaftNetworkV2};
use openraft_core::raft::{AppendEntriesRequest, AppendError, AppendResult, SnapshotResponse, StreamAppendResult, TransferLeaderRequest, TransferLeaderResponse, VoteRequest, VoteResponse};
use openraft_core::type_config::alias::{SnapshotOf, VoteOf};
use curvine_core_error::err_box;
use curvine_rpc::message::Builder;
use crate::codec::{FullSnapshot, LabCodec};
use crate::rpc::RaftCode;

pub struct RaftClient {
    pub connector: Arc<ClusterConnector>,
    target: u64,
}

impl RaftClient {
    async fn call<Rq, Rep>(
        &self,
        code: RaftCode,
        req: &Rq,
        option: RPCOption,
    ) -> LabResult<Rep>
    where
        Rq: LabCodec,
        Rep: LabCodec,
    {
        let header = req.encode()?;
        let msg = Builder::new_rpc(code).header(header).build();

        let ttl = option.soft_ttl();
        let result = if ttl.is_zero() {
            self.connector.timeout_rpc::<LabError>(self.target, msg).await
        } else {
            self.connector
                .timeout_rpc_with_timeout::<LabError>(self.target, msg, ttl)
                .await
        };
        let response = result.map_err(|(_, e)| e)?;

        let Some(header) = response.header else {
            return err_box!("raft rpc response header is missing");
        };
        Rep::decode(&header)
    }
}

impl RaftNetworkV2<Config> for RaftClient {
    type SnapshotData = SnapshotData;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<Config>,
        option: RPCOption,
    ) -> Result<AppendResult<Config>, RPCError<Config>> {
        let result: StreamAppendResult<Config> = self
            .call(RaftCode::AppendEntries, &rpc, option)
            .await
            .map_err(|e| e.into_rpc_error(self.target))?;
        Ok(result.map_err(AppendError::from))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<Config>,
        option: RPCOption,
    ) -> Result<VoteResponse<Config>, RPCError<Config>> {
        self.call(RaftCode::Vote, &rpc, option)
            .await
            .map_err(|e| e.into_rpc_error(self.target))
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<Config>,
        option: RPCOption,
    ) -> Result<VoteResponse<Config>, RPCError<Config>> {
        self.call(RaftCode::PreVote, &rpc, option)
            .await
            .map_err(|e| e.into_rpc_error(self.target))
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<Config>,
        snapshot: SnapshotOf<Config, SnapshotData>,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<Config>, StreamingError<Config>> {
        let req = FullSnapshot { vote, snapshot };
        let call = std::pin::pin!(self.call(RaftCode::FullSnapshot, &req, option));
        let cancel = std::pin::pin!(cancel);

        match futures::future::select(call, cancel).await {
            Either::Left((result, _)) => {
                result.map_err(|e| e.into_streaming_error(self.target))
            }
            Either::Right((closed, _)) => Err(StreamingError::Closed(closed)),
        }
    }

    async fn transfer_leader(
        &mut self,
        req: TransferLeaderRequest<Config>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<Config>, RPCError<Config>> {
        self.call(RaftCode::TransferLeader, &req, option)
            .await
            .map_err(|e| e.into_rpc_error(self.target))
    }
}

#[derive(Clone)]
pub struct RaftClientFactory {
    connector: Arc<ClusterConnector>,
}

impl RaftClientFactory {
    pub fn new(rt: Arc<Runtime>, conf: ClientConf, group: LabGroup) -> LabResult<Self> {
        let connector = Arc::new(ClusterConnector::with_rt(conf, rt.clone()));
        for (id, addr) in group.nodes().iter() {
            let node_addr = NodeAddr::new(*id, &addr.hostname, addr.port as u16);
            connector.add_node(node_addr)?;
        }

        Ok(RaftClientFactory { connector })
    }

    /// Connections used by the receiving side to pull snapshot files.
    pub fn snapshot_client_factory(&self) -> SnapshotClientFactory {
        SnapshotClientFactory::new(self.connector.clone())
    }
}

impl RaftNetworkFactory<Config> for RaftClientFactory {
    type Network = RaftClient;

    async fn new_client(&mut self, target: u64, node: &LabNode) -> RaftClient {
        let peer = NodeAddr::new(target, node.hostname.clone(), node.port as u16);
        if let Err(e) = self.connector.add_node(peer) {
            warn!("raft node {target} address {} is rejected: {e}", node);
        }

        RaftClient {
            connector: self.connector.clone(),
            target,
        }
    }
}

