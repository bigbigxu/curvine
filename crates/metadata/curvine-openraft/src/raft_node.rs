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
use std::sync::Arc;

use curvine_config::JournalConf;
use openraft_core::async_runtime::WatchReceiver;
use openraft_core::base::BoxFuture;
use openraft_core::network::NetSnapshot;
use openraft_core::storage::RaftStateMachine;
use openraft_core::{OptionalSend, RaftMetrics, RaftNetworkFactory};

use crate::conf::JournalConfExt;
use crate::log::LogStore;
use crate::state_machine::{KvCommand, StateMachine};
use crate::{Config, LabError, LabNode, LabResponse, LabResult, LabRaft};

/// A Raft node assembled from a log store, a state machine and a network.
///
/// [`openraft_core::Raft::build`] recovers the initial state but starts no
/// task; call [`Self::run`] once the rest of the server can answer RPCs.
pub struct RaftNode<LS, SM>
where
    LS: LogStore,
    SM: StateMachine<LS>,
{
    id: u64,
    raft: LabRaft<SM>,
    log_store: LS,
}

impl<LS, SM> RaftNode<LS, SM>
where
    LS: LogStore,
    SM: StateMachine<LS>,
{
    pub async fn build<N>(
        id: u64,
        conf: &JournalConf,
        log_store: LS,
        sm: SM,
        network: N,
    ) -> LabResult<Self>
    where
        N: RaftNetworkFactory<Config>,
        N::Network: NetSnapshot<Config, SnapshotData = <SM as RaftStateMachine<Config>>::SnapshotData>,
    {
        let raft_conf = conf.openraft_config()?;
        let raft = LabRaft::build(id, Arc::new(raft_conf), network, log_store.clone(), sm)
            .await?;
        Ok(Self {
            id,
            raft,
            log_store,
        })
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn raft(&self) -> &LabRaft<SM> {
        &self.raft
    }

    pub fn log_store(&self) -> &LS {
        &self.log_store
    }

    pub fn run(&self) {
        self.raft.run();
    }

    /// Pause or resume automatic elections on a running node. The recovery
    /// flow keeps a member whose marker is set from campaigning: the
    /// `enable_leader_restore = false` setting covers the startup campaign,
    /// this covers the election timeout that follows.
    pub fn set_elect(&self, enable: bool) {
        self.raft.runtime_config().elect(enable);
    }

    pub async fn shutdown(self) -> LabResult<()> {
        self.raft.shutdown().await?;
        self.log_store.wait_idle().await;
        Ok(())
    }

    pub async fn initialize(&self, members: BTreeMap<u64, LabNode>) -> LabResult<()> {
        self.raft.initialize(members).await?;
        Ok(())
    }
    
    pub async fn trigger_snapshot(&self) -> LabResult<()> {
        Ok(self.raft.trigger().snapshot().await?)
    }
    
    pub async fn allow_next_revert(&self, to: u64) -> LabResult<()> {
        match self.raft.trigger().allow_next_revert(&to, true).await? {
            Ok(()) => Ok(()),
            Err(err) => Err(LabError::invalid(err.to_string())),
        }
    }

    /// Submit one replicated command and wait until it is applied.
    pub async fn write(&self, command: KvCommand) -> LabResult<LabResponse> {
        let response = self.raft.client_write(command.encode()).await?;
        Ok(response.data)
    }

    pub fn metrics(&self) -> RaftMetrics<Config> {
        self.raft.metrics().borrow_watched().clone()
    }

    /// Run `func` against the state machine on the raft core task.
    pub async fn with_state_machine<F, V>(&self, func: F) -> LabResult<V>
    where
        SM: OptionalSend + 'static,
        F: FnOnce(&mut SM) -> BoxFuture<V> + OptionalSend + 'static,
        V: OptionalSend + 'static,
    {
        Ok(self.raft.with_state_machine(func).await?)
    }
}
