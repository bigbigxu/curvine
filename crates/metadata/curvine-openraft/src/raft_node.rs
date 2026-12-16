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
use std::time::Duration;

use curvine_config::JournalConf;
use curvine_core_error::err_ext;
use openraft_core::async_runtime::WatchReceiver;
use openraft_core::base::BoxFuture;
use openraft_core::errors::{InitializeError, RaftError};
use openraft_core::impls::ProgressResponder;
use openraft_core::network::NetSnapshot;
use openraft_core::raft::linearizable_read::Linearizer;
use openraft_core::raft::ClientWriteResult;
use openraft_core::storage::RaftStateMachine;
use openraft_core::type_config::alias::{LogIdOf, OneshotReceiverOf};
use openraft_core::{LinearizerOption, OptionalSend, RaftMetrics, RaftNetworkFactory, ReadPolicy};

use crate::conf::JournalConfExt;
use crate::log::LogStore;
use crate::state_machine::StateMachine;
use crate::{
    Config, LabCommand, LabError, LabNode, LabRaft, LabResponse, LabResult, ReadAuthorization,
};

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
    conf: Arc<JournalConf>,
    raft: LabRaft<SM>,
    log_store: LS,
}

/// A submitted write observed at both openraft progress stages.
///
/// [`Self::wait_commit`] returns when a quorum commits the entry, before the
/// state machine necessarily applies it. The returned [`CompleteHandle`] then
/// waits for the applied result or the rejection error.
pub struct WriteHandle {
    commit_rx: Option<OneshotReceiverOf<Config, LogIdOf<Config>>>,
    complete_rx: Option<OneshotReceiverOf<Config, ClientWriteResult<Config>>>,
}

impl WriteHandle {
    pub async fn wait_commit(mut self) -> LabResult<(LogIdOf<Config>, CompleteHandle)> {
        let commit_rx = self
            .commit_rx
            .take()
            .ok_or_else(|| LabError::other("write handle commit receiver is missing"))?;
        let complete_rx = self
            .complete_rx
            .take()
            .ok_or_else(|| LabError::other("write handle complete receiver is missing"))?;
        let log_id = commit_rx.await.map_err(|e| {
            LabError::other(format!("write did not commit; commit channel closed: {e}"))
        })?;
        Ok((log_id, CompleteHandle { rx: complete_rx }))
    }

    pub async fn wait_complete(mut self) -> LabResult<LabResponse> {
        let complete_rx = self
            .complete_rx
            .take()
            .ok_or_else(|| LabError::other("write handle complete receiver is missing"))?;
        CompleteHandle { rx: complete_rx }.wait().await
    }
}

pub struct CompleteHandle {
    rx: OneshotReceiverOf<Config, ClientWriteResult<Config>>,
}

impl CompleteHandle {
    pub async fn wait(self) -> LabResult<LabResponse> {
        let result = self.rx.await.map_err(|e| {
            LabError::other(format!(
                "write completion channel closed without result: {e}"
            ))
        })?;
        Ok(result?.data)
    }
}

impl<LS, SM> RaftNode<LS, SM>
where
    LS: LogStore,
    SM: StateMachine<LS>,
{
    pub async fn build<N>(
        conf: Arc<JournalConf>,
        log_store: LS,
        sm: SM,
        network: N,
    ) -> LabResult<Self>
    where
        N: RaftNetworkFactory<Config>,
        N::Network:
            NetSnapshot<Config, SnapshotData = <SM as RaftStateMachine<Config>>::SnapshotData>,
    {
        let id = conf.node_id()?;
        let raft_conf = conf.openraft_config()?;
        let raft = LabRaft::build(id, Arc::new(raft_conf), network, log_store.clone(), sm).await?;
        Ok(Self {
            id,
            conf,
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

    pub async fn start(&self, timeout: Duration) -> LabResult<u64> {
        self.raft.run();
        self.initialize().await?;
        self.wait_leader(timeout).await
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

    pub async fn initialize(&self) -> LabResult<()> {
        let Some(first) = self.conf.journal_addrs.first() else {
            return err_ext!(LabError::invalid("journal_addrs is empty"));
        };
        if first.id != self.id {
            return Ok(());
        }
        if self.raft.is_initialized().await? {
            return Ok(());
        }

        let members: BTreeMap<u64, LabNode> = self
            .conf
            .journal_addrs
            .iter()
            .map(|peer| {
                (
                    peer.id,
                    LabNode::new(peer.hostname.clone(), peer.port as u32),
                )
            })
            .collect();

        match self.raft.initialize(members).await {
            Ok(()) => Ok(()),
            Err(RaftError::APIError(InitializeError::NotAllowed(_))) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    /// Wait until this node has seen a leader and return its id.
    pub async fn wait_leader(&self, timeout: Duration) -> LabResult<u64> {
        let metrics = self
            .raft
            .wait(Some(timeout))
            .metrics(|m| m.current_leader.is_some(), "current_leader is set")
            .await?;
        Ok(metrics
            .current_leader
            .expect("metrics predicate checked current_leader"))
    }

    /// Wait until this node is leader and a quorum has acknowledged it.
    pub async fn wait_leader_ready(&self, timeout: Duration) -> LabResult<()> {
        self.raft
            .wait(Some(timeout))
            .leader_with_quorum_acked(None, "leader quorum ack")
            .await?;
        Ok(())
    }

    /// Authorize one linearizable read on this node; the node must be the
    /// leader.
    ///
    /// `wait` bounds how long the authorization waits for a qualifying quorum
    /// acknowledgement. It replaces the policy's default wait, so
    /// `ReadPolicy::LeaseRead` fails fast only with `Duration::ZERO`.
    pub async fn authorize_read(
        &self,
        policy: ReadPolicy,
        wait: Duration,
    ) -> LabResult<ReadAuthorization> {
        let option = LinearizerOption::from(policy).with_wait_timeout(wait);
        let linearizer = self.raft.get_read_linearizer(option).await?;
        Ok(ReadAuthorization {
            node_id: *linearizer.node_id(),
            noop_log_id: *linearizer.noop_log_id(),
            committed: linearizer.committed().copied(),
            applied: linearizer.applied().copied(),
        })
    }

    /// Wait until this node's state machine applies the boundary of `auth`.
    /// Reads of the local state machine are linearizable for that
    /// authorization once this returns.
    pub async fn wait_read_ready(
        &self,
        auth: ReadAuthorization,
        timeout: Duration,
    ) -> LabResult<()> {
        let linearizer =
            Linearizer::new(auth.node_id, auth.noop_log_id, auth.committed, auth.applied);
        match linearizer
            .try_await_ready(&self.raft, Some(timeout))
            .await?
        {
            Ok(_) => Ok(()),
            Err(state) => Err(LabError::other(format!(
                "state machine not ready for read {state} within {timeout:?}"
            ))),
        }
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
    pub async fn client_write(&self, command: LabCommand) -> LabResult<LabResponse> {
        let response = self.raft.client_write(command).await?;
        Ok(response.data)
    }

    /// Submit one replicated command without waiting for commit or apply.
    ///
    /// The write is admitted or rejected by RaftCore asynchronously; use
    /// [`WriteHandle::wait_commit`] to observe quorum commit and
    /// [`CompleteHandle::wait`] to observe the applied result.
    pub async fn submit_write(&self, command: LabCommand) -> LabResult<WriteHandle> {
        let (responder, commit_rx, complete_rx) =
            ProgressResponder::<Config, ClientWriteResult<Config>>::new();
        self.raft.write(command).responder(responder).await?;
        Ok(WriteHandle {
            commit_rx: Some(commit_rx),
            complete_rx: Some(complete_rx),
        })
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
