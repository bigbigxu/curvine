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

use std::sync::{Arc, Mutex};

use curvine_config::JournalConf;
use curvine_core_error::err_box;
use curvine_error::FsResult;
use curvine_openraft::log::{LogStore, RocksLogStore};
use curvine_openraft::rpc::{RaftClientFactory, RaftServer};
use curvine_openraft::{JournalConfExt, LabGroup, LabNode, RaftNode};
use curvine_raft::proto::raft::FsmState;
use curvine_rpc::handler::LimitConf;
use curvine_rpc::server::{ServerConf, ServerStateListener};
use curvine_runtime::common::FastHashMap;
use curvine_runtime::runtime::Runtime;

use crate::master::journal::{JournalApplier, Mutator, ResultSlots};
use crate::master::openraft::journal_state_machine::JournalStateMachine;
use crate::master::{MountManager, SyncFsDir};

/// The openraft stack of one master: log store, state machine, network and
/// the mutator handlers write through.
///
/// It owns the journal directory, so it must not be built next to the raft-rs
/// `RocksLogStorage` on the same `journal_dir`.
pub struct JournalRaft {
    conf: Arc<JournalConf>,
    node: Arc<RaftNode<RocksLogStore, JournalStateMachine>>,
    factory: RaftClientFactory,
    mutator: Arc<Mutator>,
}

impl JournalRaft {
    pub async fn build(
        conf: Arc<JournalConf>,
        fs_dir: SyncFsDir,
        mnt_mgr: Arc<MountManager>,
        fsm_state: Arc<Mutex<FsmState>>,
        rt: Arc<Runtime>,
        format: bool,
    ) -> FsResult<Self> {
        let node_id = match conf.node_id() {
            Ok(id) => id,
            Err(error) => return err_box!("cannot resolve the journal node id: {}", error),
        };

        let mut nodes = FastHashMap::default();
        for peer in &conf.journal_addrs {
            nodes.insert(
                peer.id,
                LabNode::new(peer.hostname.clone(), peer.port as u32),
            );
        }
        let group = LabGroup::new(conf.group_name.clone(), nodes);

        let factory = match RaftClientFactory::new(rt, conf.new_client_conf(), group) {
            Ok(factory) => factory,
            Err(error) => return err_box!("cannot build the raft client factory: {}", error),
        };
        let log_store = match RocksLogStore::new(conf.db_conf(), format) {
            Ok(store) => store,
            Err(error) => return err_box!("cannot open the raft log store: {}", error),
        };

        let slots = Arc::new(ResultSlots::new());
        let applier = JournalApplier::new(fs_dir.clone(), mnt_mgr.mount_table().clone(), fsm_state)
            .with_result_slots(slots.clone());
        let sm = JournalStateMachine::new(applier, log_store.clone(), node_id);
        let node = match RaftNode::build(conf.clone(), log_store, sm, factory.clone()).await {
            Ok(node) => Arc::new(node),
            Err(error) => return err_box!("cannot build the raft node: {}", error),
        };

        let mutator = Arc::new(Mutator::raft(
            fs_dir,
            node.clone(),
            slots,
            tokio::runtime::Handle::current(),
        ));
        Ok(Self {
            conf,
            node,
            factory,
            mutator,
        })
    }

    pub fn mutator(&self) -> &Arc<Mutator> {
        &self.mutator
    }

    pub fn node(&self) -> &Arc<RaftNode<RocksLogStore, JournalStateMachine>> {
        &self.node
    }

    /// Serve the raft RPCs; the node must be running before peers can reach it.
    pub fn serve(&self, rpc_conf: ServerConf, limit: LimitConf) -> ServerStateListener {
        RaftServer::new(
            self.node.id(),
            self.node.raft().clone(),
            self.factory.clone(),
            self.conf.clone(),
            rpc_conf,
            limit,
        )
        .start()
    }

    /// Run the node and bootstrap the group if this member is the founder,
    /// without waiting for a leader: the caller publishes the role instead.
    pub async fn run(&self) -> FsResult<()> {
        self.node.run();
        match self.node.initialize().await {
            Ok(()) => Ok(()),
            Err(error) => err_box!("cannot initialize the raft group: {}", error),
        }
    }

    pub async fn shutdown(&self) -> FsResult<()> {
        if let Err(error) = self.node.raft().shutdown().await {
            return err_box!("raft shutdown failed: {}", error);
        }
        self.node.log_store().wait_idle().await;
        Ok(())
    }
}

#[cfg(test)]
#[path = "tests/journal_raft_tests.rs"]
mod journal_raft_tests;
