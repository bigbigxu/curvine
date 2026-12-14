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
use std::time::Duration;

use curvine_config::{ClusterConf, JournalConf};
use curvine_model::MkdirOpts;
use curvine_raft::proto::raft::FsmState;
use curvine_runtime::common::Utils;

use crate::master::fs::MasterFilesystem;
use crate::master::journal::{JournalEntry, JournalSystem};
use crate::master::meta::inode::ROOT_INODE_ID;
use crate::master::openraft::journal_raft::JournalRaft;
use crate::master::openraft::txn_lock::TxnKey;
use crate::master::{Master, MountManager};

fn cluster_conf(name: &str) -> ClusterConf {
    Master::init_test_metrics();
    let mut conf = ClusterConf {
        testing: true,
        format_master: true,
        ..Default::default()
    };
    conf.journal.enable = false;
    conf.master.meta_dir =
        Utils::test_sub_dir(format!("openraft-pilot/meta-{name}-{}", Utils::rand_str(6)));
    conf
}

fn journal_conf(name: &str) -> Arc<JournalConf> {
    let dir = Utils::test_sub_dir(format!(
        "openraft-pilot/journal-{name}-{}",
        Utils::rand_str(6)
    ));
    let mut conf = JournalConf::with_test();
    conf.journal_dir = format!("{dir}/journal");
    conf.openraft_election_timeout_min_ms = 1_000;
    conf.openraft_election_timeout_max_ms = 2_000;
    conf.openraft_heartbeat_interval_ms = 250;
    conf.openraft_heartbeat_min_interval_ms = 500;
    Arc::new(conf)
}

async fn start(name: &str) -> (MasterFilesystem, JournalRaft) {
    let cluster = cluster_conf(name);
    let fs = JournalSystem::fs_only_for_test(&cluster).unwrap();
    let mnt_mgr = Arc::new(MountManager::new(fs.clone()));
    let fsm_state = Arc::new(Mutex::new(FsmState::default()));

    let conf = journal_conf(name);
    let rt = conf.create_runtime();
    let raft = JournalRaft::build(conf, fs.fs_dir(), mnt_mgr, fsm_state, rt, true)
        .await
        .unwrap();
    raft.run().await.unwrap();
    raft.node()
        .wait_leader(Duration::from_secs(10))
        .await
        .unwrap();

    (fs, raft)
}

fn mkdir_keys(name: &str) -> [TxnKey; 1] {
    [TxnKey::Name {
        parent_id: ROOT_INODE_ID,
        name: name.to_string(),
    }]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_planned_mkdir_is_installed_by_apply_and_not_by_planning() {
    let (fs, raft) = start("mkdir").await;
    let keys = mkdir_keys("a");

    // Planning runs against the same tree the state machine installs into, and
    // it must leave that tree untouched.
    let planned = {
        let fs_dir = fs.fs_dir();
        let dir = fs_dir.read();
        dir.plan_mkdir("/a", MkdirOpts::with_create(false)).unwrap()
    };
    assert!(fs.file_status("/a").is_err());
    assert!(planned.dir.id > ROOT_INODE_ID);

    raft.mutator()
        .execute(&keys, |dir| {
            let entry = dir.plan_mkdir("/a", MkdirOpts::with_create(false))?;
            Ok((vec![JournalEntry::Mkdir(entry)], ()))
        })
        .unwrap();

    // `execute` returns only after the entry is applied, so the directory is
    // already in the tree here.
    let status = fs.file_status("/a").unwrap();
    assert!(status.is_dir);
    assert_eq!(status.name, "a");

    // Planning the same name again fails before anything is proposed.
    let again = raft.mutator().execute(&keys, |dir| {
        let entry = dir.plan_mkdir("/a", MkdirOpts::with_create(false))?;
        Ok((vec![JournalEntry::Mkdir(entry)], ()))
    });
    assert!(again.is_err());

    raft.shutdown().await.unwrap();
}
