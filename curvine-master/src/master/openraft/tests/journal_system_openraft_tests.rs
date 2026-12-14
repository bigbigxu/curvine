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

use std::time::{Duration, Instant};

use curvine_config::{ClusterConf, JournalBackend, JournalConf};
use curvine_runtime::common::Utils;
use curvine_runtime::runtime::RpcRuntime;

use crate::master::journal::JournalSystem;
use crate::master::Master;

fn openraft_conf() -> ClusterConf {
    Master::init_test_metrics();
    let mut conf = ClusterConf {
        testing: true,
        format_master: true,
        ..Default::default()
    };
    conf.master.meta_dir =
        Utils::test_sub_dir(format!("openraft-system/meta-{}", Utils::rand_str(6)));
    conf.journal = JournalConf::with_test();
    conf.journal.journal_dir =
        Utils::test_sub_dir(format!("openraft-system/journal-{}", Utils::rand_str(6)));
    conf.journal.backend = JournalBackend::OpenRaft;
    conf.journal.enable = true;
    conf.journal.openraft_election_timeout_min_ms = 1_000;
    conf.journal.openraft_election_timeout_max_ms = 2_000;
    conf.journal.openraft_heartbeat_interval_ms = 250;
    conf.journal.openraft_heartbeat_min_interval_ms = 500;
    conf
}

#[test]
fn the_openraft_backend_serves_writes_and_publishes_the_role() {
    let conf = openraft_conf();
    let rt = conf.journal.create_runtime();
    let js = JournalSystem::from_conf(&conf).unwrap();
    let fs = js.fs();
    let monitor = js.master_monitor();
    let mut listener = js.start_blocking().unwrap();
    rt.block_on(listener.wait_role()).unwrap();

    // A role alone does not admit writes: the state machine has to apply an
    // entry of the term the leader was elected in first.
    let deadline = Instant::now() + Duration::from_secs(10);
    while monitor.check_serving().is_err() {
        assert!(
            Instant::now() < deadline,
            "the master never started serving writes"
        );
        std::thread::sleep(Duration::from_millis(50));
    }

    let status = fs.mkdir("/a", false).unwrap();
    assert!(status.is_dir);
    assert_eq!(fs.file_status("/a").unwrap().name, "a");

    let metrics = Master::get_metrics().unwrap();
    assert!(metrics.journal_term.get() >= 1);
    assert!(metrics.journal_applied.get() >= 1);
}
