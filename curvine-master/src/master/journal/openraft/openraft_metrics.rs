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

use crate::master::MasterMetrics;
use curvine_openraft::openraft_core::async_runtime::WatchReceiver;
use curvine_openraft::openraft_core::membership::QuorumSet;
use curvine_openraft::openraft_core::type_config::alias::{
    LogIdOf, NodeIdOf, SerdeInstantOf, StoredMembershipOf, WatchReceiverOf,
};
use curvine_openraft::openraft_core::{Instant, RaftMetrics, ServerState};
use curvine_openraft::Config;

/// Pulls leader replication progress and liveness diagnostics from openraft's metrics watch at scrape time.
#[derive(Clone)]
pub struct OpenRaftMetrics {
    rx: WatchReceiverOf<Config, RaftMetrics<Config>>,
}

impl OpenRaftMetrics {
    pub(crate) fn new(rx: WatchReceiverOf<Config, RaftMetrics<Config>>) -> Self {
        Self { rx }
    }

    pub(crate) fn refresh(&self, metrics: &MasterMetrics) {
        let guard = self.rx.borrow_watched();
        let local_id = guard.id.clone();
        let replication = guard.replication.clone();
        let heartbeat = guard.heartbeat.clone();
        let cluster_committed = guard.cluster_committed.as_ref().map(|id| id.index());
        let quorum_acked_age_ms = quorum_acked_age_ms(
            guard.state,
            &local_id,
            guard.membership_config.as_ref(),
            guard.last_quorum_acked.as_ref(),
        );
        let leader_contact_age_ms = guard.last_leader_contact.as_ref().map_or(-1, elapsed_ms);
        drop(guard);

        Self::publish_replication(metrics, &local_id, replication.as_ref());
        Self::publish_heartbeat_ages(metrics, &local_id, heartbeat.as_ref());
        metrics
            .journal_cluster_committed
            .set(cluster_committed.map_or(-1, |index| index as i64));
        metrics.journal_quorum_acked_age_ms.set(quorum_acked_age_ms);
        metrics
            .journal_leader_contact_age_ms
            .set(leader_contact_age_ms);
    }

    fn publish_replication(
        metrics: &MasterMetrics,
        local_id: &NodeIdOf<Config>,
        replication: Option<&BTreeMap<NodeIdOf<Config>, Option<LogIdOf<Config>>>>,
    ) {
        metrics.journal_replication_match_index.reset();
        let Some(replication) = replication else {
            return;
        };

        for (peer, matched) in replication {
            if peer == local_id {
                continue;
            }
            let peer = peer.to_string();
            let matched = matched.as_ref().map_or(0, |log_id| log_id.index()) as i64;
            metrics
                .journal_replication_match_index
                .with_label_values(&[peer.as_str()])
                .set(matched);
        }
    }

    fn publish_heartbeat_ages(
        metrics: &MasterMetrics,
        local_id: &NodeIdOf<Config>,
        heartbeat: Option<&BTreeMap<NodeIdOf<Config>, Option<SerdeInstantOf<Config>>>>,
    ) {
        metrics.journal_replication_last_ack_age_ms.reset();
        let Some(heartbeat) = heartbeat else {
            return;
        };

        for (peer, acked) in heartbeat {
            if peer == local_id {
                continue;
            }
            let peer = peer.to_string();
            let age_ms = acked.as_ref().map_or(-1, elapsed_ms);
            metrics
                .journal_replication_last_ack_age_ms
                .with_label_values(&[peer.as_str()])
                .set(age_ms);
        }
    }
}

fn quorum_acked_age_ms(
    state: ServerState,
    local_id: &NodeIdOf<Config>,
    membership: &StoredMembershipOf<Config>,
    last_quorum_acked: Option<&SerdeInstantOf<Config>>,
) -> i64 {
    if state == ServerState::Leader && membership.is_quorum(std::iter::once(local_id)) {
        0
    } else {
        last_quorum_acked.map_or(-1, elapsed_ms)
    }
}

fn elapsed_ms(instant: &SerdeInstantOf<Config>) -> i64 {
    instant.elapsed().as_millis() as i64
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use super::*;
    use crate::master::Master;
    use curvine_metrics::Metrics;
    use curvine_openraft::openraft_core::metrics::SerdeInstant;
    use curvine_openraft::openraft_core::type_config::alias::{LeaderIdOf, MembershipOf};
    use curvine_openraft::openraft_core::type_config::TypeConfigExt;
    use curvine_openraft::openraft_core::vote::RaftLeaderId;
    use curvine_openraft::{LabNode, LogId};

    fn log_id(index: u64) -> LogId {
        LogId::new(<LeaderIdOf<Config> as RaftLeaderId>::new(1, 1), index)
    }

    fn stored_membership(voters: &[u64]) -> StoredMembershipOf<Config> {
        let nodes = voters
            .iter()
            .map(|id| (*id, LabNode::new("127.0.0.1", *id as u32)))
            .collect::<BTreeMap<_, _>>();
        let membership = MembershipOf::<Config>::new(
            vec![voters.iter().copied().collect::<BTreeSet<_>>()],
            nodes,
        )
        .unwrap();
        StoredMembershipOf::<Config>::new(None, membership)
    }

    fn has_peer_series(metric: &str, peer: &str) -> bool {
        Metrics::registry()
            .gather()
            .iter()
            .filter(|family| family.get_name() == metric)
            .flat_map(|family| family.get_metric())
            .any(|metric| {
                metric
                    .get_label()
                    .iter()
                    .any(|label| label.get_name() == "peer" && label.get_value() == peer)
            })
    }

    #[test]
    fn publishes_replication_and_clears_stale_peers() {
        let _serial = Master::metric_test_serial();
        Master::init_test_metrics();
        let metrics = Master::get_metrics().unwrap();
        let local_id = 9001;

        let mut replication = Some(BTreeMap::from([
            (local_id, Some(log_id(100))),
            (9002, Some(log_id(41))),
            (9003, None),
        ]));
        OpenRaftMetrics::publish_replication(metrics, &local_id, replication.as_ref());

        assert!(!has_peer_series("journal_replication_match_index", "9001"));
        assert_eq!(
            metrics
                .journal_replication_match_index
                .with_label_values(&["9002"])
                .get(),
            41
        );
        assert_eq!(
            metrics
                .journal_replication_match_index
                .with_label_values(&["9003"])
                .get(),
            0
        );

        replication = Some(BTreeMap::from([(9002, Some(log_id(42)))]));
        OpenRaftMetrics::publish_replication(metrics, &local_id, replication.as_ref());

        assert_eq!(
            metrics
                .journal_replication_match_index
                .with_label_values(&["9002"])
                .get(),
            42
        );
        assert!(!has_peer_series("journal_replication_match_index", "9003"));

        replication = None;
        OpenRaftMetrics::publish_replication(metrics, &local_id, replication.as_ref());
        assert!(!has_peer_series("journal_replication_match_index", "9002"));
    }

    #[test]
    fn publishes_peer_ack_age_and_clears_stale_peers() {
        let _serial = Master::metric_test_serial();
        Master::init_test_metrics();
        let metrics = Master::get_metrics().unwrap();
        let local_id = 9001;
        let now = SerdeInstant::new(Config::now());

        let mut heartbeat = Some(BTreeMap::from([
            (local_id, Some(now)),
            (9002, Some(now)),
            (9003, None),
        ]));
        OpenRaftMetrics::publish_heartbeat_ages(metrics, &local_id, heartbeat.as_ref());

        assert!(!has_peer_series(
            "journal_replication_last_ack_age_ms",
            "9001"
        ));
        assert!(
            metrics
                .journal_replication_last_ack_age_ms
                .with_label_values(&["9002"])
                .get()
                >= 0
        );
        assert_eq!(
            metrics
                .journal_replication_last_ack_age_ms
                .with_label_values(&["9003"])
                .get(),
            -1
        );

        heartbeat = Some(BTreeMap::from([(9002, Some(now))]));
        OpenRaftMetrics::publish_heartbeat_ages(metrics, &local_id, heartbeat.as_ref());

        assert!(!has_peer_series(
            "journal_replication_last_ack_age_ms",
            "9003"
        ));

        heartbeat = None;
        OpenRaftMetrics::publish_heartbeat_ages(metrics, &local_id, heartbeat.as_ref());
        assert!(!has_peer_series(
            "journal_replication_last_ack_age_ms",
            "9002"
        ));
    }

    #[test]
    fn self_quorum_leader_reports_zero_quorum_ack_age() {
        let local_id = 1;
        let single = stored_membership(&[1]);
        assert_eq!(
            quorum_acked_age_ms(ServerState::Leader, &local_id, &single, None),
            0
        );
        assert_eq!(
            quorum_acked_age_ms(ServerState::Follower, &local_id, &single, None),
            -1
        );

        let quorum = stored_membership(&[1, 2]);
        assert_eq!(
            quorum_acked_age_ms(ServerState::Leader, &local_id, &quorum, None),
            -1
        );
        let now = SerdeInstant::new(Config::now());
        assert!(
            quorum_acked_age_ms(ServerState::Leader, &local_id, &quorum, Some(&now)) >= 0
        );
    }
}
