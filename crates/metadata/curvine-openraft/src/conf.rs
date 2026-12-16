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

use curvine_config::JournalConf;
use curvine_core_error::err_ext;
use openraft_core::{Config as RaftConfig, SnapshotPolicy};

use crate::{LabError, LabResult};

pub trait JournalConfExt {
    fn openraft_config(&self) -> LabResult<RaftConfig>;

    fn node_id(&self) -> LabResult<u64>;
}

impl JournalConfExt for JournalConf {
    fn node_id(&self) -> LabResult<u64> {
        let addr = self.local_addr();
        let Some(peer) = self
            .journal_addrs
            .iter()
            .find(|peer| peer.hostname == addr.hostname && peer.port == addr.port)
        else {
            return err_ext!(LabError::invalid(format!(
                "not a journal peer, address {addr}"
            )));
        };
        Ok(peer.id)
    }

    fn openraft_config(&self) -> LabResult<RaftConfig> {
        if self.writer_flush_batch_bytes == 0 {
            return err_ext!(LabError::invalid(
                "journal.writer_flush_batch_bytes must be greater than zero for openraft"
            ));
        }

        fn snapshot_policy(entries: u64) -> SnapshotPolicy {
            match entries {
                0 => SnapshotPolicy::Never,
                n => SnapshotPolicy::LogsSinceLast(n),
            }
        }

        let config = RaftConfig {
            cluster_name: self.group_name.clone(),

            election_timeout_min: self.openraft_election_timeout_min_ms,
            election_timeout_max: self.openraft_election_timeout_max_ms,
            heartbeat_interval: self.openraft_heartbeat_interval_ms,

            install_snapshot_timeout: self.openraft_install_snapshot_timeout_ms,

            max_payload_entries: self.openraft_max_payload_entries,
            max_append_entries: Some(self.openraft_max_append_entries),

            snapshot_policy: snapshot_policy(self.snapshot_entries),
            max_in_snapshot_log_to_keep: self.compact_retain_entries(),
            purge_batch_size: self.openraft_purge_batch_size,

            backoff: Some(self.openraft_backoff.clone()),

            heartbeat_min_interval: Some(self.openraft_heartbeat_min_interval_ms),
            quorum_loss_probe_interval: (self.openraft_quorum_loss_probe_interval_ms > 0)
                .then_some(self.openraft_quorum_loss_probe_interval_ms),

            api_channel_size: Some(self.openraft_api_channel_size),
            notification_channel_size: Some(self.openraft_notification_channel_size),
            state_machine_channel_size: Some(self.openraft_state_machine_channel_size),
            enable_unbounded_state_machine_buffer: Some(
                self.openraft_enable_unbounded_state_machine_buffer,
            ),

            allow_log_reversion: Some(self.openraft_allow_log_reversion),

            enable_pre_vote: Some(self.openraft_enable_pre_vote),
            enable_leader_restore: Some(self.openraft_enable_leader_restore),

            ..Default::default()
        };

        Ok(config.validate()?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_map_to_the_openraft_config() {
        let conf = JournalConf::default().openraft_config().unwrap();

        assert_eq!(conf.cluster_name, "raft-group");
        assert_eq!(conf.election_timeout_min, 10_000);
        assert_eq!(conf.election_timeout_max, 30_000);
        assert_eq!(conf.heartbeat_interval, 3_000);
        assert_eq!(conf.install_snapshot_timeout, 600_000);
        assert_eq!(conf.max_payload_entries, 8);
        assert_eq!(conf.max_append_entries, Some(1024));
        assert_eq!(
            conf.snapshot_policy,
            SnapshotPolicy::LogsSinceLast(1_000_000)
        );
        assert_eq!(conf.max_in_snapshot_log_to_keep, 3_000_000);
        assert_eq!(conf.purge_batch_size, 1);
        assert_eq!(conf.enable_pre_vote, Some(true));
        assert_eq!(conf.enable_leader_restore, Some(false));
        assert_eq!(conf.backoff.as_deref(), Some("200ms"));
        assert_eq!(conf.heartbeat_min_interval, Some(3_000));
        assert_eq!(conf.quorum_loss_probe_interval, None);
        assert_eq!(conf.api_channel_size, Some(65_536));
        assert_eq!(conf.notification_channel_size, Some(65_536));
        assert_eq!(conf.state_machine_channel_size, Some(1024));
        assert_eq!(conf.enable_unbounded_state_machine_buffer, Some(false));
        assert_eq!(conf.allow_log_reversion, Some(false));
    }

    #[test]
    fn heartbeat_suppression_must_leave_room_before_election_min() {
        // 3000 + 7000 == election_timeout_min, and the rule is strict.
        let conf = JournalConf {
            openraft_heartbeat_min_interval_ms: 7_000,
            ..Default::default()
        };
        assert!(conf.openraft_config().is_err());

        let conf = JournalConf {
            openraft_heartbeat_min_interval_ms: 6_999,
            ..Default::default()
        };
        assert_eq!(
            conf.openraft_config().unwrap().heartbeat_min_interval,
            Some(6_999)
        );
    }

    #[test]
    fn quorum_loss_probe_interval_must_cover_lease_and_one_election_timeout() {
        let conf = JournalConf {
            openraft_quorum_loss_probe_interval_ms: 59_999,
            ..Default::default()
        };
        assert!(conf.openraft_config().is_err());

        let conf = JournalConf {
            openraft_quorum_loss_probe_interval_ms: 60_000,
            ..Default::default()
        };
        assert_eq!(
            conf.openraft_config().unwrap().quorum_loss_probe_interval,
            Some(60_000)
        );
    }

    #[test]
    fn channel_and_reversion_settings_map_through() {
        let conf = JournalConf {
            openraft_api_channel_size: 1,
            openraft_notification_channel_size: 2,
            openraft_state_machine_channel_size: 3,
            openraft_enable_unbounded_state_machine_buffer: true,
            openraft_allow_log_reversion: true,
            ..Default::default()
        };

        let config = conf.openraft_config().unwrap();
        assert_eq!(config.api_channel_size, Some(1));
        assert_eq!(config.notification_channel_size, Some(2));
        assert_eq!(config.state_machine_channel_size, Some(3));
        assert_eq!(config.enable_unbounded_state_machine_buffer, Some(true));
        assert_eq!(config.allow_log_reversion, Some(true));
    }

    #[test]
    fn zero_snapshot_entries_disable_automatic_snapshots() {
        let conf = JournalConf {
            snapshot_entries: 0,
            ..Default::default()
        };

        assert_eq!(
            conf.openraft_config().unwrap().snapshot_policy,
            SnapshotPolicy::Never
        );
    }

    #[test]
    fn heartbeat_at_the_minimum_election_timeout_is_rejected() {
        let mut conf = JournalConf::default();
        conf.openraft_heartbeat_interval_ms = conf.openraft_election_timeout_min_ms;

        assert!(conf.openraft_config().is_err());
    }

    #[test]
    fn zero_writer_flush_batch_bytes_is_rejected() {
        let conf = JournalConf {
            writer_flush_batch_bytes: 0,
            ..Default::default()
        };
        assert!(conf.openraft_config().is_err());
    }

    #[test]
    fn zero_payload_entries_are_rejected() {
        let conf = JournalConf {
            openraft_max_payload_entries: 0,
            ..Default::default()
        };

        assert!(conf.openraft_config().is_err());
    }

    #[test]
    fn equal_election_timeouts_are_rejected() {
        let mut conf = JournalConf::default();
        conf.openraft_election_timeout_max_ms = conf.openraft_election_timeout_min_ms;

        assert!(conf.openraft_config().is_err());
    }

    #[test]
    fn invalid_backoff_policy_is_rejected() {
        let conf = JournalConf {
            openraft_backoff: "not-a-duration".to_string(),
            ..Default::default()
        };

        assert!(conf.openraft_config().is_err());
    }
}
