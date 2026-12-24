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

use std::sync::mpsc::{RecvTimeoutError, TryRecvError};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use crate::journal::openraft::JournalStateMachine;
use crate::master::journal::{JournalConfirm, JournalEntry, JournalRecord};
use crate::master::{Master, MasterMetrics};
use curvine_config::JournalConf;
use curvine_core_error::err_box;
use curvine_error::{FsError, FsResult};
use curvine_openraft::openraft_core::impls::ProgressResponder;
use curvine_openraft::openraft_core::raft::ClientWriteResult;
use curvine_openraft::openraft_core::type_config::alias::{LogIdOf, OneshotReceiverOf};
use curvine_openraft::{Config, JournalConfExt, LabCommand, LabError, LabRaft, LabResponse};
use curvine_proto::{JournalBatchProto, JournalEntryProto};
use curvine_runtime::common::TimeSpent;
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use curvine_runtime::sync::channel::BlockingReceiver;
use curvine_runtime::sync::{AtomicBool, InflightLimiter, InflightPermit};
use prost::Message;
use tokio::sync::oneshot;

/// The record a sender accumulates before proposing it: the entries already
/// encoded to protobuf, the sequence id of the frame they ship as, and their
/// total encoded size. Holding the three together keeps `bytes` the single
/// place the byte budget is maintained.
struct PendingBatch {
    seq_id: u64,
    entries: Vec<JournalEntryProto>,
    bytes: u64,
}

impl PendingBatch {
    fn new() -> Self {
        Self {
            seq_id: 0,
            entries: Vec::new(),
            bytes: 0,
        }
    }

    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn len(&self) -> usize {
        self.entries.len()
    }

    /// Append an already-encoded entry of `size` bytes.
    fn push(&mut self, entry: JournalEntryProto, size: u64) {
        self.bytes = self.bytes.saturating_add(size);
        self.entries.push(entry);
    }

    /// Encode the accumulated entries as one `JournalBatchProto` frame and
    /// advance to the next sequence id, leaving the batch empty.
    fn encode_frame(&mut self, session: u64) -> Vec<u8> {
        let frame = JournalBatchProto {
            seq_id: self.seq_id,
            batch: std::mem::take(&mut self.entries),
            session_id: Some(session),
        }
        .encode_to_vec();
        self.seq_id += 1;
        self.bytes = 0;
        frame
    }
}

pub struct SenderTask {
    raft: LabRaft<JournalStateMachine>,
    rt: Arc<Runtime>,
    batch: PendingBatch,
    flush_batch_bytes: u64,
    flush_batch_size: u64,
    flush_batch_duration: Duration,
    last_flush: Instant,
    max_op_id: u64,
    session: u64,
    node_id: u64,
    confirm: Option<JournalConfirm>,
    metrics: &'static MasterMetrics,
    inflight: Arc<InflightLimiter>,
    pending_result: Option<oneshot::Receiver<bool>>,
    stopped: Arc<AtomicBool>,
}

impl SenderTask {
    pub fn new(
        raft: LabRaft<JournalStateMachine>,
        rt: Arc<Runtime>,
        conf: &JournalConf,
        confirm: Option<JournalConfirm>,
        session: u64,
    ) -> FsResult<Self> {
        if conf.openraft_writer_flush_batch_bytes == 0 {
            return err_box!("journal.openraft_writer_flush_batch_bytes must be greater than zero");
        }
        if conf.writer_flush_batch_ms == 0 {
            return err_box!("journal.writer_flush_batch_ms must be greater than zero");
        }
        if conf.openraft_writer_max_inflight_batches == 0 {
            return err_box!(
                "journal.openraft_writer_max_inflight_batches must be greater than zero"
            );
        }
        if session == 0 {
            return err_box!("journal writer session must be greater than zero");
        }

        Ok(Self {
            raft,
            rt,
            batch: PendingBatch::new(),
            flush_batch_bytes: conf.openraft_writer_flush_batch_bytes,
            flush_batch_size: conf.writer_flush_batch_size,
            flush_batch_duration: Duration::from_millis(conf.writer_flush_batch_ms),
            last_flush: Instant::now(),
            max_op_id: 0,
            session,
            node_id: conf.node_id()?,
            confirm,
            metrics: Master::get_metrics()?,
            inflight: InflightLimiter::new(conf.openraft_writer_max_inflight_batches),
            pending_result: None,
            stopped: Arc::new(AtomicBool::new(false)),
        })
    }

    pub fn stop_flag(&self) -> Arc<AtomicBool> {
        self.stopped.clone()
    }

    pub fn spawn(self, receiver: BlockingReceiver<JournalRecord>) -> FsResult<()> {
        let name = "openraft-journal-writer".to_string();
        thread::Builder::new().name(name.clone()).spawn(move || {
            if let Err(e) = Self::loop0(receiver, self) {
                log::error!("thread {} stop: {:?}; aborting master", name, e);
                std::process::abort();
            }
        })?;
        Ok(())
    }

    fn loop0(receiver: BlockingReceiver<JournalRecord>, mut task: Self) -> FsResult<()> {
        'cycle: loop {
            if task.stopped.get() {
                task.flush(None)?;
                return Ok(());
            }

            let duration = task.flush_batch_duration;
            let has_confirm = task.confirm.is_some();
            let mut permit = task.inflight.acquire();

            loop {
                if task.stopped.get() {
                    task.flush(None)?;
                    return Ok(());
                }

                let record = match receiver.try_recv() {
                    Ok(record) => record,

                    Err(TryRecvError::Disconnected) => {
                        task.flush(Some(permit))?;
                        return Ok(());
                    }

                    Err(TryRecvError::Empty) if !has_confirm => {
                        if task.flush_due() {
                            task.flush(Some(permit))?;
                        }
                        thread::sleep(duration);
                        continue 'cycle;
                    }

                    Err(TryRecvError::Empty) if !task.batch.is_empty() => {
                        task.flush(Some(permit))?;
                        continue 'cycle;
                    }

                    Err(TryRecvError::Empty) => match receiver.recv_timeout(duration) {
                        Ok(record) => record,
                        Err(RecvTimeoutError::Timeout) => continue 'cycle,
                        Err(RecvTimeoutError::Disconnected) => return Ok(()),
                    },
                };

                let JournalRecord { entry, .. } = record;
                let force = matches!(entry, JournalEntry::Snapshot(_));
                let op_id = entry.op_id();
                let proto = entry.to_proto()?;
                let size = proto.encoded_len() as u64;
                if task.needs_flush_before(force, size) {
                    task.flush(Some(permit))?;
                    permit = task.inflight.acquire();
                }
                task.push_record(op_id, proto, size);
                if task.stopped.get() {
                    task.flush(None)?;
                    return Ok(());
                }
                if task.needs_flush_after(force) {
                    task.flush(Some(permit))?;
                    continue 'cycle;
                }
            }
        }
    }

    fn needs_flush_before(&self, force: bool, size: u64) -> bool {
        !self.batch.is_empty()
            && (force || self.batch.bytes.saturating_add(size) > self.flush_batch_bytes)
    }

    fn flush_due(&self) -> bool {
        !self.batch.is_empty()
            && (self.batch.len() as u64 >= self.flush_batch_size
                || self.last_flush.elapsed() >= self.flush_batch_duration)
    }

    fn needs_flush_after(&self, force: bool) -> bool {
        force || self.flush_due()
    }

    fn push_record(&mut self, op_id: u64, proto: JournalEntryProto, size: u64) {
        self.max_op_id = self.max_op_id.max(op_id);
        self.batch.push(proto, size);
        self.metrics.journal_queue_len.dec();
    }

    fn flush(&mut self, permit: Option<InflightPermit>) -> FsResult<()> {
        if self.batch.is_empty() {
            return Ok(());
        }

        let entries = self.batch.len();
        crate::fault_point! {
            sync,
            name: "master.journal.before_flush",
            description: "Before a queued journal batch is proposed to raft",
            context: {"node" => self.node_id as i64, "entries" => entries as i64},
        }

        let max_op_id = self.max_op_id;
        let command = LabCommand::new(self.batch.encode_frame(self.session));

        let (responder, commit_rx, complete_rx) =
            ProgressResponder::<Config, ClientWriteResult<Config>>::new();
        let spend = self.submit(command, responder)?;
        self.spawn_settle(max_op_id, entries, spend, permit, commit_rx, complete_rx);

        self.last_flush = Instant::now();

        Ok(())
    }

    fn submit(
        &self,
        command: LabCommand,
        responder: ProgressResponder<Config, ClientWriteResult<Config>>,
    ) -> FsResult<TimeSpent> {
        self.rt
            .block_on(async {
                let spend = TimeSpent::new();
                self.raft.write(command).responder(responder).await?;
                Ok::<_, LabError>(spend)
            })
            .map_err(FsError::from)
    }

    fn spawn_settle(
        &mut self,
        max_op_id: u64,
        entries: usize,
        spend: TimeSpent,
        permit: Option<InflightPermit>,
        commit_rx: OneshotReceiverOf<Config, LogIdOf<Config>>,
        complete_rx: OneshotReceiverOf<Config, ClientWriteResult<Config>>,
    ) {
        let confirm = self.confirm.clone();
        let metrics = self.metrics;
        let node_id = self.node_id;
        let (result_tx, result_rx) = oneshot::channel();
        let prev_result = self.pending_result.replace(result_rx);

        self.rt.spawn(async move {
            let _permit = permit;
            let _ = entries; // read only by fault-injection contexts

            let committed = commit_rx.await.is_ok();
            if committed {
                crate::fault_point! {
                    sync,
                    name: "master.journal.after_flush",
                    description: "After a queued journal batch was proposed to raft",
                    context: {"node" => node_id as i64, "entries" => entries as i64},
                }
            }

            let prev_committed = match prev_result {
                Some(rx) => rx.await.unwrap_or(false),
                None => true,
            };

            // Confirm at quorum commit, not local apply: leader-first writes
            // are pre-applied before enqueue and the state machine skips this
            // node's own batches. The previous-result chain keeps commit order.
            let chain_ok = committed && prev_committed;
            let _ = result_tx.send(chain_ok);
            if chain_ok {
                if let Some(confirm) = &confirm {
                    confirm.confirm(max_op_id);
                }
            }

            let error = match complete_rx.await {
                Ok(Ok(response)) if response.data == LabResponse::Applied => {
                    metrics.journal_flush_count.inc();
                    metrics.journal_flush_time.inc_by(spend.used_us() as i64);
                    None
                }

                Ok(Ok(response)) => Some(format!(
                    "openraft journal write rejected: {:?}",
                    response.data
                )),

                Ok(Err(e)) => Some(format!("openraft journal write failed: {:?}", e)),
                Err(e) => Some(format!(
                    "openraft journal write completion channel closed: {e}"
                )),
            };

            if let Some(error) = error {
                log::error!(
                    "openraft journal write failed: node {}, op_id {}, {}; aborting master",
                    node_id,
                    max_op_id,
                    error
                );
                std::process::abort();
            }
        });
    }
}
