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

use std::sync::mpsc::TryRecvError;
use std::thread::{self, JoinHandle};

use curvine_config::JournalConf;
use curvine_error::{FsError, FsResult};
use curvine_openraft::log::RocksLogStore;
use curvine_openraft::state_machine::StateMachine;
use curvine_openraft::{LabCommand, LabError, LabRaft, LabResponse};
use curvine_runtime::common::{TimeSpent, Utils};
use curvine_runtime::sync::channel::BlockingReceiver;
use tokio::runtime::Handle;

use crate::master::journal::{JournalBatch, JournalEntry, JournalRecord};
use crate::master::{Master, MasterMetrics};

pub struct SenderTask<SM: StateMachine<RocksLogStore>> {
    pub(crate) raft: LabRaft<SM>,
    pub(crate) node_id: u64,
    pub(crate) batch: JournalBatch,
    pub(crate) flush_batch_bytes: u64,
    pub(crate) batch_bytes: u64,
    pub(crate) session: u64,
    pub(crate) metrics: &'static MasterMetrics,
}

impl<SM: StateMachine<RocksLogStore>> SenderTask<SM> {
    pub fn new(raft: LabRaft<SM>, node_id: u64, conf: &JournalConf) -> FsResult<Self> {
        if conf.writer_flush_batch_bytes == 0 {
            return Err(FsError::invalid_argument(
                "journal.writer_flush_batch_bytes must be greater than zero for openraft",
            ));
        }

        Ok(Self {
            raft,
            node_id,
            batch: JournalBatch::new(0),
            flush_batch_bytes: conf.writer_flush_batch_bytes,
            batch_bytes: 0,
            session: Utils::unique_id().max(1),
            metrics: Master::get_metrics()?,
        })
    }

    pub fn spawn(self, receiver: BlockingReceiver<JournalRecord>) -> FsResult<JoinHandle<()>> {
        let runtime = Handle::try_current().map_err(|e| {
            FsError::common(format!(
                "openraft journal sender requires a tokio runtime: {e}"
            ))
        })?;
        let name = "openraft-journal-writer".to_string();
        let handle = thread::Builder::new().name(name.clone()).spawn(move || {
            if let Err(e) = Self::loop0(receiver, runtime, self) {
                log::error!("thread {} stop: {:?}; aborting master", name, e);
                std::process::abort();
            }
        })?;
        Ok(handle)
    }

    fn loop0(
        receiver: BlockingReceiver<JournalRecord>,
        runtime: Handle,
        mut task: Self,
    ) -> FsResult<()> {
        loop {
            match receiver.try_recv() {
                Ok(record) => task.process(Some(record), &runtime)?,

                Err(TryRecvError::Empty) => {
                    task.process(None, &runtime)?;

                    match receiver.recv() {
                        Some(record) => task.process(Some(record), &runtime)?,
                        None => return Ok(()),
                    }
                }

                Err(TryRecvError::Disconnected) => {
                    task.process(None, &runtime)?;
                    return Ok(());
                }
            }
        }
    }

    fn process(&mut self, record: Option<JournalRecord>, runtime: &Handle) -> FsResult<()> {
        let Some((entry, _)) = record else {
            return self.flush(runtime);
        };

        let force = matches!(entry, JournalEntry::Snapshot(_));
        if !self.batch.is_empty() && force {
            self.flush(runtime)?;
        }

        let size = entry.encode_size()? as u64;
        if !force && self.batch_bytes.saturating_add(size) > self.flush_batch_bytes {
            self.flush(runtime)?;
        }

        self.batch.session_id = self.session;
        self.batch.push(entry);
        self.batch_bytes = self.batch_bytes.saturating_add(size);
        self.metrics.journal_queue_len.dec();

        if force {
            self.flush(runtime)?;
        }
        Ok(())
    }

    fn flush(&mut self, runtime: &Handle) -> FsResult<()> {
        if self.batch.is_empty() {
            return Ok(());
        }

        let spend = TimeSpent::new();
        let entries = self.batch.len() as i64;
        let _ = entries;

        crate::fault_point! {
            sync,
            name: "master.journal.before_flush",
            description: "Before a queued journal batch is proposed to openraft",
            context: {"node" => self.node_id as i64, "entries" => entries},
        }
        let command = LabCommand::new(self.batch.encode()?);
        let response = runtime
            .block_on(self.raft.client_write(command))
            .map_err(|e| FsError::from(LabError::from(e)))?;
        crate::fault_point! {
            sync,
            name: "master.journal.after_flush",
            description: "After a queued journal batch was proposed to openraft",
            context: {"node" => self.node_id as i64, "entries" => entries},
        }
        if response.data != LabResponse::Applied {
            return Err(FsError::from(LabError::other(format!(
                "openraft journal write rejected: {:?}",
                response.data
            ))));
        }

        self.metrics.journal_flush_count.inc();
        self.metrics
            .journal_flush_time
            .inc_by(spend.used_us() as i64);
        self.batch_bytes = 0;
        self.batch.next();
        Ok(())
    }
}
