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
use std::thread;

use curvine_config::JournalConf;
use curvine_error::{FsError, FsResult};
use curvine_openraft::log::RocksLogStore;
use curvine_openraft::state_machine::StateMachine;
use curvine_openraft::{LabCommand, LabRaft, LabResponse};
use curvine_runtime::common::Utils;
use curvine_runtime::sync::channel::BlockingReceiver;
use tokio::runtime::Handle;

use crate::master::journal::{JournalBatch, JournalEntry};

pub struct SenderTask<SM: StateMachine<RocksLogStore>> {
    pub(crate) raft: LabRaft<SM>,
    pub(crate) batch: JournalBatch,
    pub(crate) flush_batch_bytes: u64,
    pub(crate) batch_bytes: u64,
    pub(crate) session: u64,
}

impl<SM: StateMachine<RocksLogStore>> SenderTask<SM> {
    pub fn new(raft: LabRaft<SM>, batch: JournalBatch, conf: &JournalConf) -> Self {
        Self {
            raft,
            batch,
            flush_batch_bytes: conf.writer_flush_batch_bytes,
            batch_bytes: 0,
            session: Utils::unique_id().max(1),
        }
    }

    pub fn spawn(self, receiver: BlockingReceiver<JournalEntry>) -> FsResult<()> {
        let runtime = Handle::try_current().map_err(|e| {
            FsError::common(format!(
                "openraft journal sender requires a tokio runtime: {e}"
            ))
        })?;
        let name = "openraft-journal-writer".to_string();
        thread::Builder::new().name(name.clone()).spawn(move || {
            if let Err(e) = Self::loop0(receiver, runtime, self) {
                log::error!("thread {} stop: {:?}; aborting master", name, e);
                std::process::abort();
            }
        })?;
        Ok(())
    }

    fn loop0(
        receiver: BlockingReceiver<JournalEntry>,
        runtime: Handle,
        mut task: Self,
    ) -> FsResult<()> {
        loop {
            match receiver.try_recv() {
                Ok(entry) => task.process(Some(entry), &runtime)?,

                Err(TryRecvError::Empty) => {
                    task.process(None, &runtime)?;

                    match receiver.recv() {
                        Some(entry) => task.process(Some(entry), &runtime)?,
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

    fn process(&mut self, entry: Option<JournalEntry>, runtime: &Handle) -> FsResult<()> {
        let Some(entry) = entry else {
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

        if force {
            self.flush(runtime)?;
        }
        Ok(())
    }

    fn flush(&mut self, runtime: &Handle) -> FsResult<()> {
        if self.batch.is_empty() {
            return Ok(());
        }

        let command = LabCommand::new(self.batch.encode()?);
        let response = runtime
            .block_on(self.raft.client_write(command))
            .map_err(|e| FsError::common(format!("openraft journal write failed: {e}")))?;
        if response.data != LabResponse::Applied {
            return Err(FsError::common(format!(
                "openraft journal write rejected: {:?}",
                response.data
            )));
        }

        self.batch_bytes = 0;
        self.batch.next();
        Ok(())
    }
}
