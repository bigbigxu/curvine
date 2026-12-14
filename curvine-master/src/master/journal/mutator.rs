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

use std::future::Future;
use std::sync::Arc;

use curvine_core_error::err_box;
use curvine_error::FsResult;
use curvine_openraft::log::RocksLogStore;
use curvine_openraft::{LabCommand, LabResponse, RaftNode};
use curvine_raft::raft::RaftClient;
use parking_lot::Mutex;
use tokio::runtime::Handle;

use crate::master::journal::{
    InstallResults, JournalApplier, JournalBatch, JournalEntry, ResultSlots, UfsAppliedEntry,
};
use crate::master::meta::FsDir;
use crate::master::openraft::journal_state_machine::JournalStateMachine;
use crate::master::openraft::txn_lock::{TxnKey, TxnLock};
use crate::master::{MasterMonitor, SyncFsDir};

/// One metadata mutation: plan against the current tree, commit the planned
/// entries, and return only after they are installed.
///
/// Planning never mutates, so a batch that fails to commit leaves nothing
/// behind. The write set stays locked from plan until apply, because two
/// mutations that read the same state cannot both be planned against it.
pub struct Mutator {
    fs_dir: SyncFsDir,
    txn: Arc<TxnLock>,
    commit: Commit,
}

enum Commit {
    /// Install on this node without consensus: the journal is disabled, or the
    /// caller is a test. One gate serialises plan and install.
    Local {
        applier: JournalApplier,
        gate: Mutex<()>,
    },
    /// Propose through raft-rs. The propose RPC answers after the leader
    /// applied the batch, so the install results are already in the slots when
    /// it returns.
    RaftRs {
        client: RaftClient,
        slots: Arc<ResultSlots>,
        rt: Handle,
        monitor: MasterMonitor,
    },
    /// Propose through openraft and wait for the leader to apply.
    Raft {
        node: Arc<RaftNode<RocksLogStore, JournalStateMachine>>,
        slots: Arc<ResultSlots>,
        rt: Handle,
    },
}

enum Scope<'a> {
    Keys(&'a [TxnKey]),
    All,
}

impl Mutator {
    pub fn local(fs_dir: SyncFsDir, applier: JournalApplier) -> Self {
        Self {
            fs_dir,
            txn: Arc::new(TxnLock::new()),
            commit: Commit::Local {
                applier,
                gate: Mutex::new(()),
            },
        }
    }

    pub fn raft_rs(
        fs_dir: SyncFsDir,
        client: RaftClient,
        slots: Arc<ResultSlots>,
        rt: Handle,
        monitor: MasterMonitor,
    ) -> Self {
        Self {
            fs_dir,
            txn: Arc::new(TxnLock::new()),
            commit: Commit::RaftRs {
                client,
                slots,
                rt,
                monitor,
            },
        }
    }

    pub fn raft(
        fs_dir: SyncFsDir,
        node: Arc<RaftNode<RocksLogStore, JournalStateMachine>>,
        slots: Arc<ResultSlots>,
        rt: Handle,
    ) -> Self {
        Self {
            fs_dir,
            txn: Arc::new(TxnLock::new()),
            commit: Commit::Raft { node, slots, rt },
        }
    }

    /// Run one mutation whose write set is a known set of keys.
    pub fn execute<R, P>(&self, keys: &[TxnKey], plan: P) -> FsResult<(R, InstallResults)>
    where
        P: FnOnce(&FsDir) -> FsResult<(Vec<JournalEntry>, R)>,
    {
        self.run(Scope::Keys(keys), plan)
    }

    /// Run one mutation whose write set is a subtree, which no set of inode
    /// keys can describe.
    pub fn execute_all<R, P>(&self, plan: P) -> FsResult<(R, InstallResults)>
    where
        P: FnOnce(&FsDir) -> FsResult<(Vec<JournalEntry>, R)>,
    {
        self.run(Scope::All, plan)
    }

    /// Commit one entry that plans nothing and installs into no namespace state.
    ///
    /// The UFS watermark marker is the only such entry: the replayer produces it
    /// after the side effects of an already-applied batch ran, and installing it
    /// advances a watermark, not the tree. It takes no write lock, because it
    /// reads nothing a namespace mutation could invalidate.
    pub fn commit_ufs_applied(&self, entry: UfsAppliedEntry) -> FsResult<()> {
        let entry = JournalEntry::UfsApplied(entry);
        match &self.commit {
            // No node replays this log, so there is no watermark to align.
            Commit::Local { .. } => Ok(()),
            Commit::RaftRs {
                client,
                slots,
                rt,
                monitor,
            } => {
                monitor.check_serving()?;
                propose(client, slots, rt, vec![entry])?;
                let dir = self.fs_dir.read();
                dir.journal_writer.note_installed(&dir)
            }
            Commit::Raft { node, slots, rt } => commit(node, slots, rt, vec![entry]).map(|_| ()),
        }
    }

    fn run<R, P>(&self, scope: Scope<'_>, plan: P) -> FsResult<(R, InstallResults)>
    where
        P: FnOnce(&FsDir) -> FsResult<(Vec<JournalEntry>, R)>,
    {
        match &self.commit {
            Commit::Local { applier, gate } => {
                let _gate = gate.lock();
                let (entries, value) = self.plan(plan)?;
                let mut installed = InstallResults::default();
                for entry in &entries {
                    installed.merge(applier.apply_op(entry)?);
                    // No consensus here, so the entry stream is only what a
                    // replaying node would receive. It is recorded after the
                    // install, the order a committed entry has.
                    let dir = self.fs_dir.read();
                    dir.journal_writer.log_installed(&dir, entry.clone())?;
                }
                Ok((value, installed))
            }

            Commit::RaftRs {
                client,
                slots,
                rt,
                monitor,
            } => {
                let _guard = match scope {
                    Scope::Keys(keys) => block_on(rt, self.txn.acquire(keys)),
                    Scope::All => block_on(rt, self.txn.acquire_all()),
                };
                // The slots are filled by the node that applied the batch, and
                // the propose is answered by the same node: only a serving
                // leader can read its own install results. Checked under the
                // write lock, because leadership can change while it waits.
                monitor.check_serving()?;
                let (entries, value) = self.plan(plan)?;
                let installed = propose(client, slots, rt, entries)?;
                // The batch never passed through the sender task, so nothing
                // else counts it towards the periodic leader snapshot.
                let dir = self.fs_dir.read();
                dir.journal_writer.note_installed(&dir)?;
                Ok((value, installed))
            }

            Commit::Raft { node, slots, rt } => {
                let _guard = match scope {
                    Scope::Keys(keys) => block_on(rt, self.txn.acquire(keys)),
                    Scope::All => block_on(rt, self.txn.acquire_all()),
                };
                let (entries, value) = self.plan(plan)?;
                let installed = commit(node, slots, rt, entries)?;
                Ok((value, installed))
            }
        }
    }

    fn plan<R, P>(&self, plan: P) -> FsResult<(Vec<JournalEntry>, R)>
    where
        P: FnOnce(&FsDir) -> FsResult<(Vec<JournalEntry>, R)>,
    {
        let dir = self.fs_dir.read();
        plan(&dir)
    }
}

fn propose(
    client: &RaftClient,
    slots: &ResultSlots,
    rt: &Handle,
    entries: Vec<JournalEntry>,
) -> FsResult<InstallResults> {
    let Some(first) = entries.first() else {
        return Ok(InstallResults::default());
    };

    let op_ids = entries
        .iter()
        .map(|entry| entry.op_id())
        .collect::<Vec<_>>();
    for op_id in &op_ids {
        slots.register(*op_id);
    }

    let mut batch = JournalBatch::new(first.op_id());
    for entry in entries {
        batch.push(entry);
    }
    let data = batch.encode()?;

    // No proposer id and no epoch: nothing was installed before the propose,
    // so the leader has to replay the batch instead of skipping it.
    let outcome = block_on(rt, client.send_propose_response_from(data, None, None));
    let installed = drain(slots, &op_ids);

    match outcome {
        Ok(_) => installed,
        Err(error) => err_box!("journal propose failed: {}", error),
    }
}

fn commit(
    node: &RaftNode<RocksLogStore, JournalStateMachine>,
    slots: &ResultSlots,
    rt: &Handle,
    entries: Vec<JournalEntry>,
) -> FsResult<InstallResults> {
    let Some(first) = entries.first() else {
        return Ok(InstallResults::default());
    };

    let op_ids = entries
        .iter()
        .map(|entry| entry.op_id())
        .collect::<Vec<_>>();
    for op_id in &op_ids {
        slots.register(*op_id);
    }

    let mut batch = JournalBatch::new(first.op_id());
    for entry in entries {
        batch.push(entry);
    }
    let command = LabCommand::new(batch.encode()?);

    let outcome = block_on(rt, async { node.client_write(command).await });
    let installed = drain(slots, &op_ids);

    match outcome {
        Ok(LabResponse::Applied) => installed,
        Ok(LabResponse::Rejected(reason)) => {
            err_box!("journal entry rejected by the state machine: {}", reason)
        }
        Err(error) => err_box!("journal propose failed: {}", error),
    }
}

/// Read the slots a batch registered, always, so a rejected batch cannot leak
/// them. A slot the applier never filled means the batch was installed on
/// another node, which this caller must not report as its own result.
fn drain(slots: &ResultSlots, op_ids: &[u64]) -> FsResult<InstallResults> {
    let mut installed = InstallResults::default();
    let mut missing = 0usize;
    for op_id in op_ids {
        match slots.take(*op_id) {
            Some(results) => installed.merge(results),
            None => missing += 1,
        }
    }

    if missing > 0 {
        return err_box!(
            "{} of {} journal entries were not installed on this node",
            missing,
            op_ids.len()
        );
    }
    Ok(installed)
}

/// Block the calling thread on one consensus round trip.
///
/// Handlers run on the runtime's blocking pool, where blocking is allowed; a
/// worker thread has to hand its core back first, which is what `block_in_place`
/// does. A thread outside any runtime blocks directly.
fn block_on<F: Future>(rt: &Handle, future: F) -> F::Output {
    if Handle::try_current().is_ok() {
        tokio::task::block_in_place(|| rt.block_on(future))
    } else {
        rt.block_on(future)
    }
}
