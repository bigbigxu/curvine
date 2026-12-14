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

use crate::master::fs::MasterFilesystem;
use crate::master::journal::*;
use crate::master::meta::inode::InodeView::File;
use crate::master::meta::inode::{InodePath, InodeView};
use crate::master::meta::InodeId;
use crate::master::mount::MountTable;
use crate::master::SyncFsDir;
use curvine_core_error::{err_box, CommonResult};
use curvine_error::FsError;
use curvine_model::{DeleteResult, FreeResult, RenameFlags};
use curvine_raft::proto::raft::{AppliedIndex, FsmState};
use log::{debug, warn};
use parking_lot::Mutex as SlotMutex;
use std::collections::HashMap;
use std::mem;
use std::sync::{Arc, Mutex, MutexGuard};

/// What installing one entry produced beyond the entry itself.
///
/// Only the operations that free blocks report anything: the block locations
/// come out of the install, not out of the plan, and the leader hands them to
/// the worker manager.
#[derive(Clone, Debug, Default)]
pub struct InstallResults {
    pub deleted: DeleteResult,
    pub freed: FreeResult,
}

impl InstallResults {
    pub fn merge(&mut self, other: InstallResults) {
        self.deleted.inodes += other.deleted.inodes;
        self.deleted.bytes += other.deleted.bytes;
        self.deleted.blocks.extend(other.deleted.blocks);
        self.deleted.trashed |= other.deleted.trashed;
        self.deleted.purge_pending |= other.deleted.purge_pending;

        self.freed.inodes += other.freed.inodes;
        self.freed.bytes += other.freed.bytes;
        self.freed.blocks.extend(other.freed.blocks);
    }
}

/// Leader-local slots a proposer reads once its batch is applied.
///
/// Every node installs the same entry, but only the node that proposed
/// registered a slot, so a follower replaying the batch fills nothing.
#[derive(Default)]
pub struct ResultSlots {
    slots: SlotMutex<HashMap<u64, Arc<SlotMutex<Slot>>>>,
}

#[derive(Default)]
struct Slot {
    filled: bool,
    results: InstallResults,
}

impl ResultSlots {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&self, op_id: u64) {
        self.slots
            .lock()
            .insert(op_id, Arc::new(SlotMutex::new(Slot::default())));
    }

    /// Read and drop one slot. `None` means the entry was never installed on
    /// this node, which is how a caller learns its batch went elsewhere.
    pub fn take(&self, op_id: u64) -> Option<InstallResults> {
        let slot = self.slots.lock().remove(&op_id)?;
        let mut held = slot.lock();
        if !held.filled {
            return None;
        }
        Some(mem::take(&mut held.results))
    }

    fn fill(&self, op_id: u64, results: &InstallResults) {
        let slots = self.slots.lock();
        if let Some(slot) = slots.get(&op_id) {
            let mut held = slot.lock();
            held.filled = true;
            held.results.merge(results.clone());
        }
    }
}

/// Installs one committed journal entry into the metadata store.
///
/// The install half of the journal is consensus-agnostic: the raft-rs loader
/// replays through it, and the openraft state machine applies through it. It
/// owns no log, no client and no apply worker, so either backend can drive it.
#[derive(Clone)]
pub struct JournalApplier {
    fs_dir: SyncFsDir,
    mount_table: Arc<MountTable>,
    fsm_state: Arc<Mutex<FsmState>>,
    slots: Option<Arc<ResultSlots>>,
}

impl JournalApplier {
    pub fn new(
        fs_dir: SyncFsDir,
        mount_table: Arc<MountTable>,
        fsm_state: Arc<Mutex<FsmState>>,
    ) -> Self {
        Self {
            fs_dir,
            mount_table,
            fsm_state,
            slots: None,
        }
    }

    /// Report the block locations an install frees to the proposer that is
    /// waiting for them. Only the leader registers slots, so a follower replay
    /// installs exactly as before.
    pub fn with_result_slots(mut self, slots: Arc<ResultSlots>) -> Self {
        self.slots = Some(slots);
        self
    }

    fn fsm_state(&self) -> CommonResult<MutexGuard<'_, FsmState>> {
        match self.fsm_state.lock() {
            Ok(state) => Ok(state),
            Err(e) => err_box!("fsm_state lock poisoned: {}", e),
        }
    }

    /// The watermarks the UFS replayer and the gauges read.
    pub fn fsm_state_snapshot(&self) -> CommonResult<FsmState> {
        Ok(self.fsm_state()?.clone())
    }

    /// Publish the metadata watermark one committed entry advanced to.
    pub fn set_applied(&self, applied: AppliedIndex) -> CommonResult<()> {
        self.fsm_state()?.applied = applied;
        Ok(())
    }

    /// Replace both watermarks, as an installed snapshot recorded them.
    pub fn set_fsm_state(&self, state: FsmState) -> CommonResult<()> {
        *self.fsm_state()? = state;
        Ok(())
    }

    /// Reserve the op-id watermark a restored snapshot carried, so the ids
    /// this node allocates afterwards stay above the ones already in the log.
    pub fn reserve_op_id(&self, op_id: u64) {
        self.fs_dir.read().update_op_id(op_id);
    }

    /// Checkpoint the metadata store; the returned directory is the snapshot
    /// payload a follower restores from.
    pub fn create_checkpoint(&self, id: u64) -> CommonResult<String> {
        let fs_dir = self.fs_dir.read();
        fs_dir.create_checkpoint(id)
    }

    /// Replace the metadata store with a checkpoint directory.
    ///
    /// An empty checkpoint never replaces populated metadata: a restore from a
    /// zero-byte checkpoint used to surface as FileNotFound after quorum loss
    /// (CurvineIO/curvine#1207).
    pub fn restore_checkpoint(&self, dir: &str, checkpoint_size: u64) -> CommonResult<()> {
        {
            let fs_dir = self.fs_dir.read();
            let (dir_count, file_count) = fs_dir.get_file_counts();
            if checkpoint_size == 0 && (dir_count > 0 || file_count > 0) {
                return err_box!(
                    "refusing to apply empty checkpoint at {} over filesystem with {} files and {} dirs",
                    dir,
                    file_count,
                    dir_count
                );
            }
        }

        {
            let mut fs_dir = self.fs_dir.write();
            fs_dir.restore(dir, checkpoint_size)?;
        }
        // The mount table is derived from the metadata store; rebuild it too.
        self.mount_table.restore_best_effort();
        Ok(())
    }

    /// Advance the op-id and inode-id watermarks, then install `entry`.
    ///
    /// Every replay path goes through here: the watermarks are derived from the
    /// entries themselves, so an id allocated by a proposer that never
    /// committed is still reserved after a failover.
    pub fn apply_op(&self, entry: &JournalEntry) -> CommonResult<InstallResults> {
        {
            let fs_dir = self.fs_dir.read();
            fs_dir.update_op_id(entry.op_id());
            if let Some(inode_id) = entry.inode_id() {
                fs_dir.update_last_inode_id(inode_id)?;
            }
        }

        let results = self.apply_entry(entry.clone())?;
        if let Some(slots) = &self.slots {
            slots.fill(entry.op_id(), &results);
        }
        Ok(results)
    }

    pub fn apply_entry(&self, entry: JournalEntry) -> CommonResult<InstallResults> {
        debug!("replay entry: {:?}", entry);

        let mut results = InstallResults::default();
        match entry {
            JournalEntry::Rename(e) => results.deleted = self.rename(e)?.unwrap_or_default(),
            JournalEntry::Delete(e) => results.deleted = self.delete(e)?,
            JournalEntry::Free(e) => results.freed = self.free(e)?,
            JournalEntry::TrashPurge(e) => results.deleted = self.trash_purge(e)?,
            e => self.apply_rest(e)?,
        }
        Ok(results)
    }

    fn apply_rest(&self, entry: JournalEntry) -> CommonResult<()> {
        match entry {
            JournalEntry::Mkdir(e) => self.mkdir(e),

            JournalEntry::CreateFile(e) => self.create_file(e),

            JournalEntry::OverWriteFile(e) => self.overwrite_file(e),

            JournalEntry::AddBlock(e) => self.add_block(e),

            JournalEntry::CompleteFile(e) => self.complete_file(e),

            JournalEntry::CacheInvalidation(e) => self.cache_invalidation(e),

            JournalEntry::ReopenFile(e) => self.reopen_file(e),

            JournalEntry::Mount(e) => self.mount(e),

            JournalEntry::UnMount(e) => self.unmount(e),

            JournalEntry::SetAttr(e) => self.set_attr(e),

            JournalEntry::Symlink(e) => self.symlink(e),

            JournalEntry::Link(e) => self.link(e),

            JournalEntry::SetLocks(e) => self.set_locks(e),
            JournalEntry::ReleaseWriter(e) => self.release_writer(e),

            JournalEntry::BindMount(e) => self.bind_mount(e),

            JournalEntry::UfsApplied(e) => self.ufs_applied(e),

            _ => Ok(()),
        }
    }

    fn trash_purge(&self, entry: TrashPurgeEntry) -> CommonResult<DeleteResult> {
        debug!(
            "TrashPurge: entry={} paths={}",
            entry.entry,
            entry.paths.len()
        );

        let mut fs_dir = self.fs_dir.write();
        let res = fs_dir.purge_paths(&entry.paths, entry.mtime)?;
        debug!(
            "TrashPurge: entry={} removed inodes={} bytes={}",
            entry.entry, res.inodes, res.bytes
        );
        Ok(res)
    }

    fn cache_invalidation(&self, entry: CacheInvalidationEntry) -> CommonResult<()> {
        let fs_dir = self.fs_dir.write();
        fs_dir.store.apply_cache_invalidations(entry.inodes)
    }

    fn mkdir(&self, entry: MkdirEntry) -> CommonResult<()> {
        let mut fs_dir = self.fs_dir.write();
        let inp = InodePath::resolve(fs_dir.root_ptr(), entry.path, &fs_dir.store)?;
        let name = inp.name().to_string();
        let _ = fs_dir.add_last_inode(inp, InodeView::new_dir(name, entry.dir))?;
        Ok(())
    }

    fn create_file(&self, entry: CreateFileEntry) -> CommonResult<()> {
        let mut fs_dir = self.fs_dir.write();
        let inp = InodePath::resolve(fs_dir.root_ptr(), &entry.path, &fs_dir.store)?;

        if inp.is_full() {
            warn!("create_file: file already exists: {:?}", entry);
            return Ok(());
        }
        let name = inp.name().to_string();
        let _ = fs_dir.add_last_inode(inp, InodeView::new_file(name, entry.file))?;
        Ok(())
    }

    fn reopen_file(&self, entry: ReopenFileEntry) -> CommonResult<()> {
        let fs_dir = self.fs_dir.write();
        let inp = InodePath::resolve(fs_dir.root_ptr(), &entry.path, &fs_dir.store)?;

        let mut inode = match inp.get_last_inode() {
            Some(v) => v,
            None => {
                warn!("reopen_file: file not found: {:?}", entry);
                return Ok(());
            }
        };
        let file = inode.as_file_mut()?;
        let writers_before = file.writer_clients();
        let _ = mem::replace(file, entry.file);

        fs_dir
            .store
            .apply_reopen_file(inode.as_ref(), &writers_before)?;

        Ok(())
    }

    fn overwrite_file(&self, entry: OverWriteFileEntry) -> CommonResult<()> {
        let fs_dir = self.fs_dir.write();
        let inp = InodePath::resolve(fs_dir.root_ptr(), &entry.path, &fs_dir.store)?;

        let mut inode = match inp.get_last_inode() {
            Some(v) => v,
            None => {
                warn!("overwrite_file: file not found: {:?}", entry);
                return Ok(());
            }
        };
        let file = inode.as_file_mut()?;
        let writers_before = file.writer_clients();
        let _ = mem::replace(file, entry.file);

        fs_dir
            .store
            .apply_overwrite_file(inode.as_ref(), &writers_before)?;

        Ok(())
    }

    fn add_block(&self, entry: AddBlockEntry) -> CommonResult<()> {
        let fs_dir = self.fs_dir.write();

        let inode_id = entry.blocks.first().map(|v| InodeId::get_id(v.id));

        let mut inode = match MasterFilesystem::resolve_file_inode(&fs_dir, &entry.path, inode_id) {
            Ok(v) => v,
            Err(e) => {
                warn!("add_block: file not found: {:?} {}", entry, e);
                return Ok(());
            }
        };
        let file = inode.as_file_mut()?;
        let _ = mem::replace(&mut file.blocks, entry.blocks);
        // The entry carries the block list only, so the block sequence the
        // planner consumed has to be recovered from it. Without this the next
        // block planned for this file would reuse the same id.
        if let Some(last) = file.blocks.last() {
            let next = (InodeId::get_seq(last.id) + 1) as u32;
            if file.next_seq < next {
                file.next_seq = next;
            }
        }
        fs_dir
            .store
            .apply_new_block(inode.as_ref(), &entry.commit_block)?;

        Ok(())
    }

    fn complete_file(&self, entry: CompleteFileEntry) -> CommonResult<()> {
        let fs_dir = self.fs_dir.write();

        let mut inode =
            match MasterFilesystem::resolve_file_inode(&fs_dir, &entry.path, Some(entry.file.id)) {
                Ok(v) => v,
                Err(e) => {
                    warn!("complete_file: file not found: {:?} {}", entry, e);
                    return Ok(());
                }
            };
        let file = inode.as_file_mut()?;
        let writers_before = file.writer_clients();

        let _ = mem::replace(file, entry.file);
        // Update block location
        fs_dir
            .store
            .apply_complete_file(inode.as_ref(), &writers_before, &entry.commit_blocks)?;

        Ok(())
    }

    pub fn rename(&self, entry: RenameEntry) -> CommonResult<Option<DeleteResult>> {
        let mut fs_dir = self.fs_dir.write();
        let entry_src = entry.src;
        let src_inp = InodePath::resolve(fs_dir.root_ptr(), &entry_src, &fs_dir.store)?;
        let dst_inp = InodePath::resolve(fs_dir.root_ptr(), entry.dst, &fs_dir.store)?;
        if src_inp.get_last_inode().is_none() {
            warn!("Rename: source path not found: {}", entry_src);
            return Ok(None);
        }
        let replaced = fs_dir.unprotected_rename(
            &src_inp,
            &dst_inp,
            entry.mtime,
            RenameFlags::new(entry.flags),
            if RenameFlags::new(entry.flags).exchange_mode()
                && entry.src_inode_id != 0
                && entry.dst_inode_id != 0
            {
                Some((entry.src_inode_id, entry.dst_inode_id))
            } else {
                None
            },
        )?;

        Ok(replaced)
    }

    pub fn delete(&self, entry: DeleteEntry) -> CommonResult<DeleteResult> {
        let mut fs_dir = self.fs_dir.write();
        let entry_path = entry.path;
        let inp = InodePath::resolve(fs_dir.root_ptr(), &entry_path, &fs_dir.store)?;
        if inp.get_last_inode().is_none() {
            warn!("Delete: path not found: {}", entry_path);
            return Ok(DeleteResult::new());
        }
        let deleted = fs_dir.unprotected_delete(&inp, entry.mtime)?;
        Ok(deleted)
    }

    pub fn free(&self, entry: FreeEntry) -> CommonResult<FreeResult> {
        let mut fs_dir = self.fs_dir.write();
        let inp = InodePath::resolve(fs_dir.root_ptr(), &entry.path, &fs_dir.store)?;
        let Some(inode) = inp.get_last_inode() else {
            warn!("Free: path not found: {:?}", entry);
            return Ok(FreeResult::default());
        };
        let freed = fs_dir.unprotected_free(inode, entry.mtime, entry.recursive)?;
        Ok(freed)
    }

    pub fn mount(&self, entry: MountEntry) -> CommonResult<()> {
        self.mount_table.unprotected_add_mount(entry.info.clone())?;

        let mut fs_dir = self.fs_dir.write();
        fs_dir.unprotected_store_mount(entry.info)?;
        Ok(())
    }

    pub fn bind_mount(&self, entry: MountEntry) -> CommonResult<()> {
        self.mount_table
            .unprotected_add_bind_mount(entry.info.clone())?;

        let mut fs_dir = self.fs_dir.write();
        fs_dir.unprotected_store_bind_mount(entry.info)?;
        Ok(())
    }

    pub fn unmount(&self, entry: UnMountEntry) -> CommonResult<()> {
        if !self.mount_table.has_mounted(entry.id)? {
            warn!("Unmount: id already unmounted: {:?}", entry);
            return Ok(());
        }
        self.mount_table.unprotected_umount_by_id(entry.id)?;
        let mut fs_dir = self.fs_dir.write();
        fs_dir.unprotected_unmount(entry.id)?;
        Ok(())
    }

    pub fn set_attr(&self, entry: SetAttrEntry) -> CommonResult<()> {
        let mut fs_dir = self.fs_dir.write();
        let inp = InodePath::resolve(fs_dir.root_ptr(), &entry.path, &fs_dir.store)?;
        let last_inode = match inp.get_last_inode() {
            Some(v) => v,
            None => {
                warn!("SetAttr: path not found: {:?}", entry);
                return Ok(());
            }
        };

        fs_dir.unprotected_set_attr(last_inode, entry.opts)?;
        Ok(())
    }

    pub fn symlink(&self, entry: SymlinkEntry) -> CommonResult<()> {
        let link_path = entry.link;
        let mut fs_dir = self.fs_dir.write();
        let inp = InodePath::resolve(fs_dir.root_ptr(), &link_path, &fs_dir.store)?;
        match fs_dir.unprotected_symlink(inp, entry.new_inode, entry.force) {
            Ok(_) => Ok(()),
            Err(FsError::FileAlreadyExists(_)) => {
                warn!("Symlink: file already exists: {:?}", link_path);
                Ok(())
            }
            Err(e) => Err(e.into()),
        }
    }

    pub fn link(&self, entry: LinkEntry) -> CommonResult<()> {
        let mut fs_dir = self.fs_dir.write();
        let old_path = InodePath::resolve(fs_dir.root_ptr(), &entry.src_path, &fs_dir.store)?;
        let new_path = InodePath::resolve(fs_dir.root_ptr(), &entry.dst_path, &fs_dir.store)?;

        // Get the original inode ID
        let original_inode_id = match old_path.get_last_inode() {
            Some(inode) => inode.id(),
            None => {
                warn!("Link: source path not found: {:?}", entry);
                return Ok(());
            }
        };

        if let Some(mut inode_ptr) = old_path.get_last_inode() {
            if let File(_) = inode_ptr.as_mut() {
                inode_ptr.incr_nlink(entry.mtime);
            }
        }

        match fs_dir.unprotected_link(new_path, original_inode_id, entry.mtime as u64) {
            Ok(_) => Ok(()),
            Err(FsError::FileAlreadyExists(_)) => {
                warn!("Link: dst_path already exists: {:?}", entry);
                Ok(())
            }
            Err(e) => Err(e.into()),
        }
    }

    pub fn set_locks(&self, entry: SetLocksEntry) -> CommonResult<()> {
        let fs_dir = self.fs_dir.write();
        let before = fs_dir.store.get_locks(entry.ino)?.session_owned_clients();
        fs_dir
            .store
            .apply_set_locks(entry.ino, &before, &entry.locks)
    }

    pub fn release_writer(&self, entry: ReleaseWriterEntry) -> CommonResult<()> {
        let mut fs_dir = self.fs_dir.write();
        fs_dir.release_writer(entry.ino, &entry.client)?;
        Ok(())
    }

    pub fn ufs_applied(&self, entry: UfsAppliedEntry) -> CommonResult<()> {
        let mut lock = self.fsm_state()?;
        if entry.index <= lock.ufs_applied.index {
            return Ok(());
        }
        lock.ufs_applied = AppliedIndex {
            op_id: entry.op_id,
            rpc_id: entry.rpc_id,
            term: entry.term,
            index: entry.index,
        };
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_slot_the_applier_never_filled_reads_as_missing() {
        let slots = ResultSlots::new();

        slots.register(1);
        assert!(
            slots.take(1).is_none(),
            "an entry installed on another node must not read as an empty result"
        );

        slots.register(2);
        slots.fill(2, &InstallResults::default());
        assert!(slots.take(2).is_some());
    }
}
