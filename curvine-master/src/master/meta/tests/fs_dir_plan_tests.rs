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

use curvine_config::ClusterConf;
use curvine_error::FsResult;
use curvine_model::{
    CreateFileOpts, FileAllocOpts, FileLock, LockFlags, LockType, MkdirOpts, MountInfo,
    RenameFlags, SetAttrOpts, WorkerAddress,
};
use curvine_raft::proto::raft::FsmState;
use curvine_runtime::common::{LocalTime, Utils};

use crate::master::fs::MasterFilesystem;
use crate::master::journal::{JournalApplier, JournalEntry, JournalSystem};
use crate::master::meta::inode::InodePath;
use crate::master::meta::{FsDir, InodeId, LockValidity};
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
        Utils::test_sub_dir(format!("fs-dir-plan/meta-{name}-{}", Utils::rand_str(6)));
    conf
}

struct Rig {
    fs: MasterFilesystem,
    applier: JournalApplier,
}

impl Rig {
    fn new(name: &str) -> Self {
        let cluster = cluster_conf(name);
        let fs = JournalSystem::fs_only_for_test(&cluster).unwrap();
        let mnt_mgr = Arc::new(MountManager::new(fs.clone()));
        let fsm_state = Arc::new(Mutex::new(FsmState::default()));
        let applier = JournalApplier::new(fs.fs_dir(), mnt_mgr.mount_table().clone(), fsm_state);
        Self { fs, applier }
    }

    /// Plan under a read guard and assert the metadata store is unchanged.
    fn plan<R>(&self, f: impl FnOnce(&FsDir) -> FsResult<R>) -> R {
        let fs_dir = self.fs.fs_dir();
        let dir = fs_dir.read();
        let before = dir.sum_hash().unwrap();
        let out = f(&dir).unwrap();
        assert_eq!(
            before,
            dir.sum_hash().unwrap(),
            "planning must not mutate metadata"
        );
        out
    }

    fn install(&self, entries: Vec<JournalEntry>) {
        for entry in entries {
            self.applier.apply_op(&entry).unwrap();
        }
    }

    fn resolve(&self, path: &str) -> InodePath {
        let fs_dir = self.fs.fs_dir();
        let dir = fs_dir.read();
        InodePath::resolve(dir.root_ptr(), path, &dir.store).unwrap()
    }

    fn status(&self, path: &str) -> curvine_model::FileStatus {
        self.fs.file_status(path).unwrap()
    }
}

fn writer_opts() -> CreateFileOpts {
    CreateFileOpts {
        client_name: "client".to_string(),
        ..CreateFileOpts::with_create(true)
    }
}

fn plock(client: &str, start: u64, end: u64) -> FileLock {
    FileLock {
        client_id: client.to_string(),
        owner_id: 1,
        pid: 1000,
        acquire_time: LocalTime::mills(),
        lock_type: LockType::WriteLock,
        lock_flags: LockFlags::Plock,
        start,
        end,
        session_owned: true,
    }
}

#[test]
fn planned_namespace_entries_install_the_planned_state() {
    let rig = Rig::new("namespace");

    let entry = rig.plan(|dir| {
        Ok(JournalEntry::Mkdir(
            dir.plan_mkdir("/a", MkdirOpts::with_create(false))?,
        ))
    });
    rig.install(vec![entry]);
    assert!(rig.status("/a").is_dir);

    // The missing parent directory is planned as its own entry, ahead of the file.
    let entries = rig.plan(|dir| {
        let inp = InodePath::resolve(dir.root_ptr(), "/a/b/c.txt", &dir.store)?;
        dir.plan_create_file(&inp, CreateFileOpts::with_create(true))
    });
    assert_eq!(entries.len(), 2);
    rig.install(entries);
    assert!(rig.status("/a/b").is_dir);
    assert!(!rig.status("/a/b/c.txt").is_dir);

    let entry = rig.plan(|dir| {
        let inp = InodePath::resolve(dir.root_ptr(), "/a/b/c.txt", &dir.store)?;
        Ok(JournalEntry::SetAttr(dir.plan_set_attr(
            &inp,
            SetAttrOpts {
                mode: Some(0o640),
                ..Default::default()
            },
        )?))
    });
    rig.install(vec![entry]);
    assert_eq!(rig.status("/a/b/c.txt").mode, 0o640);

    let entry = rig.plan(|dir| {
        let link = InodePath::resolve(dir.root_ptr(), "/a/sym", &dir.store)?;
        Ok(JournalEntry::Symlink(dir.plan_symlink(
            "target".to_string(),
            &link,
            false,
            0o777,
            None,
            None,
        )?))
    });
    rig.install(vec![entry]);
    assert_eq!(rig.status("/a/sym").target.as_deref(), Some("target"));

    let entries = rig.plan(|dir| {
        let src = InodePath::resolve(dir.root_ptr(), "/a/b/c.txt", &dir.store)?;
        let dst = InodePath::resolve(dir.root_ptr(), "/a/hard", &dir.store)?;
        dir.plan_link(&src, &dst)
    });
    rig.install(entries);
    assert_eq!(rig.status("/a/b/c.txt").nlink, 2);

    let entry = rig.plan(|dir| {
        let src = InodePath::resolve(dir.root_ptr(), "/a/b/c.txt", &dir.store)?;
        let dst = InodePath::resolve(dir.root_ptr(), "/a/moved.txt", &dir.store)?;
        Ok(JournalEntry::Rename(dir.plan_rename(
            &src,
            &dst,
            RenameFlags::new(0),
            LocalTime::mills() as i64,
        )?))
    });
    rig.install(vec![entry]);
    assert!(rig.fs.file_status("/a/b/c.txt").is_err());
    assert_eq!(rig.status("/a/moved.txt").name, "moved.txt");

    let entry = rig.plan(|dir| {
        let inp = InodePath::resolve(dir.root_ptr(), "/a/moved.txt", &dir.store)?;
        Ok(JournalEntry::Delete(dir.plan_delete(
            &inp,
            false,
            LocalTime::mills() as i64,
        )?))
    });
    rig.install(vec![entry]);
    assert!(rig.fs.file_status("/a/moved.txt").is_err());
}

#[test]
fn planned_block_entries_never_reuse_a_block_id() {
    let rig = Rig::new("blocks");

    let entries = rig.plan(|dir| {
        let inp = InodePath::resolve(dir.root_ptr(), "/f", &dir.store)?;
        dir.plan_create_file(&inp, writer_opts())
    });
    rig.install(entries);

    // The entry carries the block list only, so the sequence the planner
    // consumed has to survive the install.
    let mut ids = Vec::new();
    for _ in 0..2 {
        let (entry, block) = rig.plan(|dir| {
            let inp = InodePath::resolve(dir.root_ptr(), "/f", &dir.store)?;
            let inode = inp.get_last_inode().unwrap();
            dir.plan_acquire_new_block("/f", &inode, vec![], &[], 0)
        });
        ids.push(block.id);
        rig.install(vec![JournalEntry::AddBlock(entry)]);
    }
    assert_ne!(ids[0], ids[1]);
    assert_eq!(InodeId::get_id(ids[0]), rig.status("/f").id);

    let (entry, assigned) = rig.plan(|dir| {
        let inp = InodePath::resolve(dir.root_ptr(), "/f", &dir.store)?;
        let inode = inp.get_last_inode().unwrap();
        let workers = vec![WorkerAddress {
            worker_id: 1,
            hostname: "localhost".to_string(),
            ip_addr: "127.0.0.1".to_string(),
            rpc_port: 9000,
            web_port: 9001,
        }];
        dir.plan_assign_worker("/f", &inode, ids[1], &workers)
    });
    assert!(assigned.id == ids[1]);
    if let Some(entry) = entry {
        rig.install(vec![JournalEntry::AddBlock(entry)]);
    }

    let (entry, _released) = rig.plan(|dir| {
        let inp = InodePath::resolve(dir.root_ptr(), "/f", &dir.store)?;
        let inode = inp.get_last_inode().unwrap();
        dir.plan_complete_file("/f", &inode, 0, vec![], "client", false, None, None)
    });
    rig.install(vec![JournalEntry::CompleteFile(entry)]);
    assert!(rig.status("/f").is_complete);

    let (entry, _status) = rig.plan(|dir| {
        let inp = InodePath::resolve(dir.root_ptr(), "/f", &dir.store)?;
        dir.plan_reopen_file(&inp, "client")
    });
    rig.install(vec![JournalEntry::ReopenFile(entry)]);
    assert!(!rig.status("/f").is_complete);

    let (entry, del_res) = rig.plan(|dir| {
        let inp = InodePath::resolve(dir.root_ptr(), "/f", &dir.store)?;
        dir.plan_overwrite_file(&inp, CreateFileOpts::with_create(true))
    });
    assert!(del_res.blocks.contains_key(&ids[0]));
    rig.install(vec![JournalEntry::OverWriteFile(entry)]);
    assert_eq!(rig.status("/f").len, 0);

    let (entry, _del_res) = rig.plan(|dir| {
        let inp = InodePath::resolve(dir.root_ptr(), "/f", &dir.store)?;
        let inode = inp.get_last_inode().unwrap();
        dir.plan_resize("/f", &inode, FileAllocOpts::with_truncate(0))
    });
    assert!(
        entry.is_none(),
        "a resize to the current length is not journaled"
    );
}

#[test]
fn planned_lock_and_writer_entries_install_the_planned_state() {
    let rig = Rig::new("locks");

    let entries = rig.plan(|dir| {
        let inp = InodePath::resolve(dir.root_ptr(), "/f", &dir.store)?;
        dir.plan_create_file(&inp, writer_opts())
    });
    rig.install(entries);

    let validity = LockValidity::new(60_000, true);
    let lock = plock("c1", 0, 100);
    let (entry, conflict) = rig.plan(|dir| {
        let inp = InodePath::resolve(dir.root_ptr(), "/f", &dir.store)?;
        dir.plan_set_lock(&inp, lock.clone(), &validity)
    });
    assert!(conflict.is_none());
    let entry = entry.expect("a new lock changes the stored table");
    rig.install(vec![JournalEntry::SetLocks(entry)]);

    let ino = rig.status("/f").id;
    let entry = rig
        .plan(|dir| dir.plan_release_client_locks(ino, "c1"))
        .expect("the session-owned lock is dropped");
    rig.install(vec![JournalEntry::SetLocks(entry)]);

    // An unlock against the now empty table changes nothing and is not journaled.
    let (entry, _conflict) = rig.plan(|dir| {
        let inp = InodePath::resolve(dir.root_ptr(), "/f", &dir.store)?;
        let mut unlock = plock("c1", 0, u64::MAX);
        unlock.lock_type = LockType::UnLock;
        dir.plan_set_lock(&inp, unlock, &validity)
    });
    assert!(entry.is_none());

    let entry = rig
        .plan(|dir| dir.plan_release_writer(ino, "client"))
        .expect("the writer marker is dropped");
    rig.install(vec![JournalEntry::ReleaseWriter(entry)]);
    assert!(rig.status("/f").is_complete);

    // Nothing is left to release for a client that never wrote the file.
    let entry = rig.plan(|dir| dir.plan_release_writer(ino, "other"));
    assert!(entry.is_none());
}

#[test]
fn planned_mount_and_purge_entries_install_the_planned_state() {
    let rig = Rig::new("mount");

    let info = MountInfo {
        cv_path: "/m".to_string(),
        ufs_path: "/ufs".to_string(),
        mount_id: 7,
        ..Default::default()
    };
    let entry = rig.plan(|dir| Ok(JournalEntry::Mount(dir.plan_mount(info))));
    rig.install(vec![entry]);

    let entry = rig.plan(|dir| Ok(JournalEntry::UnMount(dir.plan_unmount(7))));
    rig.install(vec![entry]);

    let entries = rig.plan(|dir| {
        let inp = InodePath::resolve(dir.root_ptr(), "/a/b.txt", &dir.store)?;
        dir.plan_create_file(&inp, CreateFileOpts::with_create(true))
    });
    rig.install(entries);

    let entry = rig
        .plan(|dir| {
            Ok(dir.plan_trash_purge(
                "bin",
                LocalTime::mills() as i64,
                vec!["/a/b.txt".to_string()],
            ))
        })
        .expect("a non-empty batch is journaled");
    rig.install(vec![JournalEntry::TrashPurge(entry)]);
    assert!(rig.fs.file_status("/a/b.txt").is_err());

    let entry = rig.plan(|dir| Ok(dir.plan_trash_purge("bin", LocalTime::mills() as i64, vec![])));
    assert!(entry.is_none(), "an empty batch is not journaled");
}
