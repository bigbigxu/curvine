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

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use tokio::sync::RwLock;
use tokio::sync::{
    Mutex as AsyncMutex, OwnedMutexGuard, OwnedRwLockReadGuard, OwnedRwLockWriteGuard,
};

/// What one mutation needs exclusive access to from plan until apply.
///
/// The key is the entry's write set: everything the entry overwrites, and
/// nothing it merely reads. A parent directory is not part of it, because
/// replay updates a parent by read-modify-write and apply is serialized.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum TxnKey {
    /// One inode the entry carries in full.
    Inode(i64),
    /// One name inside one directory, for an entry that creates that name.
    Name { parent_id: i64, name: String },
}

const SHARDS: usize = 1024;

/// Serializes the plan-propose-apply window of concurrent mutations.
///
/// Without it two handlers can plan against the same state and the second
/// entry would overwrite the first one's effect. The lock is held across the
/// consensus round trip, so it is asynchronous: apply never takes it, and the
/// metadata store lock is never held while waiting on it.
pub struct TxnLock {
    global: Arc<RwLock<()>>,
    shards: Vec<Arc<AsyncMutex<()>>>,
}

/// Released on drop. Holding it means no other mutation touching the same
/// write set can plan, propose or apply.
pub struct TxnGuard {
    _global: GlobalGuard,
    _shards: Vec<OwnedMutexGuard<()>>,
}

enum GlobalGuard {
    Read(OwnedRwLockReadGuard<()>),
    Write(OwnedRwLockWriteGuard<()>),
}

impl Default for TxnLock {
    fn default() -> Self {
        Self::new()
    }
}

impl TxnLock {
    pub fn new() -> Self {
        let shards = (0..SHARDS)
            .map(|_| Arc::new(AsyncMutex::new(())))
            .collect::<Vec<_>>();
        Self {
            global: Arc::new(RwLock::new(())),
            shards,
        }
    }

    /// Lock one write set. Keys that land in the same shard serialize, which
    /// costs concurrency but never correctness.
    pub async fn acquire(&self, keys: &[TxnKey]) -> TxnGuard {
        let global = self.global.clone().read_owned().await;

        let mut shards = keys.iter().map(shard_of).collect::<Vec<_>>();
        shards.sort_unstable();
        shards.dedup();

        let mut guards = Vec::with_capacity(shards.len());
        for shard in shards {
            guards.push(self.shards[shard].clone().lock_owned().await);
        }

        TxnGuard {
            _global: GlobalGuard::Read(global),
            _shards: guards,
        }
    }

    /// Lock the whole namespace, for an operation whose write set is a subtree
    /// rather than a set of inodes.
    pub async fn acquire_all(&self) -> TxnGuard {
        let global = self.global.clone().write_owned().await;
        TxnGuard {
            _global: GlobalGuard::Write(global),
            _shards: Vec::new(),
        }
    }
}

fn shard_of(key: &TxnKey) -> usize {
    let mut hasher = DefaultHasher::new();
    key.hash(&mut hasher);
    (hasher.finish() % SHARDS as u64) as usize
}
