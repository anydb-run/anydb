//! Per-core write gates whose ownership follows a synchronous WAL batch.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_kv_format::WalOp;
use anydb_spi_cache::BlockCache;
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use hio_sync::{OwnedSemaphorePermit, Semaphore};
use ihash::{HashMap, HashMapExt};

use crate::{
  CommitTsGuard, LsmEngine, LsmErr, LsmResult, group::validate_wal_ops,
  group_commit::submit_sync_write,
};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum GateKey {
  Txn {
    shard_id: u64,
    txn_id: u64,
    start_ms: u64,
    start_log: u32,
  },
  Key {
    shard_id: u64,
    key: Rc<[u8]>,
  },
}

type GateMap = HashMap<GateKey, Rc<Semaphore>>;

/// RAII permit holding a per-core serialization gate for a transaction or `(shard, key)`.
pub struct GatePermit {
  map: Rc<RefCell<GateMap>>,
  key: GateKey,
  permit: Option<OwnedSemaphorePermit>,
}

impl Drop for GatePermit {
  fn drop(&mut self) {
    drop(self.permit.take());
    let mut m = self.map.borrow_mut();
    if m.get(&self.key).is_some_and(|s| Rc::strong_count(s) == 1) {
      m.remove(&self.key);
    }
  }
}

/// Explicit per-store serialization gate manager isolating transactions and `(shard, key)` ops.
#[derive(Clone, Default)]
pub struct WriteGates {
  map: Rc<RefCell<GateMap>>,
}

impl WriteGates {
  /// Creates an empty isolated per-core gate manager.
  #[must_use]
  pub fn new() -> Self {
    Self {
      map: Rc::new(RefCell::new(HashMap::new())),
    }
  }

  async fn acquire(&self, key: GateKey) -> GatePermit {
    let map = Rc::clone(&self.map);
    loop {
      let sem = {
        let mut m = map.borrow_mut();
        Rc::clone(
          m.entry(key.clone())
            .or_insert_with(|| Rc::new(Semaphore::new(1))),
        )
      };
      match sem.acquire_owned(1).await {
        Ok(permit) => {
          return GatePermit {
            map,
            key,
            permit: Some(permit),
          };
        }
        Err(_) => {
          let mut m = map.borrow_mut();
          if m.get(&key).is_some_and(|cur| Rc::ptr_eq(cur, &sem)) {
            m.remove(&key);
          }
        }
      }
    }
  }

  /// Locks one transaction record until its decision is visible.
  pub async fn acquire_txn_gate(
    &self,
    shard_id: u64,
    txn_id: u64,
    start_ts: (u64, u32),
  ) -> GatePermit {
    self
      .acquire(GateKey::Txn {
        shard_id,
        txn_id,
        start_ms: start_ts.0,
        start_log: start_ts.1,
      })
      .await
  }

  /// Acquires an exclusive `(shard_id, key)` serialization gate without allocating a permit vec.
  pub async fn acquire_key_gate(&self, shard_id: u64, key: &[u8]) -> GatePermit {
    self
      .acquire(GateKey::Key {
        shard_id,
        key: Rc::from(key),
      })
      .await
  }

  /// Acquires exclusive `(shard_id, key)` serialization gates from borrowed slices in sorted order.
  pub async fn acquire_key_gate_slices(
    &self,
    shard_id: u64,
    sorted_key_li: &[&[u8]],
  ) -> Vec<GatePermit> {
    let mut guard_li = Vec::with_capacity(sorted_key_li.len().saturating_add(1));
    for &key in sorted_key_li {
      guard_li.push(self.acquire_key_gate(shard_id, key).await);
    }
    guard_li
  }

  /// Acquires exclusive `(shard_id, key)` serialization gates in sorted key order.
  pub async fn acquire_key_gate_li(
    &self,
    shard_id: u64,
    sorted_key_li: &[Vec<u8>],
  ) -> Vec<GatePermit> {
    let mut guard_li = Vec::with_capacity(sorted_key_li.len().saturating_add(1));
    for key in sorted_key_li {
      guard_li.push(self.acquire_key_gate(shard_id, key).await);
    }
    guard_li
  }
}

impl<O: ObjStore + ObjStreamStore, D, C: BlockCache> LsmEngine<O, D, C> {
  /// Keep the commit timestamp and the caller's serialization gates together.
  /// A cancelled follower can still be published by a different group leader.
  pub async fn write_registered_sync(
    &self,
    op_li: Vec<WalOp>,
    registration: Option<CommitTsGuard>,
    permits: Vec<GatePermit>,
  ) -> LsmResult<u64> {
    if let Some(guard) = &registration
      && !Rc::ptr_eq(&guard.map, &self.inner.in_flight_commits)
    {
      return Err(LsmErr::InvalidCfg(
        "commit guard belongs to another engine".into(),
      ));
    }
    if self
      .inner
      .in_flight_commits
      .borrow()
      .has_unregistered_uncertain()
    {
      return Err(LsmErr::Uncertain);
    }
    let bytes = validate_wal_ops(&op_li)?;
    self.wait_backpressure(bytes).await?;
    submit_sync_write(&self.inner, op_li, bytes, registration, permits).await
  }
}
