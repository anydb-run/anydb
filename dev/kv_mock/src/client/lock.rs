use anydb_base::TSO_LOGICAL_BIT;
use anydb_kv::{
  KeyspaceCodec, KvError, KvResult, LockedKey,
  rpc::{ForceLockResult, PessimisticReq, PessimisticResp},
};
use anydb_kv_proto::kvrpcpb;

use crate::{MockCluster, MockLock, insert_holder};

impl MockCluster {
  /// Acquires pessimistic locks for one request.
  pub async fn pessimistic_lock(
    &self,
    req: PessimisticReq,
    single: bool,
    keyspace: &KeyspaceCodec,
  ) -> KvResult<PessimisticResp> {
    let physical_li: Vec<Vec<u8>> = req
      .key_li
      .iter()
      .map(|key| keyspace.pack_key(key))
      .collect();
    let primary = keyspace.pack_key(&req.primary);
    let logical_li = req.key_li.clone();
    let mut state = self.state.borrow_mut();
    state.lock_force_single = single && req.force_single && !req.is_shared;
    state.lock_cnt += 1;
    let read_ts = req.for_update_ts.max(req.start_ts);
    // A competing active lock is always waited out; only a commit newer than
    // `read_ts` may be force-locked.
    let can_force_commit = single && req.force_single && req.return_value;
    let lock_type = if req.is_shared {
      kvrpcpb::Op::SharedLock as i32
    } else {
      kvrpcpb::Op::PessimisticLock as i32
    };
    // Validate every key before inserting any lock, so a conflict on key `i`
    // never leaves keys `0..i` orphaned in the lock table.
    for key in &physical_li {
      if let Some(holder_li) = state.lock.get(key)
        && let Some(lock) = holder_li
          .iter()
          .find(|lock| lock.start_ts != req.start_ts && !(req.is_shared && lock.is_shared()))
      {
        return Err(KvError::KeyLocked(Box::new(lock.view(key))));
      }
      if !can_force_commit
        && state
          .data
          .get(key)
          .and_then(|version_li| version_li.max_ts_after(read_ts))
          .is_some()
      {
        return Err(KvError::Conflict);
      }
    }
    let mut value_li = Vec::with_capacity(physical_li.len());
    let mut force_li = Vec::new();
    for (index, key) in physical_li.iter().enumerate() {
      let conflicting = state.lock.get(key).and_then(|holder_li| {
        holder_li
          .iter()
          .find(|lock| lock.start_ts != req.start_ts && !(req.is_shared && lock.is_shared()))
          .cloned()
      });
      if let Some(lock) = conflicting {
        return Err(KvError::KeyLocked(Box::new(lock.view(key))));
      }
      if can_force_commit
        && let Some(commit_ts) = state
          .data
          .get(key)
          .and_then(|version_li| version_li.max_ts_after(read_ts))
      {
        let value = state
          .data
          .get(key)
          .and_then(|version_li| version_li.latest_at(commit_ts))
          .cloned();
        state.lock.insert(
          key.clone(),
          vec![MockLock {
            start_ts: req.start_ts,
            primary: primary.clone(),
            ttl_ms: req.lock_ttl,
            for_update_ts: req.for_update_ts.max(commit_ts),
            value: value.clone(),
            lock_type,
            min_commit_ts: 0,
            use_async_commit: false,
            secondary_li: Vec::new(),
            txn_size: 0,
          }],
        );
        force_li.push(ForceLockResult {
          key: logical_li.get(index).cloned().unwrap_or_default(),
          value: value.clone(),
          conflict_ts: commit_ts,
        });
        value_li.push(value);
        continue;
      }
      let value = state
        .data
        .get(key)
        .and_then(|version_li| version_li.latest_at(read_ts))
        .cloned();
      value_li.push(value.clone());
      insert_holder(
        state.lock.entry(key.clone()).or_default(),
        MockLock {
          start_ts: req.start_ts,
          primary: primary.clone(),
          ttl_ms: req.lock_ttl,
          for_update_ts: req.for_update_ts,
          value,
          lock_type,
          min_commit_ts: 0,
          use_async_commit: false,
          secondary_li: Vec::new(),
          txn_size: 0,
        },
      );
    }
    Ok(PessimisticResp {
      value_li,
      conflict_li: Vec::new(),
      force_li,
    })
  }

  /// Releases every holder of `key` owned by `start_ts` when `for_update_ts`
  /// covers it.
  pub fn release_lock(&self, key: &[u8], start_ts: u64, for_update_ts: u64) {
    let mut state = self.state.borrow_mut();
    let Some(holder_li) = state.lock.get_mut(key) else {
      return;
    };
    holder_li.retain(|lock| !(lock.start_ts == start_ts && lock.for_update_ts <= for_update_ts));
    if holder_li.is_empty() {
      state.lock.remove(key);
    }
  }

  /// Whether the last pessimistic lock used `WakeUpModeForceLock`.
  pub fn last_force_single(&self) -> bool {
    self.state.borrow().lock_force_single
  }

  /// Number of pessimistic lock calls observed.
  pub fn lock_call_cnt(&self) -> u64 {
    self.state.borrow().lock_cnt
  }

  /// Makes every lock of `start_ts` look expired.
  pub fn expire_lock(&self, start_ts: u64) {
    let mut state = self.state.borrow_mut();
    for holder_li in state.lock.values_mut() {
      for lock in holder_li {
        if lock.start_ts == start_ts {
          lock.ttl_ms = 0;
        }
      }
    }
  }

  /// Marks every live lock of one transaction as async commit metadata.
  pub fn mark_async_commit(
    &self,
    start_ts: u64,
    secondary_li: Vec<Vec<u8>>,
    min_commit_ts: u64,
    txn_size: u64,
  ) {
    let mut state = self.state.borrow_mut();
    for holder_li in state.lock.values_mut() {
      for lock in holder_li {
        if lock.start_ts == start_ts {
          lock.use_async_commit = true;
          lock.secondary_li = secondary_li.clone();
          lock.min_commit_ts = min_commit_ts;
          lock.txn_size = txn_size;
        }
      }
    }
  }

  /// Reports the status of one transaction through its primary key.
  ///
  /// Returns the `kvrpcpb::Action`, the commit timestamp when already
  /// committed, the remaining TTL and the live lock view.
  pub fn check_txn_status(
    &self,
    start_ts: u64,
    primary: &[u8],
  ) -> (i32, u64, u64, Option<LockedKey>) {
    let state = self.state.borrow();
    if let Some(commit_ts) = state.commit_by_start.get(&start_ts).copied() {
      return (kvrpcpb::Action::NoAction as i32, commit_ts, 0, None);
    }
    let holder = state
      .lock
      .get(primary)
      .and_then(|holder_li| holder_li.iter().find(|lock| lock.start_ts == start_ts));
    let expired = holder.is_some_and(|lock| {
      let start_physical = lock.start_ts >> TSO_LOGICAL_BIT;
      let ttl_elapsed = start_physical >= 1_000_000
        && start_physical.saturating_add(lock.ttl_ms) <= state.physical_ms;
      lock.ttl_ms == 0 || ttl_elapsed
    });
    if expired {
      // Keep the locks: an async-commit transaction is only resolvable after
      // its secondaries were probed.
      return (kvrpcpb::Action::TtlExpireRollback as i32, 0, 0, None);
    }
    match holder {
      Some(lock) => (
        kvrpcpb::Action::NoAction as i32,
        0,
        lock.ttl_ms,
        Some(lock.view(primary)),
      ),
      None => (kvrpcpb::Action::LockNotExistRollback as i32, 0, 0, None),
    }
  }

  /// Applies one lock resolution, committing or rolling back `start_ts`.
  pub fn resolve_txn(&self, start_ts: u64, commit_ts: u64) {
    if commit_ts != 0 {
      let write_li = self.txn_write_li(start_ts);
      let txn_source = self
        .state
        .borrow()
        .prewrite_txn_source
        .get(&start_ts)
        .copied()
        .unwrap_or(0);
      self.commit_write(write_li, start_ts, commit_ts, txn_source);
    }
    self.drop_txn(start_ts);
  }

  /// Renews one lock and returns its lease.
  pub fn heartbeat_lock(&self, key: &[u8], start_ts: u64, ttl: u64) -> u64 {
    let mut state = self.state.borrow_mut();
    match state
      .lock
      .get_mut(key)
      .and_then(|holder_li| holder_li.iter_mut().find(|lock| lock.start_ts == start_ts))
    {
      Some(lock) => {
        lock.ttl_ms = ttl;
        ttl
      }
      None => 0,
    }
  }
}
