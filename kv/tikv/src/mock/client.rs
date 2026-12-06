//! Mock KV client and server-side lock handling.

use std::{cell::RefCell, time::Instant};

use anydb_base::{TSO_LOGICAL_BIT, TimeoutBudget};
use anydb_kv_proto::{coprocessor, kvrpcpb};

use super::{
  MOCK_LOG_CAP, MockCluster, MockCoprCall, MockLock, compose, insert_holder, mutation_lock_type,
  mutation_write_li,
};
use crate::{
  backend::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, CoprReq, DestroyReq, FlushReq, ForceLockResult, GetReq, HeartbeatReq,
    KvClient, KvIdentity, PairLi, PessimisticReq, PessimisticResp, PrewriteReq, PrewriteResp,
    ResolveLockReq, RollbackReq, Route, ScanReq, ValueLi,
  },
  copr::CoprBatch,
  error::{KvError, KvResult, LockedKey},
  keyspace::{KeyspaceCodec, MIN_PHYSICAL_TABLE_ID},
  region::LocalRegionCache,
  txn::{MutOp, ReadMode},
};

/// One client bound to a keyspace inside a shared mock cluster.
pub struct MockTiKvClient {
  cluster: MockCluster,
  keyspace: KeyspaceCodec,
  cache: RefCell<LocalRegionCache>,
}

impl Clone for MockTiKvClient {
  /// Clones the cluster and keyspace handles with an independent region cache.
  fn clone(&self) -> Self {
    Self::new(self.cluster.clone(), self.keyspace.clone())
  }
}

impl MockTiKvClient {
  /// Binds a client to one keyspace.
  pub fn new(cluster: MockCluster, keyspace: KeyspaceCodec) -> Self {
    Self {
      cluster,
      keyspace,
      cache: RefCell::new(LocalRegionCache::default()),
    }
  }

  /// Shared cluster handle.
  #[inline]
  pub fn cluster(&self) -> &MockCluster {
    &self.cluster
  }

  /// Configured API v2 keyspace.
  #[inline]
  pub fn keyspace(&self) -> &KeyspaceCodec {
    &self.keyspace
  }

  /// Local region cache.
  #[inline]
  pub fn cache(&self) -> &RefCell<LocalRegionCache> {
    &self.cache
  }

  /// Refreshes the local region cache from the cluster.
  pub fn refresh_cache(&self) {
    self.cluster.fill_cache(&mut self.cache.borrow_mut());
  }
}

impl KvIdentity for MockTiKvClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    &self.keyspace
  }

  fn cluster_id(&self) -> u64 {
    self.cluster.cluster_id()
  }
}

impl MockTiKvClient {
  /// Runs a read under an explicit routing mode.
  async fn get_mode(&self, req: &GetReq, mode: ReadMode) -> KvResult<ValueLi> {
    if let Some(kind) = req.budget.expired_kind(req.now) {
      return Err(KvError::Timeout(kind));
    }
    if mode != ReadMode::Leader && self.cluster.stale_not_ready(req.ts) {
      return Err(KvError::DataNotReady);
    }
    Ok(
      req
        .key_li
        .iter()
        .map(|key| {
          let physical = self.keyspace.pack_key(key);
          self.cluster.get_value(&physical, req.ts)
        })
        .collect(),
    )
  }

  /// Runs a scan under an explicit routing mode and direction.
  async fn scan_mode(&self, req: &ScanReq, mode: ReadMode, reverse: bool) -> KvResult<PairLi> {
    if let Some(kind) = req.budget.expired_kind(req.now) {
      return Err(KvError::Timeout(kind));
    }
    {
      let mut state = self.cluster.state.borrow_mut();
      state.scan_call_cnt = state.scan_call_cnt.saturating_add(1);
      if state.scan_limit_li.len() >= MOCK_LOG_CAP {
        state.scan_limit_li.drain(..MOCK_LOG_CAP / 2);
      }
      state.scan_limit_li.push(req.limit);
      if req.not_fill_cache && req.request_source.as_str() == "internal_ddl" {
        state.internal_ddl_scan_cnt = state.internal_ddl_scan_cnt.saturating_add(1);
      }
    }
    if mode != ReadMode::Leader && self.cluster.stale_not_ready(req.ts) {
      return Err(KvError::DataNotReady);
    }
    let range = self.keyspace.pack_range(&req.begin, &req.end);
    let pair_li = if reverse {
      self
        .cluster
        .scan_range_reverse(&range.start, &range.end, req.ts, req.limit)
    } else {
      self
        .cluster
        .scan_range(&range.start, &range.end, req.ts, req.limit)
    };
    let mut out = Vec::with_capacity(pair_li.len());
    for (physical, value) in pair_li {
      out.push((self.keyspace.strip_key(&physical)?.to_vec(), value));
    }
    Ok(out)
  }

  /// Records the lock table written by one prewrite round.
  ///
  /// Prewrite replaces the pessimistic lock of every mutated key and publishes
  /// lock-only and shared-lock mutations, so a concurrent request observes the
  /// same conflict surface as on a real TiKV.
  fn store_prewrite_lock_li(&self, req: &PrewriteReq, min_commit_ts: u64, async_commit: bool) {
    let primary = self.keyspace.pack_key(&req.primary);
    let secondary_li: Vec<Vec<u8>> = req
      .secondary_li
      .iter()
      .map(|key| self.keyspace.pack_key(key))
      .collect();
    let mut state = self.cluster.state.borrow_mut();
    for entry in &req.mutation_li {
      let physical = self.keyspace.pack_key(&entry.key);
      let value = match entry.op {
        MutOp::Put => Some(entry.value.clone()),
        MutOp::Delete | MutOp::Lock | MutOp::SharedLock => None,
      };
      insert_holder(
        state.lock.entry(physical).or_default(),
        MockLock {
          start_ts: req.start_ts,
          primary: primary.clone(),
          ttl_ms: req.lock_ttl,
          for_update_ts: req.for_update_ts,
          value,
          lock_type: mutation_lock_type(entry.op),
          min_commit_ts,
          use_async_commit: async_commit,
          secondary_li: secondary_li.clone(),
          txn_size: req.txn_size,
        },
      );
    }
  }
}

impl KvClient for MockTiKvClient {
  async fn tso(&self) -> KvResult<u64> {
    Ok(self.cluster.tso_one())
  }

  async fn get(&self, req: GetReq) -> KvResult<ValueLi> {
    match self.get_mode(&req, req.mode).await {
      Err(KvError::DataNotReady) => {
        self.cluster.record_stale_fallback();
        self.get_mode(&req, ReadMode::Leader).await
      }
      other => other,
    }
  }

  async fn scan(&self, req: ScanReq) -> KvResult<PairLi> {
    match self.scan_mode(&req, req.mode, false).await {
      Err(KvError::DataNotReady) => {
        self.cluster.record_stale_fallback();
        self.scan_mode(&req, ReadMode::Leader, false).await
      }
      other => other,
    }
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<PairLi> {
    match self.scan_mode(&req, req.mode, true).await {
      Err(KvError::DataNotReady) => {
        self.cluster.record_stale_fallback();
        self.scan_mode(&req, ReadMode::Leader, true).await
      }
      other => other,
    }
  }

  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    let one_pc = {
      let mut state = self.cluster.state.borrow_mut();
      state.prewrite_call_cnt = state.prewrite_call_cnt.saturating_add(1);
      if state.conflict_once {
        state.conflict_once = false;
        return Err(KvError::Conflict);
      }
      state.one_pc_enabled && req.try_one_pc
    };
    for entry in &req.mutation_li {
      let physical = self.keyspace.pack_key(&entry.key);
      match entry.assertion {
        Some(kvrpcpb::Assertion::Exist) => {
          if self.cluster.get_value(&physical, req.start_ts).is_none() {
            return Err(KvError::Conflict);
          }
        }
        Some(kvrpcpb::Assertion::NotExist) => {
          if self.cluster.get_value(&physical, req.start_ts).is_some() {
            return Err(KvError::Conflict);
          }
        }
        Some(kvrpcpb::Assertion::None) | None => {}
      }
      // A version committed after the effective check timestamp, or a lock
      // owned by another transaction, makes the prewrite fail exactly like
      // TiKV. A pessimistic transaction that force-locked the key checks at
      // `for_update_ts`, not at `start_ts`; shared lock mutations coexist with
      // other shared holders.
      let check_ts = if self.cluster.holds_lock(&physical, req.start_ts) {
        req.for_update_ts.max(req.start_ts)
      } else {
        req.start_ts
      };
      if self.cluster.has_conflict_kind(
        &physical,
        req.start_ts,
        check_ts,
        entry.op == MutOp::SharedLock,
      ) {
        return Err(KvError::Conflict);
      }
    }
    let write_li = mutation_write_li(&self.keyspace, &req.mutation_li);
    // A server-side commit timestamp comes from TSO, so it must be newer than
    // every start timestamp allocated before the prewrite. An explicit start
    // timestamp outside this cluster's clock keeps the local `start_ts + 1`
    // fallback instead of jumping to the simulator's wall clock.
    let tso_ts = self.cluster.tso_one();
    let same_clock = req.start_ts >> TSO_LOGICAL_BIT == tso_ts >> TSO_LOGICAL_BIT;
    let base_ts = if same_clock {
      tso_ts.max(req.start_ts.saturating_add(1))
    } else {
      req.start_ts.saturating_add(1)
    };
    if one_pc {
      let commit_ts = req.min_commit_ts.max(base_ts);
      self
        .cluster
        .commit_write(write_li, req.start_ts, commit_ts, req.txn_source);
      self.cluster.drop_txn(req.start_ts);
      return Ok(PrewriteResp {
        min_commit_ts: commit_ts,
        one_pc_commit_ts: commit_ts,
        already_committed_ts: 0,
        region_cnt: 1,
      });
    }
    // An async commit is decided once every prewrite succeeds. The response
    // timestamp is what a reader resolves the surviving locks with, so the
    // locks must carry it; when it exceeds the client's upper bound the client
    // falls back to 2PC and the locks stay ordinary locks.
    let min_commit_ts = req.min_commit_ts.max(base_ts);
    let async_commit =
      req.use_async_commit && min_commit_ts != 0 && min_commit_ts <= req.max_commit_ts;
    self
      .cluster
      .prewrite_store_with_source(req.start_ts, write_li, req.txn_source);
    self.store_prewrite_lock_li(&req, min_commit_ts, async_commit);
    Ok(PrewriteResp {
      min_commit_ts,
      one_pc_commit_ts: 0,
      already_committed_ts: 0,
      region_cnt: 1,
    })
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    let txn_source = {
      let mut state = self.cluster.state.borrow_mut();
      state.commit_call_cnt = state.commit_call_cnt.saturating_add(1);
      state
        .prewrite_txn_source
        .get(&req.start_ts)
        .copied()
        .unwrap_or(0)
    };
    let write_li = self.cluster.txn_write_li(req.start_ts);
    self
      .cluster
      .commit_write(write_li, req.start_ts, req.commit_ts, txn_source);
    self.cluster.drop_txn(req.start_ts);
    Ok(CommitResp {
      commit_ts: req.commit_ts,
    })
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.cluster.drop_txn(req.start_ts);
    Ok(())
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    let single = req.force_single && req.key_li.len() <= 1;
    let wait_on_active = req.wait_on_active;
    self
      .cluster
      .pessimistic_lock(req, single, wait_on_active, &self.keyspace)
      .await
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    for key in &req.key_li {
      let physical = self.keyspace.pack_key(key);
      self
        .cluster
        .release_lock(&physical, req.start_ts, req.for_update_ts);
    }
    Ok(())
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    if let Some(commit_ts) = self.cluster.commit_ts_for(req.start_ts) {
      return Ok(CheckSecondaryResp {
        lock_li: Vec::new(),
        commit_ts,
      });
    }
    let lock_li = self
      .cluster
      .txn_lock_li(req.start_ts)
      .into_iter()
      .filter(|lock| req.key_li.is_empty() || req.key_li.contains(&lock.key))
      .collect();
    Ok(CheckSecondaryResp {
      lock_li,
      commit_ts: 0,
    })
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    let primary = req.primary.clone();
    let (action, commit_ts, lock_ttl, lock) = self.cluster.check_txn_status(req.lock_ts, &primary);
    Ok(CheckTxnStatusResp {
      lock_ttl,
      commit_ts,
      action,
      lock,
    })
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    self.cluster.resolve_txn(req.start_ts, req.commit_ts);
    Ok(())
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    let primary = self.keyspace.pack_key(&req.primary);
    Ok(self.cluster.heartbeat_lock(&primary, req.start_ts, req.ttl))
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    for entry in &req.mutation_li {
      let physical = self.keyspace.pack_key(&entry.key);
      let value = match entry.op {
        MutOp::Put => Some(entry.value.clone()),
        MutOp::Delete => None,
        MutOp::Lock | MutOp::SharedLock => continue,
      };
      self
        .cluster
        .txn_buffer_insert(req.start_ts, physical, value);
    }
    Ok(())
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<ValueLi> {
    Ok(
      req
        .key_li
        .iter()
        .map(|key| {
          let physical = self.keyspace.pack_key(key);
          self
            .cluster
            .txn_buffer_get(req.start_ts, &physical)
            .flatten()
        })
        .collect(),
    )
  }

  async fn get_store_safe_ts(
    &self,
    _store_id: u64,
    _start: &[u8],
    _end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    if let Some(kind) = budget.expired_kind(now) {
      return Err(KvError::Timeout(kind));
    }
    let state = self.cluster.state.borrow();
    Ok(compose(state.physical_ms, state.logical))
  }

  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    if let Some(kind) = req.budget.expired_kind(req.now) {
      return Err(KvError::Timeout(kind));
    }
    let store_id = req.task_li.first().map_or(0, |task| task.store_id);
    {
      let mut state = self.cluster.state.borrow_mut();
      if state.copr_call_li.len() >= MOCK_LOG_CAP {
        state.copr_call_li.drain(..MOCK_LOG_CAP / 2);
      }
      state.copr_call_li.push(MockCoprCall {
        paging_size: req.paging_size,
        is_cache_enabled: req.is_cache_enabled,
        single_region: req.single_region,
        task_cnt: req.task_li.len(),
        store_id,
      });
    }
    let mut batch = self.cluster.run_plan(&req);
    if req.paging_size > 0
      && req.task_li.len() == 1
      && let Some(task) = req.task_li.first()
    {
      // One page at a time. Rows carry opaque logical handles; the covered
      // range ends at the packed handle of the page's last row so the next
      // request resumes strictly after it.
      let start = self
        .keyspace
        .strip_key(&task.range.start)
        .unwrap_or(&task.range.start);
      if let Some(index) = batch
        .row_li
        .iter()
        .position(|row| !row.handle.is_empty() && row.handle.as_slice() == start)
      {
        batch.row_li.drain(..=index);
      }
      let keep = usize::try_from(req.paging_size).unwrap_or(usize::MAX);
      if batch.row_li.len() > keep
        && let Some(last) = keep
          .checked_sub(1)
          .and_then(|index| batch.row_li.get(index))
          .map(|row| row.handle.clone())
        && !last.is_empty()
      {
        batch.row_li.truncate(keep);
        batch.next_range = Some(coprocessor::KeyRange {
          start: task.range.start.clone(),
          end: self.keyspace.pack_key(&last),
        });
      }
    }
    Ok(batch)
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    if let Some(kind) = req.budget().expired_kind(req.now()) {
      return Err(KvError::Timeout(kind));
    }
    self
      .keyspace
      .validate_unsafe_destroy_range(req.start(), req.end(), MIN_PHYSICAL_TABLE_ID)?;
    self
      .cluster
      .destroy_range(req.start().to_vec(), req.end().to_vec());
    Ok(())
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    if self.cache.borrow().is_empty() {
      self.refresh_cache();
    }
    self.cluster.route(start, end)
  }

  fn uses_encoded_plan(&self) -> bool {
    false
  }
}

impl MockCluster {
  /// Acquires pessimistic locks for one request.
  pub async fn pessimistic_lock(
    &self,
    req: PessimisticReq,
    single: bool,
    wait_on_active: bool,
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
    let can_steal_active = !wait_on_active && single && req.force_single && req.return_value;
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
        && !can_steal_active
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
        if can_steal_active {
          // Force-lock acquires the key while reporting the conflicting value.
          state.lock.insert(
            key.clone(),
            vec![MockLock {
              start_ts: req.start_ts,
              primary: primary.clone(),
              ttl_ms: req.lock_ttl,
              // Force-locking bumps `for_update_ts` past the conflicting lock
              // so a later rollback must echo the bumped value.
              for_update_ts: req.for_update_ts.max(lock.start_ts.saturating_add(1)),
              value: lock.value.clone(),
              lock_type,
              min_commit_ts: 0,
              use_async_commit: false,
              secondary_li: Vec::new(),
              txn_size: 0,
            }],
          );
          force_li.push(ForceLockResult {
            key: logical_li.get(index).cloned().unwrap_or_default(),
            value: lock.value.clone(),
            conflict_ts: lock.start_ts,
          });
          value_li.push(lock.value);
          continue;
        }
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
            for_update_ts: req.for_update_ts.max(commit_ts.saturating_add(1)),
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
    let expired = holder.is_some_and(|lock| lock.ttl_ms == 0);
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
