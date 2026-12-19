//! Mock KV client and server-side lock handling.

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  time::Instant,
};

use anydb_base::{AdaptiveWindow, TSO_LOGICAL_BIT, TimeoutBudget, WindowCfg};
use anydb_kv::{
  CoprBatch, CoprReq, DEFAULT_REGION_CAPACITY, DestroyReq, GetReq, KeyLi, KeyPage, KeyspaceCodec,
  KvClient, KvError, KvIdentity, KvResult, LocalRegionCache, LockedKey, MIN_PHYSICAL_TABLE_ID,
  ReadMode, Route, ScanLockReq, ScanLockResp, ScanReq, TxnHeartbeatHub, bound_scan_byte,
  rpc::{ForceLockResult, PessimisticReq, PessimisticResp},
};
use anydb_kv_proto::{coprocessor, kvrpcpb};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{
  MOCK_LOG_CAP, MockCluster, MockCoprCall, MockLock, PairLi, ValueLi,
  cluster::ScanRangeReq,
  compose, insert_holder,
  route_util::{push_route_li, route_li_from_split},
};

thread_local! {
  /// Per-core heartbeat hub shared by every mock transaction.
  static HEARTBEAT_HUB: RefCell<Option<Rc<TxnHeartbeatHub<MockTiKvClient>>>> =
    const { RefCell::new(None) };
}

/// One client bound to a keyspace inside a shared mock cluster.
pub struct MockTiKvClient {
  pub(super) cluster: MockCluster,
  pub(super) keyspace: KeyspaceCodec,
  pub(super) cache: RefCell<LocalRegionCache>,
  pub(super) cache_gen: Cell<u64>,
  pub(super) capacity: usize,
  /// Per-store adaptive windows shared with the coprocessor path.
  pub(super) window_map: RefCell<HashMap<u64, Rc<AdaptiveWindow>>>,
}

impl Clone for MockTiKvClient {
  /// Clones the cluster and keyspace handles with an independent region cache.
  fn clone(&self) -> Self {
    Self::with_capacity(self.cluster.clone(), self.keyspace.clone(), self.capacity)
  }
}

impl MockTiKvClient {
  /// Binds a client to one keyspace.
  pub fn new(cluster: MockCluster, keyspace: KeyspaceCodec) -> Self {
    Self::with_capacity(cluster, keyspace, DEFAULT_REGION_CAPACITY)
  }

  /// Binds a client to one keyspace with a bounded region cache.
  ///
  /// A small capacity makes a wide range span more regions than the cache can
  /// hold, which is what the chunked routing path has to handle.
  pub fn with_capacity(cluster: MockCluster, keyspace: KeyspaceCodec, capacity: usize) -> Self {
    let capacity = capacity.max(1);
    let cache_gen = Cell::new(cluster.region_gen());
    Self {
      cluster,
      keyspace,
      cache: RefCell::new(LocalRegionCache::new(capacity)),
      cache_gen,
      capacity,
      window_map: RefCell::new(HashMap::new()),
    }
  }

  /// Makes every async KV call yield once before executing.
  pub fn set_yield_each_call(&self, enabled: bool) {
    self.cluster.set_yield_each_call(enabled);
  }

  /// Cooperative point for tests that must observe intermediate DDL phases.
  pub(super) async fn yield_point(&self) {
    if !self.cluster.yield_each_call() {
      return;
    }
    while !self.cluster.take_yield_permit() {
      hio::yield_now().await;
      if !self.cluster.yield_each_call() {
        return;
      }
    }
  }

  /// Seeds a lock directly in this client's keyspace for testing `ScanLock`.
  pub fn seed_lock(
    &self,
    key: &[u8],
    primary: &[u8],
    start_ts: u64,
    ttl_ms: u64,
    lock_type: kvrpcpb::Op,
  ) {
    self.cluster.seed_lock(
      &self.keyspace.pack_key(key),
      &self.keyspace.pack_key(primary),
      start_ts,
      ttl_ms,
      lock_type,
    );
  }

  /// Drops stale cached region entries when the mock cluster topology changed.
  fn sync_cache_gen(&self, cache: &mut LocalRegionCache) {
    let current = self.cluster.region_gen();
    if self.cache_gen.get() != current {
      *cache = LocalRegionCache::new(self.capacity);
      self.cache_gen.set(current);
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
    let mut cache = self.cache.borrow_mut();
    self.sync_cache_gen(&mut cache);
    self.cluster.fill_cache(&mut cache);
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
    if mode == ReadMode::RcCheckTs {
      return self.get_check_ts(req);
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

  /// Reads at the snapshot timestamp while checking for newer writes.
  ///
  /// `ReadMode::RcCheckTs` is the read-committed and SSI validation probe:
  /// TiKV reports a key still locked by another transaction as `KeyLocked` and
  /// a key whose latest commit is newer than the snapshot as `Conflict`, so the
  /// simulator checks the lock table first and then the version list.
  fn get_check_ts(&self, req: &GetReq) -> KvResult<ValueLi> {
    let mut out = Vec::with_capacity(req.key_li.len());
    for key in &req.key_li {
      let physical = self.keyspace.pack_key(key);
      if let Some(lock) = self.cluster.live_lock(&physical, req.ts) {
        return Err(KvError::KeyLocked(Box::new(lock)));
      }
      if self.cluster.has_commit_after(&physical, req.ts) {
        return Err(KvError::Conflict);
      }
      out.push(self.cluster.get_value(&physical, req.ts));
    }
    Ok(out)
  }

  /// Runs a scan under an explicit routing mode and direction.
  async fn scan_mode(
    &self,
    req: &ScanReq,
    mode: ReadMode,
    reverse: bool,
    byte_max: usize,
    key_only: bool,
  ) -> KvResult<(PairLi, bool)> {
    if let Some(kind) = req.budget.expired_kind(req.now) {
      return Err(KvError::Timeout(kind));
    }
    {
      let mut state = self.cluster.state.borrow_mut();
      state.scan_call_cnt = state.scan_call_cnt.saturating_add(1);
      if req.request_source.as_str() != "internal_catalog" {
        state.user_scan_call_cnt = state.user_scan_call_cnt.saturating_add(1);
      }
      if state.scan_limit_li.len() >= MOCK_LOG_CAP {
        state.scan_limit_li.drain(..MOCK_LOG_CAP / 2);
      }
      state.scan_limit_li.push(req.limit);
      if state.scan_key_only_li.len() >= MOCK_LOG_CAP {
        state.scan_key_only_li.drain(..MOCK_LOG_CAP / 2);
      }
      state.scan_key_only_li.push(key_only);
      if req.not_fill_cache && req.request_source.as_str() == "internal_ddl" {
        state.internal_ddl_scan_cnt = state.internal_ddl_scan_cnt.saturating_add(1);
      }
    }
    if mode != ReadMode::Leader && self.cluster.stale_not_ready(req.ts) {
      return Err(KvError::DataNotReady);
    }
    let range = self.keyspace.pack_range(&req.begin, &req.end);
    let (pair_li, has_more) = self.cluster.scan_range_page(ScanRangeReq {
      start: &range.start,
      end: &range.end,
      ts: req.ts,
      limit: req.limit,
      reverse,
      byte_max,
      key_only,
    });
    let mut out = Vec::with_capacity(pair_li.len());
    for (physical, value) in pair_li {
      out.push((self.keyspace.strip_key(&physical)?.to_vec(), value));
    }
    Ok((out, has_more))
  }

  /// Runs one scan with the mock's leader fallback on an unready replica.
  async fn scan_with_fallback(
    &self,
    req: &ScanReq,
    reverse: bool,
    byte_max: usize,
    key_only: bool,
  ) -> KvResult<(PairLi, bool)> {
    match self
      .scan_mode(req, req.mode, reverse, byte_max, key_only)
      .await
    {
      Err(KvError::DataNotReady) => {
        self.cluster.record_stale_fallback();
        self
          .scan_mode(req, ReadMode::Leader, reverse, byte_max, key_only)
          .await
      }
      other => other,
    }
  }
}

impl KvClient for MockTiKvClient {
  fn heartbeat_hub(&self) -> Option<Rc<TxnHeartbeatHub<Self>>> {
    Some(HEARTBEAT_HUB.with(|cell| {
      cell
        .borrow_mut()
        .get_or_insert_with(|| TxnHeartbeatHub::spawn(self.clone()))
        .clone()
    }))
  }

  async fn tso(&self) -> KvResult<u64> {
    self.yield_point().await;
    Ok(self.cluster.tso_one())
  }

  async fn get(&self, req: GetReq) -> KvResult<ValueLi> {
    self.yield_point().await;
    match self.get_mode(&req, req.mode).await {
      Err(KvError::DataNotReady) => {
        self.cluster.record_stale_fallback();
        self.get_mode(&req, ReadMode::Leader).await
      }
      other => other,
    }
  }

  async fn scan(&self, req: ScanReq) -> KvResult<PairLi> {
    self.yield_point().await;
    Ok(self.scan_with_fallback(&req, false, 0, false).await?.0)
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<PairLi> {
    self.yield_point().await;
    Ok(self.scan_with_fallback(&req, true, 0, false).await?.0)
  }

  async fn scan_byte(&self, req: ScanReq, byte_max: usize) -> KvResult<PairLi> {
    self.yield_point().await;
    let pair_li = self
      .scan_with_fallback(&req, false, byte_max, false)
      .await?
      .0;
    Ok(bound_scan_byte(pair_li, byte_max))
  }

  async fn scan_key(&self, req: ScanReq) -> KvResult<KeyLi> {
    let pair_li = self.scan_with_fallback(&req, false, 0, true).await?.0;
    Ok(pair_li.into_iter().map(|(key, _)| key).collect())
  }

  async fn scan_key_reverse(&self, req: ScanReq) -> KvResult<KeyLi> {
    let pair_li = self.scan_with_fallback(&req, true, 0, true).await?.0;
    Ok(pair_li.into_iter().map(|(key, _)| key).collect())
  }

  async fn scan_key_byte(&self, req: ScanReq, byte_max: usize) -> KvResult<KeyPage> {
    let (pair_li, has_more) = self.scan_with_fallback(&req, false, byte_max, true).await?;
    Ok(KeyPage {
      key_li: pair_li.into_iter().map(|(key, _)| key).collect(),
      has_more,
    })
  }

  async fn scan_lock(&self, req: ScanLockReq) -> KvResult<ScanLockResp> {
    self.scan_lock_impl(req).await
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
    let mut batch = self.cluster.run_plan(&req)?;
    // The simulator executes the plan against the whole seeded table, so a
    // multi-region dispatch must clip each task to the range it owns; without
    // this every region task would replay every row.
    if !req.task_li.is_empty() {
      batch.retain_row_li(|row| {
        let physical = self.keyspace.pack_key(row.handle);
        req.task_li.iter().any(|task| {
          physical.as_slice() >= task.range.start.as_slice()
            && (task.range.end.is_empty() || physical.as_slice() < task.range.end.as_slice())
        })
      })?;
    }
    // A descending index scan returns rows from the highest key downward, so a
    // stream merging regions in descending order stays strictly ordered.
    if req.desc {
      batch.reverse_row_li()?;
    }
    // A single-page request is the only one that may stop inside a region;
    // `run_single_task` pages internally in the real backend instead.
    if req.single_page
      && req.paging_size > 0
      && req.task_li.len() == 1
      && let Some(task) = req.task_li.first()
    {
      let keep = usize::try_from(req.paging_size).unwrap_or(usize::MAX);
      if req.desc {
        // Descending rows are already ordered from the highest key downward,
        // so the page keeps the highest `keep` rows and resumes just below the
        // lowest row it returned.
        let stored_upper = self.keyspace.strip_key(&task.range.end).ok();
        let upper: &[u8] = stored_upper.unwrap_or(&task.range.end);
        batch.retain_row_li(|row| task.range.end.is_empty() || row.handle < upper)?;
        if batch.row_cnt() > keep
          && let Some(last) = keep
            .checked_sub(1)
            .and_then(|index| batch.handle_at(index))
            .map(<[u8]>::to_vec)
          && !last.is_empty()
        {
          batch.truncate_row_li(keep);
          batch.next_range = Some(coprocessor::KeyRange {
            start: self.keyspace.pack_key(&last),
            end: task.range.end.clone(),
          });
        }
        return Ok(batch);
      }
      // One ascending page at a time. Rows carry opaque logical handles; the
      // covered range ends at the packed handle of the page's last row so the
      // next request resumes strictly after it.
      let stored_start = self.keyspace.strip_key(&task.range.start).ok();
      let start: &[u8] = stored_start.unwrap_or(&task.range.start);
      let start_index = batch
        .row_li_iter()
        .position(|row| !row.handle.is_empty() && row.handle == start);
      if let Some(index) = start_index {
        batch.drain_prefix_row_li(index.saturating_add(1));
      }
      if batch.row_cnt() > keep
        && let Some(last) = keep
          .checked_sub(1)
          .and_then(|index| batch.handle_at(index))
          .map(<[u8]>::to_vec)
        && !last.is_empty()
      {
        batch.truncate_row_li(keep);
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
    let need_refresh = {
      let mut cache = self.cache.borrow_mut();
      self.sync_cache_gen(&mut cache);
      cache.is_empty()
    };
    if need_refresh {
      self.refresh_cache();
    }
    self.cluster.route(start, end)
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    let mut cache = self.cache.borrow_mut();
    self.sync_cache_gen(&mut cache);
    if cache.is_empty() {
      let warm = max_region.min(self.capacity).max(1);
      self.cluster.fill_cache_prefix(&mut cache, start, end, warm);
    }
    route_li_from_split(cache.split_range_prefix(start, end, max_region))
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    let mut cache = self.cache.borrow_mut();
    self.sync_cache_gen(&mut cache);
    if cache.is_empty() {
      let warm = max_region.min(self.capacity).max(1);
      self
        .cluster
        .fill_cache_suffix(&mut cache, lower, upper, warm);
    }
    let mut out = Vec::new();
    for (meta, start, end) in cache.split_range_suffix(lower, upper, max_region) {
      let mark = out.len();
      push_route_li(&mut out, &meta, start, end);
      out[mark..].reverse();
    }
    out
  }

  async fn warm_prefix(&self, start: &[u8], end: &[u8], max_region: usize, __budget: TimeoutBudget) -> KvResult<()> {
    let warm = max_region.min(self.capacity).max(1);
    let mut cache = self.cache.borrow_mut();
    self.sync_cache_gen(&mut cache);
    self.cluster.fill_cache_prefix(&mut cache, start, end, warm);
    Ok(())
  }

  async fn warm_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize, __budget: TimeoutBudget) -> KvResult<()> {
    let warm = max_region.min(self.capacity).max(1);
    let mut cache = self.cache.borrow_mut();
    self.sync_cache_gen(&mut cache);
    self
      .cluster
      .fill_cache_suffix(&mut cache, lower, upper, warm);
    Ok(())
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    if let Some(window) = self.window_map.borrow().get(&store_id) {
      return Rc::clone(window);
    }
    let window = Rc::new(AdaptiveWindow::new(WindowCfg::new()));
    self
      .window_map
      .borrow_mut()
      .insert(store_id, Rc::clone(&window));
    window
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    if key_li.is_empty() {
      return None;
    }
    let mut begin: Option<Vec<u8>> = None;
    let mut end: Option<Vec<u8>> = None;
    for key in key_li {
      let physical = self.keyspace.pack_key(key);
      if begin.as_ref().is_none_or(|cur| physical < *cur) {
        begin = Some(physical.clone());
      }
      if end.as_ref().is_none_or(|cur| physical >= *cur) {
        end = Some(physical);
      }
    }
    let (Some(begin), Some(mut end)) = (begin, end) else {
      return None;
    };
    end.push(0);
    let mut id_set = HashSet::new();
    for route in self.route(&begin, &end) {
      id_set.insert(route.region_id);
    }
    (!id_set.is_empty()).then(|| id_set.len().max(1))
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    Ok(self.region_cnt(key_li).unwrap_or(1))
  }
}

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
