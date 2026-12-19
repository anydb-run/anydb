//! Deterministic cluster state: keyspaces, regions, MVCC data and commits.

use std::{
  cell::RefCell,
  collections::{BTreeMap, VecDeque},
  ops::Bound,
  rc::Rc,
};

use anydb_base::{KeyspaceId, KeyspaceLayout, KeyspaceSlot, TSO_LOGICAL_BIT};
use anydb_kv::{KeyspaceCodec, KvError, KvResult, LockedKey, TsoAlloc, resolve_keyspace_layout};
use anydb_kv_proto::{
  keyspacepb::{KeyspaceMeta, KeyspaceState},
  kvrpcpb,
};
use ihash::{HashMap, HashMapExt};

use super::{
  ClusterState, CoprRow, MemoryGcLockStore, MockChange, MockCluster, MockCommit, MockRegion,
  MockTiKvClient, PairLi, TxnWriteMap, WriteLi, visible_value_at, write_li_of,
};

/// One in-memory physical range scan request.
pub(super) struct ScanRangeReq<'a> {
  pub(super) start: &'a [u8],
  pub(super) end: &'a [u8],
  pub(super) ts: u64,
  pub(super) limit: u32,
  pub(super) reverse: bool,
  pub(super) byte_max: usize,
  pub(super) key_only: bool,
}

impl MockCluster {
  /// Creates a cluster with one region covering the whole keyspace.
  pub fn new() -> Self {
    let mut region = BTreeMap::new();
    region.insert(
      Vec::new(),
      MockRegion {
        id: 1,
        store_id: 1,
        start_key: Vec::new(),
        end_key: Vec::new(),
      },
    );
    let mut keyspace = BTreeMap::new();
    keyspace.insert(
      String::from("anydb"),
      KeyspaceMeta {
        id: Some(1),
        name: String::from("anydb"),
        state: KeyspaceState::Enabled as i32,
        created_at: 0,
        state_changed_at: 0,
        config: BTreeMap::new(),
      },
    );
    Self {
      state: Rc::new(RefCell::new(ClusterState {
        cluster_id: 7,
        physical_ms: 1_000_000,
        logical: 0,
        tso_batch_cnt: 0,
        data: BTreeMap::new(),
        lock: BTreeMap::new(),
        region,
        region_gen: 0,
        next_region_id: 2,
        keyspace,
        next_keyspace_id: 2,
        txn_buffer: HashMap::new(),
        prewrite: HashMap::new(),
        prewrite_txn_source: HashMap::new(),
        commit_map: BTreeMap::new(),
        commit_by_start: HashMap::new(),
        commit_seq: 0,
        gc_safe_point: BTreeMap::new(),
        txn_safe_point: BTreeMap::new(),
        barrier_map: BTreeMap::new(),
        global_barrier_map: BTreeMap::new(),
        copr_call_li: Vec::new(),
        table_li: BTreeMap::new(),
        destroy_li: Vec::new(),
        stale_not_ready: false,
        stale_fallback_cnt: 0,
        slow_score: 0,
        lock_force_single: false,
        lock_cnt: 0,
        prewrite_call_cnt: 0,
        commit_call_cnt: 0,
        scan_call_cnt: 0,
        user_scan_call_cnt: 0,
        scan_lock_call_cnt: 0,
        scan_lock_log_li: Vec::new(),
        scan_lock_fault_li: VecDeque::new(),
        gc_advance_call_cnt: 0,
        gc_advance_log_li: Vec::new(),
        gc_advance_fault_li: VecDeque::new(),
        gc_state_fault_li: VecDeque::new(),
        internal_ddl_scan_cnt: 0,
        scan_limit_li: Vec::new(),
        scan_key_only_li: Vec::new(),
        one_pc_enabled: true,
        yield_each_call: false,
        yield_permit: 0,
        conflict_once: false,
        prewrite_error_li: Vec::new(),
        commit_reply_loss_li: Vec::new(),
        check_txn_error_li: Vec::new(),
        gc_lock_store: MemoryGcLockStore::new(),
      })),
    }
  }

  /// Cluster identifier reported to clients.
  #[inline]
  pub fn cluster_id(&self) -> u64 {
    self.state.borrow().cluster_id
  }

  /// Creates one enabled keyspace and returns its metadata.
  pub fn add_keyspace(&self, name: &str) -> KeyspaceMeta {
    let mut state = self.state.borrow_mut();
    let id = state.next_keyspace_id;
    state.next_keyspace_id += 1;
    let meta = KeyspaceMeta {
      id: Some(id),
      name: name.to_owned(),
      state: KeyspaceState::Enabled as i32,
      created_at: 0,
      state_changed_at: 0,
      config: BTreeMap::new(),
    };
    state.keyspace.insert(name.to_owned(), meta.clone());
    meta
  }

  /// Changes the lifecycle state of one keyspace.
  pub fn set_keyspace_state(&self, name: &str, state: KeyspaceState) {
    if let Some(meta) = self.state.borrow_mut().keyspace.get_mut(name) {
      meta.state = state as i32;
    }
  }

  /// Builds a codec for one existing keyspace.
  pub fn codec(&self, name: &str) -> KvResult<KeyspaceCodec> {
    let state = self.state.borrow();
    let meta = state
      .keyspace
      .get(name)
      .ok_or(KvError::InvalidKeyspace("keyspace does not exist"))?;
    if meta.state != KeyspaceState::Enabled as i32 {
      return Err(KvError::InvalidKeyspace("keyspace is not enabled"));
    }
    let id = meta
      .id
      .ok_or(KvError::InvalidKeyspace("keyspace id is missing"))?;
    Ok(KeyspaceCodec::new(KeyspaceId::new(id)?, &meta.name))
  }

  /// Resolves (and optionally creates) every slot in `layout`.
  pub async fn resolve_layout(
    &self,
    layout: &KeyspaceLayout,
    slot_li: &[KeyspaceSlot],
    auto_create: bool,
  ) -> KvResult<Vec<(KeyspaceSlot, KeyspaceCodec)>> {
    resolve_keyspace_layout(self, layout, slot_li, auto_create).await
  }

  /// Builds a mock client bound to one slot of `layout` (must already exist and be enabled).
  pub fn client_for_slot(
    &self,
    layout: &KeyspaceLayout,
    slot: KeyspaceSlot,
  ) -> KvResult<MockTiKvClient> {
    let name = layout.name_for(slot);
    let codec = self.codec(name.as_str())?;
    Ok(MockTiKvClient::new(self.clone(), codec))
  }

  /// Allocates one timestamp.
  pub fn tso_one(&self) -> u64 {
    let mut state = self.state.borrow_mut();
    state.logical += 1;
    super::compose(state.physical_ms, state.logical)
  }

  /// Allocates `count` consecutive timestamps in one logical round trip.
  pub fn tso_count(&self, count: u32) -> TsoAlloc {
    let mut state = self.state.borrow_mut();
    state.tso_batch_cnt += 1;
    let logical_end = state.logical + u64::from(count);
    state.logical = logical_end;
    TsoAlloc {
      physical: state.physical_ms,
      logical_end,
      suffix_bit: 0,
    }
  }

  /// Number of PD TSO batch calls observed.
  #[inline]
  pub fn tso_batch_cnt(&self) -> u64 {
    self.state.borrow().tso_batch_cnt
  }

  /// Seeds a table consumed by the in-memory coprocessor.
  pub fn seed_table(&self, table_id: i64, mut row_li: Vec<CoprRow>) {
    // A real range scan yields rows in physical key order. Paging packs the
    // last returned handle into the next range boundary, so storing rows in
    // any other order would let a continuation resume behind the cursor and
    // either drop or duplicate pages.
    row_li.sort_by(|left, right| left.handle.cmp(&right.handle));
    self.state.borrow_mut().table_li.insert(table_id, row_li);
  }

  /// Reads the value of one physical key at `ts`.
  pub fn get_value(&self, key: &[u8], ts: u64) -> Option<Vec<u8>> {
    let state = self.state.borrow();
    visible_value_at(&state, key, ts)
  }

  /// Scans physical keys in `[start, end)` at `ts`.
  pub fn scan_range(&self, start: &[u8], end: &[u8], ts: u64, limit: u32) -> PairLi {
    self
      .scan_range_dir(ScanRangeReq {
        start,
        end,
        ts,
        limit,
        reverse: false,
        byte_max: 0,
        key_only: false,
      })
      .0
  }

  /// Scans physical keys in `[start, end)` in descending order at `ts`.
  pub fn scan_range_reverse(&self, start: &[u8], end: &[u8], ts: u64, limit: u32) -> PairLi {
    self
      .scan_range_dir(ScanRangeReq {
        start,
        end,
        ts,
        limit,
        reverse: true,
        byte_max: 0,
        key_only: false,
      })
      .0
  }

  /// Scans physical keys in `[start, end)` stopping at a byte budget.
  pub fn scan_range_byte(
    &self,
    start: &[u8],
    end: &[u8],
    ts: u64,
    limit: u32,
    byte_max: usize,
  ) -> PairLi {
    self
      .scan_range_dir(ScanRangeReq {
        start,
        end,
        ts,
        limit,
        reverse: false,
        byte_max,
        key_only: false,
      })
      .0
  }

  /// Scans physical keys in `[start, end)` descending while stopping at a byte
  /// budget.
  pub fn scan_range_byte_reverse(
    &self,
    start: &[u8],
    end: &[u8],
    ts: u64,
    limit: u32,
    byte_max: usize,
  ) -> PairLi {
    self
      .scan_range_dir(ScanRangeReq {
        start,
        end,
        ts,
        limit,
        reverse: true,
        byte_max,
        key_only: false,
      })
      .0
  }

  pub(super) fn scan_range_page(&self, req: ScanRangeReq<'_>) -> (PairLi, bool) {
    self.scan_range_dir(req)
  }

  fn scan_range_dir(&self, req: ScanRangeReq<'_>) -> (PairLi, bool) {
    let ScanRangeReq {
      start,
      end,
      ts,
      limit,
      reverse,
      byte_max,
      key_only,
    } = req;
    let state = self.state.borrow();
    let mut out = Vec::new();
    let mut byte_cnt = 0_usize;
    let mut has_more = false;
    let row_byte = |key: &[u8], value: &[u8]| -> usize {
      if key_only {
        key.len()
      } else {
        key.len().saturating_add(value.len())
      }
    };
    let fits = |out_len: usize, byte_cnt: usize, key: &[u8], value: &[u8]| -> bool {
      if out_len >= limit as usize {
        return false;
      }
      byte_max == 0 || out_len == 0 || byte_cnt.saturating_add(row_byte(key, value)) <= byte_max
    };
    // Pending async commits are rare and short-lived; keep the common path a
    // plain committed-version scan.
    let async_key_li: Vec<&[u8]> = state
      .lock
      .range::<[u8], _>((Bound::Included(start), Bound::Excluded(end)))
      .filter(|(_, holder_li)| {
        holder_li
          .iter()
          .any(|lock| lock.async_commit_ts().is_some())
      })
      .map(|(key, _)| key.as_slice())
      .collect();
    if async_key_li.is_empty() {
      let range = state
        .data
        .range::<[u8], _>((Bound::Included(start), Bound::Excluded(end)));
      if reverse {
        for (key, version_li) in range.rev() {
          if let Some(value) = version_li.latest_at(ts) {
            if !fits(out.len(), byte_cnt, key, value) {
              has_more = true;
              break;
            }
            byte_cnt = byte_cnt.saturating_add(row_byte(key, value));
            let value = if key_only { Vec::new() } else { value.clone() };
            out.push((key.clone(), value));
          }
        }
      } else {
        for (key, version_li) in range {
          if let Some(value) = version_li.latest_at(ts) {
            if !fits(out.len(), byte_cnt, key, value) {
              has_more = true;
              break;
            }
            byte_cnt = byte_cnt.saturating_add(row_byte(key, value));
            let value = if key_only { Vec::new() } else { value.clone() };
            out.push((key.clone(), value));
          }
        }
      }
      return (out, has_more);
    }
    // Async-commit mutations may still be locks, so the visible key set is the
    // union of committed versions and decided async-commit holders.
    let mut key_li: BTreeMap<&[u8], ()> = BTreeMap::new();
    for (key, _) in state
      .data
      .range::<[u8], _>((Bound::Included(start), Bound::Excluded(end)))
    {
      key_li.insert(key.as_slice(), ());
    }
    for key in async_key_li {
      key_li.insert(key, ());
    }
    if reverse {
      for key in key_li.keys().rev() {
        if let Some(value) = visible_value_at(&state, key, ts) {
          if !fits(out.len(), byte_cnt, key, &value) {
            has_more = true;
            break;
          }
          byte_cnt = byte_cnt.saturating_add(row_byte(key, &value));
          let value = if key_only { Vec::new() } else { value };
          out.push((key.to_vec(), value));
        }
      }
    } else {
      for key in key_li.keys() {
        if let Some(value) = visible_value_at(&state, key, ts) {
          if !fits(out.len(), byte_cnt, key, &value) {
            has_more = true;
            break;
          }
          byte_cnt = byte_cnt.saturating_add(row_byte(key, &value));
          let value = if key_only { Vec::new() } else { value };
          out.push((key.to_vec(), value));
        }
      }
    }
    (out, has_more)
  }

  /// Live lock that a `RcCheckTs` read at `ts` must resolve, if any.
  ///
  /// A lock owned by the reading transaction is its own uncommitted state, and
  /// a decided async commit whose commit timestamp is already readable at `ts`
  /// is no longer a lock; every other holder blocks the read.
  pub fn live_lock(&self, key: &[u8], ts: u64) -> Option<LockedKey> {
    let state = self.state.borrow();
    state.lock.get(key)?.iter().find_map(|lock| {
      if lock.start_ts == ts {
        return None;
      }
      match lock.async_commit_ts() {
        Some(commit_ts) if commit_ts <= ts => None,
        _ => Some(lock.view(key)),
      }
    })
  }

  /// Whether `key` has a version committed after `ts`.
  pub fn has_commit_after(&self, key: &[u8], ts: u64) -> bool {
    self
      .state
      .borrow()
      .data
      .get(key)
      .is_some_and(|version_li| version_li.has_after(ts))
  }

  /// Whether an optimistic transaction at `start_ts` would conflict.
  pub fn has_conflict(&self, key: &[u8], start_ts: u64) -> bool {
    self.has_conflict_at(key, start_ts, start_ts)
  }

  /// Whether a write owned by `owner_start_ts` conflicts with versions committed after `snapshot_ts`.
  pub fn has_conflict_at(&self, key: &[u8], owner_start_ts: u64, snapshot_ts: u64) -> bool {
    self.has_conflict_kind(key, owner_start_ts, snapshot_ts, false)
  }

  /// Whether a mutation of the given lock kind conflicts at `snapshot_ts`.
  ///
  /// Two shared locks coexist; every other combination is exclusive.
  pub fn has_conflict_kind(
    &self,
    key: &[u8],
    owner_start_ts: u64,
    snapshot_ts: u64,
    is_shared: bool,
  ) -> bool {
    let state = self.state.borrow();
    if let Some(version_li) = state.data.get(key)
      && version_li.has_after(snapshot_ts)
    {
      return true;
    }
    let Some(holder_li) = state.lock.get(key) else {
      return false;
    };
    for lock in holder_li {
      // A decided async commit is already readable at its commit timestamp, so
      // it conflicts only when that timestamp is newer than our snapshot and
      // never as a live lock.
      if let Some(commit_ts) = lock.async_commit_ts() {
        if commit_ts > snapshot_ts {
          return true;
        }
        continue;
      }
      if lock.start_ts != owner_start_ts && !(is_shared && lock.is_shared()) {
        return true;
      }
    }
    false
  }

  /// Applies one committed transaction and records its changes for CDC.
  pub fn commit_write(&self, write_li: WriteLi, start_ts: u64, commit_ts: u64, txn_source: u64) {
    let mut state = self.state.borrow_mut();
    let mut change_li = Vec::with_capacity(write_li.len());
    for (key, value) in write_li {
      let old = if let Some(version_li) = state.data.get_mut(&key) {
        let old = version_li.latest_at(start_ts).cloned();
        version_li.insert(commit_ts, value.clone());
        old
      } else {
        let mut version_li = super::VersionLi::default();
        version_li.insert(commit_ts, value.clone());
        state.data.insert(key.clone(), version_li);
        None
      };
      change_li.push(MockChange {
        key,
        old,
        new: value,
      });
    }
    // Keep the PD resolved watermark at or above the newest commit so a fused
    // 1PC commit is visible to CDC immediately.
    let commit_logical = commit_ts & ((1_u64 << TSO_LOGICAL_BIT) - 1);
    let commit_physical = commit_ts >> TSO_LOGICAL_BIT;
    if commit_physical == state.physical_ms && commit_logical > state.logical {
      state.logical = commit_logical;
    }
    let seq = state.commit_seq;
    state.commit_seq = seq.saturating_add(1);
    state.commit_map.insert(
      (commit_ts, start_ts, seq),
      MockCommit {
        start_ts,
        commit_ts,
        txn_source,
        change_li,
      },
    );
    if state.commit_map.len() > super::MOCK_COMMIT_CAP
      && let Some(((_, evicted_start, _), _)) = state.commit_map.pop_first()
    {
      state.commit_by_start.remove(&evicted_start);
    }
    state.commit_by_start.insert(start_ts, commit_ts);
  }

  /// Records the mutations of one prewrite round.
  pub fn prewrite_store(&self, start_ts: u64, write_li: WriteLi) {
    self.prewrite_store_with_source(start_ts, write_li, 0);
  }

  /// Records the mutations and `txn_source` of one prewrite round.
  pub fn prewrite_store_with_source(&self, start_ts: u64, write_li: WriteLi, txn_source: u64) {
    let mut state = self.state.borrow_mut();
    if txn_source != 0 {
      state.prewrite_txn_source.insert(start_ts, txn_source);
    }
    let map = state.prewrite.entry(start_ts).or_default();
    for (key, value) in write_li {
      map.insert(key, value);
    }
  }

  /// Returns the mutations prewritten by one transaction.
  pub fn prewrite_write_li(&self, start_ts: u64) -> WriteLi {
    write_li_of(&self.state.borrow().prewrite, start_ts)
  }

  /// Returns every value one transaction must commit.
  ///
  /// Pipelined chunks live in the buffer map and are merged under the prewrite
  /// map, so a later write to the same key wins exactly like TiKV's phase two.
  pub(super) fn txn_write_li(&self, start_ts: u64) -> WriteLi {
    let state = self.state.borrow();
    let mut merged = TxnWriteMap::new();
    if let Some(map) = state.txn_buffer.get(&start_ts) {
      merged.extend(map.iter().map(|(key, value)| (key.clone(), value.clone())));
    }
    if let Some(map) = state.prewrite.get(&start_ts) {
      merged.extend(map.iter().map(|(key, value)| (key.clone(), value.clone())));
    }
    merged.into_iter().collect()
  }

  /// Moves every value one transaction must commit out of its write maps.
  ///
  /// Commit owns the final write list, so taking the buffered entries avoids
  /// duplicating the whole transaction payload while the commit applies it.
  pub(super) fn take_txn_write_li(&self, start_ts: u64) -> WriteLi {
    let mut state = self.state.borrow_mut();
    let mut merged = TxnWriteMap::new();
    if let Some(map) = state.txn_buffer.remove(&start_ts) {
      merged.extend(map);
    }
    if let Some(map) = state.prewrite.remove(&start_ts) {
      merged.extend(map);
    }
    merged.into_iter().collect()
  }

  /// Returns the values flushed by one pipelined transaction.
  pub fn txn_buffer_li(&self, start_ts: u64) -> WriteLi {
    write_li_of(&self.state.borrow().txn_buffer, start_ts)
  }

  /// Locks held by one transaction, as reported by `CheckSecondaryLocks`.
  pub fn txn_lock_li(&self, start_ts: u64) -> Vec<LockedKey> {
    let state = self.state.borrow();
    let mut out = Vec::new();
    for (key, holder_li) in &state.lock {
      for lock in holder_li {
        if lock.start_ts == start_ts {
          out.push(lock.view(key));
        }
      }
    }
    out
  }

  /// Number of prewrite calls observed.
  pub fn prewrite_call_cnt(&self) -> u64 {
    self.state.borrow().prewrite_call_cnt
  }

  /// Number of commit calls observed.
  pub fn commit_call_cnt(&self) -> u64 {
    self.state.borrow().commit_call_cnt
  }

  /// Number of scan calls observed.
  pub fn scan_call_cnt(&self) -> u64 {
    self.state.borrow().scan_call_cnt
  }

  /// Number of scan calls excluding internal catalog metadata reads.
  pub fn user_scan_call_cnt(&self) -> u64 {
    self.state.borrow().user_scan_call_cnt
  }

  /// Number of scans requested by the DDL backfill path.
  pub fn internal_ddl_scan_cnt(&self) -> u64 {
    self.state.borrow().internal_ddl_scan_cnt
  }

  /// Limits of every scan observed, in call order.
  pub fn scan_limit_li(&self) -> Vec<u32> {
    self.state.borrow().scan_limit_li.clone()
  }

  /// Whether each observed scan used the key-only projection, in call order.
  pub fn scan_key_only_li(&self) -> Vec<bool> {
    self.state.borrow().scan_key_only_li.clone()
  }

  /// Commit timestamp of one already committed transaction.
  pub fn commit_ts_for(&self, start_ts: u64) -> Option<u64> {
    self.state.borrow().commit_by_start.get(&start_ts).copied()
  }

  /// Enables or disables the mock one-phase prewrite short circuit.
  pub fn set_one_pc(&self, enabled: bool) {
    self.state.borrow_mut().one_pc_enabled = enabled;
  }

  /// Makes every async KV call yield once before executing.
  pub fn set_yield_each_call(&self, enabled: bool) {
    let mut state = self.state.borrow_mut();
    state.yield_each_call = enabled;
    if !enabled {
      state.yield_permit = 0;
    }
  }

  /// Lets one parked async KV call proceed.
  pub fn grant_yield_call(&self) {
    let mut state = self.state.borrow_mut();
    state.yield_permit = state.yield_permit.saturating_add(1);
  }

  /// Whether async KV calls on this cluster yield before executing.
  pub(super) fn yield_each_call(&self) -> bool {
    self.state.borrow().yield_each_call
  }

  /// Consumes one granted KV-call permit, if present.
  pub(super) fn take_yield_permit(&self) -> bool {
    let mut state = self.state.borrow_mut();
    if state.yield_permit == 0 {
      return false;
    }
    state.yield_permit -= 1;
    true
  }

  /// Makes the next prewrite report `KvError::Conflict` once.
  pub fn inject_prewrite_conflict(&self) {
    self.state.borrow_mut().conflict_once = true;
  }

  /// Queues one retryable failure returned by the next prewrite call.
  pub fn inject_prewrite_error(&self, err: KvError) {
    self.state.borrow_mut().prewrite_error_li.push(err);
  }

  /// Queues one commit reply loss whose write still commits before the error.
  pub fn inject_commit_reply_loss(&self, err: KvError) {
    self.state.borrow_mut().commit_reply_loss_li.push(err);
  }

  /// Queues one failure returned by the next transaction status probe.
  pub fn inject_check_txn_status_error(&self, err: KvError) {
    self.state.borrow_mut().check_txn_error_li.push(err);
  }

  /// Records one value persisted by a pipelined flush.
  pub fn txn_buffer_insert(&self, start_ts: u64, key: Vec<u8>, value: Option<Vec<u8>>) {
    self
      .state
      .borrow_mut()
      .txn_buffer
      .entry(start_ts)
      .or_default()
      .insert(key, value);
  }

  /// Reads one value persisted by a pipelined flush.
  pub fn txn_buffer_get(&self, start_ts: u64, key: &[u8]) -> Option<Option<Vec<u8>>> {
    self
      .state
      .borrow()
      .txn_buffer
      .get(&start_ts)
      .and_then(|map| map.get(key))
      .cloned()
  }

  /// Drops every lock and buffered value of one transaction.
  pub fn drop_txn(&self, start_ts: u64) {
    let mut state = self.state.borrow_mut();
    // Both write maps are keyed by the transaction, so removing one entry is
    // O(log n) instead of scanning every pending transaction.
    state.txn_buffer.remove(&start_ts);
    state.prewrite.remove(&start_ts);
    state.prewrite_txn_source.remove(&start_ts);
    state.lock.retain(|_, holder_li| {
      holder_li.retain(|lock| lock.start_ts != start_ts);
      !holder_li.is_empty()
    });
  }

  /// Deletes every physical key in `[start, end)`.
  pub fn destroy_range(&self, start: Vec<u8>, end: Vec<u8>) {
    let mut state = self.state.borrow_mut();
    let key_li: Vec<Vec<u8>> = state
      .data
      .range::<[u8], _>((
        Bound::Included(start.as_slice()),
        Bound::Excluded(end.as_slice()),
      ))
      .map(|(key, _)| key.clone())
      .collect();
    for key in key_li {
      state.data.remove(&key);
    }
    if state.destroy_li.len() >= super::MOCK_LOG_CAP {
      state.destroy_li.drain(..super::MOCK_LOG_CAP / 2);
    }
    state.destroy_li.push((start, end));
  }

  /// Ranges destroyed so far.
  pub fn destroy_li(&self) -> PairLi {
    self.state.borrow().destroy_li.clone()
  }

  /// Keys still present, used by isolation tests.
  pub fn key_li(&self) -> Vec<Vec<u8>> {
    self.state.borrow().data.keys().cloned().collect()
  }

  /// Enables or disables the simulated stale-read rejection.
  pub fn set_stale_not_ready(&self, not_ready: bool) {
    self.state.borrow_mut().stale_not_ready = not_ready;
  }

  /// Whether a stale read at `ts` must fall back to the leader.
  pub fn stale_not_ready(&self, _ts: u64) -> bool {
    self.state.borrow().stale_not_ready
  }

  /// Number of stale reads that fell back to the leader.
  pub fn stale_fallback_cnt(&self) -> u64 {
    self.state.borrow().stale_fallback_cnt
  }

  /// Records one stale-read fallback.
  pub fn record_stale_fallback(&self) {
    self.state.borrow_mut().stale_fallback_cnt += 1;
  }

  /// Sets the simulated TiKV `slow_score`.
  pub fn set_slow_score(&self, score: i32) {
    self.state.borrow_mut().slow_score = score;
  }

  /// Current simulated `slow_score`.
  pub fn slow_score(&self) -> i32 {
    self.state.borrow().slow_score
  }

  /// Dispatched coprocessor calls observed so far.
  pub fn copr_call_li(&self) -> Vec<super::MockCoprCall> {
    self.state.borrow().copr_call_li.clone()
  }

  /// Builds the shared-lock container view of one key.
  ///
  /// A shared key is reported the way TiKV reports it: an apparently empty lock
  /// whose real holders live in `shared_lock_li`.
  pub fn lock_container(&self, key: &[u8]) -> Option<LockedKey> {
    let state = self.state.borrow();
    let holder_li = state.lock.get(key)?;
    let shared_li: Vec<LockedKey> = holder_li
      .iter()
      .filter(|lock| lock.is_shared())
      .map(|lock| lock.view(key))
      .collect();
    if shared_li.is_empty() {
      return None;
    }
    Some(LockedKey {
      key: key.to_vec(),
      lock_ts: 0,
      primary: Vec::new(),
      ttl: 0,
      lock_type: kvrpcpb::Op::SharedLock as i32,
      min_commit_ts: 0,
      use_async_commit: false,
      secondary_li: Vec::new(),
      txn_size: 0,
      for_update_ts: 0,
      shared_lock_li: shared_li,
    })
  }

  /// Lease of one live lock.
  pub fn lock_ttl(&self, key: &[u8]) -> Option<u64> {
    self
      .state
      .borrow()
      .lock
      .get(key)
      .and_then(|holder_li| holder_li.first())
      .map(|lock| lock.ttl_ms)
  }

  /// Owner of one live lock.
  pub fn lock_owner(&self, key: &[u8]) -> Option<u64> {
    self
      .state
      .borrow()
      .lock
      .get(key)
      .and_then(|holder_li| holder_li.first())
      .map(|lock| lock.start_ts)
  }

  /// Whether `start_ts` holds any lock on `key`.
  pub fn holds_lock(&self, key: &[u8], start_ts: u64) -> bool {
    self
      .state
      .borrow()
      .lock
      .get(key)
      .is_some_and(|holder_li| holder_li.iter().any(|lock| lock.start_ts == start_ts))
  }

  /// Number of live lock holders.
  pub fn lock_cnt(&self) -> usize {
    self
      .state
      .borrow()
      .lock
      .values()
      .map(Vec::len)
      .sum::<usize>()
  }
}
