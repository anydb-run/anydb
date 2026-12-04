//! Per-core sharded identifier allocation with batch prefetch.
//!
//! Identifiers are `(seq << SHARD_BITS) | shard_id`, so two cores can never
//! hand out the same value even without coordination. A core reserves a whole
//! window from its own `SYS_ID_GEN` row inside a TiKV transaction and then
//! serves the rest from memory, keeping allocation O(1) and allocation-free.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{collections::hash_map::Entry, time::Instant};

use anydb_base::{DatabaseId, SchemaId, ScopeId, TableId, TenantId, TimeoutBudget};
use anydb_kv::{
  CommitReq, DEFAULT_LOCK_TTL_MS, GetReq, KvClient, KvError, MutationEntry, PrewriteReq, ReadMode,
  RollbackReq,
};
use hio_slab::Slab;
use ihash::{HashMap, HashMapExt};

use crate::{
  error::{Error, Result},
  key::{FIRST_USER_OID, id_gen_key},
};

/// Low bits reserved for the core shard identifier.
pub const SHARD_BITS: u32 = 10;
/// Number of disjoint identifier shards.
pub const SHARD_CNT: u16 = 1 << SHARD_BITS;
/// Identifiers reserved per watermark round trip.
pub const ID_BATCH: u64 = 256;
/// First physical table id handed to a user object.
pub const FIRST_PHYS_TABLE_ID: u64 = 1024;
/// Conditional-update attempts before a watermark conflict is reported.
const MAX_CAS_ROUND: u32 = 8;

/// Identifier category sharing the sharded watermark table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum IdKind {
  /// Dedicated physical table id in `1024..=i64::MAX`.
  PhysTable,
  /// Tenant id.
  Tenant,
  /// Database id.
  Database,
  /// Schema id.
  Schema,
  /// Logical table id.
  Table,
  /// Mode A isolation scope.
  Scope,
  /// Per-database user OID in `16384..=u32::MAX`.
  Oid,
}

impl IdKind {
  /// Counter key tag.
  #[inline]
  const fn tag(self) -> u8 {
    match self {
      Self::PhysTable => 0,
      Self::Tenant => 1,
      Self::Database => 2,
      Self::Schema => 3,
      Self::Table => 4,
      Self::Scope => 5,
      Self::Oid => 6,
    }
  }

  /// First sequence number handed out.
  ///
  /// Physical tables start at one so `(1 << SHARD_BITS) | shard` is at least
  /// `1024`; OIDs start at sixteen so the same formula lands above the
  /// bootstrap reservation.
  #[inline]
  const fn first_seq(self) -> u64 {
    match self {
      Self::PhysTable
      | Self::Tenant
      | Self::Database
      | Self::Schema
      | Self::Table
      | Self::Scope => 1,
      Self::Oid => (FIRST_USER_OID as u64) >> SHARD_BITS,
    }
  }

  /// Largest raw identifier this category can represent.
  #[inline]
  const fn max_raw(self) -> u64 {
    match self {
      Self::PhysTable => i64::MAX as u64,
      Self::Oid => u32::MAX as u64,
      Self::Tenant | Self::Database | Self::Schema | Self::Table | Self::Scope => u64::MAX,
    }
  }
}

/// Default number of resident per-database OID windows.
pub const DEFAULT_OID_WINDOW_CAP: usize = 65_536;
/// Default idle lifetime of a cached OID window.
pub const DEFAULT_OID_WINDOW_TTL_MS: u64 = 60_000;

/// Empty link sentinel of the recency list.
const NIL_LINK: u32 = u32::MAX;

/// `(tenant, database)` slot of one per-database OID counter.
pub type DbSlot = (u64, u64);

/// One resident per-database OID window and its recency links.
#[derive(Debug, Clone, Copy, Default)]
struct OidSlot {
  key: DbSlot,
  next_seq: u64,
  end_seq: u64,
  fetched_at_ms: u64,
  prev: u32,
  next: u32,
}

/// Bounded LRU with a TTL over per-database OID windows.
///
/// A node may serve millions of tenants, so the resident window table must not
/// grow with the tenant count. Entries live in a `hio_slab::Slab` indexed by an
/// `ihash` map and are threaded through an intrusive `u32` recency list; the
/// least recently used window is evicted once `cap` is reached, and an idle
/// window is dropped after `ttl_ms`.
pub struct OidWindowMap {
  cap: usize,
  ttl_ms: u64,
  epoch: Instant,
  slot_li: Slab<OidSlot>,
  index: HashMap<DbSlot, u32>,
  head: u32,
  tail: u32,
}

impl OidWindowMap {
  /// Creates a map holding at most `cap` windows.
  pub fn new(cap: usize, ttl_ms: u64) -> crate::Result<Self> {
    if cap == 0 || cap >= NIL_LINK as usize {
      return Err(Error::Capacity { cap });
    }
    Ok(Self {
      cap,
      ttl_ms,
      epoch: Instant::now(),
      slot_li: Slab::with_capacity(cap),
      index: HashMap::with_capacity(cap),
      head: NIL_LINK,
      tail: NIL_LINK,
    })
  }

  /// Creates a map with the node defaults.
  pub fn with_default() -> crate::Result<Self> {
    Self::new(DEFAULT_OID_WINDOW_CAP, DEFAULT_OID_WINDOW_TTL_MS)
  }

  /// Capacity in windows.
  #[inline]
  pub fn capacity(&self) -> usize {
    self.cap
  }

  /// Resident window count.
  #[inline]
  pub fn len(&self) -> usize {
    self.index.len()
  }

  /// Whether the map is empty.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.index.is_empty()
  }

  /// Allocated slab slots, never above the capacity.
  #[inline]
  pub fn slot_cnt(&self) -> usize {
    self.slot_li.slot_cnt()
  }

  /// Milliseconds since this map was created.
  #[inline]
  pub fn now_ms(&self) -> u64 {
    u64::try_from(self.epoch.elapsed().as_millis()).unwrap_or(u64::MAX)
  }

  /// Whether `key` currently has a resident window.
  #[inline]
  pub fn contains(&self, key: DbSlot) -> bool {
    self.index.contains_key(&key)
  }

  /// Takes the next sequence of one window, expiring it on an idle TTL miss.
  pub fn take(&mut self, key: DbSlot, now_ms: u64) -> Option<u64> {
    let idx = *self.index.get(&key)?;
    if self.is_expired(idx, now_ms) {
      self.evict_idx(idx);
      return None;
    }
    let seq = {
      let slot = self.slot_li.get_mut(idx)?;
      if slot.next_seq >= slot.end_seq {
        return None;
      }
      let seq = slot.next_seq;
      slot.next_seq += 1;
      seq
    };
    self.touch(idx);
    Some(seq)
  }

  /// Installs or refreshes a window `[start, end)` and returns the evicted slot.
  ///
  /// A start at or above the end installs nothing, which keeps the map free of
  /// empty windows after the store returns a short final batch.
  pub fn insert(&mut self, key: DbSlot, start: u64, end: u64, now_ms: u64) -> Option<DbSlot> {
    if start >= end {
      return None;
    }
    if let Some(&idx) = self.index.get(&key) {
      if let Some(slot) = self.slot_li.get_mut(idx) {
        slot.next_seq = slot.next_seq.max(start);
        // Out-of-order concurrent reservations must never shrink the window.
        slot.end_seq = slot.end_seq.max(end);
        slot.fetched_at_ms = now_ms;
      }
      self.touch(idx);
      return None;
    }
    let evicted = if self.index.len() >= self.cap {
      self.evict_tail()
    } else {
      None
    };
    let next = self.head;
    let idx = self.slot_li.insert(OidSlot {
      key,
      next_seq: start,
      end_seq: end,
      fetched_at_ms: now_ms,
      prev: NIL_LINK,
      next,
    });
    self.index.insert(key, idx);
    if next == NIL_LINK {
      self.tail = idx;
    } else if let Some(slot) = self.slot_li.get_mut(next) {
      slot.prev = idx;
    }
    self.head = idx;
    evicted
  }

  /// Drops one resident window.
  pub fn remove(&mut self, key: DbSlot) -> bool {
    let Some(idx) = self.index.get(&key).copied() else {
      return false;
    };
    self.evict_idx(idx);
    true
  }

  /// Trims the map to at most `target_cnt` windows and returns the drop count.
  pub fn reclaim(&mut self, target_cnt: usize) -> usize {
    let before = self.index.len();
    while self.index.len() > target_cnt && self.evict_tail().is_some() {}
    before - self.index.len()
  }

  /// Drops every idle window and returns the drop count.
  pub fn sweep_expired(&mut self, now_ms: u64) -> usize {
    let mut dropped = 0;
    let mut cur = self.head;
    // Walk the intrusive recency list and capture the successor before the
    // eviction unlinks `cur`, so no temporary index vector is needed.
    while cur != NIL_LINK {
      let next = match self.slot_li.get(cur) {
        Some(slot) => slot.next,
        None => NIL_LINK,
      };
      if self.is_expired(cur, now_ms) {
        self.evict_idx(cur);
        dropped += 1;
      }
      cur = next;
    }
    dropped
  }

  /// Whether one resident window exceeded the idle TTL.
  fn is_expired(&self, idx: u32, now_ms: u64) -> bool {
    self
      .slot_li
      .get(idx)
      .is_some_and(|slot| now_ms.saturating_sub(slot.fetched_at_ms) > self.ttl_ms)
  }

  /// Removes one slot from the recency list and the slab.
  fn evict_idx(&mut self, idx: u32) {
    self.detach(idx);
    if let Some(slot) = self.slot_li.remove(idx) {
      self.index.remove(&slot.key);
    }
  }

  /// Removes the least recently used slot.
  fn evict_tail(&mut self) -> Option<DbSlot> {
    let idx = self.tail;
    if idx == NIL_LINK {
      return None;
    }
    self.detach(idx);
    let slot = self.slot_li.remove(idx)?;
    self.index.remove(&slot.key);
    Some(slot.key)
  }

  /// Unlinks one slot from the recency list.
  fn detach(&mut self, idx: u32) {
    let Some(slot) = self.slot_li.get(idx) else {
      return;
    };
    let prev = slot.prev;
    let next = slot.next;
    if prev == NIL_LINK {
      self.head = next;
    } else if let Some(prev_slot) = self.slot_li.get_mut(prev) {
      prev_slot.next = next;
    }
    if next == NIL_LINK {
      self.tail = prev;
    } else if let Some(next_slot) = self.slot_li.get_mut(next) {
      next_slot.prev = prev;
    }
    if let Some(slot) = self.slot_li.get_mut(idx) {
      slot.prev = NIL_LINK;
      slot.next = NIL_LINK;
    }
  }

  /// Moves one slot to the most recently used head.
  fn touch(&mut self, idx: u32) {
    if self.head == idx {
      return;
    }
    self.detach(idx);
    let next = self.head;
    if let Some(slot) = self.slot_li.get_mut(idx) {
      slot.prev = NIL_LINK;
      slot.next = next;
    }
    if next == NIL_LINK {
      self.tail = idx;
    } else if let Some(slot) = self.slot_li.get_mut(next) {
      slot.prev = idx;
    }
    self.head = idx;
  }
}

/// One in-memory sequence window.
#[derive(Debug, Clone, Copy, Default)]
struct Window {
  next_seq: u64,
  end_seq: u64,
}

impl Window {
  /// Next sequence number, when the window still holds one.
  #[inline]
  fn take(&self) -> Option<u64> {
    (self.next_seq < self.end_seq).then_some(self.next_seq)
  }
}

/// Composes a raw identifier, guarding against shard overflow.
#[inline]
fn compose(seq: u64, shard_id: u16, max_raw: u64) -> Result<u64> {
  if seq > (max_raw >> SHARD_BITS) {
    return Err(Error::Exhausted { shard_id });
  }
  Ok((seq << SHARD_BITS) | u64::from(shard_id))
}

/// Reads one stored watermark.
fn decode_watermark(raw: &[u8]) -> Result<u64> {
  let buf: [u8; 8] = raw
    .get(..8)
    .ok_or(Error::CorruptWatermark)?
    .try_into()
    .map_err(|_| Error::CorruptWatermark)?;
  Ok(u64::from_be_bytes(buf))
}

type WindowFlightKey = (IdKind, u64, u64);

/// Local single-flight queue coalescing concurrent window refills per key.
struct WindowFlight {
  wait: RefCell<HashMap<WindowFlightKey, Vec<Waker>>>,
}

impl WindowFlight {
  fn new() -> Self {
    Self {
      wait: RefCell::new(HashMap::new()),
    }
  }

  fn enter(&self, key: WindowFlightKey) -> bool {
    let mut wait = self.wait.borrow_mut();
    if let Entry::Vacant(slot) = wait.entry(key) {
      slot.insert(Vec::new());
      true
    } else {
      false
    }
  }

  fn wait(&self, key: WindowFlightKey) -> WindowFlightWait<'_> {
    WindowFlightWait { flight: self, key }
  }

  fn finish(&self, key: WindowFlightKey) {
    let Some(waiter_li) = self.wait.borrow_mut().remove(&key) else {
      return;
    };
    for waker in waiter_li {
      waker.wake();
    }
  }
}

struct WindowFlightWait<'a> {
  flight: &'a WindowFlight,
  key: WindowFlightKey,
}

impl Future for WindowFlightWait<'_> {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    let this = self.get_mut();
    let mut wait = this.flight.wait.borrow_mut();
    match wait.get_mut(&this.key) {
      Some(waiter_li) => {
        if !waiter_li.iter().any(|waker| waker.will_wake(cx.waker())) {
          waiter_li.push(cx.waker().clone());
        }
        Poll::Pending
      }
      None => Poll::Ready(()),
    }
  }
}

struct WindowFlightLead<'a> {
  flight: &'a WindowFlight,
  key: WindowFlightKey,
}

impl Drop for WindowFlightLead<'_> {
  fn drop(&mut self) {
    self.flight.finish(self.key);
  }
}

/// One-core identifier allocator.
///
/// A single instance serves one `hio` core; it is deliberately `!Send` and
/// never shared across cores.
pub struct ShardedIdAllocator {
  shard_id: u16,
  phys_table: Cell<Window>,
  tenant: Cell<Window>,
  database: Cell<Window>,
  schema: Cell<Window>,
  table: Cell<Window>,
  scope: Cell<Window>,
  oid: RefCell<OidWindowMap>,
  flight: WindowFlight,
}

impl ShardedIdAllocator {
  /// Creates an allocator bound to `shard_id`.
  pub fn new(shard_id: u16) -> Result<Self> {
    Self::with_oid_window(shard_id, DEFAULT_OID_WINDOW_CAP, DEFAULT_OID_WINDOW_TTL_MS)
  }

  /// Creates an allocator with explicit OID window bounds.
  pub fn with_oid_window(shard_id: u16, cap: usize, ttl_ms: u64) -> Result<Self> {
    if shard_id >= SHARD_CNT {
      return Err(Error::BadShard { shard_id });
    }
    Ok(Self {
      shard_id,
      phys_table: Cell::default(),
      tenant: Cell::default(),
      database: Cell::default(),
      schema: Cell::default(),
      table: Cell::default(),
      scope: Cell::default(),
      oid: RefCell::new(OidWindowMap::new(cap, ttl_ms)?),
      flight: WindowFlight::new(),
    })
  }

  /// Shard served by this allocator.
  #[inline]
  pub const fn shard_id(&self) -> u16 {
    self.shard_id
  }

  /// Resident per-database OID windows.
  #[inline]
  pub fn oid_window_len(&self) -> usize {
    self.oid.borrow().len()
  }

  /// Allocated OID window slots, never above the node capacity.
  #[inline]
  pub fn oid_window_slot_cnt(&self) -> usize {
    self.oid.borrow().slot_cnt()
  }

  /// Drops idle OID windows until at most `target_cnt` remain.
  pub fn reclaim_oid(&self, target_cnt: usize) -> usize {
    self.oid.borrow_mut().reclaim(target_cnt)
  }

  /// Allocates one dedicated physical table id.
  pub async fn next_phys_table_id<B: KvClient>(&self, backend: &B) -> Result<i64> {
    let raw = self
      .next_window(backend, IdKind::PhysTable, &self.phys_table, 0, 0)
      .await?;
    i64::try_from(raw).map_err(|_| Error::Exhausted {
      shard_id: self.shard_id,
    })
  }

  /// Allocates one tenant identifier.
  pub async fn next_tenant_id<B: KvClient>(&self, backend: &B) -> Result<TenantId> {
    Ok(TenantId::new(
      self
        .next_window(backend, IdKind::Tenant, &self.tenant, 0, 0)
        .await?,
    ))
  }

  /// Allocates one database identifier.
  pub async fn next_database_id<B: KvClient>(&self, backend: &B) -> Result<DatabaseId> {
    Ok(DatabaseId::new(
      self
        .next_window(backend, IdKind::Database, &self.database, 0, 0)
        .await?,
    ))
  }

  /// Allocates one schema identifier.
  pub async fn next_schema_id<B: KvClient>(&self, backend: &B) -> Result<SchemaId> {
    Ok(SchemaId::new(
      self
        .next_window(backend, IdKind::Schema, &self.schema, 0, 0)
        .await?,
    ))
  }

  /// Allocates one logical table identifier.
  pub async fn next_table_id<B: KvClient>(&self, backend: &B) -> Result<TableId> {
    Ok(TableId::new(
      self
        .next_window(backend, IdKind::Table, &self.table, 0, 0)
        .await?,
    ))
  }

  /// Allocates one Mode A isolation scope.
  pub async fn next_scope_id<B: KvClient>(&self, backend: &B) -> Result<ScopeId> {
    Ok(ScopeId::new(
      self
        .next_window(backend, IdKind::Scope, &self.scope, 0, 0)
        .await?,
    ))
  }

  /// Allocates one user OID inside `(tenant, database)`.
  pub async fn next_oid<B: KvClient>(
    &self,
    backend: &B,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> Result<u32> {
    let slot = (tenant_id.get(), db_id.get());
    let flight_key = (IdKind::Oid, slot.0, slot.1);
    let seq = loop {
      let now_ms = self.oid.borrow().now_ms();
      if let Some(seq) = self.oid.borrow_mut().take(slot, now_ms) {
        break seq;
      }
      if self.flight.enter(flight_key) {
        let lead = WindowFlightLead {
          flight: &self.flight,
          key: flight_key,
        };
        let (start, end) = self
          .reserve(backend, IdKind::Oid, tenant_id.get(), db_id.get())
          .await?;
        let fetched_at_ms = self.oid.borrow().now_ms();
        self
          .oid
          .borrow_mut()
          .insert(slot, start + 1, end, fetched_at_ms);
        drop(lead);
        break start;
      }
      self.flight.wait(flight_key).await;
    };
    let raw = compose(seq, self.shard_id, IdKind::Oid.max_raw())?;
    let oid = u32::try_from(raw).map_err(|_| Error::Exhausted {
      shard_id: self.shard_id,
    })?;
    if oid < FIRST_USER_OID {
      return Err(Error::ReservedOid { oid });
    }
    Ok(oid)
  }

  /// Takes one sequence from a global window, reserving a new one on miss.
  async fn next_window<B: KvClient>(
    &self,
    backend: &B,
    kind: IdKind,
    cell: &Cell<Window>,
    scope_a: u64,
    scope_b: u64,
  ) -> Result<u64> {
    let flight_key = (kind, scope_a, scope_b);
    let seq = loop {
      let window = cell.get();
      if let Some(seq) = window.take() {
        cell.set(Window {
          next_seq: seq + 1,
          end_seq: window.end_seq,
        });
        break seq;
      }
      if self.flight.enter(flight_key) {
        let lead = WindowFlightLead {
          flight: &self.flight,
          key: flight_key,
        };
        let (start, end) = self.reserve(backend, kind, scope_a, scope_b).await?;
        cell.set(Window {
          next_seq: start + 1,
          end_seq: end,
        });
        drop(lead);
        break start;
      }
      self.flight.wait(flight_key).await;
    };
    compose(seq, self.shard_id, kind.max_raw())
  }

  /// Reserves one window from `SYS_ID_GEN` inside a TiKV transaction.
  ///
  /// The watermark row is touched only when a local window runs out, so common
  /// DDL and DML never read it.
  async fn reserve<B: KvClient>(
    &self,
    backend: &B,
    kind: IdKind,
    scope_a: u64,
    scope_b: u64,
  ) -> Result<(u64, u64)> {
    let key = id_gen_key(kind.tag(), self.shard_id, scope_a, scope_b);
    let max_seq = kind.max_raw() >> SHARD_BITS;
    let first = kind.first_seq();
    let budget = TimeoutBudget::empty();
    let now = Instant::now();
    let mut last_conflict = None;

    // The watermark row is the CAS register: a competing reservation either
    // fails the prewrite (lock conflict) or the commit. Both retry, bounded.
    for _ in 0..MAX_CAS_ROUND {
      let start_ts = backend.tso().await?;
      let got = backend
        .get(GetReq {
          key_li: vec![key.clone()],
          ts: start_ts,
          mode: ReadMode::Leader,
          budget,
          now,
          request_source: Some("internal_catalog".into()),
        })
        .await?;
      let current = match got.first().and_then(|value| value.as_deref()) {
        Some(raw) => decode_watermark(raw)?,
        None => first,
      };
      let current = current.max(first);
      if current > max_seq {
        return Err(Error::Exhausted {
          shard_id: self.shard_id,
        });
      }
      let end = current
        .saturating_add(ID_BATCH)
        .min(max_seq.saturating_add(1));

      let mutation_li = vec![MutationEntry::put(&key, &end.to_be_bytes())];
      let prewrite = match backend
        .prewrite(PrewriteReq {
          mutation_li,
          primary: key.clone(),
          secondary_li: Vec::new(),
          start_ts,
          lock_ttl: DEFAULT_LOCK_TTL_MS,
          txn_size: 1,
          min_commit_ts: 0,
          try_one_pc: true,
          use_async_commit: false,
          max_commit_ts: 0,
          for_update_ts: 0,
          txn_source: 0,
          budget,
          now,
          request_source: Some("internal_catalog".into()),
        })
        .await
      {
        Ok(prewrite) => prewrite,
        Err(err) => {
          rollback_key(backend, &key, start_ts, budget, now).await;
          if is_cas_conflict(&err) {
            last_conflict = Some(err);
            hio::yield_now().await;
            continue;
          }
          return Err(err.into());
        }
      };
      // One-phase commit already applied the watermark at `one_pc_commit_ts`;
      // issuing `Commit` afterwards would touch a committed key a second time.
      if prewrite.one_pc_commit_ts != 0 {
        return Ok((current, end));
      }
      let commit_ts = match backend.tso().await {
        Ok(ts) => ts.max(prewrite.min_commit_ts),
        Err(err) => {
          rollback_key(backend, &key, start_ts, budget, now).await;
          return Err(err.into());
        }
      };
      match backend
        .commit(CommitReq {
          key_li: vec![key.clone()],
          start_ts,
          commit_ts,
          primary: key.clone(),
          budget,
          now,
          request_source: Some("internal_catalog".into()),
        })
        .await
      {
        Ok(_) => return Ok((current, end)),
        Err(err) => {
          rollback_key(backend, &key, start_ts, budget, now).await;
          if is_cas_conflict(&err) {
            last_conflict = Some(err);
            hio::yield_now().await;
            continue;
          }
          return Err(err.into());
        }
      }
    }
    match last_conflict {
      Some(err) => Err(err.into()),
      None => Err(Error::Kv(KvError::Conflict)),
    }
  }
}

/// Whether one storage failure means another writer won the watermark CAS.
#[inline]
fn is_cas_conflict(error: &KvError) -> bool {
  matches!(
    error,
    KvError::Conflict | KvError::KeyLocked(_) | KvError::Deadlock
  )
}

/// Best-effort release of the locks of one failed watermark attempt.
async fn rollback_key<B: KvClient>(
  backend: &B,
  key: &[u8],
  start_ts: u64,
  budget: TimeoutBudget,
  now: Instant,
) {
  let _ = backend
    .rollback(RollbackReq {
      key_li: vec![key.to_vec()],
      start_ts,
      for_update_ts: 0,
      budget,
      now,
    })
    .await;
}
