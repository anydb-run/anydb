//! Durable reader leases pinning replica generations across worker cores.
//!
//! Every worker core aggregates all sessions of one resource into a single
//! lease keyed by resource and owner, so steady read traffic never writes a
//! lease record per command. The reclaim pass reads these records to prove that
//! no session of any core or node still reads a retired generation.
use core::pin::pin;
use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use anydb_base::{OrgId, now_ms};
use anydb_spi_kv::{KeyRange, KvBatch, KvStore, KvTxn, ScanStatus, WriteCond, WriteItem, WriteOp};
use anydb_valkey_repl::{Error, Result};
use hio_sync::Notify;

use super::{control_key, storage};
use crate::storage::after_key;

const READER_TAG: u8 = b'r';
const READER_OWNER_LEN: usize = 20;
const READER_EDGE_LEN: usize = 8;
const READER_SCAN_PAGE: usize = 128;

/// Durable lifetime of one worker core's aggregated reader lease.
pub const READER_LEASE_TTL_MS: u64 = 60_000;

/// Durable reader lease record of one worker core and resource.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReaderLease {
  /// Wall-clock expiry instant in milliseconds. Zero marks a released lease.
  pub expire_ms: u64,
  /// Ascending generations pinned by live sessions of the owning worker core.
  pub generation_li: Vec<u64>,
}

/// Exact composite identity of one worker core across full 64-bit node IDs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ReaderOwner {
  /// Full 64-bit node identifier.
  pub node: u64,
  /// Worker core index within the node.
  pub core: u32,
}

/// One reader lease decoded together with the identity stored in its key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReaderLeaseInfo {
  /// Resource whose generations the lease pins.
  pub resource: u64,
  /// Owning worker core identity.
  pub owner: ReaderOwner,
  /// Decoded lease payload.
  pub lease: ReaderLease,
}

/// Stable owner identity of one worker core, preserving full node and core width.
pub const fn reader_owner(node: u64, core: u32) -> ReaderOwner {
  ReaderOwner { node, core }
}

/// Prefix of every reader lease belonging to `(org, resource)`.
fn reader_prefix(org: OrgId, resource: u64) -> Vec<u8> {
  let mut key = control_key(org, READER_TAG);
  key.extend_from_slice(&resource.to_be_bytes());
  key
}

/// Exclusive upper bound of `(org, resource)` reader lease keys.
fn reader_prefix_end(org: OrgId, resource: u64) -> Vec<u8> {
  resource.checked_add(1).map_or_else(
    || control_key(org, READER_TAG + 1),
    |next| reader_prefix(org, next),
  )
}

/// Control key of the aggregated reader lease of one resource and owner.
pub fn reader_key(org: OrgId, resource: u64, owner: ReaderOwner) -> Vec<u8> {
  let mut key = reader_prefix(org, resource);
  key.extend_from_slice(&owner.node.to_be_bytes());
  key.extend_from_slice(&owner.core.to_be_bytes());
  key
}

fn validate_org(org: OrgId) -> Result<()> {
  (org.get() != 0).then_some(()).ok_or(Error::Corrupt)
}

fn validate_generation(generation: u64) -> Result<()> {
  let bad = matches!(generation, 0 | u64::MAX);
  (!bad).then_some(()).ok_or(Error::Corrupt)
}

fn encode(lease: &ReaderLease) -> Vec<u8> {
  let mut out = Vec::with_capacity(READER_EDGE_LEN + lease.generation_li.len() * READER_EDGE_LEN);
  out.extend_from_slice(&lease.expire_ms.to_be_bytes());
  for generation in &lease.generation_li {
    out.extend_from_slice(&generation.to_be_bytes());
  }
  out
}

fn decode(raw: &[u8]) -> Result<ReaderLease> {
  let (head, body) = raw
    .split_first_chunk::<READER_EDGE_LEN>()
    .ok_or(Error::Corrupt)?;
  if !body.len().is_multiple_of(READER_EDGE_LEN) {
    return Err(Error::Corrupt);
  }
  let generation_li = body
    .as_chunks::<READER_EDGE_LEN>()
    .0
    .iter()
    .map(|word| u64::from_be_bytes(*word))
    .collect::<Vec<_>>();
  let ascending = generation_li.windows(2).all(|pair| pair[0] < pair[1]);
  let valid = ascending
    && generation_li
      .iter()
      .all(|g| validate_generation(*g).is_ok());
  if !valid {
    return Err(Error::Corrupt);
  }
  let expire_ms = u64::from_be_bytes(*head);
  if expire_ms == 0 && !generation_li.is_empty() {
    return Err(Error::Corrupt);
  }
  Ok(ReaderLease {
    expire_ms,
    generation_li,
  })
}

fn decode_identity(org: OrgId, key: &[u8]) -> Option<(u64, ReaderOwner)> {
  let head = control_key(org, READER_TAG);
  let body = key.strip_prefix(head.as_slice())?;
  let body: [u8; READER_OWNER_LEN] = body.try_into().ok()?;
  let resource = u64::from_be_bytes(body[..8].try_into().ok()?);
  let node = u64::from_be_bytes(body[8..16].try_into().ok()?);
  let core = u32::from_be_bytes(body[16..].try_into().ok()?);
  Some((resource, ReaderOwner { node, core }))
}

/// Loads the aggregated reader lease of one resource and owner.
pub async fn load_reader_lease<K: KvStore>(
  store: &K,
  org: OrgId,
  resource: u64,
  owner: ReaderOwner,
) -> Result<Option<ReaderLease>> {
  validate_org(org)?;
  let raw = store
    .get(&reader_key(org, resource, owner), None, None)
    .await
    .map_err(storage)?;
  raw
    .as_deref()
    .map_or(Ok(None), |raw| Ok(Some(decode(raw)?)))
}

/// Stores the aggregated reader lease of one resource and owner.
pub async fn save_reader_lease<K: KvStore>(
  store: &K,
  org: OrgId,
  resource: u64,
  owner: ReaderOwner,
  lease: &ReaderLease,
) -> Result<()> {
  validate_org(org)?;
  let key = reader_key(org, resource, owner);
  let fence = store.shard_fence(&key).map_err(storage)?;
  let item = WriteItem {
    key,
    op: WriteOp::Put(encode(lease)),
    cond: WriteCond::None,
  };
  store
    .write_batch(&[fence], &[item], None)
    .await
    .map_err(storage)?;
  Ok(())
}

/// Lists every reader lease recorded for one org.
pub async fn list_reader_leases<K: KvStore>(store: &K, org: OrgId) -> Result<Vec<ReaderLeaseInfo>> {
  validate_org(org)?;
  let txn = store.begin(None).await.map_err(storage)?;
  let result = scan_reader_leases(&txn, org).await;
  let _ = txn.rollback().await;
  result
}

async fn visit_reader_leases_range<T: KvTxn>(
  txn: &T,
  org: OrgId,
  begin: Vec<u8>,
  end: Vec<u8>,
  mut visit: impl FnMut(ReaderLeaseInfo) -> bool,
) -> Result<()> {
  let mut cursor = begin;
  let mut batch = KvBatch::new();
  loop {
    let range = KeyRange::forward(cursor.clone(), end.clone(), READER_SCAN_PAGE);
    let status = txn
      .scan_into(&range, &mut batch, None)
      .await
      .map_err(storage)?;
    let mut last_key = None;
    for (raw_key, raw_val) in batch.iter() {
      let (resource, owner) = decode_identity(org, raw_key).ok_or(Error::Corrupt)?;
      let lease = decode(raw_val)?;
      if !visit(ReaderLeaseInfo {
        resource,
        owner,
        lease,
      }) {
        return Ok(());
      }
      last_key = Some(raw_key);
    }
    match status {
      ScanStatus::Exhausted => break,
      ScanStatus::More(_) => {
        let last = last_key.ok_or(Error::Corrupt)?;
        cursor = after_key(last);
        if cursor >= end {
          break;
        }
      }
    }
  }
  Ok(())
}

async fn scan_reader_leases<T: KvTxn>(txn: &T, org: OrgId) -> Result<Vec<ReaderLeaseInfo>> {
  let mut out = Vec::new();
  visit_reader_leases_range(
    txn,
    org,
    control_key(org, READER_TAG),
    control_key(org, READER_TAG + 1),
    |info| {
      out.push(info);
      true
    },
  )
  .await?;
  Ok(out)
}

async fn scan_resource_reader_leases<T: KvTxn>(
  txn: &T,
  org: OrgId,
  resource: u64,
  visit: impl FnMut(ReaderLeaseInfo) -> bool,
) -> Result<()> {
  visit_reader_leases_range(
    txn,
    org,
    reader_prefix(org, resource),
    reader_prefix_end(org, resource),
    visit,
  )
  .await
}

/// Whether a live reader lease of one resource pins `generation` at `now_ms`.
pub(super) async fn reader_pins_in_txn<T: KvTxn>(
  txn: &T,
  org: OrgId,
  resource: u64,
  generation: u64,
  now_ms: u64,
) -> Result<bool> {
  let mut pinned = false;
  scan_resource_reader_leases(txn, org, resource, |info| {
    if info.lease.expire_ms > now_ms && info.lease.generation_li.contains(&generation) {
      pinned = true;
      false
    } else {
      true
    }
  })
  .await?;
  Ok(pinned)
}

struct BoardEntry {
  pinned: BTreeMap<u64, usize>,
  durable: Vec<u64>,
  expire_ms: u64,
  live: bool,
  epoch: u64,
  in_flight: bool,
  dirty: bool,
  write_seq: u64,
  notify: Rc<Notify>,
}

impl Default for BoardEntry {
  fn default() -> Self {
    Self {
      pinned: BTreeMap::new(),
      durable: Vec::new(),
      expire_ms: 0,
      live: true,
      epoch: 0,
      in_flight: false,
      dirty: false,
      write_seq: 0,
      notify: Rc::new(Notify::new()),
    }
  }
}

impl BoardEntry {
  fn expired(&self, now_ms: u64) -> bool {
    self.expire_ms != 0 && self.expire_ms <= now_ms
  }

  fn stale(&self, now_ms: u64) -> bool {
    self.expire_ms <= now_ms.saturating_add(READER_LEASE_TTL_MS / 2)
  }

  fn desired(&self) -> Vec<u64> {
    self.pinned.keys().copied().collect()
  }

  fn is_removable(&self) -> bool {
    self.pinned.is_empty()
      && self.durable.is_empty()
      && !self.in_flight
      && !self.dirty
      && Rc::strong_count(&self.notify) == 1
  }

  /// Drops every pin of the expired generation epoch so no old session can be
  /// revived by a later lease written for a new session.
  fn invalidate(&mut self) {
    self.epoch = self.epoch.wrapping_add(1);
    self.pinned.clear();
    self.durable.clear();
    self.expire_ms = 0;
    self.live = false;
    if self.in_flight {
      self.dirty = true;
    }
  }
}

/// Worker-local aggregation of the sessions reading replica generations.
///
/// A session pins its generation once and the board writes one durable lease
/// per resource and refresh period. Repeated pins of the same generation and a
/// doubled command rate never add lease writes. A failed durable write marks the
/// resource unhealthy so callers fail closed instead of reading an unprotected
/// generation.
type BoardMap = BTreeMap<(u64, u64), BoardEntry>;

#[derive(Clone)]
pub struct ReaderBoard {
  owner: ReaderOwner,
  inner: Rc<RefCell<BoardMap>>,
}

impl ReaderBoard {
  /// Creates an empty board that owns the reader lease of one worker core.
  pub fn new(node: u64, core: u32) -> Self {
    Self {
      owner: reader_owner(node, core),
      inner: Rc::new(RefCell::new(BTreeMap::new())),
    }
  }

  /// Durable owner identity written into every lease of this board.
  #[inline]
  pub const fn owner(&self) -> ReaderOwner {
    self.owner
  }

  async fn wait_idle(&self, id: (u64, u64)) {
    loop {
      let notify = {
        let state = self.inner.borrow();
        let Some(entry) = state.get(&id) else {
          return;
        };
        if !entry.in_flight {
          return;
        }
        Rc::clone(&entry.notify)
      };
      let mut notified = pin!(notify.notified());
      notified.as_mut().enable();
      notified.await;
    }
  }

  /// Registers one session reader of `generation` and returns its pin.
  pub async fn pin<K: KvStore>(
    &self,
    store: &K,
    org: OrgId,
    resource: u64,
    generation: u64,
    now_ms: u64,
  ) -> Result<ReaderPin> {
    validate_org(org)?;
    validate_generation(generation)?;
    let id = (org.get(), resource);
    self.wait_idle(id).await;
    let epoch = {
      let mut state = self.inner.borrow_mut();
      let entry = state.entry(id).or_default();
      if entry.expired(now_ms) {
        entry.invalidate();
      }
      increment(&mut entry.pinned, generation);
      let epoch = entry.epoch;
      let desired = entry.desired();
      let need = !entry.live || entry.dirty || entry.stale(now_ms) || entry.durable != desired;
      if !need {
        return Ok(ReaderPin {
          board: self.clone(),
          org: id.0,
          resource: id.1,
          generation,
          epoch,
        });
      }
      entry.in_flight = true;
      entry.dirty = false;
      epoch
    };
    let mut flight_guard = InFlightGuard {
      board: self,
      id,
      armed: true,
    };
    let mut pin_guard = PinGuard {
      board: self,
      org: id.0,
      resource: id.1,
      generation,
      epoch,
      armed: true,
    };
    let target = SyncTarget {
      org,
      resource,
      now_ms,
    };
    self.drive_sync(store, target, &mut flight_guard).await?;
    pin_guard.armed = false;
    Ok(ReaderPin {
      board: self.clone(),
      org: id.0,
      resource: id.1,
      generation,
      epoch,
    })
  }

  fn release_epoch(&self, org: u64, resource: u64, generation: u64, epoch: u64) {
    let mut state = self.inner.borrow_mut();
    if let Some(entry) = state.get_mut(&(org, resource))
      && entry.epoch == epoch
    {
      decrement(&mut entry.pinned, generation);
      if entry.in_flight {
        entry.dirty = true;
      }
    }
  }

  /// Whether `generation` is currently protected by a live lease of this board.
  ///
  /// An expired lease returns false so callers stop reading the generation
  /// until a session registers it again after verifying the checkpoint.
  #[inline]
  pub fn is_pinned(&self, org: OrgId, resource: u64, generation: u64) -> bool {
    let state = self.inner.borrow();
    let Some(entry) = state.get(&(org.get(), resource)) else {
      return false;
    };
    entry.live && entry.expire_ms > now_ms() && entry.durable.contains(&generation)
  }

  /// Whether one specific session pin still belongs to the live lease epoch.
  ///
  /// A pin registered before a lease expiry stays invalid even when a newer
  /// session rewrites the durable lease of the same resource and generation.
  #[inline]
  pub fn pin_live(&self, pin: &ReaderPin) -> bool {
    let state = self.inner.borrow();
    let Some(entry) = state.get(&(pin.org, pin.resource)) else {
      return false;
    };
    entry.epoch == pin.epoch
      && entry.live
      && entry.expire_ms > now_ms()
      && entry.durable.contains(&pin.generation)
  }

  /// Renews, updates or releases every lease that changed since the last sync.
  pub async fn refresh<K: KvStore>(&self, store: &K, now_ms: u64) -> Result<()> {
    let key_li = self.inner.borrow().keys().copied().collect::<Vec<_>>();
    let mut failure = None;
    for (org, resource) in key_li {
      if let Err(err) = self
        .refresh_entry(store, OrgId::new(org), resource, now_ms)
        .await
        && failure.is_none()
      {
        failure = Some(err);
      }
    }
    self
      .inner
      .borrow_mut()
      .retain(|_, entry| !entry.is_removable());
    failure.map_or(Ok(()), Err)
  }

  async fn refresh_entry<K: KvStore>(
    &self,
    store: &K,
    org: OrgId,
    resource: u64,
    now_ms: u64,
  ) -> Result<()> {
    let id = (org.get(), resource);
    self.wait_idle(id).await;
    let release = {
      let mut state = self.inner.borrow_mut();
      let Some(entry) = state.get_mut(&id) else {
        return Ok(());
      };
      let was_expired = entry.expired(now_ms);
      if was_expired {
        // A lease that ran out is never renewed silently: its readers lost
        // protection and must register again after verifying.
        entry.invalidate();
      }
      let desired = entry.desired();
      let release = desired.is_empty();
      let need = was_expired
        || if release {
          !entry.durable.is_empty() || entry.expire_ms != 0 || entry.dirty
        } else {
          entry.live && (entry.dirty || entry.stale(now_ms) || entry.durable != desired)
        };
      if !need {
        return Ok(());
      }
      entry.in_flight = true;
      entry.dirty = false;
      release
    };
    let mut flight_guard = InFlightGuard {
      board: self,
      id,
      armed: true,
    };
    let target = SyncTarget {
      org,
      resource,
      now_ms,
    };
    self.drive_sync(store, target, &mut flight_guard).await?;
    if release {
      let mut state = self.inner.borrow_mut();
      if state.get(&id).is_some_and(BoardEntry::is_removable) {
        state.remove(&id);
      }
    }
    Ok(())
  }

  fn finish_failed(&self, id: (u64, u64), guard: &mut InFlightGuard<'_>) {
    let notify = {
      let mut state = self.inner.borrow_mut();
      if let Some(entry) = state.get_mut(&id) {
        entry.live = false;
        entry.in_flight = false;
        Some(Rc::clone(&entry.notify))
      } else {
        None
      }
    };
    guard.armed = false;
    if let Some(notify) = notify {
      notify.notify_waiter_li();
    }
  }

  async fn drive_sync<K: KvStore>(
    &self,
    store: &K,
    target: SyncTarget,
    guard: &mut InFlightGuard<'_>,
  ) -> Result<()> {
    let id = (target.org.get(), target.resource);
    loop {
      let next = {
        let mut state = self.inner.borrow_mut();
        let Some(entry) = state.get_mut(&id) else {
          guard.armed = false;
          return Ok(());
        };
        entry.dirty = false;
        entry.write_seq = entry.write_seq.wrapping_add(1);
        let desired = entry.desired();
        let expire_ms = if desired.is_empty() {
          Some(0)
        } else {
          target.now_ms.checked_add(READER_LEASE_TTL_MS)
        };
        expire_ms.map(|expire_ms| (entry.epoch, entry.write_seq, desired, expire_ms))
      };
      let Some((req_epoch, write_seq, desired, expire_ms)) = next else {
        self.finish_failed(id, guard);
        return Err(Error::Link("reader lease deadline overflow"));
      };
      let lease = ReaderLease {
        expire_ms,
        generation_li: desired.clone(),
      };
      if let Err(err) =
        save_reader_lease(store, target.org, target.resource, self.owner, &lease).await
      {
        self.finish_failed(id, guard);
        return Err(err);
      }
      let (done, notify) = {
        let mut state = self.inner.borrow_mut();
        let Some(entry) = state.get_mut(&id) else {
          guard.armed = false;
          return Ok(());
        };
        if entry.write_seq == write_seq && entry.epoch == req_epoch {
          entry.durable = desired;
          entry.expire_ms = expire_ms;
          entry.live = true;
        }
        if entry.dirty {
          (false, None)
        } else {
          entry.in_flight = false;
          (true, Some(Rc::clone(&entry.notify)))
        }
      };
      if done {
        guard.armed = false;
        if let Some(notify) = notify {
          notify.notify_waiter_li();
        }
        return Ok(());
      }
    }
  }
}

/// Target resource and timestamp of one single-flight lease sync.
struct SyncTarget {
  org: OrgId,
  resource: u64,
  now_ms: u64,
}

/// Releases the single-flight lock and fails closed if a sync future drops mid-await.
struct InFlightGuard<'a> {
  board: &'a ReaderBoard,
  id: (u64, u64),
  armed: bool,
}

impl Drop for InFlightGuard<'_> {
  fn drop(&mut self) {
    if !self.armed {
      return;
    }
    let notify = {
      let mut state = self.board.inner.borrow_mut();
      if let Some(entry) = state.get_mut(&self.id) {
        entry.in_flight = false;
        entry.dirty = true;
        entry.live = false;
        Some(Rc::clone(&entry.notify))
      } else {
        None
      }
    };
    if let Some(notify) = notify {
      notify.notify_waiter_li();
    }
  }
}

/// Releases a pending pin reference if `ReaderBoard::pin` fails or is cancelled.
struct PinGuard<'a> {
  board: &'a ReaderBoard,
  org: u64,
  resource: u64,
  generation: u64,
  epoch: u64,
  armed: bool,
}

impl Drop for PinGuard<'_> {
  fn drop(&mut self) {
    if self.armed {
      self
        .board
        .release_epoch(self.org, self.resource, self.generation, self.epoch);
    }
  }
}

/// Durable reader registration of one session generation.
///
/// Dropping the pin releases the local reference; the next board refresh
/// removes the generation from the durable lease.
pub struct ReaderPin {
  board: ReaderBoard,
  org: u64,
  resource: u64,
  generation: u64,
  epoch: u64,
}

impl ReaderPin {
  /// Tenant owning the pinned generation.
  #[inline]
  pub const fn org(&self) -> u64 {
    self.org
  }

  /// Resource owning the pinned generation.
  #[inline]
  pub const fn resource(&self) -> u64 {
    self.resource
  }

  /// Generation pinned by this registration.
  #[inline]
  pub const fn generation(&self) -> u64 {
    self.generation
  }
}

impl Drop for ReaderPin {
  fn drop(&mut self) {
    self
      .board
      .release_epoch(self.org, self.resource, self.generation, self.epoch);
  }
}

fn increment(map: &mut BTreeMap<u64, usize>, generation: u64) {
  let count = map.entry(generation).or_insert(0);
  *count = count.saturating_add(1);
}

fn decrement(map: &mut BTreeMap<u64, usize>, generation: u64) {
  let count = map.get(&generation).copied().unwrap_or(0);
  if count <= 1 {
    map.remove(&generation);
  } else {
    map.insert(generation, count - 1);
  }
}
