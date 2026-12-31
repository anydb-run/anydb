//! Durable reader leases pinning replica generations across worker cores.
//!
//! Every worker core aggregates all sessions of one resource into a single
//! lease keyed by resource and owner, so steady read traffic never writes a
//! lease record per command. The reclaim pass reads these records to prove that
//! no session of any core or node still reads a retired generation.
use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use anydb_base::{OrgId, now_ms};
use anydb_spi_kv::{KeyRange, KvStore, KvTxn, WriteCond, WriteItem, WriteOp};
use anydb_valkey_repl::{Error, Result};

use super::{control_key, storage};

const READER_TAG: u8 = b'r';
const READER_OWNER_LEN: usize = 16;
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

/// One reader lease decoded together with the identity stored in its key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReaderLeaseInfo {
  /// Resource whose generations the lease pins.
  pub resource: u64,
  /// Owning worker core identity.
  pub owner: u64,
  /// Decoded lease payload.
  pub lease: ReaderLease,
}

/// Stable owner identity of one worker core, derived from node and core index.
pub const fn reader_owner(node: u64, core: u32) -> u64 {
  (node & 0xffff_ffff) << 32 | core as u64
}

/// Control key of the aggregated reader lease of one resource and owner.
pub fn reader_key(org: OrgId, resource: u64, owner: u64) -> Vec<u8> {
  let mut key = control_key(org, READER_TAG);
  key.extend_from_slice(&resource.to_be_bytes());
  key.extend_from_slice(&owner.to_be_bytes());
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

fn decode_identity(org: OrgId, key: &[u8]) -> Option<(u64, u64)> {
  let head = control_key(org, READER_TAG);
  let body = key.strip_prefix(head.as_slice())?;
  let body: [u8; READER_OWNER_LEN] = body.try_into().ok()?;
  let resource = u64::from_be_bytes(body[..8].try_into().ok()?);
  let owner = u64::from_be_bytes(body[8..].try_into().ok()?);
  Some((resource, owner))
}

/// Loads the aggregated reader lease of one resource and owner.
pub async fn load_reader_lease<K: KvStore>(
  store: &K,
  org: OrgId,
  resource: u64,
  owner: u64,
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
  owner: u64,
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

async fn scan_reader_leases<T: KvTxn>(txn: &T, org: OrgId) -> Result<Vec<ReaderLeaseInfo>> {
  let begin = control_key(org, READER_TAG);
  let end = control_key(org, READER_TAG + 1);
  let mut cursor = begin.clone();
  let mut out = Vec::new();
  loop {
    let range = KeyRange::forward(cursor.clone(), end.clone(), READER_SCAN_PAGE);
    let pair_li = txn.scan(&range, None).await.map_err(storage)?;
    let Some(last) = pair_li.last() else {
      break;
    };
    let full = pair_li.len() == READER_SCAN_PAGE;
    let last_key = last.key.clone();
    for pair in pair_li {
      let (resource, owner) = decode_identity(org, &pair.key).ok_or(Error::Corrupt)?;
      let lease = decode(&pair.val)?;
      out.push(ReaderLeaseInfo {
        resource,
        owner,
        lease,
      });
    }
    if !full {
      break;
    }
    cursor = after_key(&last_key);
    if cursor >= end {
      break;
    }
  }
  Ok(out)
}

fn after_key(key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(key.len() + 1);
  out.extend_from_slice(key);
  out.push(0);
  out
}

/// Whether a live reader lease of one resource pins `generation` at `now_ms`.
pub(super) async fn reader_pins_in_txn<T: KvTxn>(
  txn: &T,
  org: OrgId,
  resource: u64,
  generation: u64,
  now_ms: u64,
) -> Result<bool> {
  let info_li = scan_reader_leases(txn, org).await?;
  Ok(info_li.into_iter().any(|info| {
    info.resource == resource
      && info.lease.expire_ms > now_ms
      && info.lease.generation_li.contains(&generation)
  }))
}

struct BoardEntry {
  pinned: BTreeMap<u64, usize>,
  durable: Vec<u64>,
  expire_ms: u64,
  live: bool,
  epoch: u64,
}

impl Default for BoardEntry {
  fn default() -> Self {
    Self {
      pinned: BTreeMap::new(),
      durable: Vec::new(),
      expire_ms: 0,
      live: true,
      epoch: 0,
    }
  }
}

impl BoardEntry {
  fn expired(&self, now_ms: u64) -> bool {
    self.expire_ms != 0 && self.expire_ms <= now_ms
  }

  /// Drops every pin of the expired generation epoch so no old session can be
  /// revived by a later lease written for a new session.
  fn invalidate(&mut self) {
    self.epoch = self.epoch.wrapping_add(1);
    self.pinned.clear();
    self.durable.clear();
    self.expire_ms = 0;
    self.live = false;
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
  owner: u64,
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
  pub const fn owner(&self) -> u64 {
    self.owner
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
    let (desired, need, epoch) = {
      let mut state = self.inner.borrow_mut();
      let entry = state.entry(id).or_default();
      if entry.expired(now_ms) {
        entry.invalidate();
      }
      increment(&mut entry.pinned, generation);
      let desired = entry.pinned.keys().copied().collect::<Vec<_>>();
      let stale = entry.expire_ms <= now_ms.saturating_add(READER_LEASE_TTL_MS / 2);
      let need = !entry.live || stale || entry.durable != desired;
      (desired, need, entry.epoch)
    };
    if need
      && let Err(err) = self
        .sync(
          store,
          SyncReq {
            org,
            resource,
            generation_li: desired,
            now_ms,
            epoch,
          },
        )
        .await
    {
      // The durable lease was not written, so this session holds no pin.
      self.release_epoch(id.0, id.1, generation, epoch);
      self.mark_unhealthy(id);
      return Err(err);
    }
    Ok(ReaderPin {
      board: self.clone(),
      org: id.0,
      resource: id.1,
      generation,
      epoch,
    })
  }

  /// Releases one session reader registered by [`Self::pin`].
  pub fn release(&self, org: u64, resource: u64, generation: u64) {
    let mut state = self.inner.borrow_mut();
    if let Some(entry) = state.get_mut(&(org, resource)) {
      decrement(&mut entry.pinned, generation);
    }
  }

  fn release_epoch(&self, org: u64, resource: u64, generation: u64, epoch: u64) {
    let mut state = self.inner.borrow_mut();
    if let Some(entry) = state.get_mut(&(org, resource))
      && entry.epoch == epoch
    {
      decrement(&mut entry.pinned, generation);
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
    let mut plan = Vec::new();
    let mut expired = Vec::new();
    {
      let state = self.inner.borrow();
      for (&(org, resource), entry) in state.iter() {
        if entry.expired(now_ms) {
          expired.push((org, resource));
          continue;
        }
        let desired = entry.pinned.keys().copied().collect::<Vec<_>>();
        if desired.is_empty() {
          if !entry.durable.is_empty() || entry.expire_ms != 0 {
            plan.push((org, resource, desired));
          }
          continue;
        }
        let stale = entry.expire_ms <= now_ms.saturating_add(READER_LEASE_TTL_MS / 2);
        if entry.live && (stale || entry.durable != desired) {
          plan.push((org, resource, desired));
        }
      }
    }
    for (org, resource) in expired {
      // A lease that ran out is never renewed silently: its readers lost their
      // protection and must register again after verifying. The old epoch is
      // invalidated before any new session can write a fresh lease.
      if let Some(entry) = self.inner.borrow_mut().get_mut(&(org, resource)) {
        entry.invalidate();
      }
      plan.push((org, resource, Vec::new()));
    }
    let mut failure = None;
    for (org, resource, desired) in plan {
      let release = desired.is_empty();
      if release {
        // A session may have pinned the resource while an earlier write was in
        // flight, so an empty release never overwrites a fresh lease.
        let state = self.inner.borrow();
        let Some(entry) = state.get(&(org, resource)) else {
          continue;
        };
        if !entry.pinned.is_empty() {
          continue;
        }
      }
      match self
        .sync_for_org(store, OrgId::new(org), resource, desired, now_ms)
        .await
      {
        Ok(()) => {
          if release {
            let mut state = self.inner.borrow_mut();
            let removable = state
              .get(&(org, resource))
              .is_some_and(|entry| entry.pinned.is_empty() && entry.durable.is_empty());
            if removable {
              state.remove(&(org, resource));
            }
          }
        }
        Err(err) => {
          self.mark_unhealthy((org, resource));
          if failure.is_none() {
            failure = Some(err);
          }
        }
      }
    }
    self
      .inner
      .borrow_mut()
      .retain(|_, entry| !entry.pinned.is_empty() || !entry.durable.is_empty());
    failure.map_or(Ok(()), Err)
  }

  fn mark_unhealthy(&self, id: (u64, u64)) {
    let mut state = self.inner.borrow_mut();
    if let Some(entry) = state.get_mut(&id) {
      entry.live = false;
    }
  }

  async fn sync<K: KvStore>(&self, store: &K, req: SyncReq) -> Result<()> {
    let expire_ms = if req.generation_li.is_empty() {
      0
    } else {
      req
        .now_ms
        .checked_add(READER_LEASE_TTL_MS)
        .ok_or(Error::Link("reader lease deadline overflow"))?
    };
    let lease = ReaderLease {
      expire_ms,
      generation_li: req.generation_li.clone(),
    };
    save_reader_lease(store, req.org, req.resource, self.owner, &lease).await?;
    let mut state = self.inner.borrow_mut();
    if let Some(entry) = state.get_mut(&(req.org.get(), req.resource))
      && entry.epoch == req.epoch
    {
      entry.durable = req.generation_li;
      entry.expire_ms = expire_ms;
      entry.live = true;
    }
    Ok(())
  }

  async fn sync_for_org<K: KvStore>(
    &self,
    store: &K,
    org: OrgId,
    resource: u64,
    generation_li: Vec<u64>,
    now_ms: u64,
  ) -> Result<()> {
    let epoch = self
      .inner
      .borrow()
      .get(&(org.get(), resource))
      .map_or(0, |entry| entry.epoch);
    self
      .sync(
        store,
        SyncReq {
          org,
          resource,
          generation_li,
          now_ms,
          epoch,
        },
      )
      .await
  }
}

/// Parameters of one durable reader lease write of this board.
struct SyncReq {
  org: OrgId,
  resource: u64,
  generation_li: Vec<u64>,
  now_ms: u64,
  epoch: u64,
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
