//! Durable KV encoding and scanning for worker-core reader leases.

use anydb_base::OrgId;
use anydb_spi_kv::{KeyRange, KvBatch, KvStore, KvTxn, ScanStatus, WriteCond, WriteItem, WriteOp};
use anydb_valkey_repl::{Error, Result};

use crate::{
  replica::{control_key, open_control_frame_raw, seal_control_frame_raw, storage},
  storage::after_key,
};

const READER_TAG: u8 = b'r';
const READER_LEASE_MAGIC: [u8; 4] = *b"VKRL";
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

pub(super) fn validate_org(org: OrgId) -> Result<()> {
  (org.get() != 0).then_some(()).ok_or(Error::Corrupt)
}

pub(super) fn validate_generation(generation: u64) -> Result<()> {
  let bad = matches!(generation, 0 | u64::MAX);
  (!bad).then_some(()).ok_or(Error::Corrupt)
}

fn validate_lease_fields(expire_ms: u64, generation_li: &[u64]) -> Result<()> {
  let ascending = generation_li.windows(2).all(|pair| pair[0] < pair[1]);
  let valid = ascending
    && generation_li
      .iter()
      .all(|g| validate_generation(*g).is_ok());
  if !valid || (expire_ms == 0 && !generation_li.is_empty()) {
    return Err(Error::Corrupt);
  }
  Ok(())
}

fn encode(lease: &ReaderLease) -> Result<Vec<u8>> {
  validate_lease_fields(lease.expire_ms, &lease.generation_li)?;
  let mut payload =
    Vec::with_capacity(READER_EDGE_LEN + lease.generation_li.len() * READER_EDGE_LEN);
  payload.extend_from_slice(&lease.expire_ms.to_le_bytes());
  for generation in &lease.generation_li {
    payload.extend_from_slice(&generation.to_le_bytes());
  }
  seal_control_frame_raw(READER_LEASE_MAGIC, &payload).map_err(|()| Error::Corrupt)
}

pub(crate) fn decode_reader_lease_raw(raw: &[u8]) -> Result<ReaderLease> {
  let payload = open_control_frame_raw(READER_LEASE_MAGIC, raw).map_err(|()| Error::Corrupt)?;
  let (head, body) = payload
    .split_first_chunk::<READER_EDGE_LEN>()
    .ok_or(Error::Corrupt)?;
  if !body.len().is_multiple_of(READER_EDGE_LEN) {
    return Err(Error::Corrupt);
  }
  let generation_li = body
    .as_chunks::<READER_EDGE_LEN>()
    .0
    .iter()
    .map(|word| u64::from_le_bytes(*word))
    .collect::<Vec<_>>();
  let expire_ms = u64::from_le_bytes(*head);
  validate_lease_fields(expire_ms, &generation_li)?;
  Ok(ReaderLease {
    expire_ms,
    generation_li,
  })
}

fn decode(raw: &[u8]) -> Result<ReaderLease> {
  decode_reader_lease_raw(raw)
}

fn decode_identity(org: OrgId, key: &[u8]) -> Option<(u64, ReaderOwner)> {
  let head = control_key(org, READER_TAG);
  let body = key.strip_prefix(head.as_slice())?;
  let (resource, rest) = body.split_first_chunk::<8>()?;
  let (node, rest) = rest.split_first_chunk::<8>()?;
  let (core, tail) = rest.split_first_chunk::<4>()?;
  if !tail.is_empty() {
    return None;
  }
  Some((
    u64::from_be_bytes(*resource),
    ReaderOwner {
      node: u64::from_be_bytes(*node),
      core: u32::from_be_bytes(*core),
    },
  ))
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
    op: WriteOp::Put(encode(lease)?),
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
  // reason: best-effort cleanup of read-only scan transaction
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
pub(crate) async fn reader_pins_in_txn<T: KvTxn>(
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
