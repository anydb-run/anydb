//! Version references of stream consumer-group rows.
//!
//! A stream keeps its group metadata and consumer metadata under the stream
//! version, while every group pending list and every consumer pending index
//! owns an independent version interval. A cross-database move or copy
//! relocates those intervals onto fresh versions, so this module reads and
//! rewrites the fixed version references without depending on the queue crate.

use core::mem::size_of;

use anydb_kv::KvClient;
use ihash::HashMap;
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  byteorder::big_endian::{I64, U16, U32, U64},
};

use crate::{Error, Result, ValkeyStore, key::group_range, phys_db::PhysDb, store::View};

/// Rows read per page while scanning one stream group family.
const GROUP_SCAN_PAGE: u32 = 256;

/// Payload tag of one group metadata row.
pub const GROUP_META_TAG: u8 = b'M';
/// Payload tag of one consumer metadata row.
pub const CONSUMER_META_TAG: u8 = b'C';

/// Fixed head of one group metadata value.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct GroupMetaHead {
  version: U64,
  last_ms: U64,
  last_seq: U64,
  entries_read: I64,
  pel_cnt: U64,
  consumer_cnt: U64,
}

/// Fixed head of one consumer metadata value.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct ConsumerMetaHead {
  version: U64,
  seen_ms: U64,
  active_ms: U64,
  pel_cnt: U64,
}

/// Fixed consumer-name length prefix of one pending value.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct PendingLen {
  len: U16,
}

/// Fixed delivery tail of one pending value.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct PendingDelivery {
  delivery_ms: U64,
  delivery_cnt: U64,
  consumer_version: U64,
}

/// Independent versions owned by one relocated stream.
#[derive(Debug, Clone, Default)]
pub struct StreamVersionPlan {
  /// Old group pending-list version to its relocated version.
  pub group_map: HashMap<u64, u64>,
  /// Old consumer pending-index version to its relocated version.
  pub consumer_map: HashMap<u64, u64>,
}

impl StreamVersionPlan {
  /// Every relocated version, used to reclaim a failed copy.
  #[must_use]
  pub fn relocated_li(&self) -> Vec<u64> {
    let mut out = Vec::with_capacity(self.group_map.len() + self.consumer_map.len());
    out.extend(self.group_map.values().copied());
    out.extend(self.consumer_map.values().copied());
    out
  }

  /// Relocated consumer version of one old version.
  #[must_use]
  pub(crate) fn consumer_version(&self, old: u64) -> Option<u64> {
    self.consumer_map.get(&old).copied()
  }
}

/// Reads the group version and consumer versions of one group metadata value.
pub fn group_meta_version_li(raw: &[u8]) -> Result<(u64, Vec<u64>)> {
  let (head, rest) = GroupMetaHead::ref_from_prefix(raw).map_err(|_| Error::CorruptMeta)?;
  let (cnt, version_raw) = U32::ref_from_prefix(rest).map_err(|_| Error::CorruptMeta)?;
  let want = usize::try_from(cnt.get())
    .map_err(|_| Error::CorruptMeta)?
    .checked_mul(8)
    .ok_or(Error::CorruptMeta)?;
  if version_raw.len() != want {
    return Err(Error::CorruptMeta);
  }
  let mut consumer_version_li = Vec::with_capacity(want / 8);
  for chunk in version_raw.as_chunks::<8>().0 {
    let version = U64::read_from_bytes(chunk).map_err(|_| Error::CorruptMeta)?;
    consumer_version_li.push(version.get());
  }
  Ok((head.version.get(), consumer_version_li))
}

/// Reads the pending-index version of one consumer metadata value.
pub fn consumer_meta_version(raw: &[u8]) -> Result<u64> {
  // Exact-length decoding rejects a row with appended bytes instead of
  // silently reading only its fixed head.
  let head = ConsumerMetaHead::read_from_bytes(raw).map_err(|_| Error::CorruptMeta)?;
  Ok(head.version.get())
}

/// Rewrites the version references of one group metadata value.
pub(crate) fn group_meta_relocate(
  raw: &[u8],
  new_version: u64,
  plan: &StreamVersionPlan,
) -> Result<Vec<u8>> {
  let (head, rest) = GroupMetaHead::ref_from_prefix(raw).map_err(|_| Error::CorruptMeta)?;
  let (cnt, version_raw) = U32::ref_from_prefix(rest).map_err(|_| Error::CorruptMeta)?;
  let want = usize::try_from(cnt.get())
    .map_err(|_| Error::CorruptMeta)?
    .checked_mul(8)
    .ok_or(Error::CorruptMeta)?;
  if version_raw.len() != want {
    return Err(Error::CorruptMeta);
  }
  let rebuilt = GroupMetaHead {
    version: U64::new(new_version),
    last_ms: head.last_ms,
    last_seq: head.last_seq,
    entries_read: head.entries_read,
    pel_cnt: head.pel_cnt,
    consumer_cnt: head.consumer_cnt,
  };
  let mut out = Vec::with_capacity(raw.len());
  out.extend_from_slice(rebuilt.as_bytes());
  out.extend_from_slice(cnt.as_bytes());
  for chunk in version_raw.as_chunks::<8>().0 {
    let version = U64::read_from_bytes(chunk).map_err(|_| Error::CorruptMeta)?;
    let old = version.get();
    // A consumer without a pending index keeps version zero.
    let mapped = if old == 0 {
      0
    } else {
      plan.consumer_version(old).ok_or(Error::CorruptMeta)?
    };
    out.extend_from_slice(U64::new(mapped).as_bytes());
  }
  Ok(out)
}

/// Rewrites the pending-index version of one consumer metadata value.
pub(crate) fn consumer_meta_relocate(raw: &[u8], new_version: u64) -> Result<Vec<u8>> {
  let head = ConsumerMetaHead::read_from_bytes(raw).map_err(|_| Error::CorruptMeta)?;
  let rebuilt = ConsumerMetaHead {
    version: U64::new(new_version),
    seen_ms: head.seen_ms,
    active_ms: head.active_ms,
    pel_cnt: head.pel_cnt,
  };
  Ok(rebuilt.as_bytes().to_vec())
}

/// Rewrites the owning consumer version of one pending value.
///
/// A tombstone whose consumer no longer exists keeps its recorded version: its
/// consumer index was already reclaimed, so it stays invisible after the move.
pub(crate) fn pending_relocate(raw: &[u8], plan: &StreamVersionPlan) -> Result<Vec<u8>> {
  let (head, body) = PendingLen::ref_from_prefix(raw).map_err(|_| Error::CorruptMeta)?;
  let len = usize::from(head.len.get());
  let want = len
    .checked_add(size_of::<PendingDelivery>())
    .ok_or(Error::CorruptMeta)?;
  // The value is exactly one length prefix, the consumer name and one fixed
  // delivery tail; appended bytes are corruption, not a second payload.
  if body.len() != want {
    return Err(Error::CorruptMeta);
  }
  let (consumer, tail) = body.split_at(len);
  let delivery = PendingDelivery::read_from_bytes(tail).map_err(|_| Error::CorruptMeta)?;
  let old = delivery.consumer_version.get();
  let mapped = plan.consumer_version(old).unwrap_or(old);
  let rebuilt = PendingDelivery {
    delivery_ms: delivery.delivery_ms,
    delivery_cnt: delivery.delivery_cnt,
    consumer_version: U64::new(mapped),
  };
  let mut out = Vec::with_capacity(2 + len + size_of::<PendingDelivery>());
  out.extend_from_slice(head.as_bytes());
  out.extend_from_slice(consumer);
  out.extend_from_slice(rebuilt.as_bytes());
  Ok(out)
}

/// Whether one `G` payload is a group metadata row.
#[inline]
#[must_use]
pub(crate) fn is_group_meta_row(payload: &[u8]) -> bool {
  payload.first() == Some(&GROUP_META_TAG)
}

/// Whether one `G` payload is a consumer metadata row.
#[inline]
#[must_use]
pub(crate) fn is_consumer_meta_row(payload: &[u8]) -> bool {
  payload.first() == Some(&CONSUMER_META_TAG)
}

/// Scans the `G` family of one stream version through `view`.
pub(crate) async fn scan_group_family<B: KvClient + 'static>(
  store: &ValkeyStore<B>,
  view: &View<'_, B>,
  phys: PhysDb,
  version: u64,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
  let (begin, end) = group_range(store.tenant_id(), phys, version);
  let mut cursor = begin;
  let mut out = Vec::new();
  loop {
    let pair_li = store
      .view_scan_phys(view, phys, &cursor, &end, GROUP_SCAN_PAGE)
      .await?;
    if pair_li.is_empty() {
      break;
    }
    let page_len = pair_li.len();
    for (key, value) in pair_li {
      cursor = key.clone();
      cursor.push(0);
      out.push((key, value));
    }
    if page_len < GROUP_SCAN_PAGE as usize {
      break;
    }
  }
  Ok(out)
}
