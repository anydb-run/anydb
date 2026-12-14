//! Kvrocks-style fixed hash metadata carried in `ValkeyMeta::ext_header`.
//!
//! An external hash stores one fixed record beside its versioned field rows:
//! the count of fields without a deadline plus the smallest and largest field
//! deadline. `HLEN` therefore answers without reading the expiry index whenever
//! no deadline passed, and a container whose every field already expired is
//! reported as absent without touching a single data row. The record is a
//! `zerocopy` `#[repr(C)]` structure so no byte offset is assembled by hand.

use core::mem::size_of;

use anydb_kv::{KvClient, MutOp, MutationEntry};
use ihash::HashSet;
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, byteorder::big_endian::U64,
};

use crate::{
  AdaptiveCounter, CounterDelta, Error, Result, ValkeyMeta, ValkeyStore, ValkeyType, decode_meta,
  encode_meta,
  hash::{HashField, hash_inline_decode, hash_is_external},
  key::{COUNTER_SHARD_CNT, counter_slot_key, hash_index_key, hash_index_start, set_index_end},
  store::View,
};

/// Encoded width of [`HashMetadata`].
pub(crate) const HASH_META_LEN: usize = size_of::<HashMetadata>();
/// Metadata flag marking at least one field deadline.
pub(crate) const HASH_FLAG_TTL: u8 = 0x01;
/// Rows examined while searching for the first live deadline.
const BOUND_SCAN_PAGE: u32 = 64;

/// Fixed hash metadata stored in [`ValkeyMeta::ext_header`].
#[repr(C)]
#[derive(
  Debug,
  Clone,
  Copy,
  Default,
  PartialEq,
  Eq,
  FromBytes,
  Immutable,
  IntoBytes,
  KnownLayout,
  Unaligned,
)]
pub(crate) struct HashMetadata {
  /// Bit set describing the hash, currently only [`HASH_FLAG_TTL`].
  pub flag: u8,
  /// Number of stored fields without a deadline.
  pub persist_cnt: U64,
  /// Smallest stored field deadline, or zero when every field is persistent.
  pub min_exptime: U64,
  /// Largest stored field deadline, or zero when every field is persistent.
  pub max_exptime: U64,
}

impl HashMetadata {
  /// Builds one record from a complete field list.
  #[must_use]
  pub(crate) fn of_field_li(field_li: &[HashField]) -> Self {
    let mut persist_cnt = 0_u64;
    let mut min = u64::MAX;
    let mut max = 0_u64;
    for field in field_li {
      if field.expire_at_ms == 0 {
        persist_cnt = persist_cnt.saturating_add(1);
      } else {
        min = min.min(field.expire_at_ms);
        max = max.max(field.expire_at_ms);
      }
    }
    Self {
      flag: if max == 0 { 0 } else { HASH_FLAG_TTL },
      persist_cnt: U64::new(persist_cnt),
      min_exptime: U64::new(if min == u64::MAX { 0 } else { min }),
      max_exptime: U64::new(max),
    }
  }

  /// Whether every stored field deadline already passed.
  ///
  /// A zero persistent count proves every stored field carries a deadline; the
  /// largest deadline then bounds all of them.
  #[inline]
  #[must_use]
  pub(crate) fn all_expired(self, now: u64) -> bool {
    self.persist_cnt.get() == 0 && self.max_exptime.get() != 0 && self.max_exptime.get() <= now
  }
}

/// Decodes the fixed record of one external hash.
pub(crate) fn hash_meta_decode(meta: &ValkeyMeta) -> Result<HashMetadata> {
  let (record, rest) =
    HashMetadata::read_from_prefix(&meta.ext_header).map_err(|_| Error::CorruptHash)?;
  if !rest.is_empty() || meta.ext_header.len() != HASH_META_LEN {
    return Err(Error::CorruptHash);
  }
  Ok(record)
}

/// Encodes the fixed record into one metadata row.
pub(crate) fn hash_meta_encode(meta: &mut ValkeyMeta, record: HashMetadata) {
  meta.ext_header.clear();
  meta.ext_header.extend_from_slice(record.as_bytes());
}

/// Fixed record of an external hash whose stored fields are all persistent.
///
/// Fixtures and importers that seed an external hash without writing its field
/// rows use this record so the metadata row keeps the canonical layout.
#[must_use]
pub fn hash_meta_empty() -> Vec<u8> {
  HashMetadata::default().as_bytes().to_vec()
}

/// Whether one hash carries any field deadline.
///
/// A checked point read uses this to decide whether it needs a fresh PD time:
/// a hash without field deadlines never expires through this call, so its
/// cached snapshot timestamp stays a safe expiry clock.
pub(crate) fn hash_has_deadline(meta: &ValkeyMeta) -> Result<bool> {
  if meta.kind != ValkeyType::Hash {
    return Ok(false);
  }
  if hash_is_external(meta) {
    return Ok(hash_meta_decode(meta)?.min_exptime.get() != 0);
  }
  Ok(
    hash_inline_decode(&meta.ext_header)?
      .iter()
      .any(|field| field.expire_at_ms != 0),
  )
}

/// Whether every stored field of one live hash already expired.
///
/// An inline hash is decoded directly; an external hash answers from its fixed
/// metadata record without touching a data row. A malformed payload is a real
/// corruption error, never an absent container.
pub(crate) fn hash_all_expired(meta: &ValkeyMeta, now: u64) -> Result<bool> {
  if meta.kind != ValkeyType::Hash {
    return Ok(false);
  }
  if hash_is_external(meta) {
    return Ok(hash_meta_decode(meta)?.all_expired(now));
  }
  let field_li = hash_inline_decode(&meta.ext_header)?;
  Ok(
    !field_li.is_empty()
      && field_li
        .iter()
        .all(|field| field.expire_at_ms != 0 && field.expire_at_ms <= now),
  )
}

/// Incremental change set of one hash metadata record.
#[derive(Debug, Clone, Default)]
pub(crate) struct HashMetaDelta {
  /// Signed change of the persistent field count.
  persist_delta: i64,
  /// Deadlines inserted by this command.
  add_deadline_li: Vec<u64>,
  /// Expiry index rows removed by this command.
  drop_row_li: Vec<Vec<u8>>,
  /// Deadlines carried by the removed expiry index rows.
  drop_deadline_li: Vec<u64>,
}

impl HashMetaDelta {
  /// Whether this change set would rewrite the record.
  #[inline]
  #[must_use]
  pub(crate) fn is_empty(&self) -> bool {
    self.persist_delta == 0 && self.add_deadline_li.is_empty() && self.drop_row_li.is_empty()
  }

  /// Deadlines removed by this change set.
  #[inline]
  #[must_use]
  fn drop_deadline_li(&self) -> &[u64] {
    &self.drop_deadline_li
  }

  /// Records one persistent field insertion or removal.
  #[inline]
  pub(crate) fn persist(&mut self, delta: i64) {
    self.persist_delta = self.persist_delta.saturating_add(delta);
  }

  /// Records one newly stored deadline.
  #[inline]
  pub(crate) fn add_deadline(&mut self, deadline: u64) {
    if deadline != 0 {
      self.add_deadline_li.push(deadline);
    }
  }

  /// Records one removed expiry index row and its deadline.
  #[inline]
  pub(crate) fn drop_row(&mut self, row: Vec<u8>, deadline: u64) {
    self.drop_row_li.push(row);
    if deadline != 0 {
      self.drop_deadline_li.push(deadline);
    }
  }
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Rewrites the fixed record of one external hash after a mutation.
  ///
  /// The latest pending metadata write of the same command is the base, so the
  /// inline counter update that may have promoted the length representation is
  /// preserved. A pending delete of the metadata row (the container became
  /// empty) suppresses the rewrite.
  ///
  /// Sharded external hashes keep this record in place while writers mutate
  /// field rows under a shared metadata lock (`MutationEntry::SharedLock`). The
  /// record update therefore runs inside the same transaction as the rows it
  /// describes; a concurrent container delete takes the exclusive metadata lock
  /// and conflicts instead of orphaning rows.
  pub(crate) async fn hash_meta_finish(
    &self,
    view: &View<'_, B>,
    key: &[u8],
    fallback: &ValkeyMeta,
    delta: &HashMetaDelta,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    if delta.is_empty() || !hash_is_external(fallback) {
      return Ok(());
    }
    let meta_key = self.meta_key_of(key);
    let base = match mutation_li.iter().rev().find(|entry| entry.key == meta_key) {
      Some(entry) => match entry.op {
        MutOp::Put => decode_meta(&entry.value)?,
        MutOp::Delete => return Ok(()),
        MutOp::Lock | MutOp::SharedLock => fallback.clone(),
      },
      None => fallback.clone(),
    };
    let current = hash_meta_decode(&base)?;
    // Sharded hashes without field deadlines treat every row as persistent and
    // skip updating `persist_cnt` on `meta_key` so slot additions stay lock-free.
    if base.len_mode != 0
      && current.flag & HASH_FLAG_TTL == 0
      && delta.add_deadline_li.is_empty()
      && delta.drop_row_li.is_empty()
    {
      return Ok(());
    }
    let enabling_ttl =
      base.len_mode != 0 && current.flag & HASH_FLAG_TTL == 0 && !delta.add_deadline_li.is_empty();
    let mut next = current;
    let persist_base = if enabling_ttl {
      let shard_li = self.counter_value_li(view, base.version).await?;
      let total = AdaptiveCounter::total(&shard_li);
      // Fence every counter shard so concurrent slot additions/deletions that
      // assumed no field TTLs existed conflict and retry with `HASH_FLAG_TTL`.
      for (slot, val) in (0..COUNTER_SHARD_CNT).zip(shard_li) {
        let slot_key = counter_slot_key(self.tenant_id, self.phys_db.get(), base.version, slot);
        if !mutation_li.iter().any(|entry| entry.key == slot_key) {
          mutation_li.push(MutationEntry::put(&slot_key, &CounterDelta::encode(val)));
        }
      }
      total
    } else {
      current.persist_cnt.get()
    };
    let persist = i128::from(persist_base) + i128::from(delta.persist_delta);
    next.persist_cnt = U64::new(u64::try_from(persist).map_err(|_| Error::Overflow)?);
    let drop_set: HashSet<&[u8]> = delta.drop_row_li.iter().map(Vec::as_slice).collect();
    let (mut min, mut max) = (current.min_exptime.get(), current.max_exptime.get());
    if !drop_set.is_empty() {
      // Only a removed extreme deadline can change the recorded bounds; an
      // interior deadline leaves both intact and needs no index scan.
      let touch_min = delta
        .drop_deadline_li()
        .iter()
        .any(|deadline| *deadline == current.min_exptime.get());
      let touch_max = delta
        .drop_deadline_li()
        .iter()
        .any(|deadline| *deadline == current.max_exptime.get());
      let start = hash_index_start(self.tenant_id, self.phys_db.get(), base.version);
      let end = set_index_end(self.tenant_id, self.phys_db.get(), base.version);
      if touch_min {
        min = self
          .hash_bound_scan(view, &start, &end, &drop_set, false)
          .await?
          .unwrap_or(0);
      }
      if touch_max {
        max = self
          .hash_bound_scan(view, &start, &end, &drop_set, true)
          .await?
          .unwrap_or(0);
      }
    }
    for deadline in &delta.add_deadline_li {
      if *deadline == 0 {
        continue;
      }
      min = if min == 0 {
        *deadline
      } else {
        min.min(*deadline)
      };
      max = max.max(*deadline);
    }
    next.min_exptime = U64::new(min);
    next.max_exptime = U64::new(max);
    next.flag = if max == 0 { 0 } else { HASH_FLAG_TTL };
    if next == current {
      return Ok(());
    }
    let mut written = base;
    hash_meta_encode(&mut written, next);
    // The caller may already have staged this metadata row, so rewrite the
    // pending entry in place instead of appending a second put of one key.
    let encoded = encode_meta(&written)?;
    if let Some(entry) = mutation_li
      .iter_mut()
      .rev()
      .find(|entry| entry.key == meta_key && entry.op == MutOp::Put)
    {
      entry.value = encoded;
      return Ok(());
    }
    mutation_li.push(MutationEntry::put(&meta_key, &encoded));
    Ok(())
  }

  /// Scans one index direction until the first row not removed by this command.
  async fn hash_bound_scan(
    &self,
    view: &View<'_, B>,
    start: &[u8],
    end: &[u8],
    drop_set: &HashSet<&[u8]>,
    reverse: bool,
  ) -> Result<Option<u64>> {
    let mut cursor = if reverse {
      end.to_vec()
    } else {
      start.to_vec()
    };
    loop {
      let pair_li = if reverse {
        self
          .view_scan_reverse(view, start, &cursor, BOUND_SCAN_PAGE)
          .await?
      } else {
        self.view_scan(view, &cursor, end, BOUND_SCAN_PAGE).await?
      };
      if pair_li.is_empty() {
        return Ok(None);
      }
      let page_len = pair_li.len();
      let row_li = pair_li;
      for (row_key, _) in &row_li {
        if drop_set.contains(row_key.as_slice()) {
          continue;
        }
        return Ok(Some(hash_index_deadline(start, row_key)?));
      }
      let last = row_li.last().ok_or(Error::CorruptHash)?;
      if reverse {
        if last.0.as_slice() <= start {
          return Ok(None);
        }
        cursor = last.0.clone();
      } else {
        cursor = last.0.clone();
        cursor.push(0);
      }
      if page_len < BOUND_SCAN_PAGE as usize {
        return Ok(None);
      }
    }
  }

  /// Builds the expiry index row removed by one field cleanup.
  #[inline]
  pub(crate) fn hash_index_row(&self, version: u64, deadline: u64, field: &[u8]) -> Vec<u8> {
    hash_index_key(self.tenant_id, self.phys_db.get(), version, deadline, field)
  }
}

/// Decodes the deadline prefix of one expiry index row.
fn hash_index_deadline(prefix: &[u8], key: &[u8]) -> Result<u64> {
  let payload = key.strip_prefix(prefix).ok_or(Error::CorruptHash)?;
  let raw: [u8; 8] = payload
    .get(..8)
    .ok_or(Error::CorruptHash)?
    .try_into()
    .map_err(|_| Error::CorruptHash)?;
  Ok(u64::from_be_bytes(raw))
}
