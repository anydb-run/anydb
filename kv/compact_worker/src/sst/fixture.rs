//! Compatibility SST entry fixture encoding/decoding helpers and object key builder.

use core::cmp::Ordering;
use std::collections::BinaryHeap;

use anydb_kv_compact_spi::map_obj_err;
use anydb_kv_format::{
  DEFAULT_BLOCK_SIZE, DataBlock, EntryKind, FOOTER_LEN, SstBuilder, SstFooter, SstIndexRef,
};
use anydb_spi_compact::{CompactErr, CompactResult, SstId};
use anydb_spi_obj::ObjKey;

/// One versioned key-value record exposed for compatibility callers and test fixtures.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SstEntry {
  /// User key bytes sorted ascending inside an SST.
  pub key: Vec<u8>,
  /// Monotonic write sequence number used to resolve overwrites when encoding batch fixtures.
  pub seq: u64,
  /// Value bytes, or `None` for a deletion tombstone.
  pub value: Option<Vec<u8>>,
}

/// Builds the canonical object storage key for one SST ID under `scope`.
///
/// Aligns numeric or `shard/`/`shard:` scoped shards with `kv/lsm`'s canonical
/// `shard/<shard>/sst/<id:020>` layout.
pub fn sst_obj_key(scope: &str, id: SstId) -> CompactResult<ObjKey> {
  let seg = scope
    .strip_prefix("shard/")
    .or_else(|| scope.strip_prefix("shard:"))
    .unwrap_or(scope);
  let raw = format!("shard/{seg}/sst/{:020}", id.0);
  ObjKey::parse(&raw).map_err(map_obj_err)
}

/// Encodes entries sorted by `(key ASC, seq DESC)` into an `anydb_kv_format` SST payload.
pub fn encode_sst(entry_li: &[SstEntry]) -> CompactResult<Vec<u8>> {
  if entry_li.is_empty() {
    return Err(CompactErr::CorruptFormat);
  }
  let mut sorted: Vec<&SstEntry> = entry_li.iter().collect();
  sorted.sort_by(|a, b| a.key.cmp(&b.key).then_with(|| b.seq.cmp(&a.seq)));

  let mut builder = SstBuilder::new(DEFAULT_BLOCK_SIZE).with_small_sst_omit_filter(true);
  let mut last_key: Option<&[u8]> = None;
  for entry in sorted {
    if last_key == Some(entry.key.as_slice()) {
      continue;
    }
    last_key = Some(entry.key.as_slice());
    match &entry.value {
      None => builder
        .push(&entry.key, EntryKind::Delete, &[])
        .map_err(|_| CompactErr::CorruptFormat)?,
      Some(val) => builder
        .push(&entry.key, EntryKind::Put, val)
        .map_err(|_| CompactErr::CorruptFormat)?,
    }
  }
  let built = builder.finish().map_err(|_| CompactErr::CorruptFormat)?;
  Ok(built.bytes)
}

/// Decodes and validates an `anydb_kv_format` SST payload into sorted [`SstEntry`] records.
pub fn decode_sst(raw: &[u8]) -> CompactResult<Vec<SstEntry>> {
  if raw.len() < FOOTER_LEN {
    return Err(CompactErr::CorruptFormat);
  }
  let footer =
    SstFooter::decode(&raw[raw.len() - FOOTER_LEN..]).map_err(|_| CompactErr::CorruptFormat)?;
  let idx_start = usize::try_from(footer.index_off).map_err(|_| CompactErr::CorruptFormat)?;
  let idx_end = idx_start
    .checked_add(footer.index_len as usize)
    .ok_or(CompactErr::CorruptFormat)?;
  let index_bytes = raw
    .get(idx_start..idx_end)
    .ok_or(CompactErr::CorruptFormat)?;
  let index = SstIndexRef::decode_checked(index_bytes).map_err(|_| CompactErr::CorruptFormat)?;

  let mut block_handles = Vec::new();
  if index.is_partitioned() {
    let mut top_cur = index.cursor();
    while top_cur.valid() {
      let (_, part_handle) = top_cur.entry().map_err(|_| CompactErr::CorruptFormat)?;
      let ps = usize::try_from(part_handle.off).map_err(|_| CompactErr::CorruptFormat)?;
      let pe = ps
        .checked_add(part_handle.len as usize)
        .ok_or(CompactErr::CorruptFormat)?;
      let part_bytes = raw.get(ps..pe).ok_or(CompactErr::CorruptFormat)?;
      let part_idx =
        SstIndexRef::decode_checked(part_bytes).map_err(|_| CompactErr::CorruptFormat)?;
      let mut leaf_cur = part_idx.cursor();
      while leaf_cur.valid() {
        let (_, handle) = leaf_cur.entry().map_err(|_| CompactErr::CorruptFormat)?;
        block_handles.push(handle);
        if !leaf_cur.advance() {
          break;
        }
      }
      if !top_cur.advance() {
        break;
      }
    }
  } else {
    let mut cur = index.cursor();
    while cur.valid() {
      let (_, handle) = cur.entry().map_err(|_| CompactErr::CorruptFormat)?;
      block_handles.push(handle);
      if !cur.advance() {
        break;
      }
    }
  }

  let mut out = Vec::new();
  for handle in block_handles {
    let blk_start = usize::try_from(handle.off).map_err(|_| CompactErr::CorruptFormat)?;
    let blk_end = blk_start
      .checked_add(handle.len as usize)
      .ok_or(CompactErr::CorruptFormat)?;
    let blk_raw = raw
      .get(blk_start..blk_end)
      .ok_or(CompactErr::CorruptFormat)?;
    let block = DataBlock::decode(blk_raw).map_err(|_| CompactErr::CorruptFormat)?;
    let items = block.entry_li().map_err(|_| CompactErr::CorruptFormat)?;
    out.reserve(items.len());
    for item in items {
      let value = match item.kind {
        EntryKind::Put => Some(item.val),
        EntryKind::Delete => None,
      };
      out.push(SstEntry {
        key: item.key,
        seq: 0,
        value,
      });
    }
  }
  Ok(out)
}

#[derive(Eq, PartialEq)]
struct SliceHeapItem {
  key: Vec<u8>,
  seq: u64,
  src_idx: usize,
  entry_idx: usize,
}

impl Ord for SliceHeapItem {
  fn cmp(&self, other: &Self) -> Ordering {
    other
      .key
      .cmp(&self.key)
      .then_with(|| self.seq.cmp(&other.seq))
      .then_with(|| self.src_idx.cmp(&other.src_idx))
  }
}

impl PartialOrd for SliceHeapItem {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

/// Merges multiple decoded SST entry lists via min-heap (`O(N log k)`), keeping the newest version.
pub fn merge_sst_li(sst_li: &[Vec<SstEntry>], drop_tombstone: bool) -> Vec<SstEntry> {
  let mut heap = BinaryHeap::with_capacity(sst_li.len());
  for (src_idx, entries) in sst_li.iter().enumerate() {
    if let Some(first) = entries.first() {
      heap.push(SliceHeapItem {
        key: first.key.clone(),
        seq: first.seq,
        src_idx,
        entry_idx: 0,
      });
    }
  }

  let mut out = Vec::new();
  let mut last_key: Option<Vec<u8>> = None;
  while let Some(top) = heap.pop() {
    let entry = &sst_li[top.src_idx][top.entry_idx];
    let next_idx = top.entry_idx + 1;
    if let Some(next) = sst_li[top.src_idx].get(next_idx) {
      heap.push(SliceHeapItem {
        key: next.key.clone(),
        seq: next.seq,
        src_idx: top.src_idx,
        entry_idx: next_idx,
      });
    }
    if last_key.as_deref() == Some(entry.key.as_slice()) {
      continue;
    }
    last_key = Some(entry.key.clone());
    if drop_tombstone && entry.value.is_none() {
      continue;
    }
    out.push(entry.clone());
  }
  out
}
