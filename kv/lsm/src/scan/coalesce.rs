//! Range coalescing and bounded multi-block prefetch helpers for SST streaming scans.

use core::cmp::Reverse;
use std::collections::BTreeMap;

use anydb_kv_format::{BlockHandle, SstFilterRef, SstIndexRef};
use anydb_spi_cache::{
  BlockCache, BlockKey, BlockKind, BlockLoader, CacheHint, CacheResult, MAX_BLOCK_BYTE,
};
use anydb_spi_obj::{ObjKey, ObjStore, RangeSpec};
use anydb_spi_type::ShardId;
use hio_buf::AlignedBuf;

use crate::{
  engine::LsmEngine,
  error::{LsmErr, LsmResult},
  keys::map_obj_err,
  read::BlockSlice,
};

/// Maximum byte gap between adjacent uncached SST blocks still merged into one `range_read`.
pub(super) const DEFAULT_COALESCE_GAP_BYTES: u64 = 4 * 1024;
/// Maximum byte span for a single coalesced `range_read` buffer on one reactor core.
pub(super) const MAX_COALESCE_RANGE_BYTES: u32 = 1024 * 1024;
/// Maximum consecutive SST data blocks inspected ahead on a cold coalesced read.
pub(super) const COALESCE_LOOKAHEAD_BLOCKS: usize = 16;

/// One requested byte span tagged with its caller index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct CoalesceInput {
  pub(super) orig_idx: usize,
  pub(super) off: u64,
  pub(super) len: u32,
}

/// One caller span mapped back inside a merged [`CoalescedRange`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CoalescedSlice {
  pub(super) orig_idx: usize,
  pub(super) rel_off: usize,
  pub(super) len: usize,
}

/// Merged contiguous object-store read spanning one or more caller blocks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CoalescedRange {
  pub(super) off: u64,
  pub(super) len: u32,
  pub(super) slices: Vec<CoalescedSlice>,
}

fn build_coalesced_range(grp_start: u64, grp_end: u64, items: &[CoalesceInput]) -> CoalescedRange {
  let span = grp_end.saturating_sub(grp_start);
  let len = u32::try_from(span).unwrap_or(u32::MAX);
  let mut slices = Vec::with_capacity(items.len());
  for &item in items {
    let Ok(rel_off) = usize::try_from(item.off.saturating_sub(grp_start)) else {
      continue;
    };
    slices.push(CoalescedSlice {
      orig_idx: item.orig_idx,
      rel_off,
      len: item.len as usize,
    });
  }
  CoalescedRange {
    off: grp_start,
    len,
    slices,
  }
}

/// Coalesces uncached block spans whose inter-block gaps do not exceed `max_gap_bytes`
/// and whose merged byte span stays within `max_range_bytes`.
pub(super) fn coalesce_ranges(
  inputs: &[CoalesceInput],
  max_gap_bytes: u64,
  max_range_bytes: u32,
) -> Vec<CoalescedRange> {
  let mut sorted: Vec<CoalesceInput> = inputs.iter().copied().filter(|x| x.len > 0).collect();
  if sorted.is_empty() {
    return Vec::new();
  }
  sorted.sort_by_key(|x| (x.off, Reverse(x.len), x.orig_idx));

  let mut out = Vec::new();
  let mut grp_start = sorted[0].off;
  let mut grp_end = grp_start.saturating_add(u64::from(sorted[0].len));
  let mut grp_items = vec![sorted[0]];

  for &item in &sorted[1..] {
    let Some(item_end) = item.off.checked_add(u64::from(item.len)) else {
      out.push(build_coalesced_range(grp_start, grp_end, &grp_items));
      grp_start = item.off;
      grp_end = item.off.saturating_add(u64::from(item.len));
      grp_items.clear();
      grp_items.push(item);
      continue;
    };
    let gap = item.off.saturating_sub(grp_end);
    let cand_end = grp_end.max(item_end);
    let cand_span = cand_end.saturating_sub(grp_start);
    if gap <= max_gap_bytes
      && cand_span <= u64::from(max_range_bytes)
      && u32::try_from(cand_span).is_ok()
    {
      grp_end = cand_end;
      grp_items.push(item);
    } else {
      out.push(build_coalesced_range(grp_start, grp_end, &grp_items));
      grp_start = item.off;
      grp_end = item_end;
      grp_items.clear();
      grp_items.push(item);
    }
  }
  out.push(build_coalesced_range(grp_start, grp_end, &grp_items));
  out
}

struct SliceBlockLoader<'a> {
  bytes: &'a [u8],
}

impl BlockLoader for SliceBlockLoader<'_> {
  async fn load(&self, _key: BlockKey) -> CacheResult<AlignedBuf> {
    Ok(AlignedBuf::from_slice(self.bytes))
  }
}

fn validate_sliced_block(kind: BlockKind, bytes: &[u8]) -> LsmResult<()> {
  match kind {
    BlockKind::Filter => {
      let _ = SstFilterRef::decode(bytes)?;
    }
    BlockKind::Index => {
      let _ = SstIndexRef::decode_checked(bytes)?;
    }
    BlockKind::Data | BlockKind::Meta => {}
  }
  Ok(())
}

struct SliceAdmitSpec {
  sst_id: u64,
  handle: BlockHandle,
  kind: BlockKind,
  hint: CacheHint,
}

async fn admit_or_bypass_slice<O: ObjStore, D, C: BlockCache>(
  engine: &LsmEngine<O, D, C>,
  shard: ShardId,
  spec: SliceAdmitSpec,
  bytes: &[u8],
) -> LsmResult<BlockSlice<C::Block>> {
  validate_sliced_block(spec.kind, bytes)?;
  if spec.handle.len > MAX_BLOCK_BYTE {
    return Ok(BlockSlice::Bypass(bytes.to_vec()));
  }
  let key = BlockKey {
    shard,
    sst_id: spec.sst_id,
    block_off: spec.handle.off,
    block_len: spec.handle.len,
    kind: spec.kind,
  };
  let loader = SliceBlockLoader { bytes };
  engine
    .inner
    .cache
    .get_or_load(key, &loader, spec.hint)
    .await
    .map(BlockSlice::Cached)
    .map_err(|e| LsmErr::Cache(e.to_string().into()))
}

/// Fetches a set of SST metadata blocks (`Filter`, `Index`, or partitioned index leaves),
/// coalescing uncached adjacent misses into bounded multi-block `range_read` calls.
pub(super) async fn fetch_coalesced_meta<O: ObjStore, D, C: BlockCache>(
  engine: &LsmEngine<O, D, C>,
  obj_key: &ObjKey,
  sst_id: u64,
  requests: &[(usize, BlockHandle, BlockKind)],
) -> LsmResult<BTreeMap<usize, BlockSlice<C::Block>>> {
  let shard = ShardId::new(engine.inner.cfg.shard_id);
  let mut out: BTreeMap<usize, BlockSlice<C::Block>> = BTreeMap::new();
  let mut misses: Vec<(usize, BlockHandle, BlockKind)> = Vec::new();

  for &(orig_idx, handle, kind) in requests {
    if handle.len == 0 {
      return Err(LsmErr::Obj(Box::from("empty SST block fetch")));
    }
    if handle.len <= MAX_BLOCK_BYTE {
      let key = BlockKey {
        shard,
        sst_id,
        block_off: handle.off,
        block_len: handle.len,
        kind,
      };
      if let Some(cached) = engine
        .inner
        .cache
        .get(key)
        .await
        .map_err(|e| LsmErr::Cache(e.to_string().into()))?
      {
        out.insert(orig_idx, BlockSlice::Cached(cached));
        continue;
      }
    }
    misses.push((orig_idx, handle, kind));
  }

  if misses.is_empty() {
    return Ok(out);
  }

  let inputs: Vec<CoalesceInput> = misses
    .iter()
    .enumerate()
    .map(|(miss_i, &(_, handle, _))| CoalesceInput {
      orig_idx: miss_i,
      off: handle.off,
      len: handle.len,
    })
    .collect();
  let ranges = coalesce_ranges(
    &inputs,
    DEFAULT_COALESCE_GAP_BYTES,
    MAX_COALESCE_RANGE_BYTES,
  );

  for range in ranges {
    let raw = engine
      .inner
      .obj
      .range_read(
        obj_key,
        RangeSpec {
          off: range.off,
          len: range.len,
        },
      )
      .await
      .map_err(map_obj_err)?;
    if raw.len() != range.len as usize {
      return Err(LsmErr::Obj(Box::from("short SST coalesced metadata read")));
    }
    for slice in &range.slices {
      let Some(end) = slice.rel_off.checked_add(slice.len) else {
        return Err(LsmErr::Obj(Box::from("coalesced metadata slice overflow")));
      };
      let bytes = raw
        .get(slice.rel_off..end)
        .ok_or_else(|| LsmErr::Obj(Box::from("invalid coalesced metadata slice")))?;
      let (orig_idx, handle, kind) = misses[slice.orig_idx];
      let block = admit_or_bypass_slice(
        engine,
        shard,
        SliceAdmitSpec {
          sst_id,
          handle,
          kind,
          hint: CacheHint::MetaHigh,
        },
        bytes,
      )
      .await?;
      out.insert(orig_idx, block);
    }
  }

  Ok(out)
}

pub(super) struct DataWindowReq {
  pub(super) head_idx: usize,
  pub(super) lookahead: usize,
  pub(super) hint: CacheHint,
}

/// Fetches the missed `req.head_idx` data block together with any uncached neighbors that coalesce
/// into the same contiguous `range_read` window, populating cache without crossing large gaps.
pub(super) async fn fetch_coalesced_data_window<O: ObjStore, D, C: BlockCache>(
  engine: &LsmEngine<O, D, C>,
  obj_key: &ObjKey,
  sst_id: u64,
  blocks: &[(BlockHandle, Vec<u8>)],
  req: DataWindowReq,
) -> LsmResult<BTreeMap<usize, BlockSlice<C::Block>>> {
  let DataWindowReq {
    head_idx,
    lookahead,
    hint,
  } = req;
  let shard = ShardId::new(engine.inner.cfg.shard_id);
  let head_handle = blocks[head_idx].0;
  if head_handle.len == 0 {
    return Err(LsmErr::Obj(Box::from("empty SST block fetch")));
  }
  if head_handle.len <= MAX_BLOCK_BYTE {
    let head_key = BlockKey {
      shard,
      sst_id,
      block_off: head_handle.off,
      block_len: head_handle.len,
      kind: BlockKind::Data,
    };
    if let Some(cached) = engine
      .inner
      .cache
      .get(head_key)
      .await
      .map_err(|e| LsmErr::Cache(e.to_string().into()))?
    {
      let mut out = BTreeMap::new();
      out.insert(head_idx, BlockSlice::Cached(cached));
      return Ok(out);
    }
  }

  let end_idx = head_idx.saturating_add(lookahead.max(1)).min(blocks.len());
  let mut misses: Vec<(usize, BlockHandle)> = Vec::with_capacity(end_idx - head_idx);
  misses.push((head_idx, head_handle));

  for (idx, (handle, _)) in blocks.iter().enumerate().take(end_idx).skip(head_idx + 1) {
    if handle.len == 0 {
      return Err(LsmErr::Obj(Box::from("empty SST block fetch")));
    }
    if handle.len <= MAX_BLOCK_BYTE {
      let key = BlockKey {
        shard,
        sst_id,
        block_off: handle.off,
        block_len: handle.len,
        kind: BlockKind::Data,
      };
      if engine
        .inner
        .cache
        .get(key)
        .await
        .map_err(|e| LsmErr::Cache(e.to_string().into()))?
        .is_some()
      {
        continue;
      }
    }
    misses.push((idx, *handle));
  }

  let inputs: Vec<CoalesceInput> = misses
    .iter()
    .enumerate()
    .map(|(miss_i, &(_, handle))| CoalesceInput {
      orig_idx: miss_i,
      off: handle.off,
      len: handle.len,
    })
    .collect();
  let ranges = coalesce_ranges(
    &inputs,
    DEFAULT_COALESCE_GAP_BYTES,
    MAX_COALESCE_RANGE_BYTES,
  );
  let target_range = ranges
    .into_iter()
    .find(|r| r.slices.iter().any(|s| misses[s.orig_idx].0 == head_idx))
    .ok_or_else(|| LsmErr::Obj(Box::from("missing coalesced range for head SST block")))?;

  let raw = engine
    .inner
    .obj
    .range_read(
      obj_key,
      RangeSpec {
        off: target_range.off,
        len: target_range.len,
      },
    )
    .await
    .map_err(map_obj_err)?;
  if raw.len() != target_range.len as usize {
    return Err(LsmErr::Obj(Box::from("short SST coalesced data read")));
  }

  let mut out = BTreeMap::new();
  for slice in &target_range.slices {
    let Some(end) = slice.rel_off.checked_add(slice.len) else {
      return Err(LsmErr::Obj(Box::from("coalesced data slice overflow")));
    };
    let bytes = raw
      .get(slice.rel_off..end)
      .ok_or_else(|| LsmErr::Obj(Box::from("invalid coalesced data slice")))?;
    let (block_idx, handle) = misses[slice.orig_idx];
    let block = admit_or_bypass_slice(
      engine,
      shard,
      SliceAdmitSpec {
        sst_id,
        handle,
        kind: BlockKind::Data,
        hint,
      },
      bytes,
    )
    .await?;
    out.insert(block_idx, block);
  }
  Ok(out)
}
