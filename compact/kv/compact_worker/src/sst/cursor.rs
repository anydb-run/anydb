//! Streaming SST cursor with manifest size hints, coalesced block prefetch, and single-pass
//! filter-domain resolution.

use core::cmp::Ordering;
use std::collections::VecDeque;

use anydb_kv_compact_spi::{CompactionRange, map_obj_err};
pub(crate) use anydb_kv_format::BlockEntry;
use anydb_kv_format::{
  BlockHandle, CoalescedRange, DataBlock, DataBlockScanState, FILTER_HEADER_LEN, FOOTER_LEN,
  FilterKeyDomain, SST_TAIL_PREFETCH_BYTES, SstFooter, SstIndexRef, coalesce_sorted_handles,
  parse_filter_header_key_domain, scope_shard_id, slice_in_window,
};
use anydb_spi_compact::{CompactErr, CompactResult, SstId};
use anydb_spi_obj::{ObjKey, ObjStore, RangeSpec};
use ihash::{HashSet, HashSetExt};

use crate::gc::load_shard_manifest_state;

const SMALL_SST_GET_BYTES: u64 = SST_TAIL_PREFETCH_BYTES as u64;
const SMALL_SST_BATCH_CUTOFF: u64 = 256 * 1024;
const LARGE_SST_PREFETCH_BYTES: u64 = 1024 * 1024;
const DEFAULT_COALESCE_GAP_BYTES: u64 = 64 * 1024;
const MIN_FILTER_PROBE_BYTES: u32 = 4096;

#[inline]
const fn max_batch_bytes_for(sst_size: u64) -> u64 {
  if sst_size <= SMALL_SST_BATCH_CUTOFF {
    SMALL_SST_GET_BYTES
  } else {
    LARGE_SST_PREFETCH_BYTES
  }
}

/// Resolves known `SstMeta.size_byte` values from the shard's Manifest when present so
/// `StreamCursor::open` skips redundant `ObjStore::head` probes.
pub(crate) async fn resolve_input_sst_sizes<O: ObjStore>(
  obj: &O,
  scope: &str,
  input_sst_li: &[SstId],
) -> CompactResult<Vec<(SstId, u64)>> {
  if input_sst_li.is_empty() {
    return Ok(Vec::new());
  }
  let Ok(shard_id) = scope_shard_id(scope) else {
    return Ok(Vec::new());
  };
  // Use the same checkpoint and edit validation as GC, including the persisted SST order.
  let Some(state) = load_shard_manifest_state(obj, shard_id).await? else {
    return Ok(Vec::new());
  };
  let mut wanted = HashSet::with_capacity(input_sst_li.len());
  for &id in input_sst_li {
    wanted.insert(id);
  }
  let mut sizes = Vec::with_capacity(input_sst_li.len());
  for meta in state.manifest.sst_li {
    let sid = SstId(meta.sst_id);
    if wanted.contains(&sid) {
      sizes.push((sid, meta.size_byte));
    }
  }
  Ok(sizes)
}

type BoundPair<'a> = (Option<&'a [u8]>, Option<&'a [u8]>);

pub(crate) fn collect_range_blocks(
  domain: FilterKeyDomain,
  index: &SstIndexRef<'_>,
  resume_after: Option<&[u8]>,
  bounds: BoundPair<'_>,
  prev_ge_end: &mut bool,
  out: &mut Vec<BlockHandle>,
) -> CompactResult<()> {
  let (start_bound, end_bound) = bounds;
  let seek_target = match (resume_after, start_bound) {
    (Some(r), Some(s)) => Some(if domain.cmp_keys(r, s) != Ordering::Less {
      r
    } else {
      s
    }),
    (Some(r), None) => Some(r),
    (None, Some(s)) => Some(s),
    (None, None) => None,
  };
  let mut cursor = match seek_target {
    Some(target) => index.seek_with_cmp(target, |a, b| domain.cmp_keys(a, b)),
    None => index.cursor(),
  };
  while cursor.valid() {
    if *prev_ge_end {
      break;
    }
    let (sep_key, handle) = cursor.entry().map_err(|_| CompactErr::CorruptFormat)?;
    let skip_resume =
      resume_after.is_some_and(|r| domain.cmp_keys(sep_key, r) != Ordering::Greater);
    let skip_start = start_bound.is_some_and(|s| domain.cmp_keys(sep_key, s) == Ordering::Less);
    if !skip_resume && !skip_start {
      out.push(handle);
    }
    if end_bound.is_some_and(|e| domain.cmp_keys(sep_key, e) != Ordering::Less) {
      *prev_ge_end = true;
    }
    if !cursor.advance() {
      break;
    }
  }
  Ok(())
}

async fn range_read_handle<O: ObjStore>(
  obj: &O,
  obj_key: &ObjKey,
  handle: BlockHandle,
) -> CompactResult<Vec<u8>> {
  let spec = RangeSpec {
    off: handle.off,
    len: handle.len,
  };
  let read = obj.range_read(obj_key, spec).await.map_err(map_obj_err)?;
  if read.len() != handle.len as usize {
    return Err(CompactErr::CorruptFormat);
  }
  Ok(read)
}

async fn load_sst_slice<O: ObjStore>(
  obj: &O,
  obj_key: &ObjKey,
  full_buf: Option<&[u8]>,
  tail: (u64, &[u8]),
  handle: BlockHandle,
) -> CompactResult<Vec<u8>> {
  if let Some(buf) = full_buf {
    let s = usize::try_from(handle.off).map_err(|_| CompactErr::CorruptFormat)?;
    let e = s
      .checked_add(handle.len as usize)
      .ok_or(CompactErr::CorruptFormat)?;
    return buf
      .get(s..e)
      .map(<[u8]>::to_vec)
      .ok_or(CompactErr::CorruptFormat);
  }
  if let Some(slice) = slice_in_window(tail.1, tail.0, handle.off, handle.len) {
    return Ok(slice.to_vec());
  }
  range_read_handle(obj, obj_key, handle).await
}

fn decode_filter_domain(hdr_bytes: &[u8]) -> CompactResult<FilterKeyDomain> {
  parse_filter_header_key_domain(hdr_bytes).map_err(|_| CompactErr::CorruptFormat)
}

pub(crate) struct StreamCursor {
  obj_key: ObjKey,
  sst_size: u64,
  full_buf: Option<Vec<u8>>,
  tail_off: u64,
  tail_bytes: Vec<u8>,
  prefetch_off: u64,
  prefetch_buf: Vec<u8>,
  pending_batches: VecDeque<CoalescedRange>,
  blocks: Vec<BlockHandle>,
  next_block_idx: usize,
  cur_block: Option<DataBlock>,
  scan_state: DataBlockScanState,
  last_block_key: Vec<u8>,
  has_cur_key: bool,
  key_domain: FilterKeyDomain,
}

impl StreamCursor {
  pub(crate) async fn open<O: ObjStore>(
    obj: &O,
    obj_key: ObjKey,
    size_hint: Option<u64>,
    range: Option<&CompactionRange>,
    resume_after: Option<&[u8]>,
  ) -> CompactResult<(Self, u64)> {
    let size = match size_hint {
      Some(sz) => sz,
      None => obj.head(&obj_key).await.map_err(map_obj_err)?.size_byte,
    };
    if size < FOOTER_LEN as u64 {
      return Err(CompactErr::CorruptFormat);
    }

    let (size, full_buf, tail_off, tail_bytes) = if size <= SMALL_SST_GET_BYTES {
      let data = obj.get(&obj_key).await.map_err(map_obj_err)?;
      if data.data.len() < FOOTER_LEN {
        return Err(CompactErr::CorruptFormat);
      }
      let actual_size = data.data.len() as u64;
      (actual_size, Some(data.data), 0_u64, Vec::new())
    } else {
      let tail_off = size.saturating_sub(SST_TAIL_PREFETCH_BYTES as u64);
      let tail_len = u32::try_from(size - tail_off).map_err(|_| CompactErr::CorruptFormat)?;
      let tail_bytes = range_read_handle(
        obj,
        &obj_key,
        BlockHandle {
          off: tail_off,
          len: tail_len,
        },
      )
      .await?;
      (size, None, tail_off, tail_bytes)
    };
    let tail = (tail_off, tail_bytes.as_slice());

    let footer = match &full_buf {
      Some(buf) => SstFooter::decode(&buf[buf.len() - FOOTER_LEN..]),
      None => SstFooter::decode(&tail_bytes[tail_bytes.len() - FOOTER_LEN..]),
    }
    .map_err(|_| CompactErr::CorruptFormat)?;

    if footer.index_len == 0 {
      return Err(CompactErr::CorruptFormat);
    }
    let idx_h = BlockHandle {
      off: footer.index_off,
      len: footer.index_len,
    };

    if footer.filter_len < FILTER_HEADER_LEN as u32 {
      return Err(CompactErr::CorruptFormat);
    }
    let mut key_domain = if let Some(buf) = full_buf.as_deref() {
      let s = usize::try_from(footer.filter_off).map_err(|_| CompactErr::CorruptFormat)?;
      let e = s
        .checked_add(FILTER_HEADER_LEN)
        .ok_or(CompactErr::CorruptFormat)?;
      let hdr = buf.get(s..e).ok_or(CompactErr::CorruptFormat)?;
      Some(decode_filter_domain(hdr)?)
    } else if let Some(hdr) =
      slice_in_window(tail.1, tail.0, footer.filter_off, FILTER_HEADER_LEN as u32)
    {
      Some(decode_filter_domain(hdr)?)
    } else {
      None
    };

    let index_bytes = if let Some(buf) = full_buf.as_deref() {
      let s = usize::try_from(idx_h.off).map_err(|_| CompactErr::CorruptFormat)?;
      let e = s
        .checked_add(idx_h.len as usize)
        .ok_or(CompactErr::CorruptFormat)?;
      buf
        .get(s..e)
        .map(<[u8]>::to_vec)
        .ok_or(CompactErr::CorruptFormat)?
    } else if let Some(slice) = slice_in_window(tail.1, tail.0, idx_h.off, idx_h.len) {
      slice.to_vec()
    } else if key_domain.is_none()
      && footer.filter_off <= idx_h.off
      && idx_h.off - footer.filter_off <= LARGE_SST_PREFETCH_BYTES
    {
      let total_len = idx_h
        .off
        .checked_add(u64::from(idx_h.len))
        .and_then(|end| end.checked_sub(footer.filter_off))
        .and_then(|span| u32::try_from(span).ok());
      if let Some(span_len) = total_len
        && u64::from(span_len) <= LARGE_SST_PREFETCH_BYTES
      {
        let merged = range_read_handle(
          obj,
          &obj_key,
          BlockHandle {
            off: footer.filter_off,
            len: span_len,
          },
        )
        .await?;
        key_domain = Some(decode_filter_domain(&merged[..FILTER_HEADER_LEN])?);
        let rel_idx =
          usize::try_from(idx_h.off - footer.filter_off).map_err(|_| CompactErr::CorruptFormat)?;
        let idx_end = rel_idx
          .checked_add(idx_h.len as usize)
          .ok_or(CompactErr::CorruptFormat)?;
        merged
          .get(rel_idx..idx_end)
          .map(<[u8]>::to_vec)
          .ok_or(CompactErr::CorruptFormat)?
      } else {
        range_read_handle(obj, &obj_key, idx_h).await?
      }
    } else {
      range_read_handle(obj, &obj_key, idx_h).await?
    };

    let index = SstIndexRef::decode_checked(&index_bytes).map_err(|_| CompactErr::CorruptFormat)?;
    let start_bound = range.and_then(|r| r.start_key.as_deref());
    let end_bound = range.and_then(|r| r.end_key.as_deref());
    let domain = match key_domain {
      Some(d) => d,
      None => {
        let probe_len = tail_off
          .checked_sub(footer.filter_off)
          .and_then(|gap| u32::try_from(gap).ok())
          .filter(|&gap| gap >= MIN_FILTER_PROBE_BYTES && gap <= SMALL_SST_GET_BYTES as u32)
          .unwrap_or_else(|| footer.filter_len.min(MIN_FILTER_PROBE_BYTES));
        let hdr = range_read_handle(
          obj,
          &obj_key,
          BlockHandle {
            off: footer.filter_off,
            len: probe_len,
          },
        )
        .await?;
        decode_filter_domain(&hdr)?
      }
    };
    let mut blocks = Vec::new();
    let mut prev_ge_end = false;
    let collect = |idx: &SstIndexRef<'_>, stop: &mut bool, out: &mut Vec<BlockHandle>| {
      collect_range_blocks(
        domain,
        idx,
        resume_after,
        (start_bound, end_bound),
        stop,
        out,
      )
    };

    if index.is_partitioned() {
      let mut part_handles = Vec::new();
      let mut top_ge_end = false;
      collect(&index, &mut top_ge_end, &mut part_handles)?;
      for part_handle in part_handles {
        let part_raw =
          load_sst_slice(obj, &obj_key, full_buf.as_deref(), tail, part_handle).await?;
        let part_idx =
          SstIndexRef::decode_checked(&part_raw).map_err(|_| CompactErr::CorruptFormat)?;
        collect(&part_idx, &mut prev_ge_end, &mut blocks)?;
        if prev_ge_end {
          break;
        }
      }
    } else {
      collect(&index, &mut prev_ge_end, &mut blocks)?;
    }

    let pending_batches = if full_buf.is_none() {
      let missing_end = blocks
        .iter()
        .position(|h| slice_in_window(tail.1, tail.0, h.off, h.len).is_some())
        .unwrap_or(blocks.len());
      let batch_cap = max_batch_bytes_for(size);
      VecDeque::from(coalesce_sorted_handles(
        &blocks[..missing_end],
        DEFAULT_COALESCE_GAP_BYTES,
        batch_cap,
      ))
    } else {
      VecDeque::new()
    };

    Ok((
      Self {
        obj_key,
        sst_size: size,
        full_buf,
        tail_off,
        tail_bytes,
        prefetch_off: 0,
        prefetch_buf: Vec::new(),
        pending_batches,
        blocks,
        next_block_idx: 0,
        cur_block: None,
        scan_state: DataBlockScanState::default(),
        last_block_key: Vec::new(),
        has_cur_key: false,
        key_domain: domain,
      },
      size,
    ))
  }

  fn max_batch_bytes(&self) -> u64 {
    max_batch_bytes_for(self.sst_size)
  }

  async fn fill_prefetch<O: ObjStore>(&mut self, obj: &O, start_idx: usize) -> CompactResult<()> {
    while let Some(front) = self.pending_batches.front().copied() {
      if front.end_idx <= start_idx {
        self.pending_batches.pop_front();
      } else {
        break;
      }
    }
    let batch = if let Some(planned) = self
      .pending_batches
      .front()
      .copied()
      .filter(|b| b.start_idx <= start_idx && start_idx < b.end_idx)
    {
      self.pending_batches.pop_front();
      planned
    } else {
      let tail_slice = self.tail_bytes.as_slice();
      let mut missing_end = start_idx;
      while let Some(&h) = self.blocks.get(missing_end) {
        if slice_in_window(tail_slice, self.tail_off, h.off, h.len).is_some() {
          break;
        }
        missing_end += 1;
      }
      coalesce_sorted_handles(
        &self.blocks[start_idx..missing_end],
        DEFAULT_COALESCE_GAP_BYTES,
        self.max_batch_bytes(),
      )
      .into_iter()
      .next()
      .ok_or(CompactErr::CorruptFormat)?
    };

    let buf = range_read_handle(
      obj,
      &self.obj_key,
      BlockHandle {
        off: batch.off,
        len: batch.len,
      },
    )
    .await?;
    self.prefetch_off = batch.off;
    self.prefetch_buf = buf;
    Ok(())
  }

  pub(crate) const fn key_domain(&self) -> FilterKeyDomain {
    self.key_domain
  }

  pub(crate) async fn next_entry<O: ObjStore>(
    &mut self,
    obj: &O,
  ) -> CompactResult<(Option<BlockEntry>, u64)> {
    let mut read_bytes = 0_u64;
    loop {
      if let Some(block) = &self.cur_block {
        if let Some((key, kind, val)) = block
          .next_from(&mut self.scan_state)
          .map_err(|_| CompactErr::CorruptFormat)?
        {
          let domain = self.key_domain;
          if self.has_cur_key
            && domain.cmp_keys(key, self.last_block_key.as_slice()) != Ordering::Greater
          {
            return Err(CompactErr::CorruptFormat);
          }
          let entry = BlockEntry {
            key: key.to_vec(),
            kind,
            val: val.to_vec(),
          };
          self.last_block_key.clear();
          self.last_block_key.extend_from_slice(&entry.key);
          self.has_cur_key = true;
          return Ok((Some(entry), read_bytes));
        }
        self.cur_block = None;
      }

      let cur_idx = self.next_block_idx;
      let Some(handle) = self.blocks.get(cur_idx).copied() else {
        return Ok((None, read_bytes));
      };
      self.next_block_idx += 1;

      let decoded = if let Some(buf) = &self.full_buf {
        let s = usize::try_from(handle.off).map_err(|_| CompactErr::CorruptFormat)?;
        let e = s
          .checked_add(handle.len as usize)
          .ok_or(CompactErr::CorruptFormat)?;
        DataBlock::decode(buf.get(s..e).ok_or(CompactErr::CorruptFormat)?)
      } else if let Some(slice) =
        slice_in_window(&self.tail_bytes, self.tail_off, handle.off, handle.len)
      {
        DataBlock::decode(slice)
      } else if let Some(slice) = slice_in_window(
        &self.prefetch_buf,
        self.prefetch_off,
        handle.off,
        handle.len,
      ) {
        DataBlock::decode(slice)
      } else {
        self.fill_prefetch(obj, cur_idx).await?;
        let slice = slice_in_window(
          &self.prefetch_buf,
          self.prefetch_off,
          handle.off,
          handle.len,
        )
        .ok_or(CompactErr::CorruptFormat)?;
        DataBlock::decode(slice)
      }
      .map_err(|_| CompactErr::CorruptFormat)?;

      decoded
        .start_scan(&mut self.scan_state)
        .map_err(|_| CompactErr::CorruptFormat)?;
      read_bytes = read_bytes.saturating_add(u64::from(handle.len));
      self.cur_block = Some(decoded);
    }
  }
}
