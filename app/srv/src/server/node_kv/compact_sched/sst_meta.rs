//! Bounded range-read SST metadata inspector avoiding full-object downloads.

use std::borrow::Cow;

use anydb_kv_compact_sched::{LevelSnapshot, SstMeta as SchedSstMeta};
use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_format::{
  BlockHandle, DataBlock, EntryKind, FOOTER_LEN, FilterKeyDomain, Manifest,
  SST_TAIL_PREFETCH_BYTES, SstFooter, SstIndexRef, SstMeta as FormatSstMeta, sst_obj_key,
};
use anydb_spi_compact::{CompactErr, CompactResult, CompactionJob, CompactionJobState, SstId};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore, RangeSpec};

const MVCC_TRAILER_LEN: usize = 13;
const MVCC_KIND_DATA: u8 = 0x01;
const MVCC_VAL_DELETE: u8 = 0x00;
const MVCC_VAL_DELETE_SOURCED: u8 = 0x02;

#[inline]
fn is_mvcc_logical_tombstone(
  domain: FilterKeyDomain,
  key: &[u8],
  kind: EntryKind,
  val: &[u8],
) -> bool {
  if domain != FilterKeyDomain::UserKeyPrefix || kind != EntryKind::Put {
    return false;
  }
  let Some(user_len) = key.len().checked_sub(MVCC_TRAILER_LEN) else {
    return false;
  };
  if key[user_len + MVCC_TRAILER_LEN - 1] != MVCC_KIND_DATA {
    return false;
  }
  matches!(val, &[MVCC_VAL_DELETE] | &[_, MVCC_VAL_DELETE_SOURCED])
}

fn corrupt() -> CompactErr {
  CompactErr::CorruptFormat
}

async fn read_sst_range<O: ObjStore>(
  obj: &O,
  key: &ObjKey,
  off: u64,
  len: u32,
) -> CompactResult<Vec<u8>> {
  let bytes = match obj.range_read(key, RangeSpec { off, len }).await {
    Ok(data) => data,
    Err(ObjErr::NotFound) => {
      return Err(CompactErr::Unavailable(
        format!("compacted output sst {key} missing from object store").into(),
      ));
    }
    Err(err) => return Err(CompactErr::Unavailable(err.to_string().into())),
  };
  if bytes.len() != len as usize {
    return Err(CompactErr::CorruptFormat);
  }
  Ok(bytes)
}

async fn read_sst_slice<'a, O: ObjStore>(
  obj: &O,
  key: &ObjKey,
  tail_off: u64,
  tail: &'a [u8],
  off: u64,
  len: u32,
) -> CompactResult<Cow<'a, [u8]>> {
  let tail_end = tail_off.saturating_add(tail.len() as u64);
  if let Some(end) = off.checked_add(u64::from(len))
    && off >= tail_off
    && end <= tail_end
  {
    let start = (off - tail_off) as usize;
    let slice_end = (end - tail_off) as usize;
    return Ok(Cow::Borrowed(&tail[start..slice_end]));
  }
  Ok(Cow::Owned(read_sst_range(obj, key, off, len).await?))
}

fn first_and_last_handle(
  idx: SstIndexRef<'_>,
  body_limit: u64,
) -> CompactResult<Option<(BlockHandle, BlockHandle)>> {
  let mut cur = idx.cursor();
  let mut first = None;
  let mut last = None;
  while cur.valid() {
    let (_, handle) = cur.entry().map_err(|_| corrupt())?;
    let end = handle
      .off
      .checked_add(u64::from(handle.len))
      .ok_or_else(corrupt)?;
    if end > body_limit || handle.len == 0 {
      return Err(CompactErr::CorruptFormat);
    }
    if first.is_none() {
      first = Some(handle);
    }
    last = Some(handle);
    cur.advance();
  }
  Ok(first.zip(last))
}

async fn resolve_boundary_handles<O: ObjStore>(
  obj: &O,
  key: &ObjKey,
  tail_off: u64,
  tail: &[u8],
  body_limit: u64,
  top_idx: SstIndexRef<'_>,
) -> CompactResult<Option<(BlockHandle, BlockHandle)>> {
  if !top_idx.is_partitioned() {
    return first_and_last_handle(top_idx, body_limit);
  }
  let Some((first_part, last_part)) = first_and_last_handle(top_idx, body_limit)? else {
    return Ok(None);
  };
  let first_leaf_bytes =
    read_sst_slice(obj, key, tail_off, tail, first_part.off, first_part.len).await?;
  let first_leaf = SstIndexRef::decode_checked(first_leaf_bytes.as_ref()).map_err(|_| corrupt())?;
  let Some((first_data, first_leaf_last)) = first_and_last_handle(first_leaf, body_limit)? else {
    return Err(CompactErr::CorruptFormat);
  };
  if last_part == first_part {
    return Ok(Some((first_data, first_leaf_last)));
  }
  let last_leaf_bytes =
    read_sst_slice(obj, key, tail_off, tail, last_part.off, last_part.len).await?;
  let last_leaf = SstIndexRef::decode_checked(last_leaf_bytes.as_ref()).map_err(|_| corrupt())?;
  let Some((_, last_data)) = first_and_last_handle(last_leaf, body_limit)? else {
    return Err(CompactErr::CorruptFormat);
  };
  Ok(Some((first_data, last_data)))
}

/// Inspects compacted output SST metadata via `head` + bounded `range_read` of footer, index, and boundary blocks.
pub(super) async fn inspect_output_sst_meta<O: ObjStore + Clone>(
  obj: &O,
  scope: &str,
  out_id: SstId,
  target_level: u8,
  domain: FilterKeyDomain,
) -> CompactResult<FormatSstMeta> {
  let key_str = sst_obj_key(scope, out_id.0);
  let key = ObjKey::parse(&key_str)
    .map_err(|err| CompactErr::InvalidInput(format!("invalid output sst key: {err}").into()))?;
  let head_meta = match obj.head(&key).await {
    Ok(meta) => meta,
    Err(ObjErr::NotFound) => {
      return Err(CompactErr::Unavailable(
        format!("compacted output sst {key} missing from object store").into(),
      ));
    }
    Err(err) => return Err(CompactErr::Unavailable(err.to_string().into())),
  };
  let total_size = head_meta.size_byte;
  if total_size < FOOTER_LEN as u64 {
    return Err(CompactErr::CorruptFormat);
  }
  let body_limit = total_size - FOOTER_LEN as u64;
  let tail_len_u64 = total_size.min(SST_TAIL_PREFETCH_BYTES as u64);
  let tail_off = total_size - tail_len_u64;
  let tail_len = u32::try_from(tail_len_u64).map_err(|_| corrupt())?;
  let tail = read_sst_range(obj, &key, tail_off, tail_len).await?;
  let footer = SstFooter::decode(&tail[tail.len() - FOOTER_LEN..]).map_err(|_| corrupt())?;
  let idx_end = footer
    .index_off
    .checked_add(u64::from(footer.index_len))
    .ok_or_else(corrupt)?;
  if idx_end > body_limit {
    return Err(CompactErr::CorruptFormat);
  }
  let top_idx_bytes = read_sst_slice(
    obj,
    &key,
    tail_off,
    &tail,
    footer.index_off,
    footer.index_len,
  )
  .await?;
  let top_idx = SstIndexRef::decode_checked(top_idx_bytes.as_ref()).map_err(|_| corrupt())?;
  let boundary = resolve_boundary_handles(obj, &key, tail_off, &tail, body_limit, top_idx).await?;

  let mut min_key: Option<Vec<u8>> = None;
  let mut max_key = Vec::new();
  let mut tombstone_cnt = 0_u64;
  if let Some((first_h, last_h)) = boundary {
    let first_raw = read_sst_slice(obj, &key, tail_off, &tail, first_h.off, first_h.len).await?;
    let first_blk = DataBlock::decode(first_raw.as_ref()).map_err(|_| corrupt())?;
    let mut cur = first_blk.cursor();
    while cur.valid() {
      let (entry_key, kind, entry_val) = cur.entry().map_err(|_| corrupt())?;
      if min_key.is_none() {
        min_key = Some(entry_key.to_vec());
      }
      if first_h == last_h {
        max_key.clear();
        max_key.extend_from_slice(entry_key);
      }
      if kind == EntryKind::Delete || is_mvcc_logical_tombstone(domain, entry_key, kind, entry_val)
      {
        tombstone_cnt = tombstone_cnt.saturating_add(1);
      }
      cur.advance();
    }
    if first_h != last_h {
      let last_raw = read_sst_slice(obj, &key, tail_off, &tail, last_h.off, last_h.len).await?;
      let last_blk = DataBlock::decode(last_raw.as_ref()).map_err(|_| corrupt())?;
      let mut cur = last_blk.cursor();
      while cur.valid() {
        let (entry_key, kind, entry_val) = cur.entry().map_err(|_| corrupt())?;
        max_key.clear();
        max_key.extend_from_slice(entry_key);
        if kind == EntryKind::Delete
          || is_mvcc_logical_tombstone(domain, entry_key, kind, entry_val)
        {
          tombstone_cnt = tombstone_cnt.saturating_add(1);
        }
        cur.advance();
      }
    }
  }

  if let Some((stat_entries, stat_tombstones, _)) = CompactionsStore::new(obj.clone(), scope)
    .load_output_sst_stats(out_id)
    .await?
  {
    if stat_entries != footer.entry_cnt || stat_tombstones > footer.entry_cnt {
      return Err(CompactErr::CorruptFormat);
    }
    tombstone_cnt = stat_tombstones;
  }

  let mut meta = FormatSstMeta::new(
    out_id.0,
    target_level,
    (min_key.unwrap_or_default(), max_key),
    total_size,
    footer.entry_cnt,
    domain,
  );
  meta.min_ts = footer.min_ts;
  meta.max_ts = footer.max_ts;
  meta.tombstone_cnt = tombstone_cnt;
  Ok(meta)
}

pub(super) fn level_snapshot_from_manifest(manifest: &Manifest) -> LevelSnapshot {
  let mut sst_li = Vec::with_capacity(manifest.sst_li.len());
  for sst in &manifest.sst_li {
    sst_li.push(SchedSstMeta {
      id: SstId(sst.sst_id),
      level: sst.level,
      size_byte: sst.size_byte,
      entry_cnt: sst.entry_cnt,
      tombstone_cnt: sst.tombstone_cnt,
      min_key: sst.min_key.clone(),
      max_key: sst.max_key.clone(),
    });
  }
  LevelSnapshot { sst_li }
}

pub(super) async fn ensure_compaction_sst_floor<O: ObjStore>(
  store: &CompactionsStore<O>,
  min_next_sst_id: u64,
) -> CompactResult<()> {
  if min_next_sst_id <= 1 {
    return Ok(());
  }
  let key = store.next_sst_id_key()?;
  let needs_bump = match store.inner().get(&key).await {
    Ok(raw) => match <[u8; 8]>::try_from(raw.data.as_slice()) {
      Ok(bytes) => u64::from_be_bytes(bytes) < min_next_sst_id,
      Err(_) => {
        log::warn!(
          "anydbd: corrupt next_sst_id length {} at key={}",
          raw.data.len(),
          key.as_str()
        );
        return Err(CompactErr::CorruptFormat);
      }
    },
    Err(ObjErr::NotFound) => true,
    Err(err) => return Err(CompactErr::Unavailable(err.to_string().into())),
  };
  if needs_bump {
    let _ = store.alloc_output_sst_id(min_next_sst_id).await?;
  }
  Ok(())
}

pub(super) async fn cleanup_committed_output_stats<O: ObjStore>(
  store: &CompactionsStore<O>,
  committed_li: &[CompactionJob],
) -> CompactResult<()> {
  for job in committed_li {
    for &out_id in &job.output_sst_li {
      let _ = store.delete_output_sst_stats(out_id).await?;
    }
  }
  Ok(())
}

pub(super) async fn sweep_stale_output_stats<O: ObjStore>(
  store: &CompactionsStore<O>,
  job_li: &[CompactionJob],
) -> CompactResult<()> {
  let mut retain_li = Vec::new();
  for job in job_li {
    if matches!(
      job.state,
      CompactionJobState::Submitted | CompactionJobState::Running | CompactionJobState::Compacted
    ) {
      retain_li.extend_from_slice(&job.output_sst_li);
    }
  }
  let _ = store.sweep_output_sst_stats(&retain_li).await?;
  Ok(())
}
