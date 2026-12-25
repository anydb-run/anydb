//! Durable WAL segment encoding, write-once SST publication, and CAS Manifest commit helpers.

use core::cmp::Ordering;
use std::{
  cell::RefCell,
  collections::{BinaryHeap, VecDeque},
  rc::Rc,
};

use anydb_kv_format::{
  CompressionKind, EntryKind, FormatErr, Manifest, ManifestLimits, SstBuilder, SstMeta,
  VersionEdit, WalOp, WalRecord, apply_version_edit, decode_manifest_with_limits,
  decode_version_edit_with_limits, encode_version_edit, encode_wal_batch_ref, encode_wal_frame_ref,
  try_encode_manifest,
};
use anydb_spi_obj::{
  CodecKind, ListCursor, ListPageReq, ObjErr, ObjMeta, ObjStore, PutCond, PutMatch,
};
use anydb_spi_type::Epoch;
use hio_exec::try_now_ns;

use crate::{
  config::{LsmCfg, TierStatSnapshot},
  error::{LsmErr, LsmResult},
  group::SyncWaiter,
  keys::{
    WAL_LIST_PAGE_SIZE, manifest_edit_key, manifest_edit_key_str, manifest_edit_prefix,
    manifest_key, map_obj_err, parse_key, parse_manifest_edit_seq, sst_key_str,
  },
  memtable::MemRangeIter,
  replay::MemTable,
};

pub(crate) type WalSegment = (u64, u64, Vec<u8>);

pub(crate) struct LoadedManifest {
  pub(crate) manifest: Manifest,
  pub(crate) ckpt_ver: Option<u64>,
  pub(crate) edits_since_ckpt: u64,
}

pub(crate) async fn load_manifest<O: ObjStore>(
  obj: &O,
  shard_id: u64,
  epoch: Epoch,
  limits: ManifestLimits,
) -> LsmResult<LoadedManifest> {
  let m_key = manifest_key(shard_id)?;
  let (mut manifest, ckpt_ver) = match obj.get(&m_key).await {
    Ok(obj_data) => {
      let manifest = decode_manifest_with_limits(&obj_data.data, limits)?;
      (manifest, Some(obj_data.meta.version))
    }
    Err(ObjErr::NotFound) => (
      Manifest {
        shard_id,
        epoch: 0,
        edit_seq: 0,
        next_sst_id: 1,
        wal_flushed_seq: 0,
        low_watermark_seq: 0,
        sst_li: Vec::new(),
      },
      None,
    ),
    Err(e) => return Err(map_obj_err(e)),
  };

  let prefix = manifest_edit_prefix(shard_id);
  let mut cursor = Some(ListCursor::new(manifest_edit_key_str(
    shard_id,
    manifest.edit_seq,
  )));
  let mut edits_since_ckpt = 0_u64;
  loop {
    let page = obj
      .list_page(&ListPageReq {
        prefix: prefix.clone().into_boxed_str(),
        start_after: cursor.take(),
        limit: WAL_LIST_PAGE_SIZE,
      })
      .await
      .map_err(map_obj_err)?;
    for entry in &page.item_li {
      let Some(seq) = parse_manifest_edit_seq(shard_id, entry.key.as_str()) else {
        continue;
      };
      if seq <= manifest.edit_seq {
        continue;
      }
      let expected = manifest.edit_seq.saturating_add(1);
      if seq != expected {
        return Err(LsmErr::Format(FormatErr::InvalidBlock(
          format!("manifest edit gap: expected seq {expected}, got {seq}").into(),
        )));
      }
      let raw = obj.get(&entry.key).await.map_err(map_obj_err)?;
      let edit = decode_version_edit_with_limits(&raw.data, limits)?;
      apply_version_edit(&mut manifest, &edit, limits)?;
      edits_since_ckpt = edits_since_ckpt.saturating_add(1);
    }
    if !page.truncated {
      break;
    }
    let Some(next) = page.next_cursor else {
      break;
    };
    cursor = Some(next);
  }
  if epoch.0 < manifest.epoch {
    return Err(LsmErr::Fenced {
      expected: Epoch(manifest.epoch),
      actual: epoch,
    });
  }
  manifest.epoch = epoch.0;
  Ok(LoadedManifest {
    manifest,
    ckpt_ver,
    edits_since_ckpt,
  })
}

fn verify_existing_sst(
  existing: &ObjMeta,
  epoch: Epoch,
  gen_id: u64,
  sst_bytes: &[u8],
) -> LsmResult<()> {
  let same_owner = existing.epoch == epoch;
  let same_len = existing.size_byte == sst_bytes.len() as u64;
  if same_owner && same_len && existing.checksum.verify(sst_bytes).is_ok() {
    return Ok(());
  }
  if existing.epoch > epoch {
    return Err(LsmErr::Fenced {
      expected: existing.epoch,
      actual: epoch,
    });
  }
  Err(LsmErr::ManifestConflict { version: gen_id })
}

struct LayerHeapItem<'a> {
  key: &'a [u8],
  val: Option<&'a [u8]>,
  rank: usize,
  iter_idx: usize,
}

impl Eq for LayerHeapItem<'_> {}

impl PartialEq for LayerHeapItem<'_> {
  fn eq(&self, other: &Self) -> bool {
    self.key == other.key && self.rank == other.rank
  }
}

impl Ord for LayerHeapItem<'_> {
  fn cmp(&self, other: &Self) -> Ordering {
    other
      .key
      .cmp(self.key)
      .then_with(|| other.rank.cmp(&self.rank))
  }
}

impl PartialOrd for LayerHeapItem<'_> {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

pub(crate) async fn write_sst_once<O: ObjStore>(
  obj: &O,
  cfg: &LsmCfg,
  tier_stats: &RefCell<TierStatSnapshot>,
  gen_id: u64,
  layers: &[Rc<MemTable>],
) -> LsmResult<SstMeta> {
  let shard_id = cfg.shard_id;
  let epoch = cfg.epoch;
  let t0 = try_now_ns().unwrap_or(0);
  let fence_cond = PutCond::fence(cfg.scope.clone(), epoch)
    .with_match(PutMatch::IfAbsent)
    .with_codec(CodecKind::Raw);
  let mut builder = SstBuilder::new(cfg.block_size_byte)
    .with_level(0)?
    .with_key_domain(cfg.filter_key_domain);
  if let Some(codec) = cfg.l0_compression {
    builder = builder.with_compression(codec);
  }
  let mut tombstone_cnt = 0_u64;
  if layers.len() == 1 {
    for (k, v) in layers[0].iter() {
      match v {
        Some(bytes) => builder.push(k, EntryKind::Put, bytes)?,
        None => {
          tombstone_cnt = tombstone_cnt.saturating_add(1);
          builder.push(k, EntryKind::Delete, &[])?;
        }
      }
    }
  } else {
    let mut iters: Vec<MemRangeIter<'_>> = Vec::with_capacity(layers.len());
    let mut heap = BinaryHeap::with_capacity(layers.len());
    for (rank, layer) in layers.iter().rev().enumerate() {
      let mut it = layer.iter();
      let iter_idx = iters.len();
      if let Some((k, v)) = it.next() {
        heap.push(LayerHeapItem {
          key: k,
          val: v,
          rank,
          iter_idx,
        });
      }
      iters.push(it);
    }
    let mut last_key: Option<&[u8]> = None;
    while let Some(top) = heap.pop() {
      if let Some((nk, nv)) = iters[top.iter_idx].next() {
        heap.push(LayerHeapItem {
          key: nk,
          val: nv,
          rank: top.rank,
          iter_idx: top.iter_idx,
        });
      }
      if last_key == Some(top.key) {
        continue;
      }
      last_key = Some(top.key);
      match top.val {
        Some(bytes) => builder.push(top.key, EntryKind::Put, bytes)?,
        None => {
          tombstone_cnt = tombstone_cnt.saturating_add(1);
          builder.push(top.key, EntryKind::Delete, &[])?;
        }
      }
    }
  }
  let built = builder.finish()?;
  let obj_key_str = sst_key_str(shard_id, gen_id);
  let obj_key = parse_key(&obj_key_str)?;

  match obj.put(&obj_key, &built.bytes, fence_cond).await {
    Ok(_) => {}
    Err(ObjErr::AlreadyExists) => {
      let existing = obj.head(&obj_key).await.map_err(map_obj_err)?;
      verify_existing_sst(&existing, epoch, gen_id, &built.bytes)?;
    }
    Err(e) => return Err(map_obj_err(e)),
  }

  let elapsed_ns = try_now_ns().unwrap_or(t0).saturating_sub(t0);
  let size = built.bytes.len() as u64;
  {
    let mut ts = tier_stats.borrow_mut();
    match cfg.l0_compression {
      Some(CompressionKind::Raw) => ts.off_write.record(size, elapsed_ns),
      Some(CompressionKind::Mzstd) => ts.cold_write.record(size, elapsed_ns),
      _ => ts.hot_write.record(size, elapsed_ns),
    }
  }

  let mut meta = SstMeta::new(
    gen_id,
    0,
    built.min_key,
    built.max_key,
    size,
    built.entry_cnt,
  );
  meta.tombstone_cnt = tombstone_cnt;
  Ok(meta)
}

pub(crate) async fn publish_version_edit<O: ObjStore>(
  obj: &O,
  cfg: &LsmCfg,
  manifest: &Manifest,
  edit: &VersionEdit,
  expected_ckpt_ver: Option<u64>,
  edits_since_ckpt: u64,
) -> LsmResult<(Option<u64>, u64)> {
  let next_edits = edits_since_ckpt.saturating_add(1);
  if next_edits >= cfg.manifest_checkpoint_interval {
    let mut folded = manifest.clone();
    apply_version_edit(&mut folded, edit, cfg.manifest_limits)?;
    let ckpt_bytes = try_encode_manifest(&folded)?;
    let new_ver = publish_cas_object(
      obj,
      cfg,
      manifest_key(cfg.shard_id)?,
      edit.edit_seq,
      &ckpt_bytes,
      expected_ckpt_ver,
    )
    .await?;
    return Ok((Some(new_ver), 0));
  }

  let edit_bytes = encode_version_edit(edit)?;
  let edit_key = manifest_edit_key(cfg.shard_id, edit.edit_seq)?;
  let _ = publish_cas_object(obj, cfg, edit_key, edit.edit_seq, &edit_bytes, None).await?;
  Ok((expected_ckpt_ver, next_edits))
}

async fn publish_cas_object<O: ObjStore>(
  obj: &O,
  cfg: &LsmCfg,
  key: anydb_spi_obj::ObjKey,
  cas_ver: u64,
  bytes: &[u8],
  expected_obj_ver: Option<u64>,
) -> LsmResult<u64> {
  let epoch = cfg.epoch;
  let match_cond = match expected_obj_ver {
    Some(ver) => PutMatch::IfVersion(ver),
    None => PutMatch::IfAbsent,
  };
  let cond = PutCond::fence(cfg.scope.clone(), epoch)
    .with_match(match_cond)
    .with_codec(CodecKind::Raw);
  match obj.put(&key, bytes, cond).await {
    Ok(published) => Ok(published.version),
    Err(ObjErr::AlreadyExists | ObjErr::VersionConflict { .. }) => {
      let remote = obj.get(&key).await.map_err(map_obj_err)?;
      if remote.data == bytes {
        return Ok(remote.meta.version);
      }
      if remote.meta.epoch > epoch {
        return Err(LsmErr::Fenced {
          expected: remote.meta.epoch,
          actual: epoch,
        });
      }
      Err(LsmErr::ManifestConflict { version: cas_ver })
    }
    Err(e) => Err(map_obj_err(e)),
  }
}

pub(crate) async fn prune_obsolete_edits<O: ObjStore>(
  obj: &O,
  shard_id: u64,
  up_to_seq: u64,
) -> LsmResult<usize> {
  let prefix = manifest_edit_prefix(shard_id);
  let mut cursor: Option<ListCursor> = None;
  let mut deleted_cnt = 0_usize;
  loop {
    let page = obj
      .list_page(&ListPageReq {
        prefix: prefix.clone().into_boxed_str(),
        start_after: cursor.take(),
        limit: WAL_LIST_PAGE_SIZE,
      })
      .await
      .map_err(map_obj_err)?;
    let mut stop = false;
    for entry in &page.item_li {
      if let Some(seq) = parse_manifest_edit_seq(shard_id, entry.key.as_str()) {
        if seq > up_to_seq {
          stop = true;
          break;
        }
        if obj.delete(&entry.key).await.map_err(map_obj_err)? {
          deleted_cnt = deleted_cnt.saturating_add(1);
        }
      }
    }
    if stop || !page.truncated {
      break;
    }
    let Some(next) = page.next_cursor else {
      break;
    };
    cursor = Some(next);
  }
  Ok(deleted_cnt)
}

pub(crate) fn trim_pending_up_to(pending: &mut VecDeque<(WalRecord, usize)>, seq: u64) -> usize {
  let mut removed_bytes = 0_usize;
  while pending.front().is_some_and(|(r, _)| r.seq <= seq) {
    if let Some((_, bytes)) = pending.pop_front() {
      removed_bytes = removed_bytes.saturating_add(bytes);
    }
  }
  removed_bytes
}

type WalSegItem<'a> = (u64, &'a [WalOp], usize);

pub(crate) fn build_wal_segments<'a>(
  pending: &'a VecDeque<(WalRecord, usize)>,
  base_seq: u64,
  batch: &'a [SyncWaiter],
  split_at: Option<u64>,
  max_segment_bytes: usize,
) -> LsmResult<Vec<WalSegment>> {
  let cap = max_segment_bytes.max(1);
  let mut before: Vec<WalSegItem<'_>> = Vec::new();
  let mut after: Vec<WalSegItem<'_>> =
    Vec::with_capacity(pending.len().saturating_add(batch.len()));
  for (rec, approx_bytes) in pending {
    if let Some(boundary) = split_at
      && rec.seq <= boundary
    {
      before.push((rec.seq, rec.op_li(), *approx_bytes));
    } else {
      after.push((rec.seq, rec.op_li(), *approx_bytes));
    }
  }
  // Keep every sync batch waiter in post-boundary segments so concurrent flush boundaries
  // never mix pre-flush async WAL records into unacknowledged sync segments.
  for (i, waiter) in batch.iter().enumerate() {
    let seq = base_seq.saturating_add(i as u64);
    after.push((seq, waiter.op_li.as_slice(), waiter.approx_bytes));
  }
  let mut out = Vec::new();
  push_chunked_segments(&before, cap, &mut out)?;
  push_chunked_segments(&after, cap, &mut out)?;
  Ok(out)
}

fn push_chunked_segments(
  items: &[WalSegItem<'_>],
  max_segment_bytes: usize,
  out: &mut Vec<WalSegment>,
) -> LsmResult<()> {
  let mut chunk: Vec<(u64, &[WalOp])> = Vec::new();
  let mut chunk_bytes = 0_usize;
  for &(seq, op_li, bytes) in items {
    if !chunk.is_empty() && chunk_bytes.saturating_add(bytes) > max_segment_bytes {
      emit_bounded_segment(&chunk, out)?;
      chunk.clear();
      chunk_bytes = 0;
    }
    chunk.push((seq, op_li));
    chunk_bytes = chunk_bytes.saturating_add(bytes);
  }
  if !chunk.is_empty() {
    emit_bounded_segment(&chunk, out)?;
  }
  Ok(())
}

fn emit_bounded_segment(recs: &[(u64, &[WalOp])], out: &mut Vec<WalSegment>) -> LsmResult<()> {
  let first_seq = recs.first().map_or(0, |&(seq, _)| seq);
  let last_seq = recs.last().map_or(0, |&(seq, _)| seq);
  if recs.len() == 1 {
    let (_, op_li) = recs[0];
    out.push((first_seq, last_seq, encode_wal_frame_ref(first_seq, op_li)?));
    return Ok(());
  }
  match encode_wal_batch_ref(recs, CompressionKind::Lz4Frame) {
    Ok(bytes) => {
      out.push((first_seq, last_seq, bytes));
      Ok(())
    }
    Err(FormatErr::PayloadTooLarge { .. }) => {
      let mid = recs.len() / 2;
      emit_bounded_segment(&recs[..mid], out)?;
      emit_bounded_segment(&recs[mid..], out)
    }
    Err(e) => Err(LsmErr::Format(e)),
  }
}
