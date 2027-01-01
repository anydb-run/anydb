//! Durable WAL segment encoding, write-once SST publication, and CAS Manifest commit helpers.

use core::future::Future;
use std::collections::{BTreeMap, VecDeque};

use anydb_kv_format::{
  CodecKind as FormatCodecKind, FormatErr, Manifest, ManifestLoadErr, VersionEdit, WalOp,
  WalRecord, apply_version_edit, decode_wal_stream, encode_version_edit, encode_wal_batch_ref,
  encode_wal_frame_ref, join_bounded, load_manifest_with_edits, try_encode_manifest,
};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListCursor, ListPageReq, ObjErr, ObjKey, ObjMeta, ObjStore, PutCond,
  PutMatch,
};
use anydb_spi_type::Epoch;

use crate::{
  config::LsmCfg,
  error::{LsmErr, LsmResult},
  group::SyncWaiter,
  keys::{
    WAL_LIST_PAGE_SIZE, checked_list_page, manifest_edit_key, manifest_edit_key_str,
    manifest_edit_prefix, manifest_key, map_obj_err, parse_manifest_edit_seq, wal_key,
  },
  level_view::{LevelView, ManifestHead},
};

pub(crate) type WalSegment = (u64, u64, Vec<u8>);
type PreparedWalSeg = Option<(u64, u64, ObjKey, Vec<u8>)>;
type WalUploadItem = (u64, u64, ObjKey);

pub(crate) struct PreparedWalUpload(Vec<PreparedWalSeg>);

pub(crate) struct LoadedManifest {
  pub(crate) manifest: Manifest,
  pub(crate) ckpt_ver: Option<u64>,
  pub(crate) edits_since_ckpt: u64,
  pub(crate) is_initial: bool,
}

const EDIT_DELETE_CONCURRENCY: usize = 16;

pub(crate) async fn load_manifest<O: ObjStore>(obj: &O, cfg: &LsmCfg) -> LsmResult<LoadedManifest> {
  let shard_id = cfg.shard_id;
  let epoch = cfg.epoch;
  let m_key = manifest_key(shard_id)?;
  let prefix = manifest_edit_prefix(shard_id);

  let loaded = load_manifest_with_edits(
    shard_id,
    cfg.manifest_limits,
    || async {
      match obj.get(&m_key).await {
        Ok(obj_data) => Ok(Some((obj_data.meta.version, obj_data.data))),
        Err(ObjErr::NotFound) => Ok(None),
        Err(err) => Err(map_obj_err(err)),
      }
    },
    |after_seq| {
      let prefix_c = prefix.clone();
      async move {
        let mut cursor = if after_seq > 0 {
          Some(ListCursor::new(manifest_edit_key_str(shard_id, after_seq)))
        } else {
          None
        };
        let mut edits = Vec::new();
        loop {
          let page = checked_list_page(
            obj,
            &ListPageReq {
              prefix: prefix_c.clone().into_boxed_str(),
              start_after: cursor.take(),
              limit: WAL_LIST_PAGE_SIZE,
            },
          )
          .await?;
          for entry in page.item_li {
            if let Some(seq) = parse_manifest_edit_seq(&prefix_c, entry.key.as_str()) {
              edits.push((seq, entry.key));
            }
          }
          match page.next_cursor {
            Some(next) => cursor = Some(next),
            None => break,
          }
        }
        Ok(edits)
      }
    },
    |key| {
      let key = key.clone();
      async move {
        match obj.get(&key).await {
          Ok(raw) => Ok(Some(raw.data)),
          Err(ObjErr::NotFound) => Ok(None),
          Err(err) => Err(map_obj_err(err)),
        }
      }
    },
  )
  .await
  .map_err(|err| match err {
    ManifestLoadErr::Format(fmt) => LsmErr::Format(fmt),
    ManifestLoadErr::Storage(storage) => storage,
  })?;

  let Some(state) = loaded else {
    return Ok(LoadedManifest {
      manifest: Manifest {
        shard_id,
        epoch: 0,
        edit_seq: 0,
        next_sst_id: 1,
        wal_flushed_seq: 0,
        low_watermark_seq: 0,
        sst_li: Vec::new(),
        checkpoints: Vec::new(),
        reserved_sst_floor: 0,
        wal_replay_seq: 0,
      },
      ckpt_ver: None,
      edits_since_ckpt: 0,
      is_initial: true,
    });
  };
  let manifest = state.manifest;
  if epoch.0 < manifest.epoch {
    return Err(LsmErr::Fenced {
      expected: Epoch(manifest.epoch),
      actual: epoch,
    });
  }
  Ok(LoadedManifest {
    manifest,
    ckpt_ver: state.ckpt_ver,
    edits_since_ckpt: state.edits_since_ckpt,
    is_initial: false,
  })
}

async fn publish_checkpoint<O: ObjStore>(
  obj: &O,
  cfg: &LsmCfg,
  manifest: &Manifest,
  expected_ver: Option<u64>,
) -> LsmResult<u64> {
  let bytes = try_encode_manifest(manifest)?;
  publish_cas_object(
    obj,
    cfg,
    manifest_key(cfg.shard_id)?,
    manifest.edit_seq,
    &bytes,
    expected_ver,
  )
  .await
}

pub(crate) async fn persist_open_epoch_if_needed<O: ObjStore>(
  obj: &O,
  cfg: &LsmCfg,
  loaded: &mut LoadedManifest,
) -> LsmResult<()> {
  if !loaded.is_initial && loaded.manifest.epoch >= cfg.epoch.0 {
    return Ok(());
  }
  let head = ManifestHead::from_manifest(&loaded.manifest);
  let level_view =
    LevelView::from_sst_li_with_domain(loaded.manifest.sst_li.clone(), cfg.filter_key_domain);
  let edit = head.new_edit(cfg.epoch.0)?;
  let (new_ckpt_ver, new_edits_since_ckpt) = publish_version_edit(
    obj,
    cfg,
    head,
    &level_view,
    &edit,
    (loaded.ckpt_ver, loaded.edits_since_ckpt),
  )
  .await?;
  apply_version_edit(&mut loaded.manifest, &edit, cfg.manifest_limits)?;
  loaded.ckpt_ver = new_ckpt_ver;
  loaded.edits_since_ckpt = new_edits_since_ckpt;
  loaded.is_initial = false;
  Ok(())
}

fn verify_existing_immutable(
  existing: &ObjMeta,
  epoch: Epoch,
  conflict_id: u64,
  payload: &[u8],
) -> LsmResult<()> {
  let same_owner = existing.epoch == epoch;
  let same_len = existing.size_byte == payload.len() as u64;
  if same_owner && same_len && existing.checksum.verify(payload).is_ok() {
    return Ok(());
  }
  if existing.epoch > epoch {
    return Err(LsmErr::Fenced {
      expected: existing.epoch,
      actual: epoch,
    });
  }
  Err(LsmErr::ManifestConflict {
    version: conflict_id,
  })
}

/// Writes an immutable SST or sealed WAL segment using `PutMatch::IfAbsent`, confirming
/// idempotent retries against existing remote `epoch`, `size_byte`, and `checksum` via `head`.
pub(crate) async fn write_immutable_once<O: ObjStore>(
  obj: &O,
  key: &ObjKey,
  payload: &[u8],
  scope: &str,
  epoch: Epoch,
  conflict_id: u64,
) -> LsmResult<ObjMeta> {
  let cond = PutCond::fence(scope, epoch)
    .with_match(PutMatch::IfAbsent)
    .with_codec(CodecKind::Raw);
  match obj.put(key, payload, cond).await {
    Ok(meta) => Ok(meta),
    Err(ObjErr::AlreadyExists) => {
      let existing = obj.head(key).await.map_err(map_obj_err)?;
      verify_existing_immutable(&existing, epoch, conflict_id, payload)?;
      Ok(existing)
    }
    Err(err) => Err(map_obj_err(err)),
  }
}

// Strict ordered sequential upload prevents a failed or cancelled earlier segment (e.g. wal/1)
// from leaving later segments (e.g. wal/3) landed in object storage, which would cause a
// permanent WalSequence gap on restart.
const WAL_UPLOAD_CONCURRENCY: usize = 1;

async fn drive_wal_upload_window<Fut>(
  prepared: &mut [PreparedWalSeg],
  mut on_launch: impl FnMut(u64, u64),
  mut on_prefix_commit: impl FnMut(u64, u64, ObjKey),
  mut make_fut: impl FnMut(u64, u64, ObjKey, Vec<u8>) -> Fut,
) -> LsmResult<()>
where
  Fut: Future<Output = LsmResult<WalUploadItem>>,
{
  for chunk in prepared.chunks_mut(WAL_UPLOAD_CONCURRENCY) {
    for slot in chunk {
      let Some((first_seq, last_seq, key, payload)) = slot.take() else {
        continue;
      };
      on_launch(first_seq, last_seq);
      let (done_first, done_last, done_key) = make_fut(first_seq, last_seq, key, payload).await?;
      on_prefix_commit(done_first, done_last, done_key);
    }
  }
  Ok(())
}

/// Pre-parses sealed WAL segment object keys for pipelined dual-slot upload staging.
pub(crate) fn prepare_wal_upload(
  cfg: &LsmCfg,
  segments: Vec<WalSegment>,
) -> LsmResult<PreparedWalUpload> {
  let mut prepared: Vec<PreparedWalSeg> = Vec::with_capacity(segments.len());
  for (first_seq, last_seq, payload) in segments {
    let key = wal_key(cfg.shard_id, first_seq)?;
    prepared.push(Some((first_seq, last_seq, key, payload)));
  }
  Ok(PreparedWalUpload(prepared))
}

/// Uploads pre-encoded WAL segments strictly sequentially in ascending order while invoking
/// `on_prefix_commit` after each durable segment. Any failure aborts all subsequent segments.
pub(crate) async fn upload_prepared_wal_segments<O: ObjStore>(
  obj: &O,
  cfg: &LsmCfg,
  mut prepared: PreparedWalUpload,
  on_launch: impl FnMut(u64, u64),
  on_prefix_commit: impl FnMut(u64, u64, ObjKey),
) -> LsmResult<()> {
  if prepared.0.is_empty() {
    return Ok(());
  }
  drive_wal_upload_window(
    &mut prepared.0,
    on_launch,
    on_prefix_commit,
    |first_seq, last_seq, key, payload| async move {
      let _ = write_wal_segment_once(obj, cfg, &key, &payload, first_seq).await?;
      Ok((first_seq, last_seq, key))
    },
  )
  .await
}

/// Uploads sealed WAL segments strictly sequentially in ascending order while invoking
/// `on_prefix_commit` after each durable segment. Any failure aborts all subsequent segments.
pub(crate) async fn upload_wal_segments<O: ObjStore>(
  obj: &O,
  cfg: &LsmCfg,
  segments: Vec<WalSegment>,
  on_launch: impl FnMut(u64, u64),
  on_prefix_commit: impl FnMut(u64, u64, ObjKey),
) -> LsmResult<()> {
  if segments.is_empty() {
    return Ok(());
  }
  let prepared = prepare_wal_upload(cfg, segments)?;
  upload_prepared_wal_segments(obj, cfg, prepared, on_launch, on_prefix_commit).await
}

/// Publishes a sealed WAL segment with `PutMatch::IfAbsent`, allowing only verified strictly-longer
/// prefix extensions after a cancelled flush via explicit `PutMatch::IfVersion` CAS.
pub(crate) async fn write_wal_segment_once<O: ObjStore>(
  obj: &O,
  cfg: &LsmCfg,
  key: &ObjKey,
  payload: &[u8],
  first_seq: u64,
) -> LsmResult<ObjMeta> {
  match write_immutable_once(obj, key, payload, &cfg.scope, cfg.epoch, first_seq).await {
    Ok(meta) => Ok(meta),
    Err(LsmErr::ManifestConflict { .. }) => {
      let remote = obj.get(key).await.map_err(map_obj_err)?;
      if remote.meta.epoch > cfg.epoch {
        return Err(LsmErr::Fenced {
          expected: remote.meta.epoch,
          actual: cfg.epoch,
        });
      }
      if remote.data.len() >= payload.len() {
        return Err(LsmErr::ManifestConflict { version: first_seq });
      }
      let remote_wal = decode_wal_stream(&remote.data)?;
      let local_wal = decode_wal_stream(payload)?;
      let valid_prefix = !remote_wal.truncated_tail
        && !remote_wal.record_li.is_empty()
        && remote_wal.record_li.len() < local_wal.record_li.len()
        && remote_wal.record_li == local_wal.record_li[..remote_wal.record_li.len()];
      if !valid_prefix {
        return Err(LsmErr::ManifestConflict { version: first_seq });
      }
      let cas_cond = PutCond::fence(cfg.scope.clone(), cfg.epoch)
        .with_match(PutMatch::IfVersion(remote.meta.version))
        .with_codec(CodecKind::Raw);
      match obj.put(key, payload, cas_cond).await {
        Ok(meta) => Ok(meta),
        Err(ObjErr::AlreadyExists | ObjErr::VersionConflict { .. }) => {
          let existing = obj.head(key).await.map_err(map_obj_err)?;
          verify_existing_immutable(&existing, cfg.epoch, first_seq, payload)?;
          Ok(existing)
        }
        Err(err) => Err(map_obj_err(err)),
      }
    }
    Err(err) => Err(err),
  }
}

pub(crate) async fn publish_version_edit<O: ObjStore>(
  obj: &O,
  cfg: &LsmCfg,
  head: ManifestHead,
  level_view: &LevelView,
  edit: &VersionEdit,
  ckpt_state: (Option<u64>, u64),
) -> LsmResult<(Option<u64>, u64)> {
  let (expected_ckpt_ver, edits_since_ckpt) = ckpt_state;
  let next_edits = edits_since_ckpt.saturating_add(1);
  if next_edits >= cfg.manifest_checkpoint_interval {
    let mut folded = head.to_manifest(level_view.export_sst_li());
    apply_version_edit(&mut folded, edit, cfg.manifest_limits)?;
    let new_ver = publish_checkpoint(obj, cfg, &folded, expected_ckpt_ver).await?;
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
  scope: &str,
  epoch: Epoch,
  up_to_seq: u64,
) -> LsmResult<usize> {
  let prefix = manifest_edit_prefix(shard_id);
  let mut cursor: Option<ListCursor> = None;
  let mut deleted_cnt = 0_usize;
  loop {
    let page = checked_list_page(
      obj,
      &ListPageReq {
        prefix: prefix.clone().into_boxed_str(),
        start_after: cursor.take(),
        limit: WAL_LIST_PAGE_SIZE,
      },
    )
    .await?;
    let mut stop = false;
    let mut delete_batch = Vec::new();
    for entry in page.item_li {
      if let Some(seq) = parse_manifest_edit_seq(&prefix, entry.key.as_str()) {
        if seq > up_to_seq {
          stop = true;
          break;
        }
        delete_batch.push(entry.key);
      }
    }
    if !delete_batch.is_empty() {
      let outcomes = join_bounded(&delete_batch, EDIT_DELETE_CONCURRENCY, |key| {
        let key = key.clone();
        let cond = DeleteCond::fence(scope, epoch);
        async move { obj.delete(&key, cond).await.map_err(map_obj_err) }
      })
      .await?;
      deleted_cnt = deleted_cnt.saturating_add(outcomes.into_iter().filter(|&ok| ok).count());
    }
    if stop {
      break;
    }
    match page.next_cursor {
      Some(next) => cursor = Some(next),
      None => break,
    }
  }
  Ok(deleted_cnt)
}

pub(crate) fn seed_wal_spans(spans: &[(u64, u64)], flushed_seq: u64) -> BTreeMap<u64, u64> {
  let mut out = BTreeMap::new();
  for &(first_seq, last_seq) in spans {
    if last_seq > flushed_seq {
      record_wal_span(&mut out, first_seq, last_seq);
    }
  }
  out
}

pub(crate) fn record_wal_span(wal_spans: &mut BTreeMap<u64, u64>, first_seq: u64, last_seq: u64) {
  if first_seq == 0 || last_seq < first_seq {
    return;
  }
  wal_spans
    .entry(first_seq)
    .and_modify(|end| *end = (*end).max(last_seq))
    .or_insert(last_seq);
}

pub(crate) fn wal_replay_seq_for(wal_spans: &BTreeMap<u64, u64>, flushed_seq: u64) -> u64 {
  if flushed_seq == 0 {
    return 1;
  }
  wal_spans
    .range(..=flushed_seq)
    .next_back()
    .filter(|&(_, &last_seq)| last_seq > flushed_seq)
    .map_or(flushed_seq.saturating_add(1), |(&first_seq, _)| first_seq)
}

pub(crate) fn prune_wal_spans(wal_spans: &mut BTreeMap<u64, u64>, flushed_seq: u64) {
  while let Some((&first_seq, &last_seq)) = wal_spans.first_key_value() {
    if last_seq <= flushed_seq {
      wal_spans.remove(&first_seq);
    } else {
      break;
    }
  }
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

type WalBuildOut = (Vec<WalSegment>, Vec<(u64, u64)>);

#[derive(Clone, Copy)]
pub(crate) struct WalSegLimits {
  pub(crate) group_max_bytes: usize,
  pub(crate) obj_max_bytes: usize,
  pub(crate) split_at: Option<u64>,
}

/// Builds WAL segments while honoring previously frozen `(first_seq, last_seq)` boundaries
/// for unconfirmed `pending_wal` records so retries never re-split at a shifted `split_at`.
///
/// Returns `(segments, newly_frozen_pending_spans)` where newly frozen spans cover only
/// pure `pending_wal` segments (excluding sync batch waiters).
pub(crate) fn build_wal_segments_with_frozen<'a>(
  pending: &'a VecDeque<(WalRecord, usize)>,
  frozen: &VecDeque<(u64, u64)>,
  base_seq: u64,
  batch: &'a [SyncWaiter],
  limits: WalSegLimits,
) -> LsmResult<WalBuildOut> {
  let obj_cap = limits.obj_max_bytes;
  let chunk_cap = limits.group_max_bytes.min(obj_cap).max(1);
  let mut out = Vec::new();
  let mut pending_iter = pending.iter().peekable();
  let mut seg_items: Vec<(u64, &[WalOp])> = Vec::new();

  for &(frozen_first, frozen_last) in frozen {
    seg_items.clear();
    while let Some((rec, _)) = pending_iter.peek() {
      if rec.seq > frozen_last {
        break;
      }
      if let Some((rec, _)) = pending_iter.next()
        && rec.seq >= frozen_first
      {
        seg_items.push((rec.seq, rec.op_li()));
      }
    }
    if !seg_items.is_empty() {
      emit_bounded_segment(&seg_items, obj_cap, &mut out)?;
    }
  }
  let frozen_out_len = out.len();

  let mut rem_max_seq = 0_u64;
  let mut before: Vec<WalSegItem<'_>> = Vec::new();
  let mut after: Vec<WalSegItem<'_>> = Vec::with_capacity(batch.len());
  for (rec, approx_bytes) in pending_iter {
    rem_max_seq = rem_max_seq.max(rec.seq);
    if let Some(boundary) = limits.split_at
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
  push_chunked_segments(&before, chunk_cap, obj_cap, &mut out)?;
  push_chunked_segments(&after, chunk_cap, obj_cap, &mut out)?;

  let mut new_frozen = Vec::new();
  if rem_max_seq > 0 {
    for &(first_seq, last_seq, _) in &out[frozen_out_len..] {
      if last_seq <= rem_max_seq {
        new_frozen.push((first_seq, last_seq));
      }
    }
  }
  Ok((out, new_frozen))
}

fn push_chunked_segments(
  items: &[WalSegItem<'_>],
  max_segment_bytes: usize,
  max_obj_bytes: usize,
  out: &mut Vec<WalSegment>,
) -> LsmResult<()> {
  let mut chunk: Vec<(u64, &[WalOp])> = Vec::new();
  let mut chunk_bytes = 0_usize;
  for &(seq, op_li, bytes) in items {
    if !chunk.is_empty() && chunk_bytes.saturating_add(bytes) > max_segment_bytes {
      emit_bounded_segment(&chunk, max_obj_bytes, out)?;
      chunk.clear();
      chunk_bytes = 0;
    }
    chunk.push((seq, op_li));
    chunk_bytes = chunk_bytes.saturating_add(bytes);
  }
  if !chunk.is_empty() {
    emit_bounded_segment(&chunk, max_obj_bytes, out)?;
  }
  Ok(())
}

fn emit_bounded_segment(
  recs: &[(u64, &[WalOp])],
  max_obj_bytes: usize,
  out: &mut Vec<WalSegment>,
) -> LsmResult<()> {
  let first_seq = recs.first().map_or(0, |&(seq, _)| seq);
  let last_seq = recs.last().map_or(0, |&(seq, _)| seq);
  if recs.len() == 1 {
    let (_, op_li) = recs[0];
    let encoded = encode_wal_frame_ref(first_seq, op_li)?;
    if encoded.len() > max_obj_bytes {
      return Err(LsmErr::Format(FormatErr::PayloadTooLarge {
        len: encoded.len(),
        limit: max_obj_bytes,
      }));
    }
    out.push((first_seq, last_seq, encoded));
    return Ok(());
  }
  match encode_wal_batch_ref(recs, FormatCodecKind::Lz4Fast) {
    Ok(bytes) if bytes.len() <= max_obj_bytes => {
      out.push((first_seq, last_seq, bytes));
      Ok(())
    }
    Ok(_) | Err(FormatErr::PayloadTooLarge { .. }) => {
      let mid = recs.len() / 2;
      emit_bounded_segment(&recs[..mid], max_obj_bytes, out)?;
      emit_bounded_segment(&recs[mid..], max_obj_bytes, out)
    }
    Err(e) => Err(LsmErr::Format(e)),
  }
}
