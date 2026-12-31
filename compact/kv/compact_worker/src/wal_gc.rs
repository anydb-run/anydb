//! Periodic WAL sealed-segment garbage collection bounded by `Manifest.low_watermark_seq`.

use anydb_kv_compact_spi::{CompactionsStore, map_obj_err};
use anydb_kv_format::{
  LoadedManifestState, decode_wal_stream, join_bounded, parse_wal_seq, wal_prefix,
};
use anydb_spi_compact::{CompactErr, CompactResult};
use anydb_spi_obj::{DeleteCond, ListPageReq, ObjErr, ObjKey, ObjStore};
use anydb_spi_type::Epoch;

use crate::{
  gc::{DELETE_CONCURRENCY, checked_gc_page},
  runner_exec::{ObjRef, WorkerRetryingObj},
};

const WAL_LIST_PAGE_LIMIT: usize = 64;

pub(crate) async fn sweep_wal_segments_with_state<O: ObjStore>(
  obj: &O,
  scope: &str,
  loaded: &LoadedManifestState,
) -> CompactResult<usize> {
  let manifest = &loaded.manifest;
  let shard_id = manifest.shard_id;
  let mut effective_wm = manifest
    .low_watermark_seq
    .min(manifest.wal_replay_start_seq());
  if effective_wm <= 1 {
    return Ok(0);
  }

  let retry_obj = WorkerRetryingObj::new(ObjRef(obj));
  let obj = &retry_obj;
  let compact_store = CompactionsStore::new(ObjRef(obj), scope);
  let compact_state = compact_store.load_latest().await?;
  let compactor_epoch = compact_state.epoch;
  let fence_scope: Box<str> = compact_store.fence_scope().into();
  if compact_state.watermark.min_wal_seq > 0 {
    effective_wm = effective_wm.min(compact_state.watermark.min_wal_seq);
  }
  if effective_wm <= 1 {
    return Ok(0);
  }

  let mut req = ListPageReq {
    prefix: wal_prefix(shard_id).into_boxed_str(),
    start_after: None,
    limit: WAL_LIST_PAGE_LIMIT,
  };
  let mut pending: Option<(u64, ObjKey, u64)> = None;
  let mut delete_key_li: Vec<(ObjKey, u64)> = Vec::with_capacity(DELETE_CONCURRENCY);
  let mut deleted_cnt = 0_usize;

  loop {
    let page = checked_gc_page(obj, &req).await?;
    let mut next_after_wm: Option<u64> = None;

    for meta in page.item_li {
      let first_seq =
        parse_wal_seq(&req.prefix, meta.key.as_str()).map_err(|_| CompactErr::CorruptFormat)?;
      if first_seq >= effective_wm {
        next_after_wm = Some(first_seq);
        break;
      }
      if let Some((_, prev_key, prev_version)) =
        pending.replace((first_seq, meta.key, meta.version))
      {
        // Adjacent segment invariant: all records in [prev_seq, first_seq) precede effective_wm.
        delete_key_li.push((prev_key, prev_version));
        if delete_key_li.len() >= DELETE_CONCURRENCY {
          deleted_cnt = deleted_cnt.saturating_add(
            flush_delete_batch(obj, &mut delete_key_li, &fence_scope, compactor_epoch).await?,
          );
        }
      }
    }

    let next_cursor = if next_after_wm.is_some() {
      None
    } else {
      page.next_cursor
    };
    if let Some(next) = next_cursor {
      req.start_after = Some(next);
      continue;
    }

    if let Some((last_seq, last_key, last_version)) = pending.take()
      && segment_below_wm(obj, last_seq, &last_key, effective_wm, next_after_wm).await?
    {
      delete_key_li.push((last_key, last_version));
    }
    deleted_cnt = deleted_cnt.saturating_add(
      flush_delete_batch(obj, &mut delete_key_li, &fence_scope, compactor_epoch).await?,
    );
    break;
  }

  Ok(deleted_cnt)
}

async fn segment_below_wm<O: ObjStore>(
  obj: &O,
  first_seq: u64,
  key: &ObjKey,
  effective_wm: u64,
  next_first_seq: Option<u64>,
) -> CompactResult<bool> {
  if next_first_seq.is_some_and(|next_seq| next_seq <= effective_wm) {
    // Adjacent segment invariant: all records in [first_seq, next_seq) precede effective_wm.
    return Ok(true);
  }
  boundary_last_seq_below_wm(obj, first_seq, key, effective_wm).await
}

async fn flush_delete_batch<O: ObjStore>(
  obj: &O,
  delete_key_li: &mut Vec<(ObjKey, u64)>,
  fence_scope: &str,
  compactor_epoch: Epoch,
) -> CompactResult<usize> {
  if delete_key_li.is_empty() {
    return Ok(0);
  }
  let outcomes = join_bounded(delete_key_li, DELETE_CONCURRENCY, |item| {
    let (key, version) = item;
    let key = key.clone();
    let version = *version;
    async move {
      obj
        .delete(
          &key,
          DeleteCond::if_version(version).with_fence(fence_scope, compactor_epoch),
        )
        .await
        .map_err(map_obj_err)
    }
  })
  .await?;
  delete_key_li.clear();
  Ok(outcomes.into_iter().filter(|&ok| ok).count())
}

async fn boundary_last_seq_below_wm<O: ObjStore>(
  obj: &O,
  first_seq: u64,
  key: &ObjKey,
  effective_wm: u64,
) -> CompactResult<bool> {
  let obj_data = match obj.get(key).await {
    Ok(d) => d,
    Err(ObjErr::NotFound) => return Ok(false),
    Err(err) => return Err(map_obj_err(err)),
  };
  let recovered = decode_wal_stream(&obj_data.data).map_err(|_| CompactErr::CorruptFormat)?;
  if recovered.truncated_tail || recovered.record_li.is_empty() {
    return Err(CompactErr::CorruptFormat);
  }
  let last_seq = recovered.record_li.last().map_or(first_seq, |rec| rec.seq);
  Ok(last_seq < effective_wm)
}
