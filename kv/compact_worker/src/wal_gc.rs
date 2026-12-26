//! Periodic WAL sealed-segment garbage collection bounded by `Manifest.low_watermark_seq`.

use anydb_kv_compact_spi::{CompactionsStore, map_obj_err};
use anydb_kv_format::{decode_wal_stream, join_bounded, parse_wal_seq, scope_shard_id, wal_prefix};
use anydb_spi_compact::{CompactErr, CompactResult};
use anydb_spi_obj::{DeleteCond, ListCursor, ListPageReq, ObjErr, ObjKey, ObjStore};

use crate::{
  gc::{load_shard_manifest_state, next_list_cursor},
  runner_exec::ObjRef,
};

const WAL_LIST_PAGE_LIMIT: usize = 64;
const WAL_DELETE_CONCURRENCY: usize = 16;

/// Deletes sealed WAL segments strictly preceding the shard's durable retention watermark,
/// using the adjacent-segment 0-GET invariant whenever `next_first_seq <= effective_wm`.
pub async fn sweep_wal_segments<O: ObjStore>(obj: &O, scope: &str) -> CompactResult<usize> {
  let Ok(shard_id) = scope_shard_id(scope) else {
    return Ok(0);
  };
  let Some(loaded) = load_shard_manifest_state(obj, shard_id).await? else {
    return Ok(0);
  };
  let mut effective_wm = loaded
    .manifest
    .low_watermark_seq
    .min(loaded.manifest.wal_flushed_seq.saturating_add(1));
  if effective_wm <= 1 {
    return Ok(0);
  }

  let compact_state = CompactionsStore::new(ObjRef(obj), scope)
    .load_latest()
    .await?;
  if compact_state.watermark.min_wal_seq > 0 {
    effective_wm = effective_wm.min(compact_state.watermark.min_wal_seq);
  }
  if effective_wm <= 1 {
    return Ok(0);
  }

  let prefix = wal_prefix(shard_id);
  let mut start_after: Option<ListCursor> = None;
  let mut candidate_li: Vec<(u64, ObjKey)> = Vec::new();
  let mut next_after_wm: Option<u64> = None;

  'list: loop {
    let page = obj
      .list_page(&ListPageReq {
        prefix: Box::from(prefix.as_str()),
        start_after: start_after.take(),
        limit: WAL_LIST_PAGE_LIMIT,
      })
      .await
      .map_err(map_obj_err)?;
    for meta in page.item_li {
      let first_seq =
        parse_wal_seq(&prefix, meta.key.as_str()).map_err(|_| CompactErr::CorruptFormat)?;
      if first_seq >= effective_wm {
        next_after_wm = Some(first_seq);
        break 'list;
      }
      candidate_li.push((first_seq, meta.key));
    }
    match next_list_cursor(page.truncated, page.next_cursor, &prefix)? {
      Some(next) => start_after = Some(next),
      None => break,
    }
  }

  if candidate_li.is_empty() {
    return Ok(0);
  }

  let mut delete_keys = Vec::new();
  for (idx, (first_seq, key)) in candidate_li.iter().enumerate() {
    let next_first = candidate_li.get(idx + 1).map(|&(s, _)| s).or(next_after_wm);
    let fully_below_wm = if next_first.is_some_and(|next_seq| next_seq <= effective_wm) {
      // Adjacent segment invariant: all records in [first_seq, next_seq) precede effective_wm.
      true
    } else {
      boundary_last_seq_below_wm(obj, *first_seq, key, effective_wm).await?
    };
    if fully_below_wm {
      delete_keys.push(key.clone());
    }
  }

  if delete_keys.is_empty() {
    return Ok(0);
  }
  let outcomes = join_bounded(&delete_keys, WAL_DELETE_CONCURRENCY, |key| {
    let key = key.clone();
    async move {
      obj
        .delete(&key, DeleteCond::any())
        .await
        .map_err(map_obj_err)
    }
  })
  .await?;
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
