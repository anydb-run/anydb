//! Periodic Manifest incremental-edit garbage collection respecting checkpoints and `min_age`.

use anydb_kv_compact_spi::{CompactionsStore, map_obj_err};
use anydb_kv_format::{
  join_bounded, manifest_edit_prefix, parse_manifest_edit_seq, scope_shard_id,
};
use anydb_spi_compact::{CompactErr, CompactResult};
use anydb_spi_obj::{DeleteCond, ListCursor, ListPageReq, ObjKey, ObjStore};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  gc::{load_shard_manifest_state, next_list_cursor},
  runner::discover_scope_li,
  wal_gc::sweep_wal_segments,
};

const EDIT_LIST_PAGE_LIMIT: usize = 256;
const EDIT_DELETE_CONCURRENCY: usize = 16;

/// Tracks first-observed wall-clock timestamps per `(scope, edit_seq)` so folded incremental
/// Manifest edits survive at least `min_age_ms` after checkpoint coverage before deletion.
#[derive(Debug, Default)]
pub struct ManifestGcTracker {
  first_seen_by_scope: HashMap<Box<str>, HashMap<u64, u64>>,
}

impl ManifestGcTracker {
  /// Retains tracking state only for currently active scopes.
  pub fn retain_scopes(&mut self, active_scopes: &[String]) {
    let mut keep = HashSet::with_capacity(active_scopes.len());
    for scope in active_scopes {
      keep.insert(scope.as_str());
    }
    self
      .first_seen_by_scope
      .retain(|scope, _| keep.contains(scope.as_ref()));
  }

  /// Drops all tracked timestamps for `scope`.
  pub fn clear_scope(&mut self, scope: &str) {
    self.first_seen_by_scope.remove(scope);
  }
}

/// Deletes folded `shard/<id>/manifest.edit/*` entries older than `min_age_ms` whose sequences do
/// not exceed the persisted checkpoint and any unexpired snapshot checkpoint pin.
pub async fn sweep_manifest_edits<O: ObjStore>(
  obj: &O,
  scope: &str,
  now_ms: u64,
  min_age_ms: u64,
  tracker: &mut ManifestGcTracker,
) -> CompactResult<usize> {
  let Ok(shard_id) = scope_shard_id(scope) else {
    tracker.clear_scope(scope);
    return Ok(0);
  };
  let Some(loaded) = load_shard_manifest_state(obj, shard_id).await? else {
    tracker.clear_scope(scope);
    return Ok(0);
  };
  if !loaded.has_checkpoint {
    tracker.clear_scope(scope);
    return Ok(0);
  }

  let safe_up_to_seq = match loaded.manifest.min_active_checkpoint_manifest_seq(now_ms) {
    Some(cp_seq) => loaded.ckpt_edit_seq.min(cp_seq),
    None => loaded.ckpt_edit_seq,
  };
  if safe_up_to_seq == 0 {
    tracker.clear_scope(scope);
    return Ok(0);
  }

  let prefix = manifest_edit_prefix(shard_id);
  let mut cursor: Option<ListCursor> = None;
  let mut eligible: Vec<(u64, ObjKey)> = Vec::new();
  loop {
    let page = obj
      .list_page(&ListPageReq {
        prefix: Box::from(prefix.as_str()),
        start_after: cursor.take(),
        limit: EDIT_LIST_PAGE_LIMIT,
      })
      .await
      .map_err(map_obj_err)?;
    let mut stop = false;
    for meta in page.item_li {
      let seq = parse_manifest_edit_seq(&prefix, meta.key.as_str())
        .map_err(|_| CompactErr::CorruptFormat)?;
      if seq == 0 {
        return Err(CompactErr::CorruptFormat);
      }
      if seq > safe_up_to_seq {
        stop = true;
        break;
      }
      eligible.push((seq, meta.key));
    }
    if stop {
      break;
    }
    match next_list_cursor(page.truncated, page.next_cursor, &prefix)? {
      Some(next) => cursor = Some(next),
      None => break,
    }
  }

  if eligible.is_empty() {
    tracker.clear_scope(scope);
    return Ok(0);
  }

  let scope_map = match tracker.first_seen_by_scope.get_mut(scope) {
    Some(existing) => existing,
    None => tracker
      .first_seen_by_scope
      .entry(Box::from(scope))
      .or_insert_with(HashMap::new),
  };
  let mut present = HashSet::with_capacity(eligible.len());
  let mut delete_li: Vec<(u64, ObjKey)> = Vec::new();
  for (seq, key) in eligible {
    present.insert(seq);
    let first_seen = *scope_map.entry(seq).or_insert(now_ms);
    if now_ms.saturating_sub(first_seen) >= min_age_ms {
      delete_li.push((seq, key));
    }
  }
  scope_map.retain(|seq, _| present.contains(seq));

  if delete_li.is_empty() {
    return Ok(0);
  }

  let delete_keys: Vec<ObjKey> = delete_li.iter().map(|(_, k)| k.clone()).collect();
  let outcomes = join_bounded(&delete_keys, EDIT_DELETE_CONCURRENCY, |key| {
    let key = key.clone();
    async move {
      obj
        .delete(&key, DeleteCond::any())
        .await
        .map_err(map_obj_err)
    }
  })
  .await?;
  let mut deleted_cnt = 0_usize;
  for ((seq, _), removed) in delete_li.iter().zip(outcomes) {
    scope_map.remove(seq);
    if removed {
      deleted_cnt = deleted_cnt.saturating_add(1);
    }
  }
  if scope_map.is_empty() {
    tracker.clear_scope(scope);
  }
  Ok(deleted_cnt)
}

pub(crate) async fn sweep_periodic_meta_gc_scopes<O: ObjStore + Clone>(
  obj: &O,
  failed_sst_scopes: &HashSet<Box<str>>,
  now_ms: u64,
  min_age_ms: u64,
  manifest_tracker: &mut ManifestGcTracker,
) -> CompactResult<Vec<(Box<str>, CompactErr)>> {
  let scopes = discover_scope_li(obj).await?;
  manifest_tracker.retain_scopes(&scopes);
  let mut failed_li = Vec::new();
  for scope in scopes {
    if failed_sst_scopes.contains(scope.as_str()) {
      continue;
    }
    let store = CompactionsStore::new(obj.clone(), scope.as_str());
    if let Err(err) = store.sweep_compactions_gc(now_ms, min_age_ms).await {
      failed_li.push((Box::from(scope.as_str()), err));
      continue;
    }
    if let Err(err) =
      sweep_manifest_edits(obj, scope.as_str(), now_ms, min_age_ms, manifest_tracker).await
    {
      failed_li.push((Box::from(scope.as_str()), err));
      continue;
    }
    if let Err(err) = sweep_wal_segments(obj, scope.as_str()).await {
      failed_li.push((Box::from(scope.as_str()), err));
    }
  }
  Ok(failed_li)
}
