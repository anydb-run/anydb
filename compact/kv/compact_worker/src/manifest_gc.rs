//! Periodic Manifest incremental-edit garbage collection respecting checkpoints and `min_age`.

use std::mem::take;

use anydb_kv_compact_spi::{CompactionsStore, map_obj_err};
use anydb_kv_format::{
  LoadedManifestState, join_bounded, manifest_edit_prefix, parse_manifest_edit_seq,
};
use anydb_spi_compact::{CompactErr, CompactResult};
use anydb_spi_obj::{DeleteCond, ListPageReq, ObjKey, ObjStore};
use anydb_spi_type::Epoch;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  gc::{DELETE_CONCURRENCY, checked_gc_page},
  gc_tracker::{DEFAULT_GC_MAX_ENTRIES, DEFAULT_GC_SCOPE_QUOTA},
  runner_exec::{ObjRef, WorkerRetryingObj},
  wal_gc::sweep_wal_segments_with_state,
};

const EDIT_LIST_PAGE_LIMIT: usize = 256;

type EditDeleteItem = (u64, ObjKey, u64);

#[derive(Debug, Clone, Copy)]
struct EditTrackEntry {
  first_seen_ms: u64,
  scan_gen: u64,
}

/// Tracks first-observed wall-clock timestamps per `(scope, edit_seq)` so folded incremental
/// Manifest edits survive at least `min_age_ms` after checkpoint coverage before deletion.
#[derive(Debug)]
pub struct ManifestGcTracker {
  max_entries: usize,
  scope_quota: usize,
  total_entries: usize,
  scan_gen: u64,
  first_seen_by_scope: HashMap<Box<str>, HashMap<u64, EditTrackEntry>>,
}

impl Default for ManifestGcTracker {
  fn default() -> Self {
    Self::new(DEFAULT_GC_MAX_ENTRIES).with_scope_quota(DEFAULT_GC_SCOPE_QUOTA)
  }
}

impl ManifestGcTracker {
  /// Creates a tracker retaining at most `max_entries` `(scope, edit_seq)` timestamps.
  #[must_use]
  pub fn new(max_entries: usize) -> Self {
    Self {
      max_entries,
      scope_quota: max_entries,
      total_entries: 0,
      scan_gen: 0,
      first_seen_by_scope: HashMap::new(),
    }
  }

  /// Caps the maximum number of tracked edits retained by any single scope.
  #[must_use]
  pub fn with_scope_quota(mut self, scope_quota: usize) -> Self {
    self.scope_quota = scope_quota.min(self.max_entries);
    self
  }

  /// Returns the global tracked-edit capacity.
  #[must_use]
  pub fn max_entries(&self) -> usize {
    self.max_entries
  }

  /// Returns the effective per-scope tracked-edit quota.
  #[must_use]
  pub fn scope_quota(&self) -> usize {
    self.scope_quota
  }

  /// Returns the total number of tracked `(scope, edit_seq)` entries currently retained.
  #[must_use]
  pub fn tracked_cnt(&self) -> usize {
    self.total_entries
  }

  /// Returns the number of tracked edits currently retained for `scope`.
  #[must_use]
  pub fn scope_tracked_cnt(&self, scope: &str) -> usize {
    self
      .first_seen_by_scope
      .get(scope)
      .map_or(0, |map| map.len())
  }

  /// Retains tracking state only for currently active scopes.
  pub fn retain_scopes(&mut self, active_scopes: &[String]) {
    let mut keep = HashSet::with_capacity(active_scopes.len());
    for scope in active_scopes {
      keep.insert(scope.as_str());
    }
    let mut removed = 0_usize;
    self.first_seen_by_scope.retain(|scope, map| {
      let retain = keep.contains(scope.as_ref());
      if !retain {
        removed = removed.saturating_add(map.len());
      }
      retain
    });
    self.total_entries = self.total_entries.saturating_sub(removed);
  }

  /// Drops all tracked timestamps for `scope`.
  pub fn clear_scope(&mut self, scope: &str) {
    if let Some(map) = self.first_seen_by_scope.remove(scope) {
      self.total_entries = self.total_entries.saturating_sub(map.len());
    }
  }

  fn begin_scan(&mut self) -> u64 {
    self.scan_gen = self.scan_gen.wrapping_add(1);
    if self.scan_gen == 0 {
      self.scan_gen = 1;
    }
    self.scan_gen
  }

  fn touch_or_insert(&mut self, scope: &str, seq: u64, now_ms: u64, scan_gen: u64) -> Option<u64> {
    let has_room = self.total_entries < self.max_entries;
    if let Some(map) = self.first_seen_by_scope.get_mut(scope) {
      if let Some(entry) = map.get_mut(&seq) {
        entry.scan_gen = scan_gen;
        return Some(entry.first_seen_ms);
      }
      if map.len() >= self.scope_quota || !has_room {
        return None;
      }
      map.insert(
        seq,
        EditTrackEntry {
          first_seen_ms: now_ms,
          scan_gen,
        },
      );
      self.total_entries = self.total_entries.saturating_add(1);
      return Some(now_ms);
    }
    if !has_room || self.scope_quota == 0 {
      return None;
    }
    let mut map = HashMap::new();
    map.insert(
      seq,
      EditTrackEntry {
        first_seen_ms: now_ms,
        scan_gen,
      },
    );
    self.first_seen_by_scope.insert(Box::from(scope), map);
    self.total_entries = self.total_entries.saturating_add(1);
    Some(now_ms)
  }

  fn remove_tracked(&mut self, scope: &str, seq: u64) {
    let removed = self
      .first_seen_by_scope
      .get_mut(scope)
      .and_then(|map| map.remove(&seq))
      .is_some();
    if !removed {
      return;
    }
    self.total_entries = self.total_entries.saturating_sub(1);
    if self
      .first_seen_by_scope
      .get(scope)
      .is_some_and(|map| map.is_empty())
    {
      self.first_seen_by_scope.remove(scope);
    }
  }

  fn finish_scan(&mut self, scope: &str, scan_gen: u64) {
    let removed = {
      let Some(map) = self.first_seen_by_scope.get_mut(scope) else {
        return;
      };
      let before = map.len();
      map.retain(|_, entry| entry.scan_gen == scan_gen);
      before.saturating_sub(map.len())
    };
    self.total_entries = self.total_entries.saturating_sub(removed);
    if self
      .first_seen_by_scope
      .get(scope)
      .is_some_and(|map| map.is_empty())
    {
      self.first_seen_by_scope.remove(scope);
    }
  }
}

async fn flush_manifest_deletes<O: ObjStore>(
  obj: &O,
  scope: &str,
  pending_li: &mut Vec<EditDeleteItem>,
  fence_scope: &str,
  compactor_epoch: Epoch,
  tracker: &mut ManifestGcTracker,
) -> CompactResult<usize> {
  if pending_li.is_empty() {
    return Ok(0);
  }
  let batch = take(pending_li);
  let outcomes = join_bounded(&batch, DELETE_CONCURRENCY, |item| {
    let (_, key, version) = item;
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
  let mut deleted_cnt = 0_usize;
  for ((seq, ..), removed) in batch.iter().zip(outcomes) {
    tracker.remove_tracked(scope, *seq);
    if removed {
      deleted_cnt = deleted_cnt.saturating_add(1);
    }
  }
  Ok(deleted_cnt)
}

async fn sweep_manifest_edits_loaded<O: ObjStore>(
  obj: &O,
  scope: &str,
  loaded: &LoadedManifestState,
  now_ms: u64,
  min_age_ms: u64,
  tracker: &mut ManifestGcTracker,
) -> CompactResult<usize> {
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

  let shard_id = loaded.manifest.shard_id;
  let retry_obj = WorkerRetryingObj::new(ObjRef(obj));
  let obj = &retry_obj;
  let compact_store = CompactionsStore::new(ObjRef(obj), scope);
  let compactor_epoch = compact_store.load_latest().await?.epoch;
  let fence_scope: Box<str> = compact_store.fence_scope().into();
  let scan_gen = tracker.begin_scan();
  let pending_limit = tracker.scope_quota().min(tracker.max_entries()).max(1);
  let mut req = ListPageReq {
    prefix: manifest_edit_prefix(shard_id).into_boxed_str(),
    start_after: None,
    limit: EDIT_LIST_PAGE_LIMIT,
  };
  let mut eligible_cnt = 0_usize;
  let mut deleted_cnt = 0_usize;
  let mut pending_delete_li: Vec<EditDeleteItem> = Vec::new();
  let mut stop = false;
  while !stop {
    let page = checked_gc_page(obj, &req).await?;
    for meta in page.item_li {
      let seq = parse_manifest_edit_seq(&req.prefix, meta.key.as_str())
        .map_err(|_| CompactErr::CorruptFormat)?;
      if seq == 0 {
        return Err(CompactErr::CorruptFormat);
      }
      if seq > safe_up_to_seq {
        stop = true;
        break;
      }
      eligible_cnt = eligible_cnt.saturating_add(1);
      if let Some(first_seen) = tracker.touch_or_insert(scope, seq, now_ms, scan_gen)
        && now_ms.saturating_sub(first_seen) >= min_age_ms
      {
        pending_delete_li.push((seq, meta.key, meta.version));
      }
      if pending_delete_li.len() >= pending_limit {
        deleted_cnt = deleted_cnt.saturating_add(
          flush_manifest_deletes(
            obj,
            scope,
            &mut pending_delete_li,
            fence_scope.as_ref(),
            compactor_epoch,
            tracker,
          )
          .await?,
        );
      }
    }
    if stop {
      break;
    }
    let Some(next) = page.next_cursor else { break };
    req.start_after = Some(next);
  }
  deleted_cnt = deleted_cnt.saturating_add(
    flush_manifest_deletes(
      obj,
      scope,
      &mut pending_delete_li,
      fence_scope.as_ref(),
      compactor_epoch,
      tracker,
    )
    .await?,
  );

  if eligible_cnt == 0 {
    tracker.clear_scope(scope);
    return Ok(deleted_cnt);
  }
  tracker.finish_scan(scope, scan_gen);
  Ok(deleted_cnt)
}

/// Borrowed round inputs and timing bounds for [`sweep_periodic_meta_gc_scopes`].
#[derive(Debug, Clone, Copy)]
pub struct MetaGcSweepCtx<'a> {
  /// Scopes discovered in the current GC round.
  pub scope_li: &'a [String],
  /// Loaded Manifest states keyed by scope name.
  pub manifest_state_map: &'a HashMap<Box<str>, LoadedManifestState>,
  /// Scopes whose SST GC step failed and must skip metadata GC this round.
  pub failed_sst_scopes: &'a HashSet<Box<str>>,
  /// Current wall-clock timestamp in milliseconds.
  pub now_ms: u64,
  /// Minimum age in milliseconds before folded edits or history are eligible for deletion.
  pub min_age_ms: u64,
}

/// Runs periodic Compactions history, folded Manifest edit, and sealed WAL segment GC for the
/// scopes and loaded Manifest states produced by [`crate::sweep_discovered_scopes_round`].
pub async fn sweep_periodic_meta_gc_scopes<O: ObjStore + Clone>(
  obj: &O,
  ctx: MetaGcSweepCtx<'_>,
  manifest_tracker: &mut ManifestGcTracker,
) -> CompactResult<Vec<(Box<str>, CompactErr)>> {
  let MetaGcSweepCtx {
    scope_li,
    manifest_state_map,
    failed_sst_scopes,
    now_ms,
    min_age_ms,
  } = ctx;
  manifest_tracker.retain_scopes(scope_li);
  let mut failed_li = Vec::new();
  for scope in scope_li {
    if failed_sst_scopes.contains(scope.as_str()) {
      continue;
    }
    let mut store = CompactionsStore::new(WorkerRetryingObj::new(ObjRef(obj)), scope.as_str());
    if let Err(err) = store.sync_epoch().await {
      failed_li.push((Box::from(scope.as_str()), err));
      continue;
    }
    if let Err(err) = store.sweep_compactions_gc(now_ms, min_age_ms).await {
      failed_li.push((Box::from(scope.as_str()), err));
      continue;
    }
    let Some(loaded) = manifest_state_map.get(scope.as_str()) else {
      manifest_tracker.clear_scope(scope.as_str());
      continue;
    };
    if let Err(err) = sweep_manifest_edits_loaded(
      obj,
      scope.as_str(),
      loaded,
      now_ms,
      min_age_ms,
      manifest_tracker,
    )
    .await
    {
      failed_li.push((Box::from(scope.as_str()), err));
      continue;
    }
    if let Err(err) = sweep_wal_segments_with_state(obj, scope.as_str(), loaded).await {
      failed_li.push((Box::from(scope.as_str()), err));
    }
  }
  Ok(failed_li)
}
