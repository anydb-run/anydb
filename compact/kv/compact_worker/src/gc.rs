//! Watermark-safe garbage collector protecting snapshots and in-flight compactions.

use core::mem::take;

use anydb_kv_compact_spi::{CompactionsRecord, CompactionsStore, map_obj_err};
use anydb_kv_format::{
  LoadedManifestState, MAX_MANIFEST_LOAD_ATTEMPTS, ManifestLimits, ManifestLoadErr, join_bounded,
  load_manifest_with_edits, manifest_edit_key, manifest_edit_prefix, parse_manifest_edit_seq,
  parse_sst_key_id, scope_shard_id, shard_manifest_key, sst_obj_key, sst_prefix_for_scope,
};
use anydb_spi_compact::{CompactErr, CompactResult, CompactionJobState, SstId};
use anydb_spi_obj::{DeleteCond, ListCursor, ListPage, ListPageReq, ObjErr, ObjKey, ObjStore};
use anydb_spi_type::Epoch;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

pub use crate::gc_tracker::ScopeGcTracker;
use crate::{
  gc_tracker::{PagePrepareCtx, gc_pending_key, load_gc_pending, sync_gc_pending},
  runner::discover_scope_li,
  runner_exec::{ObjRef, WorkerRetryingObj},
};

const LIST_PAGE_LIMIT: usize = 256;
/// Concurrent object delete width shared by SST, Manifest edit, and metadata GC phases.
pub(crate) const DELETE_CONCURRENCY: usize = 16;

/// Authoritative active-manifest snapshot fetched strictly after loading `.compactions`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct LiveSstSnapshot {
  /// SST identifiers currently referenced by the active manifest.
  pub live_sst_li: Vec<SstId>,
  /// Active manifest version (`0` when unversioned).
  pub manifest_ver: u64,
  /// Next unallocated `SstId` in the manifest (`0` falls back to `.compactions` `next_sst_id`).
  pub next_sst_id: u64,
}

/// Summary produced by one garbage-collection sweep.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct GcReport {
  /// SST IDs removed as unreferenced orphans.
  pub deleted_sst_li: Vec<SstId>,
  /// SST IDs retained because of watermarks, active jobs, in-flight cutoffs, or grace period.
  pub kept_cnt: usize,
  /// Number of unreferenced candidates skipped from tracking due to quota saturation.
  pub saturated_cnt: usize,
}

/// Aggregate summary across all scopes discovered during one [`sweep_discovered_scopes_round`] pass.
#[derive(Debug, Default)]
pub struct SweepBatchReport {
  /// Total orphan SST objects deleted across all swept scopes.
  pub deleted_cnt: usize,
  /// Total SST objects inspected and safely retained across swept scopes.
  pub kept_cnt: usize,
  /// Total unreferenced candidates skipped from tracking due to quota saturation.
  pub saturated_cnt: usize,
  /// Total tracked entries evicted from bloated donor scopes for cross-scope fairness.
  pub evicted_cnt: usize,
  /// Number of discovered scopes skipped because no Manifest checkpoint/edits exist yet.
  pub skipped_scope_cnt: usize,
  /// Discovered scopes whose sweep failed without deleting any objects, paired with concrete errors.
  pub failed_scope_li: Vec<(Box<str>, CompactErr)>,
}

/// Reject malformed pages before building a deletion set or advancing a scan.
pub(crate) async fn checked_gc_page(
  obj: &impl ObjStore,
  req: &ListPageReq,
) -> CompactResult<ListPage> {
  let mut page = obj.list_page(req).await.map_err(map_obj_err)?;
  if page.truncated && page.next_cursor.is_none() {
    return Err(CompactErr::Unavailable(
      format!(
        "truncated list_page missing next_cursor for prefix {}",
        req.prefix
      )
      .into(),
    ));
  }
  if !page.valid_for(req) {
    return Err(CompactErr::CorruptFormat);
  }
  if !page.truncated {
    page.next_cursor = None;
  }
  Ok(page)
}

struct SstObjEntry {
  id: SstId,
  version: u64,
  epoch: Epoch,
}

struct LoadedGcManifest {
  live: LiveSstSnapshot,
  manifest_epoch: u64,
  reserved_sst_floor: u64,
  ckpt_sst_li: Vec<SstId>,
  state: LoadedManifestState,
}

/// Per-round GC output sharing the discovered scope list and loaded Manifest states.
pub struct SweepRound {
  /// Aggregated SST sweep report for the round.
  pub batch: SweepBatchReport,
  /// Scopes discovered once for all GC phases in the round.
  pub scope_li: Vec<String>,
  /// Loaded Manifest states keyed by scope for metadata and WAL phases.
  pub manifest_state_map: HashMap<Box<str>, LoadedManifestState>,
}

async fn list_scope_sst_entries_page<O: ObjStore>(
  obj: &O,
  req: &ListPageReq,
) -> CompactResult<(Vec<SstObjEntry>, Option<ListCursor>)> {
  let page = checked_gc_page(obj, req).await?;
  let mut entries = Vec::with_capacity(page.item_li.len());
  for meta in page.item_li {
    if let Ok(id) = parse_sst_key_id(&req.prefix, meta.key.as_str()) {
      entries.push(SstObjEntry {
        id: SstId(id),
        version: meta.version,
        epoch: meta.epoch,
      });
    }
  }
  Ok((entries, page.next_cursor))
}

/// Reconstructs the shard's [`LiveSstSnapshot`] from `shard/<id>/manifest` and incremental
/// `shard/<id>/manifest.edit/*` entries stored in `obj`.
///
/// Returns `Ok(None)` when `scope` is non-numeric or has no Manifest checkpoint/edits yet, and
/// fails closed with [`CompactErr::CorruptFormat`] on sequence gaps or decode failures.
pub async fn load_live_sst_snapshot_from_obj<O: ObjStore>(
  obj: &O,
  scope: &str,
) -> CompactResult<Option<LiveSstSnapshot>> {
  Ok(
    load_live_sst_with_checkpoints(obj, scope, u64::MAX)
      .await?
      .map(|loaded| loaded.live),
  )
}

pub(crate) async fn load_shard_manifest_state<O: ObjStore>(
  obj: &O,
  shard_id: u64,
) -> CompactResult<Option<LoadedManifestState>> {
  let retry_obj = WorkerRetryingObj::new(ObjRef(obj));
  let manifest_key = ObjKey::parse(&shard_manifest_key(shard_id)).map_err(map_obj_err)?;
  for _ in 0..MAX_MANIFEST_LOAD_ATTEMPTS {
    let loaded = read_manifest_candidate(&retry_obj, shard_id, &manifest_key).await?;
    let seq = loaded.as_ref().map_or(0, |s| s.manifest.edit_seq);
    let checkpoint = loaded.as_ref().and_then(|s| s.ckpt_ver);
    // Unfolded edits are contiguous. A missing suffix can look like a complete page.
    if let Some(next) = seq.checked_add(1) {
      let key = ObjKey::parse(&manifest_edit_key(shard_id, next)).map_err(map_obj_err)?;
      if object_version(&retry_obj, &key).await?.is_some() {
        continue;
      }
    }
    // A concurrent checkpoint may have folded and pruned the very edit we probed.
    // Verify its generation last, including the first checkpoint appearing mid-scan.
    if object_version(&retry_obj, &manifest_key).await? == checkpoint {
      return Ok(loaded);
    }
  }
  Err(CompactErr::Unavailable(
    "manifest changed or listing omitted an edit".into(),
  ))
}

async fn object_version(obj: &impl ObjStore, key: &ObjKey) -> CompactResult<Option<u64>> {
  match obj.head(key).await {
    Ok(meta) => Ok(Some(meta.version)),
    Err(ObjErr::NotFound) => Ok(None),
    Err(err) => Err(map_obj_err(err)),
  }
}

async fn read_manifest_candidate(
  obj: &impl ObjStore,
  shard_id: u64,
  manifest_key: &ObjKey,
) -> CompactResult<Option<LoadedManifestState>> {
  let limits = ManifestLimits::default();

  load_manifest_with_edits(
    shard_id,
    limits,
    || async {
      match obj.get(manifest_key).await {
        Ok(raw) => Ok(Some((raw.meta.version, raw.data))),
        Err(ObjErr::NotFound) => Ok(None),
        Err(err) => Err(map_obj_err(err)),
      }
    },
    |after_seq| async move {
      let mut edit_keys: Vec<(u64, ObjKey)> = Vec::new();
      let mut req = ListPageReq {
        prefix: manifest_edit_prefix(shard_id).into_boxed_str(),
        start_after: (after_seq > 0)
          .then(|| ListCursor::new(manifest_edit_key(shard_id, after_seq))),
        limit: LIST_PAGE_LIMIT,
      };
      loop {
        let page = checked_gc_page(obj, &req).await?;
        for meta in page.item_li {
          // Canonical edit keys are fixed-width decimals, ordered by the page check.
          let seq = parse_manifest_edit_seq(&req.prefix, meta.key.as_str())
            .map_err(|_| CompactErr::CorruptFormat)?;
          if seq == 0 {
            return Err(CompactErr::CorruptFormat);
          }
          edit_keys.push((seq, meta.key));
        }
        let Some(next) = page.next_cursor else { break };
        req.start_after = Some(next);
      }
      Ok(edit_keys)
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
    ManifestLoadErr::Format(_) => CompactErr::CorruptFormat,
    ManifestLoadErr::Storage(storage) => storage,
  })
}

async fn load_live_sst_with_checkpoints<O: ObjStore>(
  obj: &O,
  scope: &str,
  now_ms: u64,
) -> CompactResult<Option<LoadedGcManifest>> {
  let Ok(shard_id) = scope_shard_id(scope) else {
    return Ok(None);
  };
  let Some(state) = load_shard_manifest_state(obj, shard_id).await? else {
    return Ok(None);
  };
  let manifest = &state.manifest;

  let mut live_set = HashSet::with_capacity(manifest.sst_li.len());
  let mut live_sst_li = Vec::with_capacity(manifest.sst_li.len());
  for meta in &manifest.sst_li {
    let sid = SstId(meta.sst_id);
    if live_set.insert(sid) {
      live_sst_li.push(sid);
    }
    if let Some((b_shard, b_id)) = meta.backing
      && b_shard == shard_id
    {
      let b_sid = SstId(b_id);
      if live_set.insert(b_sid) {
        live_sst_li.push(b_sid);
      }
    }
  }

  let ckpt_sst_li: Vec<SstId> = manifest
    .active_checkpoint_sst_ids(now_ms)
    .map(SstId)
    .collect();
  let live = LiveSstSnapshot {
    live_sst_li,
    manifest_ver: manifest.edit_seq,
    next_sst_id: manifest.next_sst_id,
  };
  let manifest_epoch = manifest.epoch;
  let reserved_sst_floor = manifest.reserved_sst_floor;
  Ok(Some(LoadedGcManifest {
    live,
    manifest_epoch,
    reserved_sst_floor,
    ckpt_sst_li,
    state,
  }))
}

fn collect_protected_and_cutoff(
  rec: &CompactionsRecord,
  live: &LiveSstSnapshot,
  ckpt_sst_li: &[SstId],
) -> (HashSet<SstId>, u64, HashSet<SstId>) {
  let mut protected = HashSet::new();
  let mut active_or_pinned_jobs = HashSet::new();
  let mut retired_input_li = HashSet::new();

  for &id in &live.live_sst_li {
    protected.insert(id);
  }
  for &id in ckpt_sst_li {
    protected.insert(id);
  }
  for &id in &rec.protected_sst_li {
    protected.insert(id);
  }
  for job in &rec.state.job_li {
    match job.state {
      CompactionJobState::Submitted
      | CompactionJobState::Running
      | CompactionJobState::Compacted => {
        active_or_pinned_jobs.insert(job.id);
        for &id in &job.input_sst_li {
          protected.insert(id);
        }
        for &id in &job.output_sst_li {
          protected.insert(id);
        }
      }
      CompactionJobState::Committed => {
        let pinned_by_watermark = job.published_manifest_ver.is_none_or(|pub_ver| {
          rec.state.watermark.min_manifest_ver < pub_ver
            || (live.manifest_ver > 0 && live.manifest_ver < pub_ver)
        });
        if pinned_by_watermark {
          active_or_pinned_jobs.insert(job.id);
          for &id in &job.input_sst_li {
            protected.insert(id);
          }
          for &id in &job.output_sst_li {
            protected.insert(id);
          }
        } else {
          for &id in &job.input_sst_li {
            retired_input_li.insert(id);
          }
        }
      }
      CompactionJobState::Failed => {}
    }
  }
  for ext in &rec.job_ext_li {
    if active_or_pinned_jobs.contains(&ext.job_id)
      && let Some(ckpt) = &ext.checkpoint
    {
      for &id in &ckpt.flushed_output_sst_li {
        protected.insert(id);
      }
    }
  }

  let safe_sst_cutoff = if live.next_sst_id > 0 {
    live.next_sst_id
  } else {
    rec.next_sst_id
  };
  (protected, safe_sst_cutoff, retired_input_li)
}

async fn delete_versioned_candidates<O: ObjStore>(
  obj: &O,
  scope: &str,
  pending_li: &mut Vec<(SstId, u64)>,
  fence_scope: &str,
  compactor_epoch: Epoch,
  report: &mut GcReport,
) -> CompactResult<Vec<SstId>> {
  let batch = take(pending_li);
  if batch.is_empty() {
    return Ok(Vec::new());
  }
  let outcomes = join_bounded(&batch, DELETE_CONCURRENCY, |item| {
    let (id, version) = *item;
    let key = ObjKey::parse(&sst_obj_key(scope, id.0)).map_err(map_obj_err);
    async move {
      let key = key?;
      let cond = DeleteCond::if_version(version).with_fence(fence_scope, compactor_epoch);
      obj.delete(&key, cond).await.map_err(map_obj_err)
    }
  })
  .await?;
  let mut deleted_li = Vec::with_capacity(batch.len());
  for ((id, _), removed) in batch.iter().zip(outcomes) {
    if removed {
      deleted_li.push(*id);
    } else {
      report.kept_cnt = report.kept_cnt.saturating_add(1);
    }
  }
  Ok(deleted_li)
}

/// Runs one SST GC discovery and sweep round, returning discovered scopes and loaded Manifest
/// states shared by the periodic metadata and WAL GC phases.
pub async fn sweep_discovered_scopes_round<O: ObjStore + Clone>(
  obj: &O,
  now_ms: u64,
  grace_ms: u64,
  tracker: &mut ScopeGcTracker,
) -> CompactResult<SweepRound> {
  let scope_li = discover_scope_li(obj).await?;
  tracker.retain_scopes(&scope_li);
  let evicted_before = tracker.evicted_cnt();
  let mut batch = SweepBatchReport::default();
  let mut manifest_state_map = HashMap::with_capacity(scope_li.len());
  for scope in &scope_li {
    let mut store = CompactionsStore::new(obj.clone(), scope.as_str());
    if let Err(err) = store.sync_epoch().await {
      batch.failed_scope_li.push((Box::from(scope.as_str()), err));
      continue;
    }
    let gc = SafeGc::new(store);
    match gc.sweep_scope_loaded(now_ms, grace_ms, tracker).await {
      Ok(Some((rep, state))) => {
        batch.deleted_cnt = batch.deleted_cnt.saturating_add(rep.deleted_sst_li.len());
        batch.kept_cnt = batch.kept_cnt.saturating_add(rep.kept_cnt);
        batch.saturated_cnt = batch.saturated_cnt.saturating_add(rep.saturated_cnt);
        manifest_state_map.insert(Box::from(scope.as_str()), state);
      }
      Ok(None) => {
        batch.skipped_scope_cnt = batch.skipped_scope_cnt.saturating_add(1);
      }
      Err(err) => {
        batch.failed_scope_li.push((Box::from(scope.as_str()), err));
      }
    }
  }
  batch.evicted_cnt = tracker.evicted_cnt().saturating_sub(evicted_before);
  Ok(SweepRound {
    batch,
    scope_li,
    manifest_state_map,
  })
}

/// Reclaims orphan SST objects strictly respecting `GcWatermark`, explicit pins, active jobs,
/// and non-wall-clock in-flight SST ID cutoffs.
pub struct SafeGc<B> {
  store: CompactionsStore<B>,
}

impl<B: ObjStore> SafeGc<B> {
  /// Creates a safe garbage collector over `store`.
  pub fn new(store: CompactionsStore<B>) -> Self {
    Self { store }
  }

  /// Lists SST objects under `self.store.scope()`, loads `.compactions` strictly before resolving
  /// the shard's Manifest checkpoint/edit log, updates `tracker` for unreferenced candidates, and
  /// deletes orphans whose observed unreferenced age reached `grace_ms`.
  ///
  /// Returns `Ok(None)` when the scope has no Manifest checkpoint/edits yet so non-Manifest scopes
  /// are left untouched.
  pub async fn sweep_scope_if_manifest(
    &self,
    now_ms: u64,
    grace_ms: u64,
    tracker: &mut ScopeGcTracker,
  ) -> CompactResult<Option<GcReport>> {
    Ok(
      self
        .sweep_scope_loaded(now_ms, grace_ms, tracker)
        .await?
        .map(|(report, _)| report),
    )
  }

  async fn sweep_scope_loaded(
    &self,
    now_ms: u64,
    grace_ms: u64,
    tracker: &mut ScopeGcTracker,
  ) -> CompactResult<Option<(GcReport, LoadedManifestState)>> {
    let scope = self.store.scope();
    let retry_obj = WorkerRetryingObj::new(ObjRef(self.store.inner()));
    let retry_store = CompactionsStore::new(retry_obj.clone(), scope)
      .with_shard(self.store.shard())
      .with_epoch(self.store.epoch());
    let mut req = ListPageReq {
      prefix: sst_prefix_for_scope(scope).into_boxed_str(),
      start_after: None,
      limit: LIST_PAGE_LIMIT,
    };
    let (mut page_entries, mut next_cursor) = list_scope_sst_entries_page(&retry_obj, &req).await?;
    let rec = retry_store.load_record().await?;
    // The shared manifest loader already applies its own object retry budget.
    let Some(loaded) = load_live_sst_with_checkpoints(self.store.inner(), scope, now_ms).await?
    else {
      tracker.clear_scope(scope);
      return Ok(None);
    };
    let LoadedGcManifest {
      live,
      manifest_epoch,
      reserved_sst_floor,
      ckpt_sst_li,
      state,
    } = loaded;
    if !tracker.is_hydrated(scope) {
      let persisted = load_gc_pending(&retry_obj, scope).await?;
      tracker.hydrate_scope(scope, persisted);
    }
    let fence_scope = retry_store.fence_scope();
    let compactor_epoch = retry_store.epoch();
    let (mut protected, safe_sst_cutoff, retired_input_li) =
      collect_protected_and_cutoff(&rec, &live, &ckpt_sst_li);
    let scan_gen = tracker.begin_scope_scan();
    let pending_limit = tracker.scope_quota().min(tracker.max_entries()).max(1);
    let round_delete_limit = tracker.max_entries();
    let mut report = GcReport::default();
    let mut pending_delete_li: Vec<(SstId, u64)> = Vec::new();
    let mut scheduled_delete_cnt = 0_usize;
    let mut saw_any = false;
    loop {
      if !page_entries.is_empty() {
        let mut candidate_ids = Vec::with_capacity(page_entries.len());
        let mut version_map = HashMap::with_capacity(page_entries.len());
        for entry in page_entries.drain(..) {
          saw_any = true;
          candidate_ids.push(entry.id);
          version_map.insert(entry.id, entry.version);
          // Protect uncommitted SSTs written by the active (or newer) epoch inside the manifest's
          // active flush reservation window `[reserved_sst_floor .. safe_sst_cutoff)`.
          if entry.id.0 < safe_sst_cutoff
            && reserved_sst_floor > 0
            && entry.id.0 >= reserved_sst_floor
            && entry.epoch.0 > 0
            && entry.epoch.0 >= manifest_epoch
            && !retired_input_li.contains(&entry.id)
          {
            protected.insert(entry.id);
          }
        }
        let (candidate_sst_li, saturated_cnt) = tracker.prepare_page(
          scope,
          &candidate_ids,
          PagePrepareCtx {
            protected: &protected,
            safe_sst_cutoff,
            now_ms,
            scan_gen,
          },
        );
        report.saturated_cnt = report.saturated_cnt.saturating_add(saturated_cnt);
        for (id, last_seen_ms) in candidate_sst_li {
          if id.0 >= safe_sst_cutoff
            || protected.contains(&id)
            || now_ms.saturating_sub(last_seen_ms) < grace_ms
          {
            report.kept_cnt = report.kept_cnt.saturating_add(1);
            continue;
          }
          let Some(version) = version_map.get(&id).copied() else {
            report.kept_cnt = report.kept_cnt.saturating_add(1);
            continue;
          };
          if scheduled_delete_cnt >= round_delete_limit {
            report.kept_cnt = report.kept_cnt.saturating_add(1);
            continue;
          }
          pending_delete_li.push((id, version));
          scheduled_delete_cnt = scheduled_delete_cnt.saturating_add(1);
        }
        if pending_delete_li.len() >= pending_limit {
          let deleted = delete_versioned_candidates(
            &retry_obj,
            scope,
            &mut pending_delete_li,
            fence_scope,
            compactor_epoch,
            &mut report,
          )
          .await?;
          tracker.mark_deleted(scope, &deleted);
          report.deleted_sst_li.extend(deleted);
        }
      }
      let Some(next) = next_cursor else { break };
      req.start_after = Some(next);
      let (entries, cursor) = list_scope_sst_entries_page(&retry_obj, &req).await?;
      page_entries = entries;
      next_cursor = cursor;
    }
    let deleted = delete_versioned_candidates(
      &retry_obj,
      scope,
      &mut pending_delete_li,
      fence_scope,
      compactor_epoch,
      &mut report,
    )
    .await?;
    tracker.mark_deleted(scope, &deleted);
    report.deleted_sst_li.extend(deleted);
    if !saw_any {
      let had_file = tracker.has_persisted_file(scope);
      tracker.clear_scope(scope);
      if had_file {
        let pending_key = gc_pending_key(scope)?;
        let pending_ver = match retry_obj.head(&pending_key).await {
          Ok(meta) => Some(meta.version),
          Err(ObjErr::NotFound) => None,
          Err(err) => return Err(map_obj_err(err)),
        };
        if let Some(version) = pending_ver {
          let _ = retry_obj
            .delete(
              &pending_key,
              DeleteCond::if_version(version).with_fence(fence_scope, compactor_epoch),
            )
            .await
            .map_err(map_obj_err)?;
        }
      }
      return Ok(Some((GcReport::default(), state)));
    }
    tracker.finish_scope_scan(scope, scan_gen);
    sync_gc_pending(&retry_obj, scope, fence_scope, compactor_epoch, tracker).await?;
    Ok(Some((report, state)))
  }
}
