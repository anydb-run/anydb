//! Watermark-safe garbage collector protecting snapshots and in-flight compactions.

use core::future::Future;

use anydb_kv_compact_spi::{CompactionsRecord, CompactionsStore, map_obj_err};
use anydb_kv_format::{
  LoadedManifestState, ManifestLimits, ManifestLoadErr, load_manifest_with_edits,
  manifest_edit_key, manifest_edit_prefix, parse_manifest_edit_seq, parse_sst_key_id,
  scope_shard_id, shard_manifest_key, sst_obj_key, sst_prefix_for_scope,
};
use anydb_spi_compact::{CompactErr, CompactResult, CompactionJobState, SstId};
use anydb_spi_obj::{DeleteCond, ListCursor, ListPageReq, ObjErr, ObjKey, ObjStore};
use anydb_spi_type::Epoch;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

pub use crate::gc_tracker::ScopeGcTracker;
use crate::{
  gc_tracker::{gc_pending_key, load_gc_pending, sync_gc_pending},
  runner::discover_scope_li,
  runner_exec::{ObjRef, WorkerRetryingObj},
};

const LIST_PAGE_LIMIT: usize = 256;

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

/// Aggregate summary across all scopes discovered during one [`sweep_discovered_scopes`] pass.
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

pub(crate) fn next_list_cursor(
  truncated: bool,
  next_cursor: Option<ListCursor>,
  prefix: &str,
) -> CompactResult<Option<ListCursor>> {
  if !truncated {
    return Ok(None);
  }
  match next_cursor {
    Some(next) => Ok(Some(next)),
    None => Err(CompactErr::Unavailable(Box::from(format!(
      "truncated list_page missing next_cursor for prefix {prefix}"
    )))),
  }
}

async fn list_scope_sst_entries<O: ObjStore>(
  obj: &O,
  scope: &str,
) -> CompactResult<Vec<(SstId, u64)>> {
  let retry_obj = WorkerRetryingObj::new(ObjRef(obj));
  let prefix = sst_prefix_for_scope(scope);
  let mut cursor: Option<ListCursor> = None;
  let mut entries = Vec::new();
  loop {
    let page = retry_obj
      .list_page(&ListPageReq {
        prefix: Box::from(prefix.as_str()),
        start_after: cursor.take(),
        limit: LIST_PAGE_LIMIT,
      })
      .await
      .map_err(map_obj_err)?;
    for meta in &page.item_li {
      if let Ok(id) = parse_sst_key_id(&prefix, meta.key.as_str()) {
        entries.push((SstId(id), meta.version));
      }
    }
    match next_list_cursor(page.truncated, page.next_cursor, &prefix)? {
      Some(next) => cursor = Some(next),
      None => break,
    }
  }
  Ok(entries)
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
      .map(|(snap, _)| snap),
  )
}

pub(crate) async fn load_shard_manifest_state<O: ObjStore>(
  obj: &O,
  shard_id: u64,
) -> CompactResult<Option<LoadedManifestState>> {
  let retry_obj = WorkerRetryingObj::new(ObjRef(obj));
  let manifest_key = ObjKey::parse(&shard_manifest_key(shard_id)).map_err(map_obj_err)?;
  let edit_prefix = manifest_edit_prefix(shard_id);
  let limits = ManifestLimits::default();

  load_manifest_with_edits(
    shard_id,
    limits,
    || async {
      match retry_obj.get(&manifest_key).await {
        Ok(raw) => Ok(Some((raw.meta.version, raw.data))),
        Err(ObjErr::NotFound) => Ok(None),
        Err(err) => Err(map_obj_err(err)),
      }
    },
    |after_seq| {
      let edit_prefix_c = edit_prefix.clone();
      let retry_c = retry_obj.clone();
      async move {
        let mut edit_keys: Vec<(u64, ObjKey)> = Vec::new();
        let mut cursor: Option<ListCursor> = if after_seq > 0 {
          Some(ListCursor::new(manifest_edit_key(shard_id, after_seq)))
        } else {
          None
        };
        loop {
          let page = retry_c
            .list_page(&ListPageReq {
              prefix: Box::from(edit_prefix_c.as_str()),
              start_after: cursor.take(),
              limit: LIST_PAGE_LIMIT,
            })
            .await
            .map_err(map_obj_err)?;
          for meta in page.item_li {
            let seq = parse_manifest_edit_seq(&edit_prefix_c, meta.key.as_str())
              .map_err(|_| CompactErr::CorruptFormat)?;
            edit_keys.push((seq, meta.key));
          }
          match next_list_cursor(page.truncated, page.next_cursor, &edit_prefix_c)? {
            Some(next) => cursor = Some(next),
            None => break,
          }
        }
        Ok(edit_keys)
      }
    },
    |key| {
      let retry_c = retry_obj.clone();
      let key = key.clone();
      async move {
        match retry_c.get(&key).await {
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
) -> CompactResult<Option<(LiveSstSnapshot, Vec<SstId>)>> {
  let Ok(shard_id) = scope_shard_id(scope) else {
    return Ok(None);
  };
  let Some(state) = load_shard_manifest_state(obj, shard_id).await? else {
    return Ok(None);
  };
  let manifest = state.manifest;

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
  Ok(Some((
    LiveSstSnapshot {
      live_sst_li,
      manifest_ver: manifest.edit_seq,
      next_sst_id: manifest.next_sst_id,
    },
    ckpt_sst_li,
  )))
}

fn collect_protected_and_cutoff(
  rec: &CompactionsRecord,
  live: &LiveSstSnapshot,
  ckpt_sst_li: &[SstId],
) -> (HashSet<SstId>, u64) {
  let mut protected = HashSet::new();
  let mut active_or_pinned_jobs = HashSet::new();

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
  (protected, safe_sst_cutoff)
}

struct SweepPolicy<'a> {
  protected: &'a HashSet<SstId>,
  safe_sst_cutoff: u64,
  now_ms: u64,
  grace_ms: u64,
  fence_scope: &'a str,
  compactor_epoch: Epoch,
  version_map: Option<&'a HashMap<SstId, u64>>,
}

async fn delete_unprotected_candidates<O: ObjStore>(
  obj: &O,
  scope: &str,
  candidate_sst_li: &[(SstId, u64)],
  policy: &SweepPolicy<'_>,
) -> CompactResult<GcReport> {
  let retry_obj = WorkerRetryingObj::new(ObjRef(obj));
  let mut report = GcReport::default();
  for &(id, last_seen_ms) in candidate_sst_li {
    if id.0 >= policy.safe_sst_cutoff
      || policy.protected.contains(&id)
      || policy.now_ms.saturating_sub(last_seen_ms) < policy.grace_ms
    {
      report.kept_cnt += 1;
      continue;
    }
    let key = ObjKey::parse(&sst_obj_key(scope, id.0)).map_err(map_obj_err)?;
    let cond = match policy.version_map.and_then(|m| m.get(&id).copied()) {
      Some(ver) => {
        DeleteCond::if_version(ver).with_fence(policy.fence_scope, policy.compactor_epoch)
      }
      None => DeleteCond::fence(policy.fence_scope, policy.compactor_epoch),
    };
    if retry_obj.delete(&key, cond).await.map_err(map_obj_err)? {
      report.deleted_sst_li.push(id);
    } else {
      report.kept_cnt += 1;
    }
  }
  Ok(report)
}

/// Discovers active compaction scopes from `obj` and runs [`SafeGc::sweep_scope_if_manifest`]
/// over each scope, preserving scopes without Manifest metadata and isolating per-scope errors.
pub async fn sweep_discovered_scopes<O: ObjStore + Clone>(
  obj: &O,
  now_ms: u64,
  grace_ms: u64,
  tracker: &mut ScopeGcTracker,
) -> CompactResult<SweepBatchReport> {
  let scopes = discover_scope_li(obj).await?;
  tracker.retain_scopes(&scopes);
  let evicted_before = tracker.evicted_cnt();
  let mut batch = SweepBatchReport::default();
  for scope in scopes {
    let gc = SafeGc::new(CompactionsStore::new(obj.clone(), scope.as_str()));
    match gc.sweep_scope_if_manifest(now_ms, grace_ms, tracker).await {
      Ok(Some(rep)) => {
        batch.deleted_cnt = batch.deleted_cnt.saturating_add(rep.deleted_sst_li.len());
        batch.kept_cnt = batch.kept_cnt.saturating_add(rep.kept_cnt);
        batch.saturated_cnt = batch.saturated_cnt.saturating_add(rep.saturated_cnt);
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
  Ok(batch)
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

  /// Deletes SSTs present in `candidate_sst_li` that are unreferenced, below the in-flight SST
  /// cutoff, and past the grace window.
  ///
  /// Strictly loads `.compactions` state before invoking `load_live_sst` to prevent inverted
  /// Manifest-before-coordination TOCTOU races.
  ///
  /// Each entry in `candidate_sst_li` is `(sst_id, last_seen_ms)`.
  pub async fn sweep_sst<F, Fut>(
    &self,
    candidate_sst_li: &[(SstId, u64)],
    load_live_sst: F,
    now_ms: u64,
    grace_ms: u64,
  ) -> CompactResult<GcReport>
  where
    F: FnOnce() -> Fut,
    Fut: Future<Output = CompactResult<LiveSstSnapshot>>,
  {
    let retry_obj = WorkerRetryingObj::new(ObjRef(self.store.inner()));
    let retry_store = CompactionsStore::new(retry_obj.clone(), self.store.scope())
      .with_shard(self.store.shard())
      .with_epoch(self.store.epoch());
    let rec = retry_store.load_record().await?;
    let live = load_live_sst().await?;
    let (protected, safe_sst_cutoff) = collect_protected_and_cutoff(&rec, &live, &[]);
    delete_unprotected_candidates(
      &retry_obj,
      self.store.scope(),
      candidate_sst_li,
      &SweepPolicy {
        protected: &protected,
        safe_sst_cutoff,
        now_ms,
        grace_ms,
        fence_scope: retry_store.fence_scope(),
        compactor_epoch: retry_store.epoch(),
        version_map: None,
      },
    )
    .await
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
    let scope = self.store.scope();
    let retry_obj = WorkerRetryingObj::new(ObjRef(self.store.inner()));
    let retry_store = CompactionsStore::new(retry_obj.clone(), scope)
      .with_shard(self.store.shard())
      .with_epoch(self.store.epoch());
    let candidate_entries = list_scope_sst_entries(&retry_obj, scope).await?;
    let mut candidate_ids = Vec::with_capacity(candidate_entries.len());
    let mut version_map = HashMap::with_capacity(candidate_entries.len());
    for (id, ver) in candidate_entries {
      candidate_ids.push(id);
      version_map.insert(id, ver);
    }
    let rec = retry_store.load_record().await?;
    let Some((live, ckpt_sst_li)) =
      load_live_sst_with_checkpoints(&retry_obj, scope, now_ms).await?
    else {
      tracker.clear_scope(scope);
      return Ok(None);
    };
    if !tracker.is_hydrated(scope) {
      let persisted = load_gc_pending(&retry_obj, scope).await?;
      tracker.hydrate_scope(scope, persisted);
    }
    let fence_scope = retry_store.fence_scope();
    let compactor_epoch = retry_store.epoch();
    if candidate_ids.is_empty() {
      let had_file = tracker.has_persisted_file(scope);
      tracker.clear_scope(scope);
      if had_file {
        let _ = retry_obj
          .delete(
            &gc_pending_key(scope)?,
            DeleteCond::fence(fence_scope, compactor_epoch),
          )
          .await
          .map_err(map_obj_err)?;
      }
      return Ok(Some(GcReport::default()));
    }
    let (protected, safe_sst_cutoff) = collect_protected_and_cutoff(&rec, &live, &ckpt_sst_li);
    let (candidate_sst_li, saturated_cnt) =
      tracker.prepare_candidates(scope, &candidate_ids, &protected, safe_sst_cutoff, now_ms);
    let mut report = delete_unprotected_candidates(
      &retry_obj,
      scope,
      &candidate_sst_li,
      &SweepPolicy {
        protected: &protected,
        safe_sst_cutoff,
        now_ms,
        grace_ms,
        fence_scope,
        compactor_epoch,
        version_map: Some(&version_map),
      },
    )
    .await?;
    report.saturated_cnt = saturated_cnt;
    tracker.mark_deleted(scope, &report.deleted_sst_li);
    sync_gc_pending(&retry_obj, scope, tracker).await?;
    Ok(Some(report))
  }
}
