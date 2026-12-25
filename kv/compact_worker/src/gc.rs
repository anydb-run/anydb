//! Watermark-safe garbage collector protecting snapshots and in-flight compactions.

use core::future::Future;

use anydb_kv_compact_spi::{CompactionsRecord, CompactionsStore, map_obj_err};
use anydb_kv_format::{
  Manifest, ManifestLimits, apply_version_edit, decode_manifest_with_limits,
  decode_version_edit_with_limits,
};
use anydb_spi_compact::{CompactErr, CompactResult, CompactionJobState, SstId};
use anydb_spi_obj::{ListCursor, ListPageReq, ObjErr, ObjKey, ObjStore};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{runner::discover_scope_li, sst::sst_obj_key};

const DEFAULT_MAX_TRACKED_ORPHANS: usize = 65_536;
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
}

/// Aggregate summary across all scopes discovered during one [`sweep_discovered_scopes`] pass.
#[derive(Debug, Default)]
pub struct SweepBatchReport {
  /// Total orphan SST objects deleted across all swept scopes.
  pub deleted_cnt: usize,
  /// Total SST objects inspected and safely retained across swept scopes.
  pub kept_cnt: usize,
  /// Number of discovered scopes skipped because no Manifest checkpoint/edits exist yet.
  pub skipped_scope_cnt: usize,
  /// Discovered scopes whose sweep failed without deleting any objects, paired with concrete errors.
  pub failed_scope_li: Vec<(Box<str>, CompactErr)>,
}

/// Bounded per-scope tracker recording when unreferenced SST objects were first observed.
///
/// Tracks only unreferenced candidates (not live Manifest SSTs or active compaction inputs/outputs)
/// so an SST that transitions from live to unreferenced always receives the full `grace_ms`.
#[derive(Debug, Clone)]
pub struct ScopeGcTracker {
  max_entries: usize,
  first_seen_by_scope: HashMap<Box<str>, HashMap<SstId, u64>>,
  total_entries: usize,
}

impl Default for ScopeGcTracker {
  fn default() -> Self {
    Self::new(DEFAULT_MAX_TRACKED_ORPHANS)
  }
}

impl ScopeGcTracker {
  /// Creates an orphan tracker retaining at most `max_entries` `(scope, SstId)` timestamps.
  #[must_use]
  pub fn new(max_entries: usize) -> Self {
    Self {
      max_entries,
      first_seen_by_scope: HashMap::new(),
      total_entries: 0,
    }
  }

  /// Returns the current number of tracked unreferenced `(scope, SstId)` timestamps.
  #[must_use]
  pub fn tracked_cnt(&self) -> usize {
    self.total_entries
  }

  /// Drops tracked state for scopes absent from `active_scopes`.
  pub fn retain_scopes(&mut self, active_scopes: &[String]) {
    let active: HashSet<&str> = active_scopes.iter().map(String::as_str).collect();
    let mut removed = 0_usize;
    self.first_seen_by_scope.retain(|scope, map| {
      if active.contains(scope.as_ref()) {
        true
      } else {
        removed = removed.saturating_add(map.len());
        false
      }
    });
    self.total_entries = self.total_entries.saturating_sub(removed);
  }

  fn clear_scope(&mut self, scope: &str) {
    if let Some(removed) = self.first_seen_by_scope.remove(scope) {
      self.total_entries = self.total_entries.saturating_sub(removed.len());
    }
  }

  fn prepare_candidates(
    &mut self,
    scope: &str,
    candidate_ids: &[SstId],
    protected: &HashSet<SstId>,
    safe_sst_cutoff: u64,
    now_ms: u64,
  ) -> Vec<(SstId, u64)> {
    let mut present_set = HashSet::with_capacity(candidate_ids.len());
    for &id in candidate_ids {
      present_set.insert(id);
    }

    if let Some(scope_map) = self.first_seen_by_scope.get_mut(scope) {
      let mut pruned = 0_usize;
      scope_map.retain(|id, _| {
        let keep = present_set.contains(id) && id.0 < safe_sst_cutoff && !protected.contains(id);
        if !keep {
          pruned = pruned.saturating_add(1);
        }
        keep
      });
      self.total_entries = self.total_entries.saturating_sub(pruned);
    }

    let mut out = Vec::with_capacity(candidate_ids.len());
    for &id in candidate_ids {
      if id.0 >= safe_sst_cutoff || protected.contains(&id) {
        out.push((id, now_ms));
        continue;
      }
      if let Some(first_seen) = self
        .first_seen_by_scope
        .get(scope)
        .and_then(|map| map.get(&id).copied())
      {
        out.push((id, first_seen));
        continue;
      }
      if self.total_entries < self.max_entries {
        if !self.first_seen_by_scope.contains_key(scope) {
          self
            .first_seen_by_scope
            .insert(Box::from(scope), HashMap::new());
        }
        if let Some(scope_map) = self.first_seen_by_scope.get_mut(scope) {
          scope_map.insert(id, now_ms);
          self.total_entries = self.total_entries.saturating_add(1);
        }
      }
      out.push((id, now_ms));
    }

    if self
      .first_seen_by_scope
      .get(scope)
      .is_some_and(HashMap::is_empty)
    {
      self.first_seen_by_scope.remove(scope);
    }
    out
  }

  fn mark_deleted(&mut self, scope: &str, deleted_li: &[SstId]) {
    let Some(scope_map) = self.first_seen_by_scope.get_mut(scope) else {
      return;
    };
    for id in deleted_li {
      if scope_map.remove(id).is_some() {
        self.total_entries = self.total_entries.saturating_sub(1);
      }
    }
    if scope_map.is_empty() {
      self.first_seen_by_scope.remove(scope);
    }
  }
}

fn scope_segment(scope: &str) -> &str {
  scope
    .strip_prefix("shard/")
    .or_else(|| scope.strip_prefix("shard:"))
    .unwrap_or(scope)
}

fn scope_shard_id(scope: &str) -> Option<u64> {
  let seg = scope_segment(scope);
  if seg.is_empty() || !seg.bytes().all(|b| b.is_ascii_digit()) {
    return None;
  }
  if seg != "0" && seg.starts_with('0') {
    return None;
  }
  seg.parse::<u64>().ok()
}

fn parse_sst_key_id(prefix: &str, key: &str) -> Option<SstId> {
  let suffix = key.strip_prefix(prefix)?;
  if suffix.len() != 20 || !suffix.bytes().all(|b| b.is_ascii_digit()) {
    return None;
  }
  suffix.parse::<u64>().ok().map(SstId)
}

fn manifest_edit_prefix(shard_id: u64) -> String {
  format!("shard/{shard_id}/manifest.edit/")
}

fn manifest_edit_key_str(shard_id: u64, seq: u64) -> String {
  format!("shard/{shard_id}/manifest.edit/{seq:020}")
}

fn parse_manifest_edit_seq(prefix: &str, key: &str) -> CompactResult<u64> {
  let suffix = key.strip_prefix(prefix).ok_or(CompactErr::CorruptFormat)?;
  if suffix.len() != 20 || !suffix.bytes().all(|b| b.is_ascii_digit()) {
    return Err(CompactErr::CorruptFormat);
  }
  suffix.parse::<u64>().map_err(|_| CompactErr::CorruptFormat)
}

async fn list_scope_sst_ids<O: ObjStore>(obj: &O, scope: &str) -> CompactResult<Vec<SstId>> {
  let seg = scope_segment(scope);
  let prefix = format!("shard/{seg}/sst/");
  let mut cursor: Option<ListCursor> = None;
  let mut ids = Vec::new();
  loop {
    let page = obj
      .list_page(&ListPageReq {
        prefix: Box::from(prefix.as_str()),
        start_after: cursor.clone(),
        limit: LIST_PAGE_LIMIT,
      })
      .await
      .map_err(map_obj_err)?;
    for meta in &page.item_li {
      if let Some(id) = parse_sst_key_id(&prefix, meta.key.as_str()) {
        ids.push(id);
      }
    }
    match page.next_cursor {
      Some(next) => cursor = Some(next),
      None => break,
    }
  }
  Ok(ids)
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
  let Some(shard_id) = scope_shard_id(scope) else {
    return Ok(None);
  };
  let manifest_key = ObjKey::parse(&format!("shard/{shard_id}/manifest")).map_err(map_obj_err)?;
  let limits = ManifestLimits::default();

  let (mut manifest, has_checkpoint) = match obj.get(&manifest_key).await {
    Ok(raw) => {
      let decoded =
        decode_manifest_with_limits(&raw.data, limits).map_err(|_| CompactErr::CorruptFormat)?;
      if decoded.shard_id != shard_id {
        return Err(CompactErr::CorruptFormat);
      }
      (decoded, true)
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
      false,
    ),
    Err(err) => return Err(map_obj_err(err)),
  };

  let edit_prefix = manifest_edit_prefix(shard_id);
  let mut edit_keys: Vec<(u64, ObjKey)> = Vec::new();
  let mut cursor: Option<ListCursor> = if has_checkpoint && manifest.edit_seq > 0 {
    Some(ListCursor::new(manifest_edit_key_str(
      shard_id,
      manifest.edit_seq,
    )))
  } else {
    None
  };
  loop {
    let page = obj
      .list_page(&ListPageReq {
        prefix: Box::from(edit_prefix.as_str()),
        start_after: cursor.clone(),
        limit: LIST_PAGE_LIMIT,
      })
      .await
      .map_err(map_obj_err)?;
    for meta in page.item_li {
      let seq = parse_manifest_edit_seq(&edit_prefix, meta.key.as_str())?;
      if seq == 0 {
        return Err(CompactErr::CorruptFormat);
      }
      edit_keys.push((seq, meta.key));
    }
    match page.next_cursor {
      Some(next) => cursor = Some(next),
      None => break,
    }
  }

  if !has_checkpoint && edit_keys.is_empty() {
    return Ok(None);
  }

  edit_keys.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.as_str().cmp(b.1.as_str())));
  for (seq, key) in edit_keys {
    if seq <= manifest.edit_seq {
      continue;
    }
    let expected = manifest
      .edit_seq
      .checked_add(1)
      .ok_or(CompactErr::CorruptFormat)?;
    if seq != expected {
      return Err(CompactErr::CorruptFormat);
    }
    let raw = obj.get(&key).await.map_err(map_obj_err)?;
    let edit =
      decode_version_edit_with_limits(&raw.data, limits).map_err(|_| CompactErr::CorruptFormat)?;
    apply_version_edit(&mut manifest, &edit, limits).map_err(|_| CompactErr::CorruptFormat)?;
  }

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

  Ok(Some(LiveSstSnapshot {
    live_sst_li,
    manifest_ver: manifest.edit_seq,
    next_sst_id: manifest.next_sst_id,
  }))
}

fn collect_protected_and_cutoff(
  rec: &CompactionsRecord,
  live: &LiveSstSnapshot,
) -> (HashSet<SstId>, u64) {
  let mut protected = HashSet::new();
  let mut active_or_pinned_jobs = HashSet::new();

  for &id in &live.live_sst_li {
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
        // Protect pre-compaction inputs and newly committed outputs while watermark is unset/behind
        // or while the manifest view lags behind this job's published version.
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

  let safe_sst_cutoff = if rec.state.version == 0 || rec.next_sst_id <= 1 {
    // `.compactions` defaults `next_sst_id` to `1` until a job reserves or records an SST ID,
    // so watermark-only metadata must defer to `live.next_sst_id`.
    if live.next_sst_id > 0 {
      live.next_sst_id
    } else {
      rec.next_sst_id
    }
  } else {
    match (live.next_sst_id, rec.next_sst_id) {
      (0, r) => r,
      (l, r) => l.min(r),
    }
  };
  (protected, safe_sst_cutoff)
}

struct SweepPolicy<'a> {
  protected: &'a HashSet<SstId>,
  safe_sst_cutoff: u64,
  now_ms: u64,
  grace_ms: u64,
}

async fn delete_unprotected_candidates<O: ObjStore>(
  obj: &O,
  scope: &str,
  candidate_sst_li: &[(SstId, u64)],
  policy: &SweepPolicy<'_>,
) -> CompactResult<GcReport> {
  let mut report = GcReport::default();
  for &(id, last_seen_ms) in candidate_sst_li {
    if id.0 >= policy.safe_sst_cutoff
      || policy.protected.contains(&id)
      || policy.now_ms.saturating_sub(last_seen_ms) < policy.grace_ms
    {
      report.kept_cnt += 1;
      continue;
    }
    let key: ObjKey = sst_obj_key(scope, id)?;
    if obj.delete(&key).await.map_err(map_obj_err)? {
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
  let mut batch = SweepBatchReport::default();
  for scope in scopes {
    let gc = SafeGc::new(CompactionsStore::new(obj.clone(), scope.as_str()));
    match gc.sweep_scope_if_manifest(now_ms, grace_ms, tracker).await {
      Ok(Some(rep)) => {
        batch.deleted_cnt = batch.deleted_cnt.saturating_add(rep.deleted_sst_li.len());
        batch.kept_cnt = batch.kept_cnt.saturating_add(rep.kept_cnt);
      }
      Ok(None) => {
        batch.skipped_scope_cnt = batch.skipped_scope_cnt.saturating_add(1);
      }
      Err(err) => {
        batch.failed_scope_li.push((Box::from(scope.as_str()), err));
      }
    }
  }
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
    let rec = self.store.load_record().await?;
    let live = load_live_sst().await?;
    let (protected, safe_sst_cutoff) = collect_protected_and_cutoff(&rec, &live);
    delete_unprotected_candidates(
      self.store.inner(),
      self.store.scope(),
      candidate_sst_li,
      &SweepPolicy {
        protected: &protected,
        safe_sst_cutoff,
        now_ms,
        grace_ms,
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
    let candidate_ids = list_scope_sst_ids(self.store.inner(), scope).await?;
    let rec = self.store.load_record().await?;
    let Some(live) = load_live_sst_snapshot_from_obj(self.store.inner(), scope).await? else {
      tracker.clear_scope(scope);
      return Ok(None);
    };
    if candidate_ids.is_empty() {
      tracker.clear_scope(scope);
      return Ok(Some(GcReport::default()));
    }
    let (protected, safe_sst_cutoff) = collect_protected_and_cutoff(&rec, &live);
    let candidate_sst_li =
      tracker.prepare_candidates(scope, &candidate_ids, &protected, safe_sst_cutoff, now_ms);
    let report = delete_unprotected_candidates(
      self.store.inner(),
      scope,
      &candidate_sst_li,
      &SweepPolicy {
        protected: &protected,
        safe_sst_cutoff,
        now_ms,
        grace_ms,
      },
    )
    .await?;
    tracker.mark_deleted(scope, &report.deleted_sst_li);
    Ok(Some(report))
  }
}
