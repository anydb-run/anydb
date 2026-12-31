//! Bounded GC sweep executor, catalog batch prefetching, and concurrent shard deletion.

use core::time::Duration;
use std::time::Instant;

use anydb_spi_obj::{
  DeleteCond, ListCursor, ListPageReq, ObjData, ObjErr, ObjKey, ObjStore, ReadPageReq,
};
use anydb_spi_type::{PoolId, SetId};
use hio_exec::{join_wave, now_instant, try_now_ns};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{
  GcBoundedOutcome, GcPassBudget, GcPassStats, GcSeenTable, OBJ_GC_PREFIX,
  decomm::DecommTopoCache,
  intent::{GcIntent, GcOrigin, delete_if_version_idempotent, persist_intent_if_version},
};
use crate::{
  catalog::{EntryKind, PersistedObjEntry, make_chunk_shard_key, obj_entry_key},
  cluster::PoolCluster,
  error::PoolResult,
  hedged::CONCURRENT_BATCH_MAX,
};

type SetDriveBatch<B> = (Vec<(usize, B)>, bool);

#[inline]
fn duration_elapsed(started_ns: Option<u64>, limit: Duration) -> bool {
  let Some(start) = started_ns else {
    return false;
  };
  let Ok(now) = try_now_ns() else {
    return false;
  };
  let limit_ns = u64::try_from(limit.as_nanos()).unwrap_or(u64::MAX);
  now.saturating_sub(start) >= limit_ns
}

pub(super) enum GcPageRow {
  Data(ObjData),
  Key(ObjKey),
}

fn obj_err_label(err: &ObjErr) -> &'static str {
  match err {
    ObjErr::NotFound => "not_found",
    ObjErr::AlreadyExists => "already_exists",
    ObjErr::VersionConflict { .. } => "version_conflict",
    ObjErr::StaleEpoch { .. } => "stale_epoch",
    ObjErr::InvalidKey => "invalid_key",
    ObjErr::InvalidRange => "invalid_range",
    ObjErr::InvalidArg(_) => "invalid_arg",
    ObjErr::PayloadTooLarge { .. } => "payload_too_large",
    ObjErr::Protocol(_) => "protocol",
    ObjErr::Cancelled => "cancelled",
    ObjErr::Corrupt { .. } => "corrupt",
    ObjErr::ChecksumAlgMismatch { .. } => "checksum_alg_mismatch",
    ObjErr::UnknownChecksumAlg { .. } => "unknown_checksum_alg",
    ObjErr::Io(_) => "io",
    ObjErr::QuorumUnavailable(_) => "quorum_unavailable",
    ObjErr::UnresolvedPrepare(_) => "unresolved_prepare",
    ObjErr::Backend(_) => "backend",
    _ => "other",
  }
}

struct ChunkProgress {
  next_chunk: usize,
  ok_shards_in_chunk: usize,
  drive_cnt: usize,
  blocked: bool,
}

impl ChunkProgress {
  fn new(start_chunk: usize, drive_cnt: usize, all_online: bool) -> Self {
    Self {
      next_chunk: start_chunk,
      ok_shards_in_chunk: 0,
      drive_cnt,
      blocked: !all_online || drive_cnt == 0,
    }
  }

  fn record_ok(&mut self, chunk_idx: usize) {
    if self.blocked {
      return;
    }
    if chunk_idx == self.next_chunk {
      self.ok_shards_in_chunk += 1;
      if self.ok_shards_in_chunk >= self.drive_cnt {
        self.next_chunk += 1;
        self.ok_shards_in_chunk = 0;
      }
    } else {
      self.blocked = true;
    }
  }

  fn record_err(&mut self) {
    self.blocked = true;
  }
}

async fn delete_shard_wave<B: ObjStore>(
  wave_jobs: &[(usize, &B, ObjKey)],
  stats: &mut GcPassStats,
  all_ok: &mut bool,
  progress: &mut ChunkProgress,
) {
  let results = join_wave(
    wave_jobs
      .iter()
      .map(|(_, drv, shard_key)| async move { drv.delete(shard_key, DeleteCond::any()).await }),
    CONCURRENT_BATCH_MAX,
  )
  .await;
  for ((chunk_idx, ..), res) in wave_jobs.iter().zip(results) {
    match res {
      Ok(removed) => {
        if removed {
          stats.deleted_shards += 1;
        }
        progress.record_ok(*chunk_idx);
      }
      Err(ObjErr::NotFound) => {
        progress.record_ok(*chunk_idx);
      }
      Err(err) => {
        *all_ok = false;
        progress.record_err();
        stats.shard_delete_errs += 1;
        if stats.first_err.is_none() {
          stats.first_err = Some(obj_err_label(&err));
        }
      }
    }
  }
}

pub(super) async fn fetch_gc_page<M: ObjStore>(
  meta: &M,
  scan: &ListPageReq,
) -> PoolResult<(Vec<GcPageRow>, bool, Option<ListCursor>)> {
  match meta.read_page(ReadPageReq::Scan(scan)).await {
    Ok(rp) => {
      let truncated = rp.next_cursor.is_some();
      let next_cursor = rp.next_cursor;
      let rows: Vec<GcPageRow> = rp.item_li.into_iter().map(GcPageRow::Data).collect();
      Ok((rows, truncated, next_cursor))
    }
    Err(ObjErr::Protocol(_)) => {
      let page = meta.list_page(scan).await?;
      let truncated = page.truncated;
      let next_cursor = page.next_cursor;
      let rows: Vec<GcPageRow> = page
        .item_li
        .into_iter()
        .map(|item| GcPageRow::Key(item.key))
        .collect();
      Ok((rows, truncated, next_cursor))
    }
    Err(err) => Err(err.into()),
  }
}

fn collect_matured_entry_keys(
  rows: &[GcPageRow],
  seen_at: &GcSeenTable,
  now: Instant,
  gc_grace: Duration,
) -> Vec<ObjKey> {
  // Batch-prefetch live catalog entries to avoid serial N+1 catalog point lookups.
  let mut entry_keys: Vec<ObjKey> = Vec::new();
  let mut seen_entry_keys: HashSet<Box<str>> = HashSet::new();
  for row in rows {
    let GcPageRow::Data(obj) = row else {
      continue;
    };
    let Ok(intent) = GcIntent::decode(&obj.data) else {
      continue;
    };
    if matches!(intent.origin, GcOrigin::Obsolete) && !gc_grace.is_zero() {
      let matured = seen_at
        .get_seen(obj.meta.key.as_str())
        .is_some_and(|t| now.saturating_duration_since(t) >= gc_grace);
      if !matured {
        continue;
      }
    }
    if let Ok(logical) = ObjKey::parse(&intent.key)
      && let Ok(ekey) = obj_entry_key(&logical)
      && seen_entry_keys.insert(ekey.as_str().into())
    {
      entry_keys.push(ekey);
    }
  }
  entry_keys
}

async fn prefetch_catalog_entries<M: ObjStore>(
  meta: &M,
  entry_keys: &[ObjKey],
) -> Option<HashMap<Box<str>, Option<PersistedObjEntry>>> {
  if entry_keys.is_empty() {
    return None;
  }

  let mut cache: HashMap<Box<str>, Option<PersistedObjEntry>> =
    HashMap::with_capacity(entry_keys.len());
  for ek in entry_keys {
    cache.insert(ek.as_str().into(), None);
  }
  match meta.read_page(ReadPageReq::KeyList(entry_keys)).await {
    Ok(obj_rp) => {
      for item in obj_rp.item_li {
        if let Ok(decoded) = PersistedObjEntry::decode(&item.data) {
          cache.insert(item.meta.key.as_str().into(), Some(decoded));
        } else {
          cache.remove(item.meta.key.as_str());
        }
      }
      Some(cache)
    }
    Err(ObjErr::Protocol(_)) => {
      // Backends without catalog batch reads still resolve entries in bounded waves.
      let results = join_wave(
        entry_keys
          .iter()
          .map(|ek| async move { meta.get(ek).await }),
        CONCURRENT_BATCH_MAX,
      )
      .await;
      for (ek, res) in entry_keys.iter().zip(results) {
        match res {
          Ok(obj) => {
            if let Ok(decoded) = PersistedObjEntry::decode(&obj.data) {
              cache.insert(ek.as_str().into(), Some(decoded));
            } else {
              cache.remove(ek.as_str());
            }
          }
          Err(ObjErr::NotFound) => {}
          Err(_) => return None,
        }
      }
      Some(cache)
    }
    Err(_) => None,
  }
}

async fn resolve_fallback_key_rows<M: ObjStore>(
  meta: &M,
  rows: &mut [GcPageRow],
) -> HashMap<Box<str>, ObjErr> {
  // Resolve fallback key-only rows in bounded waves instead of serial point gets.
  let mut fallback_err: HashMap<Box<str>, ObjErr> = HashMap::new();
  let key_rows: Vec<ObjKey> = rows
    .iter()
    .filter_map(|row| match row {
      GcPageRow::Key(key) => Some(key.clone()),
      GcPageRow::Data(_) => None,
    })
    .collect();
  if key_rows.is_empty() {
    return fallback_err;
  }

  let results = join_wave(
    key_rows
      .iter()
      .map(|key| async move { meta.get(key).await }),
    CONCURRENT_BATCH_MAX,
  )
  .await;
  let mut resolved = key_rows.into_iter().zip(results);
  for row in rows {
    if !matches!(row, GcPageRow::Key(_)) {
      continue;
    }
    let Some((key, res)) = resolved.next() else {
      break;
    };
    match res {
      Ok(obj) => *row = GcPageRow::Data(obj),
      Err(err) => {
        fallback_err.insert(key.as_str().into(), err);
      }
    }
  }
  fallback_err
}

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  /// Reclaims eligible obsolete/unpublished EC shard intents up to `limit` using monotonic time.
  pub async fn run_gc_pass(&self, limit: usize) -> PoolResult<GcPassStats> {
    self.run_gc_pass_at(now_instant(), limit).await
  }

  /// Reclaims eligible obsolete/unpublished EC shard intents up to `limit` at monotonic `now`.
  pub async fn run_gc_pass_at(&self, now: Instant, limit: usize) -> PoolResult<GcPassStats> {
    let budget = GcPassBudget {
      max_intents: limit,
      max_deleted_shards: None,
      max_duration: None,
    };
    self
      .run_gc_pass_bounded_at(now, budget)
      .await
      .map(|out| out.stats)
  }

  /// Runs one bounded GC sweep over `sys/pool/gc/` using monotonic time and `budget`.
  pub async fn run_gc_pass_bounded(&self, budget: GcPassBudget) -> PoolResult<GcBoundedOutcome> {
    self.run_gc_pass_bounded_at(now_instant(), budget).await
  }

  /// Promotes up to `budget.max_intents` durable handoffs and executes one bounded GC sweep pass.
  pub async fn run_gc_cycle_bounded(&self, budget: GcPassBudget) -> PoolResult<GcBoundedOutcome> {
    let flushed = self.flush_drop_gc_queue(budget.max_intents).await?;
    let rem = budget.max_intents.saturating_sub(flushed);
    let replayed = if rem > 0 {
      self.replay_pending_gc(rem).await?
    } else {
      0
    };
    let total_replayed = flushed.saturating_add(replayed);
    let mut outcome = self.run_gc_pass_bounded(budget).await?;
    outcome.replayed_handoffs = total_replayed;
    if total_replayed >= budget.max_intents && budget.max_intents > 0 {
      outcome.has_more = true;
    }
    Ok(outcome)
  }

  /// Reclaims eligible obsolete/unpublished intents within `budget` using leader-local monotonic `now`.
  pub async fn run_gc_pass_bounded_at(
    &self,
    now: Instant,
    budget: GcPassBudget,
  ) -> PoolResult<GcBoundedOutcome> {
    if budget.max_intents == 0 {
      return Ok(GcBoundedOutcome {
        has_more: self.has_gc_cursor(),
        ..GcBoundedOutcome::default()
      });
    }
    if budget.max_deleted_shards == Some(0) {
      return Ok(GcBoundedOutcome {
        has_more: self.has_gc_cursor(),
        budget_exhausted: true,
        ..GcBoundedOutcome::default()
      });
    }

    let started_ns = try_now_ns().ok();
    let mut stats = GcPassStats::default();
    let mut attempted_shards = 0_usize;
    let mut budget_exhausted = false;
    // A pending intent may remain at the head indefinitely. Resume a bounded
    // sweep across calls, without persisting progress ahead of a failed pass.
    let (meta, gc_grace, mut cursor, mut active_gen) = {
      let mut st = self.state.borrow_mut();
      let cursor = st.gc_cursor.clone();
      let active_gen = if cursor.is_none() {
        Some(st.gc_seen_at.begin_scan())
      } else {
        st.gc_seen_at.active_gen()
      };
      (st.meta_store.clone(), st.cfg.gc_grace, cursor, active_gen)
    };
    let mut completed_full_scan = false;
    let mut decomm_cache = DecommTopoCache::new();

    while stats.scanned < budget.max_intents && !budget_exhausted {
      if budget
        .max_deleted_shards
        .is_some_and(|cap| attempted_shards >= cap)
        || budget
          .max_duration
          .is_some_and(|dur| duration_elapsed(started_ns, dur))
      {
        budget_exhausted = true;
        break;
      }
      let remaining = budget.max_intents - stats.scanned;
      let resumed = cursor.is_some();
      let mut page_resume_cursor = cursor.clone();
      let scan = ListPageReq {
        prefix: OBJ_GC_PREFIX.into(),
        start_after: cursor.take(),
        limit: remaining.min(ReadPageReq::MAX_ITEM),
      };
      let (mut rows, page_truncated, page_next_cursor) = fetch_gc_page(&meta, &scan).await?;
      if rows.is_empty() {
        // A peer may have reclaimed the entire suffix since our last pass.
        if resumed && stats.scanned == 0 {
          active_gen = Some(self.state.borrow_mut().gc_seen_at.begin_scan());
          continue;
        }
        completed_full_scan = !budget_exhausted;
        break;
      }

      let entry_keys = {
        let st = self.state.borrow();
        collect_matured_entry_keys(&rows, &st.gc_seen_at, now, gc_grace)
      };
      let prefetched_entries = prefetch_catalog_entries(&meta, &entry_keys).await;
      let mut fallback_err = resolve_fallback_key_rows(&meta, &mut rows).await;

      let mut stopped_mid_page = false;
      for row in rows {
        if stats.scanned >= budget.max_intents {
          stopped_mid_page = true;
          break;
        }
        if budget
          .max_deleted_shards
          .is_some_and(|cap| attempted_shards >= cap)
          || budget
            .max_duration
            .is_some_and(|dur| duration_elapsed(started_ns, dur))
        {
          budget_exhausted = true;
          stopped_mid_page = true;
          break;
        }
        // Even an intent concurrently removed after listing consumes one slot.
        stats.scanned += 1;
        let (intent_key, obj) = match row {
          GcPageRow::Data(obj) => (obj.meta.key.clone(), obj),
          GcPageRow::Key(key) => match fallback_err.remove(key.as_str()) {
            Some(ObjErr::NotFound) => {
              self.state.borrow_mut().gc_seen_at.remove(key.as_str());
              page_resume_cursor = Some(ListCursor::new(key.as_str()));
              continue;
            }
            Some(_) => {
              stats.retry_later += 1;
              page_resume_cursor = Some(ListCursor::new(key.as_str()));
              continue;
            }
            _ => match meta.get(&key).await {
              Ok(obj) => (key, obj),
              Err(ObjErr::NotFound) => {
                self.state.borrow_mut().gc_seen_at.remove(key.as_str());
                page_resume_cursor = Some(ListCursor::new(key.as_str()));
                continue;
              }
              Err(_) => {
                stats.retry_later += 1;
                page_resume_cursor = Some(ListCursor::new(key.as_str()));
                continue;
              }
            },
          },
        };
        let item_cursor = ListCursor::new(intent_key.as_str());
        let Ok(intent) = GcIntent::decode(&obj.data) else {
          self
            .state
            .borrow_mut()
            .gc_seen_at
            .remove(intent_key.as_str());
          stats.retry_later += 1;
          page_resume_cursor = Some(item_cursor);
          continue;
        };
        if matches!(intent.origin, GcOrigin::Obsolete) && !gc_grace.is_zero() {
          let elapsed =
            self
              .state
              .borrow_mut()
              .gc_seen_at
              .observe(intent_key.as_str(), now, active_gen);
          if elapsed < gc_grace {
            stats.deferred_grace += 1;
            page_resume_cursor = Some(item_cursor);
            continue;
          }
        }

        let Ok(logical_key) = ObjKey::parse(&intent.key) else {
          stats.retry_later += 1;
          page_resume_cursor = Some(item_cursor);
          continue;
        };
        let latest_entry = if let Some(cached) = prefetched_entries.as_ref().and_then(|map| {
          obj_entry_key(&logical_key)
            .ok()
            .and_then(|ek| map.get(ek.as_str()))
        }) {
          Ok(cached.clone())
        } else {
          self.load_latest_entry(&logical_key).await
        };
        let active = match latest_entry {
          Ok(entry) => entry.is_some_and(|e| {
            e.kind == EntryKind::Live
              && e.loc.pool_id.0 == intent.pool_id
              && e.loc.set_id.0 == intent.set_id
              && e.loc.version == intent.version
          }),
          Err(_) => {
            stats.retry_later += 1;
            page_resume_cursor = Some(item_cursor);
            continue;
          }
        };
        if intent.chunk_cnt == 0 || active {
          delete_if_version_idempotent(&meta, &intent_key, obj.meta.version).await?;
          self
            .state
            .borrow_mut()
            .gc_seen_at
            .remove(intent_key.as_str());
          stats.reclaimed_intents += 1;
          page_resume_cursor = Some(item_cursor);
          continue;
        }
        if self.is_extent_pinned(
          &logical_key,
          PoolId(intent.pool_id),
          SetId(intent.set_id),
          intent.version,
        ) {
          stats.retry_later += 1;
          page_resume_cursor = Some(item_cursor);
          continue;
        }

        let Ok(chunk_cnt) = usize::try_from(intent.chunk_cnt) else {
          stats.retry_later += 1;
          page_resume_cursor = Some(item_cursor);
          continue;
        };

        let set_drives: Option<SetDriveBatch<B>> = {
          let st = self.state.borrow();
          st.pool_idx_map
            .get(&PoolId(intent.pool_id))
            .and_then(|&pidx| {
              let pool = &st.pool_li[pidx];
              pool.set_idx_map.get(&SetId(intent.set_id)).map(|&sidx| {
                let set = &pool.set_li[sidx];
                let mut all_online = true;
                let mut online = Vec::with_capacity(set.drive_li.len());
                for (shard_idx, drv) in set.drive_li.iter().enumerate() {
                  if drv.online {
                    online.push((shard_idx, drv.store.clone()));
                  } else {
                    all_online = false;
                  }
                }
                (online, all_online)
              })
            })
        };

        let Some((online_drives, all_online)) = set_drives else {
          if decomm_cache
            .is_decommissioned_unmounted(self, &meta, PoolId(intent.pool_id))
            .await
          {
            delete_if_version_idempotent(&meta, &intent_key, obj.meta.version).await?;
            self
              .state
              .borrow_mut()
              .gc_seen_at
              .remove(intent_key.as_str());
            stats.reclaimed_intents += 1;
          } else {
            stats.retry_later += 1;
          }
          page_resume_cursor = Some(item_cursor);
          continue;
        };
        let mut all_ok = all_online;
        let start_chunk = usize::try_from(intent.next_chunk_idx)
          .unwrap_or(0)
          .min(chunk_cnt);
        let mut progress = ChunkProgress::new(start_chunk, online_drives.len(), all_online);
        let deleted_before = stats.deleted_shards;

        if !online_drives.is_empty() {
          // Bound queued shard keys and join_wave buffers to CONCURRENT_BATCH_MAX and budget.
          let mut wave_jobs = Vec::with_capacity(CONCURRENT_BATCH_MAX);
          'chunk_loop: for chunk_idx in start_chunk..chunk_cnt {
            for &(shard_idx, ref drv) in &online_drives {
              if budget
                .max_duration
                .is_some_and(|dur| duration_elapsed(started_ns, dur))
              {
                all_ok = false;
                budget_exhausted = true;
                break 'chunk_loop;
              }
              let wave_cap = match budget.max_deleted_shards {
                Some(cap) => {
                  let rem = cap.saturating_sub(attempted_shards);
                  if rem == 0 {
                    all_ok = false;
                    budget_exhausted = true;
                    break 'chunk_loop;
                  }
                  rem.min(CONCURRENT_BATCH_MAX)
                }
                None => CONCURRENT_BATCH_MAX,
              };
              let Ok(shard_key) = make_chunk_shard_key(
                PoolId(intent.pool_id),
                SetId(intent.set_id),
                intent.version,
                chunk_idx,
                &logical_key,
                shard_idx,
              ) else {
                all_ok = false;
                progress.record_err();
                break 'chunk_loop;
              };
              wave_jobs.push((chunk_idx, drv, shard_key));
              if wave_jobs.len() >= wave_cap {
                attempted_shards = attempted_shards.saturating_add(wave_jobs.len());
                delete_shard_wave(&wave_jobs, &mut stats, &mut all_ok, &mut progress).await;
                wave_jobs.clear();
              }
            }
          }
          if !wave_jobs.is_empty() && !budget_exhausted {
            attempted_shards = attempted_shards.saturating_add(wave_jobs.len());
            delete_shard_wave(&wave_jobs, &mut stats, &mut all_ok, &mut progress).await;
          }
        }

        if all_ok {
          let intent_deleted = stats.deleted_shards.saturating_sub(deleted_before);
          let remaining_expected = chunk_cnt
            .saturating_sub(start_chunk)
            .saturating_mul(online_drives.len());
          // In-flight shard writes may land after the client observes failure.
          let needs_confirm = match intent.origin {
            GcOrigin::Unpublished => {
              (start_chunk > 0 && chunk_cnt > 0 && !online_drives.is_empty())
                || (intent_deleted == 0 && remaining_expected > 0)
            }
            GcOrigin::UnpublishedInflight => start_chunk > 0 || intent_deleted < remaining_expected,
            GcOrigin::Obsolete | GcOrigin::UnpublishedConfirmed => false,
          };
          if needs_confirm {
            let confirmed = GcIntent {
              origin: GcOrigin::UnpublishedConfirmed,
              next_chunk_idx: 0,
              ..intent
            };
            let _ =
              persist_intent_if_version(&meta, &intent_key, obj.meta.version, &confirmed).await?;
            stats.retry_later += 1;
          } else {
            delete_if_version_idempotent(&meta, &intent_key, obj.meta.version).await?;
            self
              .state
              .borrow_mut()
              .gc_seen_at
              .remove(intent_key.as_str());
            stats.reclaimed_intents += 1;
          }
        } else {
          if budget_exhausted
            && progress.next_chunk > start_chunk
            && let Ok(next_chunk_idx) = u32::try_from(progress.next_chunk)
          {
            let advanced = GcIntent {
              next_chunk_idx,
              ..intent
            };
            if persist_intent_if_version(&meta, &intent_key, obj.meta.version, &advanced).await? {
              stats.advanced_intents += 1;
            }
          }
          stats.retry_later += 1;
        }
        page_resume_cursor = Some(item_cursor);
        if budget_exhausted {
          stopped_mid_page = true;
          break;
        }
      }

      if stopped_mid_page {
        cursor = page_resume_cursor;
        break;
      }
      if !page_truncated || page_next_cursor.is_none() {
        cursor = None;
        completed_full_scan = !budget_exhausted;
        break;
      }
      cursor = page_next_cursor;
    }

    let has_more =
      cursor.is_some() || stats.retry_later > 0 || stats.deferred_grace > 0 || budget_exhausted;
    {
      let mut st = self.state.borrow_mut();
      st.gc_cursor = cursor;
      if completed_full_scan && let Some(completed_gen) = active_gen {
        st.gc_seen_at.prune_stale(completed_gen);
      }
    }
    Ok(GcBoundedOutcome {
      replayed_handoffs: 0,
      stats,
      has_more,
      budget_exhausted,
    })
  }
}
