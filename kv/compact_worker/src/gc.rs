//! Watermark-safe garbage collector protecting snapshots and in-flight compactions.

use core::future::Future;

use anydb_kv_compact_spi::{CompactionsStore, map_obj_err};
use anydb_spi_compact::{CompactResult, CompactionJobState, SstId};
use anydb_spi_obj::{ObjKey, ObjStore};
use ihash::{HashSet, HashSetExt};

use crate::sst::sst_obj_key;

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

    let safe_sst_cutoff = if rec.state.version == 0 {
      live.next_sst_id
    } else {
      match (live.next_sst_id, rec.next_sst_id) {
        (0, r) => r,
        (l, 0) => l,
        (l, r) => l.min(r),
      }
    };

    let scope = self.store.scope();
    let mut report = GcReport::default();
    for &(id, last_seen_ms) in candidate_sst_li {
      if id.0 >= safe_sst_cutoff
        || protected.contains(&id)
        || now_ms.saturating_sub(last_seen_ms) < grace_ms
      {
        report.kept_cnt += 1;
        continue;
      }
      let key: ObjKey = sst_obj_key(scope, id)?;
      if self.store.inner().delete(&key).await.map_err(map_obj_err)? {
        report.deleted_sst_li.push(id);
      } else {
        report.kept_cnt += 1;
      }
    }
    Ok(report)
  }
}
