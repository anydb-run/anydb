//! Watermark-safe garbage collector protecting snapshots and in-flight compactions.

use anydb_kv_compact_spi::{CompactionsStore, map_obj_err};
use anydb_spi_compact::{CompactResult, CompactionJobState, SstId};
use anydb_spi_obj::{ObjKey, ObjStore};
use ihash::{HashSet, HashSetExt};

use crate::sst::sst_obj_key;

/// Summary produced by one garbage-collection sweep.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct GcReport {
  /// SST IDs removed as unreferenced orphans.
  pub deleted_sst_li: Vec<SstId>,
  /// SST IDs retained because of watermarks, active jobs, or grace period.
  pub kept_cnt: usize,
}

/// Reclaims orphan SST objects strictly respecting `GcWatermark`, explicit pins, and active jobs.
pub struct SafeGc<B> {
  store: CompactionsStore<B>,
}

impl<B: ObjStore> SafeGc<B> {
  /// Creates a safe garbage collector over `store`.
  pub fn new(store: CompactionsStore<B>) -> Self {
    Self { store }
  }

  /// Deletes SSTs present in `candidate_sst_li` that are unreferenced and past grace window.
  ///
  /// Each entry in `candidate_sst_li` is `(sst_id, last_seen_ms)`.
  pub async fn sweep_sst(
    &self,
    candidate_sst_li: &[(SstId, u64)],
    live_sst_li: &[SstId],
    now_ms: u64,
    grace_ms: u64,
  ) -> CompactResult<GcReport> {
    let rec = self.store.load_record().await?;
    let mut protected = HashSet::new();

    for &id in live_sst_li {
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
          for &id in &job.input_sst_li {
            protected.insert(id);
          }
          for &id in &job.output_sst_li {
            protected.insert(id);
          }
        }
        CompactionJobState::Committed => {
          // Protect pre-compaction input SSTs while watermark is uninitialized or pins an older manifest.
          let pinned_by_watermark = job
            .published_manifest_ver
            .is_none_or(|pub_ver| rec.state.watermark.min_manifest_ver < pub_ver);
          if pinned_by_watermark {
            for &id in &job.input_sst_li {
              protected.insert(id);
            }
          }
        }
        CompactionJobState::Failed => {}
      }
    }

    let scope = self.store.scope();
    let mut report = GcReport::default();
    for &(id, last_seen_ms) in candidate_sst_li {
      if protected.contains(&id) || now_ms.saturating_sub(last_seen_ms) < grace_ms {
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
