//! Two-phase compactor handover. A reserved ACMP head excludes every concurrent head writer.

use std::collections::BTreeMap;

use anydb_spi_compact::{CompactErr, CompactResult, CompactionJobState};
use anydb_spi_obj::{CodecKind, ObjErr, ObjStore, PutCond, PutMatch};
use anydb_spi_type::Epoch;

use super::{CompactionsStore, map_obj_err};
use crate::codec::{CompactionsRecord, HeadRead, encode_head};

/// Never resume, reuse, or publish output built under an expired authorization.
/// Ordinary jobs with no bound never folded history and can retain their checkpoints.
pub(super) fn check_authorizations(rec: &mut CompactionsRecord, epoch: Epoch) -> CompactResult<()> {
  let mut expired = rec
    .job_ext_li
    .iter_mut()
    .filter(|ext| ext.mvcc_gc.is_some() && ext.mvcc_safe_point(epoch).is_none())
    .peekable();
  if expired.peek().is_none() {
    return Ok(());
  }
  let mut jobs: BTreeMap<_, _> = rec
    .state
    .job_li
    .iter_mut()
    .map(|job| (job.id, job))
    .collect();
  for ext in expired {
    let job = jobs.get_mut(&ext.job_id).ok_or(CompactErr::CorruptFormat)?;
    if matches!(
      job.state,
      CompactionJobState::Committed | CompactionJobState::Failed
    ) {
      continue;
    }
    if job.state == CompactionJobState::Compacted
      || !job.output_sst_li.is_empty()
      || ext.checkpoint.is_some()
      || job.published_manifest_ver.is_some()
    {
      return Err(CompactErr::Unavailable(
        "resolve pending MVCC compaction outputs in their original epoch before takeover".into(),
      ));
    }
    // A worker may already hold the old approval locally, even before reserving an SST.
    if job.state == CompactionJobState::Running {
      job.epoch = Epoch(
        job
          .epoch
          .0
          .checked_add(1)
          .ok_or(CompactErr::CorruptFormat)?,
      );
      job.state = CompactionJobState::Submitted;
      job.worker_id = None;
    }
    ext.mvcc_gc = None;
  }
  Ok(())
}

impl<B: ObjStore> CompactionsStore<B> {
  /// Reserves the verified head before advancing the object fence. After interruption,
  /// only a new explicit request for the same epoch may finish the transition.
  pub async fn advance_epoch(&mut self, epoch: Epoch) -> CompactResult<Epoch> {
    let (mut obj_ver, mut rec, pending) = self.load_head(HeadRead::Advance(epoch)).await?;
    if !pending {
      if epoch.0 == 0 || (rec.state.version > 0 && rec.state.epoch >= epoch) {
        return Err(CompactErr::StaleEpoch {
          expected: Epoch(rec.state.epoch.0.saturating_add(1)),
          actual: epoch,
        });
      }
      check_authorizations(&mut rec, epoch)?;
      rec.state.epoch = epoch;
      rec.state.manifest_fence.compactor_epoch = epoch;
      let payload = encode_head(&rec, true)?;
      let cond = if obj_ver == 0 {
        PutMatch::IfAbsent
      } else {
        PutMatch::IfVersion(obj_ver)
      };
      // PutCond only checks the fence. Losing this CAS cannot fence the winning worker.
      obj_ver = self
        .inner()
        .put(
          &self.head_key()?,
          &payload,
          PutCond::fence(self.fence_scope(), epoch)
            .with_match(cond)
            .with_codec(CodecKind::Raw),
        )
        .await
        .map_err(map_obj_err)?
        .version;
    }
    match self.inner().fence_epoch(self.fence_scope(), epoch).await {
      Ok(next) if next == epoch => {}
      Ok(_) => return Err(CompactErr::CorruptFormat),
      // A lost reply after fencing is recoverable only against this exact reservation.
      Err(ObjErr::StaleEpoch { expected, actual })
        if pending && actual == epoch && expected.0 == epoch.0.saturating_add(1) => {}
      Err(err) => return Err(map_obj_err(err)),
    }
    let old_epoch = self.epoch;
    self.epoch = epoch;
    if let Err(err) = self
      .commit_record_cas(rec.state.version, obj_ver, rec)
      .await
    {
      self.epoch = old_epoch;
      return Err(err);
    }
    Ok(epoch)
  }
}
