//! Multipart upload part storage quota preflight and in-flight byte reservation.

use anydb_obj_s3::key::mp_part_range;
use anydb_spi_kv::{CdcSource, KeyRange, KvStore};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_tenant::AuthSession;
use anydb_tenant::ResourceRecord;

use crate::{
  auth::check_gate_fresh_synced,
  bucket_cfg::BucketVersioningState,
  error::{S3ErrCode, S3Error, S3Result},
  meta::{MultipartPartRecord, S3Store},
  pack_ops::next_scan_cursor,
  usage_quota::{QuotaReservation, QuotaScopeKey, S3QuotaLeaseSpi, S3UsageSink},
};

/// Quota reservation inputs for `UploadPart` and `UploadPartCopy`.
pub(crate) struct PartQuotaReq<'a> {
  pub session: &'a AuthSession,
  pub res: &'a ResourceRecord,
  pub key: &'a str,
  pub upload_id: u64,
  pub part_number: u32,
  pub new_part_size: u64,
}

async fn sum_upload_parts_excluding<B: KvStore>(
  kv: &B,
  bucket_id: u64,
  upload_id: u64,
  exclude_part_number: u32,
) -> S3Result<u64> {
  let (mut cursor, end) = mp_part_range(bucket_id, upload_id);
  let mut total = 0u64;
  while cursor < end {
    let pairs = kv
      .scan(&KeyRange::forward(cursor, end.clone(), 256), None, None)
      .await?;
    let next_cursor = next_scan_cursor(&pairs, 256);
    for pair in pairs {
      let part: MultipartPartRecord = icode::decode(&pair.val)
        .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt MultipartPartRecord"))?;
      if part.part_number != exclude_part_number {
        total = total.checked_add(part.size_byte).ok_or_else(|| {
          S3Error::new(
            S3ErrCode::QuotaExceeded,
            "multipart upload size exceeds bucket quota",
          )
        })?;
      }
    }
    let Some(next) = next_cursor else {
      break;
    };
    cursor = next;
  }
  Ok(total)
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  /// Reserves logical byte capacity for an in-flight multipart part without
  /// inflating `committed_objs` prior to `CompleteMultipartUpload`.
  pub(crate) async fn reserve_part_write_quota(
    &self,
    req: PartQuotaReq<'_>,
  ) -> S3Result<Option<QuotaReservation<L>>> {
    let gate = check_gate_fresh_synced(&self.plane, req.session.tenant_id).await?;
    if gate.quota_exceeded {
      return Err(S3Error::new(
        S3ErrCode::QuotaExceeded,
        "tenant storage quota exceeded",
      ));
    }
    let Some((cfg, cfg_ver)) = self
      .load_quota_cfg_versioned(req.res.resource_id, req.res.incarnation)
      .await?
    else {
      return Ok(None);
    };
    if cfg.max_logical_bytes == 0 {
      return Ok(None);
    }

    let scope_key = QuotaScopeKey {
      tenant_id: req.session.tenant_id,
      bucket_id: req.res.resource_id,
      incarnation: req.res.incarnation,
    };
    if self.quota.sync_cfg_version(scope_key, cfg_ver) {
      log::debug!("cleared stale part-quota cache epoch before seeding");
    }
    let Some((active_cfg, active_ver)) =
      self.ensure_quota_seeded(scope_key, (cfg, cfg_ver)).await?
    else {
      return Ok(None);
    };
    if active_cfg.max_logical_bytes == 0 {
      return Ok(None);
    }

    let prior_parts = sum_upload_parts_excluding(
      self.plane.store(),
      req.res.resource_id,
      req.upload_id,
      req.part_number,
    )
    .await?;
    let upload_total_after = prior_parts.checked_add(req.new_part_size).ok_or_else(|| {
      S3Error::new(
        S3ErrCode::QuotaExceeded,
        "multipart upload size exceeds bucket quota",
      )
    })?;
    if upload_total_after > active_cfg.max_logical_bytes {
      return Err(S3Error::new(
        S3ErrCode::QuotaExceeded,
        "bucket logical byte quota exceeded",
      ));
    }

    let versioning = self.load_bucket_versioning(req.res.resource_id).await?;
    let prev_size = if versioning == BucketVersioningState::Unversioned {
      self
        .load_current_record_only(req.res.resource_id, req.key)
        .await?
        .map_or(0, |cur| cur.size_byte)
    } else {
      0
    };
    let need_bytes = upload_total_after.saturating_sub(prev_size);

    if self.quota.sync_cfg_version(scope_key, active_ver) {
      return Err(S3Error::new(
        S3ErrCode::ServiceUnavailable,
        "bucket quota changed during write",
      ));
    }
    let now_ms = self.quota.lease_spi().now_ms();
    match self
      .quota
      .reserve_write(scope_key, active_cfg, need_bytes, 0, now_ms)
      .await
    {
      Ok(token) => Ok(Some(token)),
      Err(err) if err.code() == S3ErrCode::QuotaExceeded && self.quota.is_uncertain(scope_key) => {
        let Some((recheck, recheck_ver)) = self
          .load_quota_cfg_versioned(req.res.resource_id, req.res.incarnation)
          .await?
        else {
          return Ok(None);
        };
        if self.quota.sync_cfg_version(scope_key, recheck_ver) {
          log::debug!("cleared stale part-quota cache epoch on recheck");
        }
        let Some((recheck_cfg, _)) = self
          .ensure_quota_seeded(scope_key, (recheck, recheck_ver))
          .await?
        else {
          return Ok(None);
        };
        if recheck_cfg.max_logical_bytes == 0 {
          return Ok(None);
        }
        if upload_total_after > recheck_cfg.max_logical_bytes {
          return Err(S3Error::new(
            S3ErrCode::QuotaExceeded,
            "bucket logical byte quota exceeded",
          ));
        }
        self.ensure_uncertain_reconciled(scope_key).await?;
        self
          .quota
          .reserve_write(scope_key, recheck_cfg, need_bytes, 0, now_ms)
          .await
          .map(Some)
      }
      Err(err) => Err(err),
    }
  }
}
