//! Multipart upload part storage quota preflight and in-flight byte reservation.

use anydb_obj_s3::key::mp_part_range;
use anydb_spi_kv::{CdcSource, KeyRange, KeyVersion, KvStore, KvTxn, ShardFence};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_tenant::AuthSession;
use anydb_tenant::ResourceRecord;
use icode::{Decode, Encode};

use crate::{
  auth::check_gate_fresh_synced,
  bucket_cfg::{BucketVersioningState, CFG_PENDING_MP_BYTES, CFG_VERSIONING},
  error::{S3ErrCode, S3Error, S3Result},
  meta::{
    MultipartPartRecord, S3Store, VersionListEntry, bucket_cfg_key, decode_cfg_exact,
    decode_version_list_key, push_unique_fence, version_list_bucket_range,
    version_list_object_range,
  },
  pack_ops::next_scan_cursor,
  usage_quota::{QuotaReservation, QuotaScopeKey, S3QuotaLeaseSpi, S3UsageSink, apply_signed},
};

/// Persisted bucket-level uncommitted multipart part byte counter under `CFG_PENDING_MP_BYTES`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Encode, Decode)]
pub(crate) struct PendingMpBytesRecord {
  pub pending_bytes: u64,
}

/// Quota reservation inputs for `UploadPart` and `UploadPartCopy`.
pub(crate) struct PartQuotaReq<'a> {
  pub session: &'a AuthSession,
  pub res: &'a ResourceRecord,
  pub key: &'a str,
  pub upload_id: u64,
  pub part_number: u32,
  pub new_part_size: u64,
}

pub(crate) async fn read_pending_mp_bytes_in_txn<T: KvTxn>(
  txn: &mut T,
  bucket_id: u64,
) -> S3Result<u64> {
  let key = bucket_cfg_key(bucket_id, CFG_PENDING_MP_BYTES);
  let Some(raw) = txn.get(&key, None).await? else {
    return Ok(0);
  };
  let rec: PendingMpBytesRecord = decode_cfg_exact(&raw)
    .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt PendingMpBytesRecord"))?;
  Ok(rec.pending_bytes)
}

/// Scans live logical usage for `bucket_id` under one MVCC read transaction snapshot
/// via lightweight `VersionListEntry` rows (zero `inline_data` read amplification).
pub(crate) async fn scan_bucket_logical_usage_at_kv<B: KvStore>(
  kv: &B,
  bucket_id: u64,
) -> S3Result<(u64, u64, KeyVersion)> {
  let (bytes, objs, _, snapshot_ts) = scan_bucket_quota_usage_at_kv(kv, bucket_id).await?;
  Ok((bytes, objs, snapshot_ts))
}

/// Scans live committed usage and uncommitted multipart bytes under one MVCC snapshot.
pub(crate) async fn scan_bucket_quota_usage_at_kv<B: KvStore>(
  kv: &B,
  bucket_id: u64,
) -> S3Result<(u64, u64, u64, KeyVersion)> {
  let mut snap = kv.begin(None).await?;
  let snapshot_ts = KeyVersion::new(snap.start_ts());
  let scan_res: S3Result<(u64, u64, u64)> = async {
    let versioning = match snap
      .get(&bucket_cfg_key(bucket_id, CFG_VERSIONING), None)
      .await?
    {
      Some(raw) => decode_cfg_exact::<BucketVersioningState>(&raw)
        .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt BucketVersioningState"))?,
      None => BucketVersioningState::Unversioned,
    };
    let pending_mp_bytes = read_pending_mp_bytes_in_txn(&mut snap, bucket_id).await?;
    let mut bytes = 0u64;
    let mut objs = 0u64;
    let (mut lower, upper) = version_list_bucket_range(bucket_id);
    let mut prev_key: Option<String> = None;
    'scan: while lower < upper {
      let batch = snap
        .scan(&KeyRange::forward(lower, upper.clone(), 256), None)
        .await?;
      let Some(last) = batch.last() else {
        break;
      };
      let mut skip_floor: Option<Vec<u8>> = None;
      for pair in &batch {
        if let Some(floor) = skip_floor.as_ref() {
          if &pair.key < floor {
            continue;
          }
          skip_floor = None;
        }
        let Some((row_bid, key)) = decode_version_list_key(&pair.key) else {
          continue;
        };
        if row_bid != bucket_id {
          break 'scan;
        }
        let entry: VersionListEntry = decode_cfg_exact(&pair.val)
          .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt VersionListEntry"))?;
        if versioning == BucketVersioningState::Unversioned {
          if prev_key.as_deref() == Some(key.as_str()) {
            let skip = version_list_object_range(bucket_id, &key).1;
            if last.key >= skip {
              skip_floor = Some(skip);
              continue;
            }
            lower = skip;
            continue 'scan;
          }
          prev_key = Some(key.clone());
          if !entry.is_delete_marker() {
            bytes = bytes.saturating_add(entry.size_byte);
            objs = objs.saturating_add(1);
          }
          let skip = version_list_object_range(bucket_id, &key).1;
          if last.key >= skip {
            skip_floor = Some(skip);
          } else {
            lower = skip;
            continue 'scan;
          }
        } else if !entry.is_delete_marker() {
          bytes = bytes.saturating_add(entry.size_byte);
          objs = objs.saturating_add(1);
        }
      }
      if batch.len() < 256 {
        break;
      }
      lower = last.key.clone();
      lower.push(0);
    }
    Ok((bytes, objs, pending_mp_bytes))
  }
  .await;

  let rb = snap.rollback().await;
  let (bytes, objs, pending_mp_bytes) = scan_res?;
  rb?;
  Ok((bytes, objs, pending_mp_bytes, snapshot_ts))
}

pub(crate) async fn adjust_pending_mp_bytes_in_txn<B: KvStore>(
  kv: &B,
  txn: &mut B::Txn,
  fence_li: &mut Vec<ShardFence>,
  bucket_id: u64,
  delta_bytes: i64,
) -> S3Result<u64> {
  let key = bucket_cfg_key(bucket_id, CFG_PENDING_MP_BYTES);
  let existing = txn.get(&key, None).await?;
  let cur = match existing.as_deref() {
    Some(raw) => {
      let rec: PendingMpBytesRecord = decode_cfg_exact(raw)
        .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt PendingMpBytesRecord"))?;
      rec.pending_bytes
    }
    None => 0,
  };
  if delta_bytes == 0 {
    return Ok(cur);
  }
  let next = if delta_bytes > 0 {
    cur.checked_add(delta_bytes as u64).ok_or_else(|| {
      S3Error::new(
        S3ErrCode::QuotaExceeded,
        "multipart pending bytes exceed u64",
      )
    })?
  } else {
    apply_signed(cur, delta_bytes)
  };
  push_unique_fence(kv, fence_li, &key)?;
  if next == 0 {
    if existing.is_some() {
      txn.delete(key)?;
    }
  } else {
    txn.put(
      key,
      icode::encode(&PendingMpBytesRecord {
        pending_bytes: next,
      }),
    )?;
  }
  Ok(next)
}

pub(crate) async fn sum_upload_parts_in_txn<T: KvTxn>(
  txn: &mut T,
  bucket_id: u64,
  upload_id: u64,
) -> S3Result<u64> {
  let (mut cursor, end) = mp_part_range(bucket_id, upload_id);
  let mut total = 0u64;
  while cursor < end {
    let pairs = txn
      .scan(&KeyRange::forward(cursor, end.clone(), 256), None)
      .await?;
    let next_cursor = next_scan_cursor(&pairs, 256);
    for pair in pairs {
      let part: MultipartPartRecord = decode_cfg_exact(&pair.val)
        .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt MultipartPartRecord"))?;
      total = total.checked_add(part.size_byte).ok_or_else(|| {
        S3Error::new(
          S3ErrCode::QuotaExceeded,
          "multipart upload size exceeds bucket quota",
        )
      })?;
    }
    let Some(next) = next_cursor else {
      break;
    };
    cursor = next;
  }
  Ok(total)
}

pub(crate) async fn sum_upload_parts<B: KvStore>(
  kv: &B,
  bucket_id: u64,
  upload_id: u64,
) -> S3Result<u64> {
  let (prior, existing) = sum_upload_parts_split(kv, bucket_id, upload_id, 0).await?;
  prior.checked_add(existing).ok_or_else(|| {
    S3Error::new(
      S3ErrCode::QuotaExceeded,
      "multipart upload size exceeds bucket quota",
    )
  })
}

async fn sum_upload_parts_split<B: KvStore>(
  kv: &B,
  bucket_id: u64,
  upload_id: u64,
  target_part_number: u32,
) -> S3Result<(u64, u64)> {
  let (mut cursor, end) = mp_part_range(bucket_id, upload_id);
  let mut other_total = 0u64;
  let mut target_size = 0u64;
  while cursor < end {
    let pairs = kv
      .scan(&KeyRange::forward(cursor, end.clone(), 256), None, None)
      .await?;
    let next_cursor = next_scan_cursor(&pairs, 256);
    for pair in pairs {
      let part: MultipartPartRecord = decode_cfg_exact(&pair.val)
        .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt MultipartPartRecord"))?;
      if part.part_number == target_part_number {
        target_size = part.size_byte;
      } else {
        other_total = other_total.checked_add(part.size_byte).ok_or_else(|| {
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
  Ok((other_total, target_size))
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

    let (prior_parts, old_part_size) = sum_upload_parts_split(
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

    let versioning = self.load_versioning_state(req.res.resource_id).await?;
    let prev_size = if versioning == BucketVersioningState::Unversioned {
      self
        .load_current_record_only(req.res.resource_id, req.key)
        .await?
        .map_or(0, |cur| cur.size_byte)
    } else {
      0
    };
    let delta_part = req.new_part_size.saturating_sub(old_part_size);

    if self.quota.sync_cfg_version(scope_key, active_ver) {
      return Err(S3Error::new(
        S3ErrCode::ServiceUnavailable,
        "bucket quota changed during write",
      ));
    }
    let now_ms = self.quota.lease_spi().now_ms();
    match self
      .quota
      .reserve_part_write(scope_key, active_cfg, delta_part, prev_size, now_ms)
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
          .reserve_part_write(scope_key, recheck_cfg, delta_part, prev_size, now_ms)
          .await
          .map(Some)
      }
      Err(err) => Err(err),
    }
  }
}
