//! Bounded paginated S3 bucket lifecycle evaluation and expiration executor.

mod cursor;
mod exec;
mod scan;

use core::cell::Cell;

use anydb_obj_s3::key::{
  OBJ_BUCKET_CFG, OBJ_PREFIX, bucket_cfg_key, cleanup_bucket_key, cleanup_upload_key,
  mp_upload_bucket_range, mp_upload_index_key, mp_upload_key,
};
use anydb_rel_sys::{GlobalRouteRow, GlobalRouteRowKey};
use anydb_spi_kv::{CdcSource, KeyRange, KeyVersion, KvErr, KvStore, KvTxn};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};
use anydb_tenant::ResourceRecord;

use self::cursor::{LifecycleScanCursor, LifecycleScanStage, version_list_start};
use crate::{
  auth::now_ms,
  bucket_cfg::{BucketVersioningState, CFG_LIFECYCLE, LifecycleConfig, LifecycleRule},
  bucket_cleanup::{consume_page_budget, has_page_budget},
  error::{S3ErrCode, S3Error, S3Result},
  meta::{
    MultipartUploadRecord, S3Store, clamp_u64_to_neg_i64, decode_cfg_exact, decode_row_exact,
    push_unique_fence,
  },
  usage_ops::{adjust_pending_mp_bytes_in_txn, sum_upload_parts_in_txn},
  usage_quota::{QuotaScopeKey, S3QuotaLeaseSpi, S3UsageSink},
};

const MS_PER_DAY: u64 = 86_400_000;
const LIFECYCLE_SCAN_PAGE: usize = 128;
const LIFECYCLE_PAGES_PER_ROUND: usize = 32;
const LIFECYCLE_CONFLICT_RETRIES: u8 = 8;

struct LifecycleEvalCtx<'a, SFn> {
  eval_now_ms: u64,
  should_stop: &'a SFn,
  rem_pages: &'a Cell<Option<usize>>,
}

struct VersionedExpireReq<'a, SFn> {
  bucket_id: u64,
  owner: Option<&'a (TenantId, ResourceRecord)>,
  versioning: BucketVersioningState,
  rules: &'a [&'a LifecycleRule],
  eval_now_ms: u64,
  should_stop: &'a SFn,
  rem_pages: &'a Cell<Option<usize>>,
}

struct UnversionedExpireReq<'a, SFn> {
  bucket_id: u64,
  owner: Option<&'a (TenantId, ResourceRecord)>,
  rules: &'a [&'a LifecycleRule],
  eval_now_ms: u64,
  should_stop: &'a SFn,
  rem_pages: &'a Cell<Option<usize>>,
}

struct MultipartExpireReq<'a, SFn> {
  bucket_id: u64,
  owner: Option<&'a (TenantId, ResourceRecord)>,
  rules: &'a [&'a LifecycleRule],
  eval_now_ms: u64,
  should_stop: &'a SFn,
  rem_pages: &'a Cell<Option<usize>>,
}

/// Rounds a whole-day lifecycle expiry up to the next UTC midnight boundary.
///
/// Starts already at midnight keep their instant; any other instant moves to the
/// following midnight before whole days are added. Overflow yields `None` so an
/// extreme day count never wraps around into a false expiration.
pub fn day_expiry_ms(start_ms: u64, days: u32) -> Option<u64> {
  let remainder = start_ms % MS_PER_DAY;
  let base_ms = if remainder == 0 {
    start_ms
  } else {
    start_ms.checked_add(MS_PER_DAY - remainder)?
  };
  base_ms.checked_add(u64::from(days).checked_mul(MS_PER_DAY)?)
}

/// Returns whether any verified rule expires the current object version.
pub fn is_current_expired(
  rules: &[&LifecycleRule],
  key: &str,
  created_ms: u64,
  now_ms: u64,
) -> bool {
  rules.iter().any(|rule| {
    if !rule.filter_verified || !key.starts_with(&rule.prefix) {
      return false;
    }
    let by_date = rule.expiration_date.is_some_and(|exp_ms| now_ms >= exp_ms);
    let by_days = rule
      .expiration_days
      .and_then(|days| day_expiry_ms(created_ms, days))
      .is_some_and(|exp_ms| now_ms >= exp_ms);
    by_date || by_days
  })
}

/// Returns whether any verified rule expires a noncurrent object version.
pub fn is_noncurrent_expired(
  rules: &[&LifecycleRule],
  key: &str,
  noncurrent_since_ms: u64,
  now_ms: u64,
) -> bool {
  rules.iter().any(|rule| {
    rule.filter_verified
      && key.starts_with(&rule.prefix)
      && rule
        .noncurrent_days
        .and_then(|days| day_expiry_ms(noncurrent_since_ms, days))
        .is_some_and(|exp_ms| now_ms >= exp_ms)
  })
}

/// Returns whether any verified rule aborts an incomplete multipart upload.
pub fn is_multipart_expired(
  rules: &[&LifecycleRule],
  key: &str,
  created_ms: u64,
  now_ms: u64,
) -> bool {
  rules.iter().any(|rule| {
    rule.filter_verified
      && key.starts_with(&rule.prefix)
      && rule
        .abort_multipart_days
        .and_then(|days| day_expiry_ms(created_ms, days))
        .is_some_and(|exp_ms| now_ms >= exp_ms)
  })
}

/// Returns whether any verified rule cleans up expired delete markers.
pub fn wants_expired_dm_cleanup(rules: &[&LifecycleRule], key: &str) -> bool {
  rules.iter().any(|rule| {
    rule.filter_verified && rule.expired_object_delete_marker && key.starts_with(&rule.prefix)
  })
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  /// Evaluates enabled lifecycle rules across configured buckets at `eval_now_ms`.
  pub async fn sweep_lifecycle_at(&self, eval_now_ms: u64) -> S3Result<usize> {
    self
      .sweep_lifecycle_with_stop_at(eval_now_ms, &|| false)
      .await
  }

  /// Cooperatively cancellable background lifecycle sweep using wall-clock time.
  pub(crate) async fn sweep_lifecycle_with_stop<SFn: Fn() -> bool>(
    &self,
    should_stop: &SFn,
  ) -> S3Result<usize> {
    self
      .sweep_lifecycle_with_stop_at(now_ms(), should_stop)
      .await
  }

  /// Cooperatively cancellable, bounded-page lifecycle sweep at deterministic `eval_now_ms`.
  #[doc(hidden)]
  pub async fn sweep_lifecycle_with_stop_at<SFn: Fn() -> bool>(
    &self,
    eval_now_ms: u64,
    should_stop: &SFn,
  ) -> S3Result<usize> {
    let kv = self.plane.store();
    let rem_pages = Cell::new(Some(LIFECYCLE_PAGES_PER_ROUND));
    let ctx = LifecycleEvalCtx {
      eval_now_ms,
      should_stop,
      rem_pages: &rem_pages,
    };
    let mut actions = 0usize;
    let initial_cursor = self.load_lifecycle_cursor().await?;
    let mut cursor = initial_cursor.clone();

    if cursor.is_paused() {
      let bucket_id = cursor.last_bucket_id;
      let cfg_key = bucket_cfg_key(bucket_id, CFG_LIFECYCLE);
      let cfg_raw = kv.get(&cfg_key, None, None).await?;
      let retired = kv
        .get(&cleanup_bucket_key(bucket_id), None, None)
        .await?
        .is_some();
      if let Some(raw) = cfg_raw
        && !retired
        && let Ok(cfg) = decode_cfg_exact::<LifecycleConfig>(&raw)
      {
        actions += self
          .apply_bucket_lifecycle(bucket_id, &cfg, &ctx, &mut cursor)
          .await?;
        if cursor.is_paused() {
          self
            .save_lifecycle_cursor_if_changed(&initial_cursor, &cursor)
            .await?;
          return Ok(actions);
        }
      } else {
        cursor.finish_bucket(bucket_id);
      }
      if should_stop() || !has_page_budget(&rem_pages) {
        self
          .save_lifecycle_cursor_if_changed(&initial_cursor, &cursor)
          .await?;
        return Ok(actions);
      }
    }

    let end = vec![OBJ_PREFIX, OBJ_BUCKET_CFG.saturating_add(1)];
    let mut wrapped = false;
    if let Some(mut scan_start) = cursor.bucket_cfg_start() {
      while scan_start < end && !should_stop() && has_page_budget(&rem_pages) {
        let pairs = kv
          .scan(
            &KeyRange::forward(scan_start, end.clone(), LIFECYCLE_SCAN_PAGE),
            None,
            None,
          )
          .await?;
        consume_page_budget(&rem_pages);
        if pairs.is_empty() {
          wrapped = true;
          break;
        }
        let batch_len = pairs.len();
        let mut candidates = Vec::new();
        let mut last_page_bucket = None;
        for pair in &pairs {
          if pair.key.len() != 11 || pair.key[0] != OBJ_PREFIX || pair.key[1] != OBJ_BUCKET_CFG {
            continue;
          }
          let Ok(bid_bytes) = <[u8; 8]>::try_from(&pair.key[2..10]) else {
            continue;
          };
          let bucket_id = u64::from_be_bytes(bid_bytes);
          last_page_bucket = Some(bucket_id);
          if pair.key[10] == CFG_LIFECYCLE {
            candidates.push((bucket_id, pair.val.clone()));
          }
        }
        let cleanup_keys: Vec<Vec<u8>> = candidates
          .iter()
          .map(|(bucket_id, _)| cleanup_bucket_key(*bucket_id))
          .collect();
        let cleanup_refs: Vec<&[u8]> = cleanup_keys.iter().map(Vec::as_slice).collect();
        let retired = if cleanup_refs.is_empty() {
          Vec::new()
        } else {
          kv.batch_get(&cleanup_refs, None, None).await?
        };
        let mut handled_bucket = None;
        let mut paused = false;
        for (idx, (bucket_id, val)) in candidates.into_iter().enumerate() {
          if should_stop() || !has_page_budget(&rem_pages) {
            paused = true;
            break;
          }
          if matches!(retired.get(idx), Some(Some(_))) {
            cursor.finish_bucket(bucket_id);
            handled_bucket = Some(bucket_id);
            continue;
          }
          let Ok(cfg) = decode_cfg_exact::<LifecycleConfig>(&val) else {
            log::warn!("s3 skipping corrupt lifecycle config for bucket={bucket_id}");
            cursor.finish_bucket(bucket_id);
            handled_bucket = Some(bucket_id);
            continue;
          };
          actions += self
            .apply_bucket_lifecycle(bucket_id, &cfg, &ctx, &mut cursor)
            .await?;
          handled_bucket = Some(bucket_id);
          if cursor.is_paused() {
            self
              .save_lifecycle_cursor_if_changed(&initial_cursor, &cursor)
              .await?;
            return Ok(actions);
          }
        }
        if paused {
          if let Some(bucket_id) = handled_bucket {
            cursor.finish_bucket(bucket_id);
          }
          self
            .save_lifecycle_cursor_if_changed(&initial_cursor, &cursor)
            .await?;
          return Ok(actions);
        }
        if let Some(bucket_id) = handled_bucket {
          cursor.finish_bucket(bucket_id);
        } else if let Some(bucket_id) = last_page_bucket {
          let prev = bucket_id.saturating_sub(1);
          let next_bucket = cursor.last_bucket_id.max(prev);
          cursor.finish_bucket(next_bucket);
        }
        if batch_len < LIFECYCLE_SCAN_PAGE {
          wrapped = true;
          break;
        }
        let Some(last_pair) = pairs.last() else {
          wrapped = true;
          break;
        };
        let mut next_start = last_pair.key.clone();
        next_start.push(0);
        scan_start = next_start;
      }
    } else {
      wrapped = true;
    }
    let next_cursor = if wrapped {
      LifecycleScanCursor::default()
    } else {
      cursor
    };
    self
      .save_lifecycle_cursor_if_changed(&initial_cursor, &next_cursor)
      .await?;
    Ok(actions)
  }

  async fn save_lifecycle_cursor_if_changed(
    &self,
    initial: &LifecycleScanCursor,
    next: &LifecycleScanCursor,
  ) -> S3Result<()> {
    if next != initial {
      self.save_lifecycle_cursor(next).await?;
    }
    Ok(())
  }

  async fn resolve_bucket_resource(
    &self,
    bucket_id: u64,
  ) -> S3Result<Option<(TenantId, ResourceRecord)>> {
    let txn = self
      .plane
      .rel()
      .begin(
        TenantId::ROOT,
        DatabaseId::new(0),
        SchemaId::new(0),
        GlobalRouteRow::TABLE,
      )
      .await?;
    let route = GlobalRouteRow::get(
      &txn,
      &GlobalRouteRowKey {
        route_key: format!("res:{bucket_id:020}"),
      },
    )
    .await?;
    txn.rollback().await?;
    let Some(tid) = route.and_then(|r| TenantId::new(r.tenant_id)) else {
      return Ok(None);
    };
    let Some(res) = self.plane.get_resource(tid, bucket_id).await? else {
      return Ok(None);
    };
    Ok(Some((tid, res)))
  }

  async fn apply_bucket_lifecycle<SFn: Fn() -> bool>(
    &self,
    bucket_id: u64,
    cfg: &LifecycleConfig,
    ctx: &LifecycleEvalCtx<'_, SFn>,
    cursor: &mut LifecycleScanCursor,
  ) -> S3Result<usize> {
    let LifecycleEvalCtx {
      eval_now_ms,
      should_stop,
      rem_pages,
    } = *ctx;
    let resuming = cursor.last_bucket_id == bucket_id && cursor.is_paused();
    let active_rules: Vec<&LifecycleRule> = cfg
      .rules
      .iter()
      .filter(|r| r.enabled && r.filter_verified)
      .collect();
    if active_rules.is_empty() {
      cursor.finish_bucket(bucket_id);
      return Ok(0);
    }
    let owner = self.resolve_bucket_resource(bucket_id).await?;
    let versioning = self.load_versioning_state(bucket_id).await?;
    let mut actions = 0usize;

    let upload_resume_key = if resuming && cursor.stage == LifecycleScanStage::Upload {
      Some(cursor.last_upload_key.clone())
    } else {
      None
    };
    let version_resume_key = if resuming && cursor.stage == LifecycleScanStage::Version {
      Some(cursor.last_version_list_key.clone())
    } else {
      None
    };
    let mut stage = if resuming {
      cursor.stage
    } else {
      LifecycleScanStage::Upload
    };
    let wants_upload_scan = active_rules
      .iter()
      .any(|r| r.abort_multipart_days.is_some());
    if stage == LifecycleScanStage::Upload && !wants_upload_scan {
      stage = LifecycleScanStage::Version;
    }
    if stage == LifecycleScanStage::Upload {
      actions += self
        .expire_multipart_uploads(
          MultipartExpireReq {
            bucket_id,
            owner: owner.as_ref(),
            rules: &active_rules,
            eval_now_ms,
            should_stop,
            rem_pages,
          },
          upload_resume_key,
          cursor,
        )
        .await?;
      if cursor.stage == LifecycleScanStage::Upload {
        return Ok(actions);
      }
      stage = LifecycleScanStage::Version;
    }
    let wants_version_scan = if versioning == BucketVersioningState::Unversioned {
      active_rules
        .iter()
        .any(|r| r.expiration_days.is_some() || r.expiration_date.is_some())
    } else {
      active_rules.iter().any(|r| {
        r.expiration_days.is_some()
          || r.expiration_date.is_some()
          || r.expired_object_delete_marker
          || r.noncurrent_days.is_some()
      })
    };
    if !wants_version_scan {
      cursor.finish_bucket(bucket_id);
      return Ok(actions);
    }
    if stage == LifecycleScanStage::Version && (should_stop() || !has_page_budget(rem_pages)) {
      cursor.pause_version(
        bucket_id,
        version_resume_key.unwrap_or_else(|| version_list_start(bucket_id)),
      );
      return Ok(actions);
    }
    if versioning == BucketVersioningState::Unversioned {
      actions += self
        .expire_unversioned_objects(
          UnversionedExpireReq {
            bucket_id,
            owner: owner.as_ref(),
            rules: &active_rules,
            eval_now_ms,
            should_stop,
            rem_pages,
          },
          version_resume_key,
          cursor,
        )
        .await?;
    } else {
      actions += self
        .expire_versioned_entries(
          VersionedExpireReq {
            bucket_id,
            owner: owner.as_ref(),
            versioning,
            rules: &active_rules,
            eval_now_ms,
            should_stop,
            rem_pages,
          },
          version_resume_key,
          cursor,
        )
        .await?;
    }
    Ok(actions)
  }

  async fn expire_multipart_uploads<SFn: Fn() -> bool>(
    &self,
    req: MultipartExpireReq<'_, SFn>,
    resume_key: Option<Vec<u8>>,
    cursor: &mut LifecycleScanCursor,
  ) -> S3Result<usize> {
    let MultipartExpireReq {
      bucket_id,
      owner,
      rules,
      eval_now_ms,
      should_stop,
      rem_pages,
    } = req;
    let kv = self.plane.store();
    let (range_start, end) = mp_upload_bucket_range(bucket_id);
    let mut progress_key = resume_key.filter(|key| !key.is_empty()).unwrap_or_default();
    let mut start = if progress_key.is_empty() {
      range_start
    } else {
      let mut next = progress_key.clone();
      next.push(0);
      next
    };
    let mut aborted = 0usize;
    let mut completed = false;

    loop {
      if start >= end {
        completed = true;
        break;
      }
      if should_stop() || !has_page_budget(rem_pages) {
        break;
      }
      let pairs = kv
        .scan(
          &KeyRange::forward(start.clone(), end.clone(), LIFECYCLE_SCAN_PAGE),
          None,
          None,
        )
        .await?;
      consume_page_budget(rem_pages);
      if pairs.is_empty() {
        completed = true;
        break;
      }
      let batch_len = pairs.len();
      let mut stopped = false;
      for pair in pairs {
        if should_stop() {
          stopped = true;
          break;
        }
        progress_key = pair.key.clone();
        if pair.key.len() != 18 {
          continue;
        }
        let Ok(uid_bytes) = <[u8; 8]>::try_from(&pair.key[10..18]) else {
          continue;
        };
        let upload_id = u64::from_be_bytes(uid_bytes);
        let Ok(rec) = decode_row_exact::<MultipartUploadRecord>(&pair.val) else {
          continue;
        };
        if !is_multipart_expired(rules, &rec.key, rec.created_ms, eval_now_ms) {
          continue;
        }
        if self
          .abort_expired_upload_row(bucket_id, owner, upload_id, &rec.key)
          .await?
        {
          self
            .drain_multipart_parts_in_batches(bucket_id, upload_id)
            .await?;
          aborted += 1;
        }
      }
      if stopped {
        break;
      }
      if batch_len < LIFECYCLE_SCAN_PAGE {
        completed = true;
        break;
      }
      start = progress_key.clone();
      start.push(0);
    }
    if completed {
      cursor.enter_version_stage(bucket_id);
    } else {
      cursor.pause_upload(bucket_id, progress_key);
    }
    Ok(aborted)
  }

  async fn abort_expired_upload_row(
    &self,
    bucket_id: u64,
    owner: Option<&(TenantId, ResourceRecord)>,
    upload_id: u64,
    obj_key: &str,
  ) -> S3Result<bool> {
    let kv = self.plane.store();
    let up_key = mp_upload_key(bucket_id, upload_id);
    let idx_key = mp_upload_index_key(bucket_id, obj_key, upload_id);
    let marker = cleanup_upload_key(bucket_id, upload_id);
    for _ in 0..LIFECYCLE_CONFLICT_RETRIES {
      let mut txn = kv.begin(None).await?;
      if txn.get(&up_key, None).await?.is_none() {
        let _ = txn.rollback().await;
        return Ok(false);
      }
      let mut fence_li = Vec::with_capacity(4);
      let upload_parts_bytes = match sum_upload_parts_in_txn(&mut txn, bucket_id, upload_id).await {
        Ok(bytes) => bytes,
        Err(err) => {
          if let Err(rb_err) = txn.rollback().await {
            log::warn!("lifecycle abort upload rollback failed: {rb_err}");
          }
          return Err(err);
        }
      };
      if upload_parts_bytes > 0 {
        let delta = -(i64::try_from(upload_parts_bytes)
          .map_err(|_| S3Error::new(S3ErrCode::InternalError, "pending bytes exceed i64"))?);
        if let Err(err) =
          adjust_pending_mp_bytes_in_txn(kv, &mut txn, &mut fence_li, bucket_id, delta).await
        {
          if let Err(rb_err) = txn.rollback().await {
            log::warn!("lifecycle abort upload rollback failed: {rb_err}");
          }
          return Err(err);
        }
      }
      push_unique_fence(kv, &mut fence_li, &up_key)?;
      push_unique_fence(kv, &mut fence_li, &idx_key)?;
      push_unique_fence(kv, &mut fence_li, &marker)?;
      txn.delete(up_key.clone())?;
      if txn.get(&idx_key, None).await?.is_some() {
        txn.delete(idx_key.clone())?;
      }
      txn.put(marker.clone(), Vec::new())?;
      match txn.commit(&fence_li, None).await {
        Ok(commit) => {
          if upload_parts_bytes > 0
            && let Some((tid, res)) = owner
          {
            let delta = clamp_u64_to_neg_i64(upload_parts_bytes);
            self.quota.apply_mp_pending_commit(
              QuotaScopeKey {
                tenant_id: *tid,
                bucket_id,
                incarnation: res.incarnation,
              },
              Some(KeyVersion::new(commit.commit_ts)),
              delta,
              now_ms(),
              true,
            );
          }
          return Ok(true);
        }
        Err(KvErr::Conflict) => continue,
        Err(err) => return Err(err.into()),
      }
    }
    Ok(false)
  }
}
