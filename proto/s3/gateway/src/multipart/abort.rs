//! S3 `AbortMultipartUpload` handler (`DELETE /{bucket}/{key}?uploadId={id}`).

use anydb_obj_s3::key::cleanup_upload_key;
use anydb_spi_kv::{CdcSource, KeyVersion, KvStore, KvTxn};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_tenant::{AuthSession, CapMask};
use hio::srv::{Response, StatusCode};

use crate::{
  auth::{CAP_S3_WRITE, now_ms},
  epoch_alloc::{begin_locked_txn, jitter_backoff_sleep, should_retry_after_rollback},
  error::{S3ErrCode, S3Error, S3Result, is_retryable_kv_err, retry_s3_kv},
  meta::{
    MultipartUploadRecord, S3Store, bucket_lifecycle_lock_key, clamp_u64_to_neg_i64,
    decode_row_exact, mp_upload_index_key, mp_upload_key, parse_upload_id, push_unique_fence,
  },
  object::validate_object_key,
  usage_ops::{adjust_pending_mp_bytes_in_txn, sum_upload_parts_in_txn},
  usage_quota::{QuotaScopeKey, S3QuotaLeaseSpi, S3UsageSink},
};

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  /// `DELETE /{bucket}/{key}?uploadId={id}` — aborts an active multipart upload and deletes part blobs.
  pub async fn abort_multipart_upload(
    &self,
    session: &AuthSession,
    bucket: &str,
    key: &str,
    upload_id_raw: &str,
  ) -> S3Result<Response> {
    validate_object_key(key)?;
    let upload_id = parse_upload_id(upload_id_raw)?;
    let res = retry_s3_kv(8, || async {
      self
        .authorize_object(
          session,
          bucket,
          key,
          "s3:AbortMultipartUpload",
          CapMask::from_raw(CAP_S3_WRITE),
        )
        .await
    })
    .await?;
    let bucket_id = res.resource_id;
    let kv = self.plane.store();
    let lock_key = bucket_lifecycle_lock_key(bucket_id);
    let ukey = mp_upload_key(bucket_id, upload_id);
    let idx_key = mp_upload_index_key(bucket_id, key, upload_id);

    let cleanup_key = cleanup_upload_key(bucket_id, upload_id);
    let mut commit_info: Option<(KeyVersion, u64)> = None;
    for attempt in 0..32_usize {
      let mut txn = match begin_locked_txn(kv, &[lock_key.as_slice()], &[ukey.as_slice()]).await {
        Ok(t) => t,
        Err(err) if err.is_retryable() && attempt < 31 => {
          jitter_backoff_sleep(attempt).await;
          continue;
        }
        Err(err) => return Err(err),
      };
      if let Err(err) = self.check_locked_bucket(session, &res).await {
        should_retry_after_rollback(txn, err, attempt, 32).await?;
        continue;
      }
      let latest = match txn.get(&ukey, None).await {
        Ok(val) => val,
        Err(err) => {
          should_retry_after_rollback(txn, err.into(), attempt, 32).await?;
          continue;
        }
      };
      let Some(raw) = latest else {
        if let Err(err) = txn.rollback().await {
          log::warn!("abort multipart missing upload rollback failed: {err}");
        }
        return Err(S3Error::new(
          S3ErrCode::NoSuchUpload,
          "multipart upload does not exist",
        ));
      };
      let rec: MultipartUploadRecord = decode_row_exact(&raw)
        .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt MultipartUploadRecord"))?;
      if rec.key != key {
        if let Err(err) = txn.rollback().await {
          log::warn!("abort multipart key mismatch rollback failed: {err}");
        }
        return Err(S3Error::new(
          S3ErrCode::NoSuchUpload,
          "uploadId does not match object key",
        ));
      }
      let mut fence_li = Vec::new();
      let upload_parts_bytes = match sum_upload_parts_in_txn(&mut txn, bucket_id, upload_id).await {
        Ok(bytes) => bytes,
        Err(err) => {
          should_retry_after_rollback(txn, err, attempt, 32).await?;
          continue;
        }
      };
      if upload_parts_bytes > 0 {
        let delta = -(i64::try_from(upload_parts_bytes)
          .map_err(|_| S3Error::new(S3ErrCode::InternalError, "pending bytes exceed i64"))?);
        if let Err(err) =
          adjust_pending_mp_bytes_in_txn(kv, &mut txn, &mut fence_li, bucket_id, delta).await
        {
          should_retry_after_rollback(txn, err, attempt, 32).await?;
          continue;
        }
      }
      push_unique_fence(kv, &mut fence_li, &ukey)?;
      push_unique_fence(kv, &mut fence_li, &idx_key)?;
      push_unique_fence(kv, &mut fence_li, &cleanup_key)?;
      txn.delete(ukey.clone())?;
      txn.delete(idx_key.clone())?;
      txn.put(cleanup_key.clone(), Vec::new())?;
      match txn.commit(&fence_li, None).await {
        Ok(commit) => {
          commit_info = Some((KeyVersion::new(commit.commit_ts), upload_parts_bytes));
          break;
        }
        Err(err) if is_retryable_kv_err(&err) && attempt < 31 => {
          jitter_backoff_sleep(attempt).await;
        }
        Err(err) => return Err(err.into()),
      }
    }
    let Some((commit_ts, aborted_bytes)) = commit_info else {
      return Err(S3Error::retryable_unavailable(
        "concurrent abort multipart conflict",
      ));
    };
    if aborted_bytes > 0 {
      let pending_delta = clamp_u64_to_neg_i64(aborted_bytes);
      self.quota.apply_mp_pending_commit(
        QuotaScopeKey {
          tenant_id: session.tenant_id,
          bucket_id,
          incarnation: res.incarnation,
        },
        Some(commit_ts),
        pending_delta,
        now_ms(),
        true,
      );
    }

    match self
      .drain_multipart_parts_in_batches(bucket_id, upload_id)
      .await
    {
      Ok(()) => {
        if let Err(err) = self.delete_cleanup_marker(&cleanup_key).await {
          log::warn!(
            "deferred cleanup marker deletion for aborted upload {upload_id}: {}",
            err.message()
          );
        }
      }
      Err(err) => {
        log::warn!(
          "post-abort part drain failed for upload {upload_id}, marker retained: {}",
          err.message()
        );
      }
    }
    Ok(Response::new(StatusCode::NO_CONTENT))
  }
}
