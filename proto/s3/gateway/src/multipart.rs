//! S3 multipart upload lifecycle (`?uploads`, `?partNumber=&uploadId=`, abort).

use anydb_base::crypto::ct_eq;
use anydb_obj_s3::key::cleanup_upload_key;
use anydb_spi_kv::{
  CdcSource, KeyRange, KeyVersion, KvErr, KvStore, KvTxn, LockMode, LockWaitPolicy, WriteCond,
  WriteItem, WriteOp,
};
use anydb_spi_obj::{ObjKey, ObjStore, ObjStreamStore};
use anydb_spi_tenant::{AuthSession, CapMask};
use anydb_tenant::ResourceRecord;
use hio::srv::{Ctx, Response, StatusCode};

use crate::{
  auth::{CAP_S3_WRITE, denied, now_ms},
  checksum::{
    S3ChecksumAlg, SseEnvScope, apply_checksum_header, base64_encode, parse_sse_c_headers,
    sse_part_aad,
  },
  epoch_alloc::{begin_locked_txn, jitter_backoff_sleep, should_retry_after_rollback},
  error::{S3ErrCode, S3Error, S3Result, is_retryable_kv_err, retry_s3_kv},
  meta::{
    HttpStdHeaders, MultipartPartRecord, MultipartUploadRecord, ObjectExtraMeta, ObjectLockMeta,
    ObjectUserAttrs, OrphanBlob, S3Store, ScopedBlobCoord, SseAlg, SseCAlg, SseMeta,
    WriteIntentRecord, WriteIntentState, WriteIntentTarget, bucket_lifecycle_lock_key,
    format_etag_bytes, format_upload_id, mp_part_key, mp_part_range, mp_upload_index_key,
    mp_upload_key, parse_upload_id, push_unique_fence, write_intent_key,
  },
  multipart_complete::CompleteMultipartMaxBytesReq,
  multipart_copy::InflightBlobGuard,
  object::validate_object_key,
  object_stream::{IngestStreamReq, IngestedPayload, StreamBlobTarget},
  object_version::extract_put_headers,
  sigv4_chunked::ReqPayloadStream,
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
  xml::{parse_complete_multipart_xml, render_create_multipart},
};

pub(crate) const MAX_PART_NUMBER: u32 = 10_000;
const MAX_BYTES_PART_SCAN_BATCH: usize = 256;

#[inline]
pub(crate) fn etag_matches_str(etag: &[u8; 16], raw: &str) -> bool {
  let trimmed = raw.trim_matches('"').as_bytes();
  if trimmed.len() != 32 {
    return false;
  }
  const HEX: &[u8; 16] = b"0123456789abcdef";
  for (idx, &b) in etag.iter().enumerate() {
    if trimmed[idx * 2] != HEX[(b >> 4) as usize]
      || trimmed[idx * 2 + 1] != HEX[(b & 0x0f) as usize]
    {
      return false;
    }
  }
  true
}

/// Target coordinates for uploading or copying a single multipart part.
pub struct PartTarget<'a> {
  pub bucket: &'a str,
  pub key: &'a str,
  pub part_number: u32,
  pub upload_id: &'a str,
}

pub(crate) fn apply_sse_headers(
  mut resp: Response,
  sse_alg: SseAlg,
  sse_kms_key_id: &str,
  sse_c_alg: SseCAlg,
  sse_c_key_md5: Option<[u8; 16]>,
) -> Response {
  if !sse_alg.is_none() {
    resp = resp.header("x-amz-server-side-encryption", sse_alg.as_header());
    if !sse_kms_key_id.is_empty() {
      resp = resp.header(
        "x-amz-server-side-encryption-aws-kms-key-id",
        sse_kms_key_id.to_owned(),
      );
    }
  }
  if !sse_c_alg.is_none() {
    resp = resp.header(
      "x-amz-server-side-encryption-customer-algorithm",
      sse_c_alg.as_header(),
    );
    if let Some(md5_raw) = sse_c_key_md5 {
      resp = resp.header(
        "x-amz-server-side-encryption-customer-key-md5",
        base64_encode(&md5_raw),
      );
    }
  }
  resp
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  pub(crate) async fn load_upload(
    &self,
    bucket_id: u64,
    upload_id: u64,
    expected_key: &str,
  ) -> S3Result<(MultipartUploadRecord, KeyVersion)> {
    let ukey = mp_upload_key(bucket_id, upload_id);
    let Some(raw) = self.plane.store().get_versioned(&ukey, None, None).await? else {
      return Err(S3Error::new(
        S3ErrCode::NoSuchUpload,
        "multipart upload does not exist",
      ));
    };
    let rec: MultipartUploadRecord = icode::decode(&raw.val)
      .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt MultipartUploadRecord"))?;
    if rec.key != expected_key {
      return Err(S3Error::new(
        S3ErrCode::NoSuchUpload,
        "uploadId does not match object key",
      ));
    }
    Ok((rec, raw.version))
  }

  /// Commits a `MultipartPartRecord` under a shared upload lock so abort/complete never races part writes.
  pub(crate) async fn commit_part_record(
    &self,
    session: &AuthSession,
    res: &ResourceRecord,
    upload_id: u64,
    part_rec: &MultipartPartRecord,
    new_ok: Option<ObjKey>,
  ) -> S3Result<()> {
    let bucket_id = res.resource_id;
    let new_coord = part_rec.blob_coord;
    let kv = self.plane.store();
    let lock_key = bucket_lifecycle_lock_key(bucket_id);
    let ukey = mp_upload_key(bucket_id, upload_id);
    let pkey = mp_part_key(bucket_id, upload_id, part_rec.part_number);
    let mut prev_coord: Option<ScopedBlobCoord> = None;
    let mut keep_blob = false;
    let result: S3Result<Option<ObjKey>> = async {
      for attempt in 0..32_usize {
        let mut txn = match begin_locked_txn(kv, &[lock_key.as_slice(), ukey.as_slice()], &[]).await
        {
          Ok(t) => t,
          Err(err) if err.is_retryable() && attempt < 31 => {
            jitter_backoff_sleep(attempt).await;
            continue;
          }
          Err(err) => return Err(err),
        };
        if let Err(err) = self.check_locked_bucket(session, res).await {
          should_retry_after_rollback(txn, err, attempt, 32).await?;
          continue;
        }
        let latest_up = match txn.get(&ukey, None).await {
          Ok(val) => val,
          Err(err) => {
            should_retry_after_rollback(txn, err.into(), attempt, 32).await?;
            continue;
          }
        };
        let Some(raw_up) = latest_up else {
          let _ = txn.rollback().await;
          return Err(S3Error::new(
            S3ErrCode::NoSuchUpload,
            "multipart upload aborted or completed",
          ));
        };
        let mut fence_li = Vec::new();
        prev_coord = None;
        let prev_ok = match txn.get(&pkey, None).await {
          Ok(Some(raw)) => {
            let prev: MultipartPartRecord = match icode::decode(&raw) {
              Ok(p) => p,
              Err(_) => {
                let _ = txn.rollback().await;
                return Err(S3Error::new(
                  S3ErrCode::InternalError,
                  "corrupt MultipartPartRecord",
                ));
              }
            };
            if let Err(err) = prev.check_scope(bucket_id, Some((upload_id, &pkey))) {
              let _ = txn.rollback().await;
              return Err(err);
            }
            prev_coord = prev.blob_coord;
            match prev.blob_coord.map(ScopedBlobCoord::to_obj_key).transpose() {
              Ok(ok) => ok,
              Err(err) => {
                let _ = txn.rollback().await;
                return Err(err);
              }
            }
          }
          Ok(None) => None,
          Err(err) => {
            should_retry_after_rollback(txn, err.into(), attempt, 32).await?;
            continue;
          }
        };
        if let Some(coord) = new_coord {
          match self
            .consume_write_intent_in_txn(&mut txn, &mut fence_li, coord)
            .await
          {
            Ok(true) => {}
            Ok(false) => {
              let _ = txn.rollback().await;
              keep_blob = true;
              return Err(Self::write_intent_blocked_error());
            }
            Err(err) => {
              should_retry_after_rollback(txn, err, attempt, 32).await?;
              continue;
            }
          }
        }
        push_unique_fence(kv, &mut fence_li, &ukey)?;
        push_unique_fence(kv, &mut fence_li, &pkey)?;
        txn.put_cond(ukey.clone(), raw_up, WriteCond::IfPresent)?;
        txn.put(pkey.clone(), icode::encode(part_rec))?;
        match txn.commit(&fence_li, None).await {
          Ok(_) => return Ok(prev_ok),
          Err(err) if is_retryable_kv_err(&err) && attempt < 31 => {
            jitter_backoff_sleep(attempt).await;
          }
          Err(KvErr::Undetermined) => {
            keep_blob = true;
            let replaced = prev_coord
              .map(|coord| vec![self.replaced_part_intent(coord, pkey.clone())])
              .unwrap_or_default();
            self
              .note_undetermined_publication(new_coord, replaced)
              .await;
            return Err(KvErr::Undetermined.into());
          }
          Err(err) => return Err(err.into()),
        }
      }
      Err(S3Error::retryable_unavailable(
        "concurrent multipart part publication conflict",
      ))
    }
    .await;
    match result {
      Ok(prev_ok) => {
        if let Some(key) = prev_ok {
          self
            .delete_orphan_blobs(vec![OrphanBlob::Object(key)])
            .await;
        }
        Ok(())
      }
      Err(err) => {
        if !keep_blob {
          self.reclaim_aborted_blob(new_coord, new_ok).await;
        }
        Err(err)
      }
    }
  }

  /// Builds the error returned when reclamation revoked a publication intent.
  pub(crate) fn write_intent_blocked_error() -> S3Error {
    S3Error::new(
      S3ErrCode::ServiceUnavailable,
      "write intent no longer permits publication",
    )
  }

  /// Persists an `Armed` intent for `coord`; the returned guard keeps it in flight.
  pub(crate) async fn arm_write_intent(
    &self,
    coord: ScopedBlobCoord,
    target: WriteIntentTarget,
    ref_key: Vec<u8>,
  ) -> S3Result<InflightBlobGuard> {
    let guard = InflightBlobGuard::new(self.writer_id, coord.ver);
    let rec = WriteIntentRecord {
      coord,
      state: WriteIntentState::Armed,
      target,
      writer_id: self.writer_id,
      paired_key: Vec::new(),
      ref_key,
      created_ms: now_ms(),
    };
    let key = write_intent_key(&coord);
    let kv = self.plane.store();
    let fence = kv.shard_fence(&key)?;
    let item = WriteItem {
      key,
      op: WriteOp::Put(icode::encode(&rec)),
      cond: WriteCond::IfAbsent,
    };
    kv.write_batch(&[fence], &[item], None).await?;
    Ok(guard)
  }

  /// Enforces `max_object_bytes` over every part named by a completion request.
  pub(crate) async fn check_complete_multipart_max_bytes(
    &self,
    session: &AuthSession,
    req: CompleteMultipartMaxBytesReq<'_>,
  ) -> S3Result<()> {
    let CompleteMultipartMaxBytesReq {
      bucket,
      key,
      upload_id_raw,
      body,
      max_object_bytes,
    } = req;
    validate_object_key(key)?;
    let upload_id = parse_upload_id(upload_id_raw)?;
    let res = self
      .authorize_object(
        session,
        bucket,
        key,
        "s3:PutObject",
        CapMask::from_raw(CAP_S3_WRITE),
      )
      .await?;
    let _ = self.load_upload(res.resource_id, upload_id, key).await?;
    let req_parts = parse_complete_multipart_xml(body)?;
    let mut prev_num = 0u32;
    for req_p in &req_parts {
      if req_p.part_number == 0 || req_p.part_number > MAX_PART_NUMBER {
        return Err(S3Error::new(S3ErrCode::InvalidPart, "invalid part number"));
      }
      if req_p.part_number <= prev_num {
        return Err(S3Error::new(
          S3ErrCode::InvalidPartOrder,
          "parts must be ordered in strictly ascending partNumber",
        ));
      }
      prev_num = req_p.part_number;
    }
    if req_parts.is_empty() {
      return Ok(());
    }
    let kv = self.plane.store();
    let (_, pe) = mp_part_range(res.resource_id, upload_id);
    let mut lower = mp_part_key(res.resource_id, upload_id, req_parts[0].part_number);
    let mut req_idx = 0usize;
    let mut total_size = 0u64;
    while req_idx < req_parts.len() {
      let pairs = kv
        .scan(
          &KeyRange::forward(lower.clone(), pe.clone(), MAX_BYTES_PART_SCAN_BATCH),
          None,
          None,
        )
        .await?;
      if pairs.is_empty() {
        return Err(S3Error::new(
          S3ErrCode::InvalidPart,
          format!("part {} does not exist", req_parts[req_idx].part_number),
        ));
      }
      let batch_len = pairs.len();
      let mut last_key = Vec::new();
      for pair in pairs {
        last_key = pair.key;
        if req_idx >= req_parts.len() {
          break;
        }
        let rec: MultipartPartRecord = icode::decode(&pair.val)
          .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt MultipartPartRecord"))?;
        let req_p = &req_parts[req_idx];
        if rec.part_number < req_p.part_number {
          continue;
        }
        if rec.part_number > req_p.part_number {
          return Err(S3Error::new(
            S3ErrCode::InvalidPart,
            format!("part {} does not exist", req_p.part_number),
          ));
        }
        rec.check_scope(res.resource_id, Some((upload_id, &last_key)))?;
        if !etag_matches_str(&rec.etag, &req_p.etag) {
          return Err(S3Error::new(
            S3ErrCode::InvalidPart,
            format!("part {} ETag mismatch", req_p.part_number),
          ));
        }
        total_size = total_size.saturating_add(rec.size_byte);
        if total_size > max_object_bytes {
          return Err(denied("multipart object exceeds scoped max_object_bytes"));
        }
        req_idx += 1;
      }
      if req_idx >= req_parts.len() {
        break;
      }
      if batch_len < MAX_BYTES_PART_SCAN_BATCH {
        return Err(S3Error::new(
          S3ErrCode::InvalidPart,
          format!("part {} does not exist", req_parts[req_idx].part_number),
        ));
      }
      last_key.push(0);
      lower = last_key;
    }
    Ok(())
  }

  /// `POST /{bucket}/{key}?uploads` — initiates a multipart upload.
  pub async fn create_multipart_upload<G>(
    &self,
    ctx: &Ctx<G>,
    session: &AuthSession,
    bucket: &str,
    key: &str,
  ) -> S3Result<Response> {
    validate_object_key(key)?;
    let res = self
      .authorize_object(
        session,
        bucket,
        key,
        "s3:PutObject",
        CapMask::from_raw(CAP_S3_WRITE),
      )
      .await?;
    let (_, lock_cfg, enc_cfg) = self.load_bucket_write_cfgs(res.resource_id).await?;
    let now = now_ms();
    let hdrs = extract_put_headers(ctx, lock_cfg.as_ref(), enc_cfg.as_ref(), now)?;
    let checksum_alg = match ctx.header("x-amz-checksum-algorithm") {
      Some(v) => S3ChecksumAlg::parse(v)? as u8,
      None => 0,
    };
    let (sse_c_alg, sse_c_key_md5) = match &hdrs.sse_c {
      Some(ssec) => (SseCAlg::Aes256, Some(ssec.key_md5_raw)),
      None => (SseCAlg::None, None),
    };
    self
      .sse_provider
      .borrow()
      .ensure_supported(hdrs.sse_alg, &hdrs.sse_kms_key_id)?;
    let upload_id = self.alloc_upload_id().await?;
    let (eff_kms_key_id, sse_env) = if !hdrs.sse_alg.is_none() {
      let (_, eff_id, env) = self.sse_provider.borrow().generate_and_wrap_dek(
        res.resource_id,
        hdrs.sse_alg,
        &hdrs.sse_kms_key_id,
        SseEnvScope::MultipartUpload { key, upload_id },
      )?;
      (eff_id, env)
    } else {
      (String::new(), Vec::new())
    };
    let rec = MultipartUploadRecord {
      key: key.to_owned(),
      content_type: hdrs.content_type,
      checksum_alg,
      sse: SseMeta::from_parts_with_env(
        hdrs.sse_alg,
        eff_kms_key_id.clone(),
        sse_env,
        sse_c_alg,
        sse_c_key_md5,
      ),
      opt: ObjectExtraMeta::build_opt(
        ObjectUserAttrs {
          user_meta: hdrs.user_meta,
          tags: hdrs.tags,
        },
        HttpStdHeaders {
          cache_control: hdrs.cache_control,
          content_disposition: hdrs.content_disposition,
          content_encoding: hdrs.content_encoding,
          content_language: hdrs.content_language,
          expires: hdrs.expires,
        },
        ObjectLockMeta {
          retention_mode: hdrs.retention_mode,
          retain_until_ms: hdrs.retain_until_ms,
          legal_hold: hdrs.legal_hold,
        },
      ),
      created_ms: now,
    };
    let kv = self.plane.store();
    let ukey = mp_upload_key(res.resource_id, upload_id);
    let idx_key = mp_upload_index_key(res.resource_id, key, upload_id);
    let lock_key = bucket_lifecycle_lock_key(res.resource_id);
    let raw_rec = icode::encode(&rec);
    let idx_val = now.to_be_bytes().to_vec();
    for attempt in 0..16_usize {
      let mut txn = kv.begin(None).await?;
      if let Err(err) = txn
        .lock_keys(
          &[lock_key.as_slice()],
          LockMode::Shared,
          LockWaitPolicy::Block,
          None,
        )
        .await
      {
        let _ = txn.rollback().await;
        return Err(err.into());
      }
      if let Err(err) = self.check_locked_bucket(session, &res).await {
        txn.rollback().await?;
        return Err(err);
      }
      let mut fence_li = Vec::new();
      push_unique_fence(kv, &mut fence_li, &ukey)?;
      push_unique_fence(kv, &mut fence_li, &idx_key)?;
      txn.put(ukey.clone(), raw_rec.clone())?;
      txn.put(idx_key.clone(), idx_val.clone())?;
      match txn.commit(&fence_li, None).await {
        Ok(_) => break,
        Err(KvErr::Conflict) if attempt < 15 => continue,
        Err(err) => return Err(err.into()),
      }
    }

    let upload_id_str = format_upload_id(upload_id);
    let xml = render_create_multipart(bucket, key, &upload_id_str);
    let resp = Response::new(StatusCode::OK)
      .header("content-type", "application/xml")
      .body(xml.into_bytes());
    Ok(apply_sse_headers(
      resp,
      hdrs.sse_alg,
      &eff_kms_key_id,
      sse_c_alg,
      sse_c_key_md5,
    ))
  }

  /// `PUT /{bucket}/{key}?partNumber={n}&uploadId={id}` accepting a bounded streaming payload.
  pub(crate) async fn upload_part_stream<G>(
    &self,
    ctx: &Ctx<G>,
    session: &AuthSession,
    target: PartTarget<'_>,
    max_body_len: Option<u64>,
    payload: ReqPayloadStream,
  ) -> S3Result<Response> {
    let PartTarget {
      bucket,
      key,
      part_number,
      upload_id: upload_id_raw,
    } = target;
    validate_object_key(key)?;
    if !(1..=MAX_PART_NUMBER).contains(&part_number) {
      return Err(S3Error::new(
        S3ErrCode::InvalidArgument,
        "partNumber must be between 1 and 10000",
      ));
    }
    let upload_id = parse_upload_id(upload_id_raw)?;
    let res = self
      .authorize_object(
        session,
        bucket,
        key,
        "s3:PutObject",
        CapMask::from_raw(CAP_S3_WRITE),
      )
      .await?;
    let bucket_id = res.resource_id;
    let (up, _) = self.load_upload(bucket_id, upload_id, key).await?;

    let req_ssec = parse_sse_c_headers(ctx, false)?;
    let part_enc_key: Option<[u8; 32]> = if !up.sse.sse_c_alg().is_none() {
      let ssec = req_ssec.as_ref().ok_or_else(|| {
        S3Error::new(
          S3ErrCode::InvalidRequest,
          "SSE-C headers required for encrypted multipart upload",
        )
      })?;
      let matches = up
        .sse
        .sse_c_key_md5()
        .is_some_and(|exp| ct_eq(&ssec.key_md5_raw, &exp));
      if !matches {
        return Err(S3Error::new(
          S3ErrCode::InvalidArgument,
          "SSE-C key does not match CreateMultipartUpload",
        ));
      }
      Some(ssec.key)
    } else {
      if req_ssec.is_some() {
        return Err(S3Error::new(
          S3ErrCode::InvalidRequest,
          "SSE-C headers cannot be added to an unencrypted multipart upload",
        ));
      }
      if !up.sse.sse_alg().is_none() {
        let dek = self.sse_provider.borrow().unwrap_dek(
          bucket_id,
          up.sse.sse_alg(),
          up.sse.kms_key_id(),
          SseEnvScope::MultipartUpload { key, upload_id },
          up.sse.envelope_bytes().unwrap_or(&[]),
        )?;
        Some(*dek.as_bytes())
      } else {
        None
      }
    };

    let part_aad = part_enc_key.as_ref().map(|_| {
      sse_part_aad(
        bucket_id,
        key,
        up.sse.sse_alg(),
        up.sse.kms_key_id(),
        &format_upload_id(upload_id),
        part_number,
      )
    });
    let cipher_arg = part_enc_key
      .as_ref()
      .zip(part_aad.as_ref())
      .map(|(k, a)| (k, a.as_slice()));
    let ingested = self
      .ingest_payload_stream(
        ctx,
        IngestStreamReq {
          session,
          bucket_id,
          target: StreamBlobTarget::Part {
            upload_id,
            part_number,
          },
          cipher: cipher_arg,
          sse_alg: up.sse.sse_alg(),
          kms_key_id: up.sse.kms_key_id(),
          content_type: &up.content_type,
          max_body_len,
          quota: None,
        },
        payload,
      )
      .await?;

    let (
      inline_data,
      blob_coord,
      new_ok,
      _intent_guard,
      crc,
      size_byte,
      stored_byte,
      etag,
      checksum,
    ) = match ingested {
      IngestedPayload::Inline {
        data,
        crc32c,
        plain_size,
        stored_size,
        etag,
        checksum,
        ..
      } => (
        data,
        None,
        None,
        None,
        crc32c,
        plain_size,
        stored_size,
        etag,
        checksum,
      ),
      IngestedPayload::OutOfLine {
        coord,
        obj_key,
        crc32c,
        plain_size,
        stored_size,
        etag,
        checksum,
        intent_guard,
        ..
      } => (
        Vec::new(),
        Some(coord),
        Some(obj_key),
        Some(intent_guard),
        crc32c,
        plain_size,
        stored_size,
        etag,
        checksum,
      ),
    };
    let etag_str = format_etag_bytes(&etag, 0);

    let now = now_ms();
    let part_rec = MultipartPartRecord {
      part_number,
      size_byte,
      etag,
      crc32c: crc,
      checksum,
      blob_coord,
      inline_data,
      stored_byte,
      updated_ms: now,
    };

    self
      .commit_part_record(session, &res, upload_id, &part_rec, new_ok)
      .await?;
    let mut resp = Response::new(StatusCode::OK).header("etag", format!("\"{etag_str}\""));
    resp = apply_checksum_header(resp, checksum);
    Ok(apply_sse_headers(
      resp,
      up.sse.sse_alg(),
      up.sse.kms_key_id(),
      up.sse.sse_c_alg(),
      up.sse.sse_c_key_md5(),
    ))
  }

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
    let mut committed = false;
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
        let _ = txn.rollback().await;
        return Err(S3Error::new(
          S3ErrCode::NoSuchUpload,
          "multipart upload does not exist",
        ));
      };
      let rec: MultipartUploadRecord = icode::decode(&raw)
        .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt MultipartUploadRecord"))?;
      if rec.key != key {
        let _ = txn.rollback().await;
        return Err(S3Error::new(
          S3ErrCode::NoSuchUpload,
          "uploadId does not match object key",
        ));
      }
      let mut fence_li = Vec::new();
      push_unique_fence(kv, &mut fence_li, &ukey)?;
      push_unique_fence(kv, &mut fence_li, &idx_key)?;
      push_unique_fence(kv, &mut fence_li, &cleanup_key)?;
      txn.delete(ukey.clone())?;
      txn.delete(idx_key.clone())?;
      txn.put(cleanup_key.clone(), Vec::new())?;
      match txn.commit(&fence_li, None).await {
        Ok(_) => {
          committed = true;
          break;
        }
        Err(err) if is_retryable_kv_err(&err) && attempt < 31 => {
          jitter_backoff_sleep(attempt).await;
        }
        Err(err) => return Err(err.into()),
      }
    }
    if !committed {
      return Err(S3Error::retryable_unavailable(
        "concurrent abort multipart conflict",
      ));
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
