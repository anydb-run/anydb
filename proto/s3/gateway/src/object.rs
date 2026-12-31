//! S3 object operations (`PutObject`, `GetObject`, `HeadObject`).

use core::{
  cell::{Cell, RefCell},
  mem::take,
};

use anydb_obj_s3::{BlobRef, ObjectCurrentRecord, key::object_current_key};
use anydb_spi_kv::{CdcSource, KeyVersion, KvErr, KvStore, KvTxn, WriteCond};
use anydb_spi_obj::{
  ChecksumAlg, DEFAULT_CHUNK_BYTE, MAX_SMALL_OBJ_BYTE, ObjKey, ObjStore, ObjStreamStore,
  StreamPutInit,
};
use anydb_spi_tenant::{AuthSession, CapMask};
use crc32c_simd::crc32c;
use hio::srv::{Ctx, Response, StatusCode};

use crate::{
  auth::{CAP_S3_WRITE, QueryParams, now_ms, refresh_tenant_state},
  checksum::{apply_checksum_header, parse_http_or_iso_secs},
  epoch_alloc::{begin_locked_txn, jitter_backoff_sleep, should_retry_after_rollback},
  error::{S3ErrCode, S3Error, S3Result, is_retryable_kv_err, retry_s3_kv},
  meta::{
    HttpStdHeaders, ObjectExtraMeta, ObjectLockMeta, ObjectUserAttrs, RETENTION_COMPLIANCE,
    RETENTION_NONE, S3Store, SseAlg, SseCAlg, SseMeta, bucket_lifecycle_lock_key,
    etag_header_matches, extra_meta_key, format_etag_bytes, publication_error,
  },
  multipart::apply_sse_headers,
  object_stream::{IngestStreamReq, StreamBlobTarget, StreamQuotaCtx, put_cond_for_payload},
  object_version::{
    PutWriteOutcome, PutWriteSpec, WriteObjectOutcome, WriteObjectSpec, apply_put_write_headers,
    extract_put_headers,
  },
  pack::{PackPutReq, PutIngestOutcome, into_stream_outcome, pack_put_target},
  sigv4_chunked::ReqPayloadStream,
  usage_ops::WriteUsageCommit,
  usage_quota::{QuotaReservation, S3QuotaLeaseSpi, S3UsageSink},
  xml::{format_http_date_ms, format_iso8601_ms},
};

/// Target coordinates for streaming an S3 object upload (`PutObject`).
pub(crate) struct PutStreamTarget<'a> {
  pub(crate) bucket: &'a str,
  pub(crate) key: &'a str,
}

pub(crate) fn validate_object_key(key: &str) -> S3Result<()> {
  if key.is_empty() || key.len() > 1024 || key.as_bytes().contains(&0) {
    return Err(S3Error::new(
      S3ErrCode::InvalidArgument,
      "invalid S3 object key",
    ));
  }
  Ok(())
}

fn push_json_escaped(out: &mut String, raw: &str) {
  use core::fmt::Write as _;
  for ch in raw.chars() {
    match ch {
      '"' => out.push_str("\\\""),
      '\\' => out.push_str("\\\\"),
      '\n' => out.push_str("\\n"),
      '\r' => out.push_str("\\r"),
      '\t' => out.push_str("\\t"),
      c if c.is_control() => {
        let _ = write!(out, "\\u{:04x}", c as u32);
      }
      c => out.push(c),
    }
  }
}

pub(crate) fn build_event_payload(
  bucket_id: u64,
  bucket: &str,
  key: &str,
  etag: &str,
  size_byte: u64,
  version_id: Option<&str>,
) -> Vec<u8> {
  use core::fmt::Write as _;
  let mut out = String::with_capacity(64 + bucket.len() + key.len() + etag.len());
  let _ = write!(out, "{{\"bucket_id\":{bucket_id},\"bucket\":\"");
  push_json_escaped(&mut out, bucket);
  out.push_str("\",\"key\":\"");
  push_json_escaped(&mut out, key);
  out.push_str("\",\"etag\":\"");
  push_json_escaped(&mut out, etag);
  let _ = write!(out, "\",\"size\":{size_byte}");
  if let Some(vid) = version_id {
    out.push_str(",\"version_id\":\"");
    push_json_escaped(&mut out, vid);
    out.push('"');
  }
  out.push('}');
  out.into_bytes()
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  pub(crate) async fn store_large_payload(
    &self,
    obj_key: &ObjKey,
    data: &[u8],
    already_encrypted: bool,
    content_type: &str,
  ) -> S3Result<u32> {
    let crc = crc32c(data);
    let cond = put_cond_for_payload(already_encrypted, content_type);
    let meta = if data.len() <= MAX_SMALL_OBJ_BYTE {
      self.obj.put(obj_key, data, cond).await?
    } else {
      let init = StreamPutInit::new(obj_key.clone(), cond).with_checksum_alg(ChecksumAlg::Crc32c);
      let offset = RefCell::new(0usize);
      self
        .obj
        .put_stream(init, || {
          let mut pos = offset.borrow_mut();
          let chunk = if *pos >= data.len() {
            None
          } else {
            let end = (*pos + DEFAULT_CHUNK_BYTE).min(data.len());
            let slice = data[*pos..end].to_vec();
            *pos = end;
            Some(slice)
          };
          async move { Ok(chunk) }
        })
        .await?
    };
    if meta.size_byte != data.len() as u64 {
      return Err(S3Error::new(
        S3ErrCode::InternalError,
        "object store size mismatch after write",
      ));
    }
    if meta.checksum.alg == ChecksumAlg::Crc32c && meta.checksum.value != crc {
      return Err(S3Error::new(
        S3ErrCode::InternalError,
        "object store CRC32C mismatch after write",
      ));
    }
    Ok(crc)
  }

  /// `PUT /{bucket}/{key}` — writes inline (`<= 16 KiB`) or via `ObjStore` (`> 16 KiB`).
  pub async fn put_object<G>(
    &self,
    ctx: &Ctx<G>,
    session: &AuthSession,
    bucket: &str,
    key: &str,
    data: &[u8],
  ) -> S3Result<Response> {
    let payload = ReqPayloadStream::from_slice(data.to_vec());
    let target = PutStreamTarget { bucket, key };
    self
      .put_object_stream(ctx, session, target, None, payload)
      .await
  }

  /// `PUT /{bucket}/{key}` accepting a bounded streaming request payload.
  pub(crate) async fn put_object_stream<G>(
    &self,
    ctx: &Ctx<G>,
    session: &AuthSession,
    target: PutStreamTarget<'_>,
    max_body_len: Option<u64>,
    payload: ReqPayloadStream,
  ) -> S3Result<Response> {
    let PutStreamTarget { bucket, key } = target;
    validate_object_key(key)?;
    let res = retry_s3_kv(8, || async {
      self
        .authorize_object(
          session,
          bucket,
          key,
          "s3:PutObject",
          CapMask::from_raw(CAP_S3_WRITE),
        )
        .await
    })
    .await?;
    let bucket_id = res.resource_id;
    let if_match = ctx.header("if-match");
    let if_none_match = ctx.header("if-none-match");

    let existing = if if_match.is_some() || if_none_match.is_some() {
      let loaded = self.load_current_object(bucket_id, key).await?;
      check_write_preconditions(loaded.as_ref(), if_match, if_none_match)?;
      Some(loaded)
    } else {
      None
    };

    let (versioning, lock_cfg, enc_cfg) =
      retry_s3_kv(8, || async { self.load_bucket_write_cfgs(bucket_id).await }).await?;
    let now = now_ms();
    let hdrs = extract_put_headers(ctx, lock_cfg.as_ref(), enc_cfg.as_ref(), now)?;
    let out = self
      .execute_put_write_bounded(
        ctx,
        session,
        PutWriteSpec {
          res: &res,
          bucket,
          key,
          versioning,
          hdrs,
          existing,
          if_match,
          if_none_match,
          event_kind: "put",
        },
        max_body_len,
        payload,
      )
      .await?;
    Ok(apply_put_write_headers(
      Response::new(StatusCode::OK).header("etag", format!("\"{}\"", out.etag_str)),
      &out,
    ))
  }

  pub(crate) async fn execute_put_write<G>(
    &self,
    ctx: &Ctx<G>,
    session: &AuthSession,
    spec: PutWriteSpec<'_>,
    payload: ReqPayloadStream,
  ) -> S3Result<PutWriteOutcome> {
    self
      .execute_put_write_bounded(ctx, session, spec, None, payload)
      .await
  }

  pub(crate) async fn execute_put_write_bounded<G>(
    &self,
    ctx: &Ctx<G>,
    session: &AuthSession,
    spec: PutWriteSpec<'_>,
    max_body_len: Option<u64>,
    payload: ReqPayloadStream,
  ) -> S3Result<PutWriteOutcome> {
    let PutWriteSpec {
      res,
      bucket,
      key,
      versioning,
      hdrs,
      existing,
      if_match,
      if_none_match,
      event_kind,
    } = spec;
    let bucket_id = res.resource_id;

    let (sse_c_alg, sse_c_key_md5) = match &hdrs.sse_c {
      Some(ssec) => (SseCAlg::Aes256, Some(ssec.key_md5_raw)),
      None => (SseCAlg::None, None),
    };
    let (write_cipher, eff_kms_key_id) = self.prepare_write_sse(
      bucket_id,
      key,
      hdrs.sse_c.as_ref(),
      hdrs.sse_alg,
      &hdrs.sse_kms_key_id,
    )?;
    let sse_dek = (!hdrs.sse_alg.is_none())
      .then(|| write_cipher.as_ref().map(|(k, _)| *k))
      .flatten();
    let cipher_arg = write_cipher.as_ref().map(|(k, a)| (k, a.as_slice()));
    let known_prev = existing.as_ref().map(|opt| opt.as_ref().map(|(c, _)| c));
    let ingested = if let Some((plain_len, _stored)) =
      pack_put_target(payload.declared_plain_len(), cipher_arg.is_some())
    {
      self
        .ingest_and_pack_put(
          ctx,
          PackPutReq {
            session,
            res,
            bucket_id,
            key,
            versioning,
            cipher: cipher_arg,
            max_body_len,
            declared_plain_len: plain_len,
            content_type: &hdrs.content_type,
            known_prev,
          },
          payload,
        )
        .await?
    } else {
      let stream = self
        .ingest_payload_stream(
          ctx,
          IngestStreamReq {
            session,
            bucket_id,
            target: StreamBlobTarget::Object { key },
            cipher: cipher_arg,
            sse_alg: hdrs.sse_alg,
            kms_key_id: &eff_kms_key_id,
            content_type: &hdrs.content_type,
            max_body_len,
            quota: Some(StreamQuotaCtx {
              session,
              res,
              versioning,
              key,
              known_prev,
            }),
          },
          payload,
        )
        .await?;
      into_stream_outcome(stream)
    };
    let PutIngestOutcome {
      placement,
      crc32c: crc,
      size_byte,
      etag,
      checksum,
      mut quota_guard,
      inline_data,
      blob_entry,
      blob_ref: packed_ref,
      mut new_obj_key,
      intent_guard: _intent_guard,
      packed_release,
    } = ingested;
    let etag_str = format_etag_bytes(&etag, 0);
    let new_coord = blob_entry.as_ref().map(|entry| entry.blob_coord);

    // Streaming >50ms payloads can outlive the 50ms CDC freshness window; refresh before event staging.
    if let Err(err) = retry_s3_kv(8, || async {
      refresh_tenant_state(&self.plane, session.tenant_id).await
    })
    .await
    {
      self.reclaim_aborted_blob(new_coord, new_obj_key).await;
      self
        .reclaim_aborted_packed_publication(new_coord, packed_release)
        .await;
      return Err(err);
    }

    let kv = self.plane.store();
    let cur_key = object_current_key(bucket_id, key);
    let ex_key = extra_meta_key(bucket_id, key);
    let lock_key = bucket_lifecycle_lock_key(bucket_id);
    let sse_alg = hdrs.sse_alg;
    // Build retry-invariant metadata and blob reference templates once outside the retry loop.
    let base_extra_rec = ObjectExtraMeta {
      crc32c: crc,
      blob_coord: new_coord,
      content_type: hdrs.content_type,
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
      checksum,
      sse: SseMeta::from_parts_with_env(
        sse_alg,
        if sse_c_alg.is_none() && sse_alg == SseAlg::AwsKms {
          eff_kms_key_id.clone()
        } else {
          String::new()
        },
        Vec::new(),
        sse_c_alg,
        sse_c_key_md5,
      ),
      ext_flags: 0,
      hlc_logical: 0,
    };
    let base_blob_ref = packed_ref.or_else(|| {
      blob_entry.as_ref().map(|entry| BlobRef {
        blob_id: entry.blob_id,
        pack_id: 0,
        offset: 0,
        len: entry.size_byte,
        packed: false,
        pool_id: 0,
      })
    });
    let mut tpl = (inline_data, base_blob_ref, blob_entry, base_extra_rec);

    const PUT_RETRY_LIMIT: usize = 32;
    let commit_undetermined = Cell::new(false);
    let commit_res: S3Result<(WriteObjectOutcome, KeyVersion, u64)> = async {
      for attempt in 0..PUT_RETRY_LIMIT {
        let commit_now = now_ms();
        let mut txn = match begin_locked_txn(kv, &[lock_key.as_slice()], &[]).await {
          Ok(t) => t,
          Err(err) if err.is_retryable() && attempt + 1 < PUT_RETRY_LIMIT => {
            jitter_backoff_sleep(attempt).await;
            continue;
          }
          Err(err) => return Err(err),
        };
        if let Err(err) = self
          .check_publication(session, res, quota_guard.as_ref())
          .await
        {
          should_retry_after_rollback(txn, err, attempt, PUT_RETRY_LIMIT).await?;
          continue;
        }
        let mut fence_li = Vec::new();
        if let Some(coord) = new_coord {
          match self
            .consume_write_intent_in_txn(&mut txn, &mut fence_li, coord)
            .await
          {
            Ok(true) => {}
            Ok(false) => {
              let _ = txn.rollback().await;
              new_obj_key = None;
              return Err(Self::write_intent_blocked_error());
            }
            Err(err) => {
              should_retry_after_rollback(txn, err, attempt, PUT_RETRY_LIMIT).await?;
              continue;
            }
          }
        }
        let batch_res = match txn.batch_get(&[&cur_key, &ex_key], None).await {
          Ok(vals) => vals,
          Err(err) => {
            should_retry_after_rollback(txn, err.into(), attempt, PUT_RETRY_LIMIT).await?;
            continue;
          }
        };
        let mut prev_vals = batch_res.into_iter();
        let prev_cur = prev_vals
          .next()
          .flatten()
          .map(|raw| {
            icode::decode::<ObjectCurrentRecord>(&raw)
              .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectCurrentRecord"))
          })
          .transpose()?;
        let prev_ex = prev_vals
          .next()
          .flatten()
          .map(|raw| {
            icode::decode::<ObjectExtraMeta>(&raw)
              .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectExtraMeta"))
          })
          .transpose()?;
        let prev_pair = prev_cur.as_ref().map(|c| (c.clone(), prev_ex));
        if let Err(err) = check_write_preconditions(prev_pair.as_ref(), if_match, if_none_match) {
          let _ = txn.rollback().await;
          return Err(err);
        }

        let cond = if if_none_match.is_some_and(|v| v.trim() == "*") && prev_pair.is_none() {
          WriteCond::IfAbsent
        } else {
          WriteCond::None
        };
        let (inline_data, blob_ref, new_blob_entry, extra_rec) = if attempt + 1 == PUT_RETRY_LIMIT {
          take(&mut tpl)
        } else {
          tpl.clone()
        };

        let out = match self
          .write_object_records_in_txn(
            &mut txn,
            &mut fence_li,
            WriteObjectSpec {
              versioning,
              bucket_id,
              bucket,
              key,
              now: commit_now,
              size_byte,
              etag,
              multipart_parts: 0,
              placement,
              inline_data,
              blob_ref,
              new_blob_entry,
              extra_rec,
              sse_dek,
              prev_cur: prev_cur.as_ref(),
              write_cur_cond: cond,
              session,
              event_kind,
              etag_str: &etag_str,
            },
          )
          .await
        {
          Ok(o) => o,
          Err(err) => {
            should_retry_after_rollback(txn, err, attempt, PUT_RETRY_LIMIT).await?;
            continue;
          }
        };

        match QuotaReservation::publish(&mut quota_guard, txn, &fence_li, out.delta).await? {
          Ok(commit) => return Ok((out, KeyVersion::new(commit.commit_ts), commit_now)),
          Err(KvErr::AlreadyExists) if if_none_match.is_some() => {
            return Err(S3Error::new(
              S3ErrCode::PreconditionFailed,
              "concurrent conditional conflict",
            ));
          }
          Err(err) if is_retryable_kv_err(&err) && attempt + 1 < PUT_RETRY_LIMIT => {
            jitter_backoff_sleep(attempt).await;
            continue;
          }
          Err(KvErr::Conflict) if if_match.is_some() || if_none_match.is_some() => {
            return Err(S3Error::new(
              S3ErrCode::PreconditionFailed,
              "concurrent conditional conflict",
            ));
          }
          Err(err) => {
            let undetermined = err == KvErr::Undetermined;
            commit_undetermined.set(undetermined);
            let s3err = publication_error(err, &mut new_obj_key);
            if undetermined {
              self
                .note_undetermined_publication(
                  new_coord,
                  self.retired_object_intents(&out.orphan_blobs),
                )
                .await;
            }
            return Err(s3err);
          }
        }
      }
      Err(S3Error::new(
        S3ErrCode::ServiceUnavailable,
        "concurrent object write conflict",
      ))
    }
    .await;

    let (outcome, commit_ts, commit_now) = match commit_res {
      Ok(ok) => ok,
      Err(err) => {
        self.reclaim_aborted_blob(new_coord, new_obj_key).await;
        if !commit_undetermined.get() {
          self
            .reclaim_aborted_packed_publication(new_coord, packed_release)
            .await;
        }
        return Err(err);
      }
    };
    let had_quota_guard = quota_guard.is_some();
    drop(quota_guard);
    self.record_write_usage(WriteUsageCommit {
      tenant_id: session.tenant_id,
      res,
      commit_ts,
      delta: outcome.delta,
      ingress_bytes: size_byte,
      now_ms: commit_now,
      had_quota_guard,
    });
    self.apply_obj_stat_delta(outcome.stat_delta).await;
    if !outcome.orphan_blobs.is_empty() {
      self.delete_orphan_blobs(outcome.orphan_blobs).await;
    }
    Ok(PutWriteOutcome {
      etag_str,
      version_id: outcome.version_id,
      sse_alg,
      eff_kms_key_id,
      sse_c_alg,
      sse_c_key_md5,
      checksum,
    })
  }
}

pub(crate) fn check_write_preconditions(
  existing: Option<&(ObjectCurrentRecord, Option<ObjectExtraMeta>)>,
  if_match: Option<&str>,
  if_none_match: Option<&str>,
) -> S3Result<()> {
  if let Some(m) = if_match {
    let Some((cur, _ex)) = existing else {
      return Err(S3Error::new(
        S3ErrCode::PreconditionFailed,
        "If-Match target object does not exist",
      ));
    };
    let etag = format_etag_bytes(&cur.etag, cur.multipart_parts);
    if !etag_header_matches(m, &etag) {
      return Err(S3Error::new(
        S3ErrCode::PreconditionFailed,
        "If-Match ETag mismatch",
      ));
    }
  }
  if let Some(nm) = if_none_match
    && let Some((cur, _ex)) = existing
  {
    let etag = format_etag_bytes(&cur.etag, cur.multipart_parts);
    if etag_header_matches(nm, &etag) {
      return Err(S3Error::new(
        S3ErrCode::PreconditionFailed,
        "If-None-Match condition failed",
      ));
    }
  }
  Ok(())
}

pub(crate) fn apply_object_headers(
  mut resp: Response,
  query: &QueryParams,
  etag: &str,
  updated_ms: u64,
  version_seq: u64,
  extra: Option<&ObjectExtraMeta>,
) -> Response {
  resp = resp
    .header("etag", format!("\"{etag}\""))
    .header("last-modified", format_http_date_ms(updated_ms))
    .header("accept-ranges", "bytes");

  let mut content_type = extra
    .filter(|e| !e.content_type.is_empty())
    .map_or("application/octet-stream", |e| e.content_type.as_str());
  if let Some(ov) = query.get("response-content-type") {
    content_type = ov;
  }
  resp = resp.header("content-type", content_type.to_owned());

  if let Some(ex) = extra {
    for (k, v) in ex.user_meta() {
      resp = resp.header(format!("x-amz-meta-{k}"), v.clone());
    }
    if let Some(vid) = ex.stored_version(updated_ms, version_seq).format_http() {
      resp = resp.header("x-amz-version-id", vid);
    }
    if !ex.tags().is_empty() {
      resp = resp.header("x-amz-tagging-count", ex.tags().len().to_string());
    }
    resp = apply_sse_headers(
      resp,
      ex.sse.sse_alg(),
      ex.sse.kms_key_id(),
      ex.sse.sse_c_alg(),
      ex.sse.sse_c_key_md5(),
    );
    if ex.retention_mode() != RETENTION_NONE {
      let m = if ex.retention_mode() == RETENTION_COMPLIANCE {
        "COMPLIANCE"
      } else {
        "GOVERNANCE"
      };
      resp = resp.header("x-amz-object-lock-mode", m).header(
        "x-amz-object-lock-retain-until-date",
        format_iso8601_ms(ex.retain_until_ms()),
      );
    }
    if ex.legal_hold() {
      resp = resp.header("x-amz-object-lock-legal-hold", "ON");
    }
    resp = apply_checksum_header(resp, ex.checksum);
  }

  use ObjectExtraMeta as Ex;
  let opt_hdr = |q: &str, f: fn(&Ex) -> &str| -> Option<String> {
    query
      .get(q)
      .or_else(|| extra.map(f).filter(|s| !s.is_empty()))
      .map(str::to_owned)
  };
  if let Some(v) = opt_hdr("response-cache-control", Ex::cache_control) {
    resp = resp.header("cache-control", v);
  }
  if let Some(v) = opt_hdr("response-content-disposition", Ex::content_disposition) {
    resp = resp.header("content-disposition", v);
  }
  if let Some(v) = opt_hdr("response-content-encoding", Ex::content_encoding) {
    resp = resp.header("content-encoding", v);
  }
  if let Some(v) = opt_hdr("response-content-language", Ex::content_language) {
    resp = resp.header("content-language", v);
  }
  if let Some(v) = opt_hdr("response-expires", Ex::expires) {
    resp = resp.header("expires", v);
  }
  resp
}

pub(crate) fn check_read_preconditions<G>(
  ctx: &Ctx<G>,
  etag: &str,
  updated_ms: u64,
  copy_source: bool,
) -> S3Result<Option<Response>> {
  let (h_match, h_none, h_mod_since, h_unmod_since) = if copy_source {
    (
      "x-amz-copy-source-if-match",
      "x-amz-copy-source-if-none-match",
      "x-amz-copy-source-if-modified-since",
      "x-amz-copy-source-if-unmodified-since",
    )
  } else {
    (
      "if-match",
      "if-none-match",
      "if-modified-since",
      "if-unmodified-since",
    )
  };
  if let Some(m) = ctx.header(h_match)
    && !etag_header_matches(m, etag)
  {
    return Err(S3Error::new(
      S3ErrCode::PreconditionFailed,
      "If-Match failed",
    ));
  }
  if let Some(nm) = ctx.header(h_none)
    && etag_header_matches(nm, etag)
  {
    if copy_source {
      return Err(S3Error::new(
        S3ErrCode::PreconditionFailed,
        "copy source If-None-Match failed",
      ));
    }
    return Ok(Some(
      Response::new(StatusCode::NOT_MODIFIED).header("etag", format!("\"{etag}\"")),
    ));
  }
  let obj_secs = i64::try_from(updated_ms / 1_000).unwrap_or(0);
  if let Some(ims) = ctx.header(h_mod_since)
    && let Some(since_secs) = parse_http_or_iso_secs(ims)
    && obj_secs <= since_secs
  {
    if copy_source {
      return Err(S3Error::new(
        S3ErrCode::PreconditionFailed,
        "copy source If-Modified-Since failed",
      ));
    }
    return Ok(Some(
      Response::new(StatusCode::NOT_MODIFIED).header("etag", format!("\"{etag}\"")),
    ));
  }
  if let Some(ius) = ctx.header(h_unmod_since)
    && let Some(unmod_secs) = parse_http_or_iso_secs(ius)
    && obj_secs > unmod_secs
  {
    return Err(S3Error::new(
      S3ErrCode::PreconditionFailed,
      "If-Unmodified-Since failed",
    ));
  }
  Ok(None)
}
