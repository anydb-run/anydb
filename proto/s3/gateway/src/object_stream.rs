//! Bounded O(1)-memory streaming ingestion for `PutObject` and `UploadPart`.

mod plain;
mod ssec;

use core::cell::RefCell;

use anydb_obj_s3::{INLINE_MAX_BYTE, ObjectCurrentRecord};
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_obj::{ChecksumAlg, CodecKind, ObjKey, ObjMeta, ObjStore, ObjStreamStore, PutCond};
use anydb_spi_tenant::AuthSession;
use anydb_spi_type::{EngineId, TenantId};
use anydb_tenant::ResourceRecord;
use crc32c_simd::crc32c;
use hio::{
  srv::Ctx,
  sync::{AbortToken, TrySendError, mpsc},
};
use hio_exec::{Either, select};

use crate::{
  auth::{check_gate_fresh_synced, refresh_tenant_state},
  bucket_cfg::BucketVersioningState,
  checksum::{SseCustomerKey, SseEnvScope, seal_sse_c_chunked, sse_object_aad, ssec_object_aad},
  error::{S3ErrCode, S3Error, S3Result},
  meta::{
    BLOB_KIND_OBJECT, ChecksumDigest, ObjectExtraMeta, S3Store, ScopedBlobCoord, SseAlg, SseMeta,
    WriteIntentTarget, blob_entry_key, mp_part_key,
  },
  multipart_copy::InflightBlobGuard,
  sha256_stream::PayloadDigestAcc,
  sigv4_chunked::ReqPayloadStream,
  ssec_mp::StreamMpWriteReq,
  usage_ops::{PartQuotaReq, WriteQuotaReq},
  usage_quota::{QuotaReservation, S3QuotaLeaseSpi, S3UsageSink},
};

const UPLOAD_PIPELINE_CAP: usize = 4;

struct StreamFinishStats {
  crc32c: u32,
  plain_size: u64,
  stored_size: u64,
  etag: [u8; 16],
  checksum: Option<ChecksumDigest>,
}

pub(crate) fn is_incompressible_content_type(content_type: &str) -> bool {
  let media = content_type
    .split(';')
    .next()
    .map_or("", str::trim)
    .to_ascii_lowercase();
  media.starts_with("image/")
    || media.starts_with("video/")
    || media.starts_with("audio/")
    || matches!(
      media.as_str(),
      "application/zip"
        | "application/x-zip-compressed"
        | "application/gzip"
        | "application/x-gzip"
        | "application/zstd"
        | "application/x-zstd"
        | "application/x-xz"
        | "application/x-bzip2"
        | "application/x-lz4"
        | "application/x-compressed"
    )
}

pub(crate) fn put_cond_for_payload(is_encrypted: bool, content_type: &str) -> PutCond {
  if is_encrypted || is_incompressible_content_type(content_type) {
    PutCond::if_absent()
      .with_codec(CodecKind::Raw)
      .with_high_entropy_hint(true)
  } else {
    PutCond::if_absent().with_codec(CodecKind::Lz4Fast)
  }
}

pub(crate) type PreparedSseWrite = (Option<([u8; 32], Vec<u8>)>, String);

pub(crate) enum StreamBlobTarget<'a> {
  Object { key: &'a str },
  Part { upload_id: u64, part_number: u32 },
}

pub(crate) struct StreamQuotaCtx<'a> {
  pub session: &'a AuthSession,
  pub res: &'a ResourceRecord,
  pub versioning: BucketVersioningState,
  pub key: &'a str,
  pub known_prev: Option<Option<&'a ObjectCurrentRecord>>,
}

pub(crate) struct IngestStreamReq<'a> {
  pub session: &'a AuthSession,
  pub bucket_id: u64,
  pub target: StreamBlobTarget<'a>,
  pub cipher: Option<(&'a [u8; 32], &'a [u8])>,
  pub sse_alg: SseAlg,
  pub kms_key_id: &'a str,
  pub content_type: &'a str,
  pub max_body_len: Option<u64>,
  pub quota: Option<StreamQuotaCtx<'a>>,
}

struct PlainStreamWriteReq<'a> {
  ok: &'a ObjKey,
  declared_len: Option<u64>,
  content_type: &'a str,
  head_buf: Vec<u8>,
}

struct SsecStreamWriteReq<'a> {
  ok: &'a ObjKey,
  key: &'a [u8; 32],
  aad: &'a [u8],
  plain_len: u64,
  head_buf: Vec<u8>,
}

pub(crate) type StreamWriteParts = (u32, u64, u64, [u8; 16], Option<ChecksumDigest>);

/// Tracks whether preflight already checked bucket `CFG_QUOTA` and confirmed it unconfigured.
pub(crate) enum PreflightQuota<L: S3QuotaLeaseSpi + 'static> {
  Unchecked,
  QuotaUnconfigured,
  Reserved(QuotaReservation<L>),
}

pub(crate) enum IngestedPayload<L: S3QuotaLeaseSpi + 'static> {
  Inline {
    data: Vec<u8>,
    crc32c: u32,
    plain_size: u64,
    stored_size: u64,
    etag: [u8; 16],
    checksum: Option<ChecksumDigest>,
    quota_guard: Option<QuotaReservation<L>>,
  },
  OutOfLine {
    blob_id: u64,
    coord: ScopedBlobCoord,
    obj_key: ObjKey,
    crc32c: u32,
    plain_size: u64,
    stored_size: u64,
    etag: [u8; 16],
    checksum: Option<ChecksumDigest>,
    quota_guard: Option<QuotaReservation<L>>,
    intent_guard: InflightBlobGuard,
  },
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  /// Refreshes tenant CDC state and enforces active S3 write-gate and tenant-quota rules.
  pub(crate) async fn refresh_write_gate(&self, tenant_id: TenantId) -> S3Result<()> {
    refresh_tenant_state(&self.plane, tenant_id).await?;
    let gate = match self.plane.check_gate_fresh(tenant_id) {
      Ok(gate) => gate,
      Err(_) => check_gate_fresh_synced(&self.plane, tenant_id).await?,
    };
    if gate.suspended || !gate.engine_mask.contains(EngineId::S3) {
      return Err(S3Error::new(
        S3ErrCode::AccessDenied,
        "S3 engine disabled or tenant suspended",
      ));
    }
    if gate.quota_exceeded {
      return Err(S3Error::new(
        S3ErrCode::QuotaExceeded,
        "tenant storage quota exceeded",
      ));
    }
    Ok(())
  }

  pub(crate) fn prepare_write_sse(
    &self,
    tenant_id: u64,
    bucket_id: u64,
    key: &str,
    ssec: Option<&SseCustomerKey>,
    sse_alg: SseAlg,
    requested_kms_id: &str,
  ) -> S3Result<PreparedSseWrite> {
    if let Some(sk) = ssec {
      return Ok((
        Some((sk.key, ssec_object_aad(bucket_id, key))),
        String::new(),
      ));
    }
    if !sse_alg.is_none() {
      let (dek, eff_kms_id) =
        self
          .sse_provider
          .borrow()
          .generate_dek_for_tenant(tenant_id, sse_alg, requested_kms_id)?;
      let aad = sse_object_aad(bucket_id, key, sse_alg, &eff_kms_id);
      return Ok((Some((*dek.as_bytes(), aad)), eff_kms_id));
    }
    Ok((None, String::new()))
  }

  pub(crate) fn resolve_read_cipher(
    &self,
    tenant_id: u64,
    bucket_id: u64,
    key: &str,
    cur: &ObjectCurrentRecord,
    ex: Option<&ObjectExtraMeta>,
    req_ssec: Option<&SseCustomerKey>,
  ) -> S3Result<Option<([u8; 32], Vec<u8>)>> {
    if let Some(sk) = req_ssec {
      return Ok(Some((sk.key, ssec_object_aad(bucket_id, key))));
    }
    let scope = SseEnvScope::Object {
      key,
      hlc_ms: cur.updated_ms,
      ver_seq: cur.version_seq,
    };
    match ex.map(|e| &e.sse) {
      Some(SseMeta::Aes256 { env }) => {
        let dek = self.sse_provider.borrow().unwrap_dek_for_tenant(
          tenant_id,
          bucket_id,
          SseAlg::Aes256,
          "",
          scope,
          env,
        )?;
        let aad = sse_object_aad(bucket_id, key, SseAlg::Aes256, "");
        Ok(Some((*dek.as_bytes(), aad)))
      }
      Some(SseMeta::AwsKms { key_id, env }) => {
        let dek = self.sse_provider.borrow().unwrap_dek_for_tenant(
          tenant_id,
          bucket_id,
          SseAlg::AwsKms,
          key_id,
          scope,
          env,
        )?;
        let aad = sse_object_aad(bucket_id, key, SseAlg::AwsKms, key_id);
        Ok(Some((*dek.as_bytes(), aad)))
      }
      None | Some(SseMeta::None | SseMeta::SseC { .. }) => Ok(None),
    }
  }

  async fn alloc_stream_obj_key(
    &self,
    session: &AuthSession,
    bucket_id: u64,
    target: &StreamBlobTarget<'_>,
  ) -> S3Result<(u64, ScopedBlobCoord, ObjKey, InflightBlobGuard)> {
    let blob_id = self.alloc_blob_id().await?;
    let (coord, ref_key) = match target {
      StreamBlobTarget::Object { key } => (
        ScopedBlobCoord::new(session.tenant_id, bucket_id, BLOB_KIND_OBJECT, key, blob_id),
        blob_entry_key(blob_id),
      ),
      StreamBlobTarget::Part {
        upload_id,
        part_number,
      } => (
        ScopedBlobCoord::new_part(
          session.tenant_id,
          bucket_id,
          *upload_id,
          *part_number,
          blob_id,
        ),
        mp_part_key(bucket_id, *upload_id, *part_number),
      ),
    };
    let ok = coord.to_obj_key()?;
    let guard = self
      .arm_write_intent(coord, WriteIntentTarget::NewBlob, ref_key)
      .await?;
    Ok((blob_id, coord, ok, guard))
  }

  async fn reserve_stream_quota(
    &self,
    qctx: &StreamQuotaCtx<'_>,
    target: &StreamBlobTarget<'_>,
    new_size: u64,
  ) -> S3Result<Option<QuotaReservation<L>>> {
    match target {
      StreamBlobTarget::Object { .. } => {
        self
          .reserve_object_write_quota(WriteQuotaReq {
            session: qctx.session,
            res: qctx.res,
            versioning: qctx.versioning,
            key: qctx.key,
            known_prev: qctx.known_prev,
            new_size,
          })
          .await
      }
      StreamBlobTarget::Part {
        upload_id,
        part_number,
      } => {
        self
          .reserve_part_write_quota(PartQuotaReq {
            session: qctx.session,
            res: qctx.res,
            key: qctx.key,
            upload_id: *upload_id,
            part_number: *part_number,
            new_part_size: new_size,
          })
          .await
      }
    }
  }

  /// Streams a request payload into inline storage or `ObjStreamStore::put_stream` in O(chunk) memory.
  pub(crate) async fn ingest_payload_stream<G>(
    &self,
    ctx: &Ctx<G>,
    req: IngestStreamReq<'_>,
    mut payload: ReqPayloadStream,
  ) -> S3Result<IngestedPayload<L>> {
    let IngestStreamReq {
      session,
      bucket_id,
      target,
      cipher,
      sse_alg,
      kms_key_id,
      content_type,
      max_body_len,
      quota: quota_ctx,
    } = req;
    let mut digest_acc = PayloadDigestAcc::from_ctx(ctx)?;
    let declared_len = payload.declared_plain_len();
    if let (Some(limit), Some(d)) = (max_body_len, declared_len)
      && d > limit
    {
      return Err(S3Error::new(
        S3ErrCode::EntityTooLarge,
        "Your proposed upload exceeds the maximum allowed size",
      ));
    }
    // Reserve declared-length quota before confirming `100 Continue` or reading body bytes.
    let pre_quota = match (&quota_ctx, declared_len) {
      (Some(qctx), Some(d)) => match self.reserve_stream_quota(qctx, &target, d).await? {
        Some(guard) => PreflightQuota::Reserved(guard),
        None => PreflightQuota::QuotaUnconfigured,
      },
      _ => PreflightQuota::Unchecked,
    };
    ctx.send_continue().await.map_err(|err| {
      S3Error::new(
        S3ErrCode::InvalidRequest,
        format!("failed sending 100-continue response: {err}"),
      )
    })?;

    let inline_cap = INLINE_MAX_BYTE as usize;

    let mut head_buf = Vec::new();
    let mut reached_eof = false;
    while head_buf.len() <= inline_cap {
      match payload.next_plain_chunk().await? {
        Some(chunk) => {
          if head_buf.is_empty() && chunk.len() > inline_cap {
            head_buf = chunk.into_vec();
            break;
          }
          if head_buf.is_empty() {
            let reserve =
              declared_len.map_or(inline_cap + 1, |d| d.min(inline_cap as u64 + 1) as usize);
            head_buf.reserve(reserve);
          }
          head_buf.extend_from_slice(chunk.as_slice());
        }
        None => {
          reached_eof = true;
          break;
        }
      }
    }

    if reached_eof {
      let plain_size = head_buf.len() as u64;
      if let Some(d) = declared_len
        && d != plain_size
      {
        return Err(S3Error::new(
          S3ErrCode::InvalidArgument,
          "payload size does not match declared Content-Length",
        ));
      }
      digest_acc.update(&head_buf);
      let (etag, checksum) = digest_acc.finish()?;
      let quota_guard = match pre_quota {
        PreflightQuota::Reserved(guard) => Some(guard),
        PreflightQuota::QuotaUnconfigured => None,
        PreflightQuota::Unchecked => match &quota_ctx {
          Some(qctx) => self.reserve_stream_quota(qctx, &target, plain_size).await?,
          None => None,
        },
      };

      if let Some((enc_key, aad)) = cipher {
        let sealed = seal_sse_c_chunked(enc_key, aad, &head_buf)?;
        let crc = crc32c(&sealed);
        let stored_size = sealed.len() as u64;
        if stored_size <= INLINE_MAX_BYTE {
          return Ok(IngestedPayload::Inline {
            data: sealed,
            crc32c: crc,
            plain_size,
            stored_size,
            etag,
            checksum,
            quota_guard,
          });
        }
        let (blob_id, coord, ok, intent_guard) = self
          .alloc_stream_obj_key(session, bucket_id, &target)
          .await?;
        let vcrc = match self.store_large_payload(&ok, &sealed, true, "").await {
          Ok(c) => c,
          Err(err) => {
            self.reclaim_aborted_blob(Some(coord), Some(ok)).await;
            return Err(err);
          }
        };
        return Ok(IngestedPayload::OutOfLine {
          blob_id,
          coord,
          obj_key: ok,
          crc32c: vcrc,
          plain_size,
          stored_size,
          etag,
          checksum,
          quota_guard,
          intent_guard,
        });
      }

      let crc = crc32c(&head_buf);
      return Ok(IngestedPayload::Inline {
        data: head_buf,
        crc32c: crc,
        plain_size,
        stored_size: plain_size,
        etag,
        checksum,
        quota_guard,
      });
    }

    if cipher.is_some() && declared_len.is_none() && matches!(target, StreamBlobTarget::Part { .. })
    {
      return Err(S3Error::new(
        S3ErrCode::InvalidRequest,
        "Content-Length or x-amz-decoded-content-length is required for streaming encrypted multipart parts",
      ));
    }
    if let Some(d) = declared_len
      && (head_buf.len() as u64) > d
    {
      return Err(S3Error::new(
        S3ErrCode::InvalidArgument,
        "payload exceeds declared Content-Length",
      ));
    }

    let (blob_id, coord, ok, intent_guard) = self
      .alloc_stream_obj_key(session, bucket_id, &target)
      .await?;

    let stream_res = if let Some((enc_key, aad)) = cipher {
      if let Some(plain_len) = declared_len {
        self
          .stream_ssec_into_obj(
            SsecStreamWriteReq {
              ok: &ok,
              key: enc_key,
              aad,
              plain_len,
              head_buf,
            },
            payload,
            digest_acc,
          )
          .await
      } else {
        let obj_key = match target {
          StreamBlobTarget::Object { key } => key,
          StreamBlobTarget::Part { .. } => "",
        };
        let stream_tag = format!("stream-{blob_id:016x}");
        self
          .stream_ssec_unknown_len_into_obj(
            StreamMpWriteReq {
              ok: &ok,
              bucket_id,
              obj_key,
              key: enc_key,
              sse_alg,
              kms_key_id,
              stream_tag: &stream_tag,
              head_buf,
            },
            payload,
            digest_acc,
          )
          .await
      }
    } else {
      self
        .stream_plain_into_obj(
          PlainStreamWriteReq {
            ok: &ok,
            declared_len,
            content_type,
            head_buf,
          },
          payload,
          digest_acc,
        )
        .await
    };

    let (crc32c, plain_size, stored_size, etag, checksum) = match stream_res {
      Ok(vals) => vals,
      Err(err) => {
        self.reclaim_aborted_blob(Some(coord), Some(ok)).await;
        return Err(err);
      }
    };

    let quota_guard = match pre_quota {
      PreflightQuota::Reserved(guard) => Some(guard),
      PreflightQuota::QuotaUnconfigured => None,
      PreflightQuota::Unchecked => match &quota_ctx {
        Some(qctx) => {
          if let Err(err) = self.refresh_write_gate(session.tenant_id).await {
            self.reclaim_aborted_blob(Some(coord), Some(ok)).await;
            return Err(err);
          }
          match self.reserve_stream_quota(qctx, &target, plain_size).await {
            Ok(guard) => guard,
            Err(err) => {
              self.reclaim_aborted_blob(Some(coord), Some(ok)).await;
              return Err(err);
            }
          }
        }
        None => None,
      },
    };

    Ok(IngestedPayload::OutOfLine {
      blob_id,
      coord,
      obj_key: ok,
      crc32c,
      plain_size,
      stored_size,
      etag,
      checksum,
      quota_guard,
      intent_guard,
    })
  }
}

async fn send_or_abort(
  tx: &mpsc::Sender<S3Result<Vec<u8>>>,
  abort_tok: &AbortToken,
  item: S3Result<Vec<u8>>,
) -> bool {
  match tx.try_send(item) {
    Ok(()) => true,
    Err(TrySendError::Closed(_)) => false,
    Err(TrySendError::Full(item)) => {
      matches!(
        select(abort_tok.aborted(), tx.send(item)).await,
        Either::Right(Ok(()))
      )
    }
  }
}

fn verify_stream_meta_stats(
  meta: &ObjMeta,
  stats: StreamFinishStats,
) -> S3Result<StreamWriteParts> {
  if meta.size_byte != stats.stored_size {
    return Err(S3Error::new(
      S3ErrCode::InternalError,
      "object store size mismatch after streaming write",
    ));
  }
  if meta.checksum.alg == ChecksumAlg::Crc32c && meta.checksum.value != stats.crc32c {
    return Err(S3Error::new(
      S3ErrCode::InternalError,
      "object store CRC32C mismatch after streaming write",
    ));
  }
  Ok((
    stats.crc32c,
    stats.plain_size,
    stats.stored_size,
    stats.etag,
    stats.checksum,
  ))
}

pub(crate) fn verify_stream_meta_and_digest(
  meta: &ObjMeta,
  crc: u32,
  plain_size: u64,
  expected_stored: u64,
  digest_cell: RefCell<Option<PayloadDigestAcc>>,
) -> S3Result<StreamWriteParts> {
  if meta.size_byte != expected_stored {
    return Err(S3Error::new(
      S3ErrCode::InternalError,
      "object store size mismatch after streaming write",
    ));
  }
  if meta.checksum.alg == ChecksumAlg::Crc32c && meta.checksum.value != crc {
    return Err(S3Error::new(
      S3ErrCode::InternalError,
      "object store CRC32C mismatch after streaming write",
    ));
  }
  let acc = digest_cell
    .into_inner()
    .ok_or_else(|| S3Error::new(S3ErrCode::InternalError, "missing digest accumulator"))?;
  let (etag, csum) = acc.finish()?;
  Ok((crc, plain_size, expected_stored, etag, csum))
}
