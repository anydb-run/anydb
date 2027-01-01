//! Bounded O(1)-memory streaming ingestion for `PutObject` and `UploadPart`.

use core::{cell::RefCell, mem};
use std::{collections::VecDeque, rc::Rc};

use anydb_obj_s3::{INLINE_MAX_BYTE, ObjectCurrentRecord};
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_obj::{
  ChecksumAlg, CodecKind, DEFAULT_CHUNK_BYTE, ObjErr, ObjKey, ObjMeta, ObjStore, ObjStreamStore,
  PutCond, StreamPutInit,
};
use anydb_spi_tenant::AuthSession;
use anydb_spi_type::{EngineId, TenantId};
use anydb_tenant::ResourceRecord;
use chunk_aead::{ChunkCfg, ChunkCoalescer};
use crc32c_simd::{crc32c, crc32c_append};
use hio::{
  srv::Ctx,
  sync::{AbortGuard, AbortToken, TryRecvError, TrySendError, mpsc},
};
use hio_exec::{Either, select, spawn_local};

use crate::{
  auth::{check_gate_fresh_synced, refresh_tenant_state},
  bucket_cfg::BucketVersioningState,
  checksum::{
    SSEC_CHUNK_BYTE, SseCustomerKey, SseEnvScope, chunked_sealed_total_len, map_chunk_err,
    seal_sse_c_chunked, sse_object_aad, ssec_object_aad,
  },
  error::{S3ErrCode, S3Error, S3Result},
  meta::{
    BLOB_KIND_OBJECT, ChecksumDigest, ObjectExtraMeta, S3Store, ScopedBlobCoord, SseAlg, SseMeta,
    WriteIntentTarget, blob_entry_key, mp_part_key,
  },
  multipart_copy::InflightBlobGuard,
  sha256_stream::PayloadDigestAcc,
  sigv4_chunked::{PayloadChunk, ReqPayloadStream},
  ssec_mp::StreamMpWriteReq,
  usage_ops::WriteQuotaReq,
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
      let (dek, eff_kms_id) = self
        .sse_provider
        .borrow()
        .generate_dek(sse_alg, requested_kms_id)?;
      let aad = sse_object_aad(bucket_id, key, sse_alg, &eff_kms_id);
      return Ok((Some((*dek.as_bytes(), aad)), eff_kms_id));
    }
    Ok((None, String::new()))
  }

  pub(crate) fn resolve_read_cipher(
    &self,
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
        let dek =
          self
            .sse_provider
            .borrow()
            .unwrap_dek(bucket_id, SseAlg::Aes256, "", scope, env)?;
        let aad = sse_object_aad(bucket_id, key, SseAlg::Aes256, "");
        Ok(Some((*dek.as_bytes(), aad)))
      }
      Some(SseMeta::AwsKms { key_id, env }) => {
        let dek =
          self
            .sse_provider
            .borrow()
            .unwrap_dek(bucket_id, SseAlg::AwsKms, key_id, scope, env)?;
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
    new_size: u64,
  ) -> S3Result<Option<QuotaReservation<L>>> {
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
      (Some(qctx), Some(d)) => match self.reserve_stream_quota(qctx, d).await? {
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

    let inline_cap = usize::try_from(INLINE_MAX_BYTE).unwrap_or(16 * 1024);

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
            let reserve = declared_len
              .and_then(|d| usize::try_from(d).ok())
              .map_or(inline_cap + 1, |d| d.min(inline_cap + 1));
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
          Some(qctx) => self.reserve_stream_quota(qctx, plain_size).await?,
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
          match self.reserve_stream_quota(qctx, plain_size).await {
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

  async fn stream_plain_into_obj(
    &self,
    req: PlainStreamWriteReq<'_>,
    payload: ReqPayloadStream,
    digest_acc: PayloadDigestAcc,
  ) -> S3Result<StreamWriteParts> {
    let PlainStreamWriteReq {
      ok,
      declared_len,
      content_type,
      head_buf,
    } = req;
    let cond = put_cond_for_payload(false, content_type);
    let init = StreamPutInit::new(ok.clone(), cond).with_checksum_alg(ChecksumAlg::Crc32c);

    if declared_len.is_some_and(|d| d <= DEFAULT_CHUNK_BYTE as u64) {
      let coalescer_cell = RefCell::new(PlainChunkCoalescer::new(
        head_buf,
        payload,
        digest_acc,
        declared_len,
      ));
      let err_cell: RefCell<Option<S3Error>> = RefCell::new(None);
      let put_res = self
        .obj
        .put_stream(init, || async {
          let res = {
            let mut co = coalescer_cell.borrow_mut();
            co.next_chunk().await
          };
          match res {
            Ok(chunk) => Ok(chunk),
            Err(err) => {
              *err_cell.borrow_mut() = Some(err);
              Err(ObjErr::Cancelled)
            }
          }
        })
        .await;
      if let Some(err) = err_cell.into_inner() {
        return Err(err);
      }
      let meta = put_res?;
      let stats = coalescer_cell.into_inner().finish()?;
      return verify_stream_meta_stats(&meta, stats);
    }

    let (tx, rx) = mpsc::channel::<S3Result<Vec<u8>>>(UPLOAD_PIPELINE_CAP);
    let abort_guard = AbortGuard::new();
    let abort_tok = abort_guard.token();
    let stats_slot: Rc<RefCell<Option<StreamFinishStats>>> = Rc::new(RefCell::new(None));
    let producer_init = RefCell::new(Some((
      PlainChunkCoalescer::new(head_buf, payload, digest_acc, declared_len),
      tx,
      abort_tok,
      Rc::clone(&stats_slot),
    )));
    let rx_cell = RefCell::new(Some(rx));
    let err_cell: RefCell<Option<S3Error>> = RefCell::new(None);

    let put_res = self
      .obj
      .put_stream(init, || async {
        if let Some((coalescer, tx, abort_tok, stats_out)) = producer_init.borrow_mut().take() {
          spawn_plain_producer(coalescer, tx, abort_tok, stats_out);
        }
        let Some(mut r) = rx_cell.borrow_mut().take() else {
          return Err(ObjErr::Cancelled);
        };
        let item = match r.try_recv() {
          Ok(v) => Some(v),
          Err(TryRecvError::Closed) => None,
          Err(TryRecvError::Empty) => r.recv().await,
        };
        *rx_cell.borrow_mut() = Some(r);
        match item {
          Some(Ok(chunk)) => Ok(Some(chunk)),
          Some(Err(err)) => {
            *err_cell.borrow_mut() = Some(err);
            Err(ObjErr::Cancelled)
          }
          None => Ok(None),
        }
      })
      .await;
    drop(abort_guard);

    if let Some(err) = err_cell.into_inner() {
      return Err(err);
    }
    let meta = put_res?;
    let stats = stats_slot
      .borrow_mut()
      .take()
      .ok_or_else(|| S3Error::new(S3ErrCode::InternalError, "missing stream upload stats"))?;
    verify_stream_meta_stats(&meta, stats)
  }

  async fn stream_ssec_into_obj(
    &self,
    req: SsecStreamWriteReq<'_>,
    payload: ReqPayloadStream,
    mut digest_acc: PayloadDigestAcc,
  ) -> S3Result<StreamWriteParts> {
    let SsecStreamWriteReq {
      ok,
      key,
      aad,
      plain_len,
      head_buf,
    } = req;
    let expected_stored = chunked_sealed_total_len(plain_len, SSEC_CHUNK_BYTE as u32)?;
    let cond = put_cond_for_payload(true, "");
    let init = StreamPutInit::new(ok.clone(), cond).with_checksum_alg(ChecksumAlg::Crc32c);

    let mut coalescer_init = ChunkCoalescer::new(ChunkCfg::default(), Some((key, aad)), plain_len)
      .map_err(map_chunk_err)?;
    let mut ready_head = VecDeque::new();
    if !head_buf.is_empty() {
      digest_acc.update(&head_buf);
      push_ssec_slice_queued(&mut coalescer_init, &head_buf, &mut ready_head)?;
    }

    if plain_len <= DEFAULT_CHUNK_BYTE as u64 {
      let payload_cell = RefCell::new(Some(payload));
      let digest_cell = RefCell::new(Some(digest_acc));
      let coalescer = RefCell::new(coalescer_init);
      let ready_cell = RefCell::new(ready_head);
      let err_cell: RefCell<Option<S3Error>> = RefCell::new(None);
      let put_res = self
        .obj
        .put_stream(init, || async {
          loop {
            if let Some(chunk) = ready_cell.borrow_mut().pop_front() {
              return Ok(Some(chunk));
            }
            if let Some(chunk) = coalescer.borrow_mut().pop_ready_chunk() {
              return Ok(Some(chunk));
            }
            if coalescer.borrow().is_eof() {
              return Ok(None);
            }
            let Some(mut src) = payload_cell.borrow_mut().take() else {
              return Err(ObjErr::Cancelled);
            };
            let res = src.next_plain_chunk().await;
            *payload_cell.borrow_mut() = Some(src);
            if let Err(err) = push_ssec_chunk_step(
              res,
              plain_len,
              &coalescer,
              &digest_cell,
              &mut ready_cell.borrow_mut(),
            ) {
              *err_cell.borrow_mut() = Some(err);
              return Err(ObjErr::Cancelled);
            }
          }
        })
        .await;
      if let Some(err) = err_cell.into_inner() {
        return Err(err);
      }
      let meta = put_res?;
      let stats = coalescer.into_inner().into_stats();
      if stats.plain_total != plain_len {
        return Err(S3Error::new(
          S3ErrCode::InvalidArgument,
          "encrypted payload size does not match declared Content-Length",
        ));
      }
      return verify_stream_meta_and_digest(
        &meta,
        stats.crc32c,
        plain_len,
        expected_stored,
        digest_cell,
      );
    }

    let (tx, rx) = mpsc::channel::<S3Result<Vec<u8>>>(UPLOAD_PIPELINE_CAP);
    let abort_guard = AbortGuard::new();
    let abort_tok = abort_guard.token();
    let stats_slot: Rc<RefCell<Option<StreamFinishStats>>> = Rc::new(RefCell::new(None));
    let producer_init = RefCell::new(Some(SsecProducerInit {
      coalescer: coalescer_init,
      ready_head,
      payload,
      digest_acc,
      plain_len,
      expected_stored,
      tx,
      abort_tok,
      stats_out: Rc::clone(&stats_slot),
    }));
    let rx_cell = RefCell::new(Some(rx));
    let err_cell: RefCell<Option<S3Error>> = RefCell::new(None);

    let put_res = self
      .obj
      .put_stream(init, || async {
        if let Some(init_args) = producer_init.borrow_mut().take() {
          spawn_ssec_producer(init_args);
        }
        let Some(mut r) = rx_cell.borrow_mut().take() else {
          return Err(ObjErr::Cancelled);
        };
        let item = match r.try_recv() {
          Ok(v) => Some(v),
          Err(TryRecvError::Closed) => None,
          Err(TryRecvError::Empty) => r.recv().await,
        };
        *rx_cell.borrow_mut() = Some(r);
        match item {
          Some(Ok(chunk)) => Ok(Some(chunk)),
          Some(Err(err)) => {
            *err_cell.borrow_mut() = Some(err);
            Err(ObjErr::Cancelled)
          }
          None => Ok(None),
        }
      })
      .await;
    drop(abort_guard);

    if let Some(err) = err_cell.into_inner() {
      return Err(err);
    }
    let meta = put_res?;
    let stats = stats_slot
      .borrow_mut()
      .take()
      .ok_or_else(|| S3Error::new(S3ErrCode::InternalError, "missing stream upload stats"))?;
    verify_stream_meta_stats(&meta, stats)
  }
}

struct PlainChunkCoalescer {
  head_buf: Vec<u8>,
  head_off: usize,
  payload: ReqPayloadStream,
  digest_acc: PayloadDigestAcc,
  crc32c: u32,
  plain_size: u64,
  declared_len: Option<u64>,
  eof: bool,
}

impl PlainChunkCoalescer {
  fn new(
    head_buf: Vec<u8>,
    payload: ReqPayloadStream,
    digest_acc: PayloadDigestAcc,
    declared_len: Option<u64>,
  ) -> Self {
    Self {
      head_buf,
      head_off: 0,
      payload,
      digest_acc,
      crc32c: 0,
      plain_size: 0,
      declared_len,
      eof: false,
    }
  }

  fn check_declared_fit(&self, add_len: usize) -> S3Result<()> {
    let new_len = self.plain_size.checked_add(add_len as u64).ok_or_else(|| {
      S3Error::new(
        S3ErrCode::InvalidArgument,
        "payload exceeds maximum object length",
      )
    })?;
    if let Some(d) = self.declared_len
      && new_len > d
    {
      return Err(S3Error::new(
        S3ErrCode::InvalidArgument,
        "payload exceeds declared Content-Length",
      ));
    }
    Ok(())
  }

  fn account_slice(&mut self, slice: &[u8]) -> S3Result<()> {
    self.check_declared_fit(slice.len())?;
    self.plain_size += slice.len() as u64;
    self.digest_acc.update(slice);
    self.crc32c = crc32c_append(self.crc32c, slice);
    Ok(())
  }

  fn reserve_additional(&self, min_add: usize, max_add: usize) -> usize {
    match self.declared_len {
      Some(d) => {
        let rem = usize::try_from(d.saturating_sub(self.plain_size)).unwrap_or(max_add);
        rem.clamp(min_add, max_add)
      }
      None => max_add.max(min_add),
    }
  }

  async fn next_chunk(&mut self) -> S3Result<Option<Vec<u8>>> {
    let mut out = Vec::new();
    while self.head_off < self.head_buf.len() {
      if self.head_off == 0 && self.head_buf.len() <= DEFAULT_CHUNK_BYTE {
        out = mem::take(&mut self.head_buf);
        self.account_slice(&out)?;
        if out.len() == DEFAULT_CHUNK_BYTE {
          return Ok(Some(out));
        }
        break;
      }
      let end = (self.head_off + DEFAULT_CHUNK_BYTE).min(self.head_buf.len());
      let piece = self.head_buf[self.head_off..end].to_vec();
      self.head_off = end;
      if self.head_off >= self.head_buf.len() {
        self.head_buf.clear();
        self.head_off = 0;
      }
      self.account_slice(&piece)?;
      if piece.len() == DEFAULT_CHUNK_BYTE {
        return Ok(Some(piece));
      }
      out = piece;
      break;
    }

    if self.eof {
      return Ok((!out.is_empty()).then_some(out));
    }

    loop {
      if out.len() == DEFAULT_CHUNK_BYTE {
        return Ok(Some(out));
      }
      match self.payload.next_plain_chunk().await? {
        Some(chunk) if chunk.is_empty() => continue,
        Some(chunk) => {
          let slice = chunk.as_slice();
          self.check_declared_fit(slice.len())?;
          if out.is_empty() && slice.len() == DEFAULT_CHUNK_BYTE {
            self.account_slice(slice)?;
            return Ok(Some(chunk.into_vec()));
          }
          if out.is_empty() && slice.len() > DEFAULT_CHUNK_BYTE {
            let mut full = chunk.into_vec();
            let tail = full.split_off(DEFAULT_CHUNK_BYTE);
            self.account_slice(&full)?;
            self.head_buf = tail;
            self.head_off = 0;
            return Ok(Some(full));
          }
          let room = DEFAULT_CHUNK_BYTE - out.len();
          if out.capacity() < DEFAULT_CHUNK_BYTE {
            let add = self.reserve_additional(slice.len().min(room), room);
            let want_cap = out.len().saturating_add(add);
            if want_cap > out.capacity() {
              out.reserve(want_cap - out.len());
            }
          }
          if slice.len() <= room {
            self.account_slice(slice)?;
            out.extend_from_slice(slice);
            if out.len() == DEFAULT_CHUNK_BYTE {
              return Ok(Some(out));
            }
          } else {
            self.account_slice(&slice[..room])?;
            out.extend_from_slice(&slice[..room]);
            self.head_buf = slice[room..].to_vec();
            self.head_off = 0;
            return Ok(Some(out));
          }
        }
        None => {
          self.eof = true;
          return Ok((!out.is_empty()).then_some(out));
        }
      }
    }
  }

  fn finish(self) -> S3Result<StreamFinishStats> {
    if let Some(d) = self.declared_len
      && d != self.plain_size
    {
      return Err(S3Error::new(
        S3ErrCode::InvalidArgument,
        "payload size does not match declared Content-Length",
      ));
    }
    let (etag, checksum) = self.digest_acc.finish()?;
    Ok(StreamFinishStats {
      crc32c: self.crc32c,
      plain_size: self.plain_size,
      stored_size: self.plain_size,
      etag,
      checksum,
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

fn spawn_plain_producer(
  mut coalescer: PlainChunkCoalescer,
  tx: mpsc::Sender<S3Result<Vec<u8>>>,
  abort_tok: AbortToken,
  stats_out: Rc<RefCell<Option<StreamFinishStats>>>,
) {
  spawn_local(async move {
    loop {
      if abort_tok.is_aborted() || tx.is_closed() {
        break;
      }
      let next_res = match select(abort_tok.aborted(), coalescer.next_chunk()).await {
        Either::Left(_) => break,
        Either::Right(res) => res,
      };
      match next_res {
        Ok(Some(chunk)) => {
          if !send_or_abort(&tx, &abort_tok, Ok(chunk)).await {
            break;
          }
        }
        Ok(None) => {
          match coalescer.finish() {
            Ok(stats) => {
              *stats_out.borrow_mut() = Some(stats);
            }
            Err(err) => {
              let _ = send_or_abort(&tx, &abort_tok, Err(err)).await;
            }
          }
          break;
        }
        Err(err) => {
          let _ = send_or_abort(&tx, &abort_tok, Err(err)).await;
          break;
        }
      }
    }
    drop(tx);
  })
  .detach();
}

struct SsecProducerInit {
  coalescer: ChunkCoalescer,
  ready_head: VecDeque<Vec<u8>>,
  payload: ReqPayloadStream,
  digest_acc: PayloadDigestAcc,
  plain_len: u64,
  expected_stored: u64,
  tx: mpsc::Sender<S3Result<Vec<u8>>>,
  abort_tok: AbortToken,
  stats_out: Rc<RefCell<Option<StreamFinishStats>>>,
}

fn spawn_ssec_producer(init: SsecProducerInit) {
  spawn_local(async move {
    let SsecProducerInit {
      mut coalescer,
      mut ready_head,
      mut payload,
      mut digest_acc,
      plain_len,
      expected_stored,
      tx,
      abort_tok,
      stats_out,
    } = init;
    while let Some(chunk) = ready_head.pop_front() {
      if !send_or_abort(&tx, &abort_tok, Ok(chunk)).await {
        return;
      }
    }
    while let Some(chunk) = coalescer.pop_ready_chunk() {
      if !send_or_abort(&tx, &abort_tok, Ok(chunk)).await {
        return;
      }
    }
    loop {
      if abort_tok.is_aborted() || tx.is_closed() {
        break;
      }
      let next_res = match select(abort_tok.aborted(), payload.next_plain_chunk()).await {
        Either::Left(_) => break,
        Either::Right(res) => res,
      };
      match next_res {
        Ok(Some(chunk)) => {
          let slice = chunk.as_slice();
          if coalescer
            .queued_plain_total()
            .saturating_add(slice.len() as u64)
            > plain_len
          {
            let _ = send_or_abort(
              &tx,
              &abort_tok,
              Err(S3Error::new(
                S3ErrCode::InvalidArgument,
                "encrypted payload exceeds declared Content-Length",
              )),
            )
            .await;
            break;
          }
          digest_acc.update(slice);
          match push_ssec_slice_stream(&mut coalescer, slice, &tx, &abort_tok).await {
            Ok(true) => {}
            Ok(false) => return,
            Err(err) => {
              let _ = send_or_abort(&tx, &abort_tok, Err(err)).await;
              break;
            }
          }
        }
        Ok(None) => {
          if let Err(err) = coalescer.finish().map_err(map_chunk_err) {
            let _ = send_or_abort(&tx, &abort_tok, Err(err)).await;
            break;
          }
          while let Some(chunk) = coalescer.pop_ready_chunk() {
            if !send_or_abort(&tx, &abort_tok, Ok(chunk)).await {
              return;
            }
          }
          let stats = coalescer.into_stats();
          if stats.plain_total != plain_len {
            let _ = send_or_abort(
              &tx,
              &abort_tok,
              Err(S3Error::new(
                S3ErrCode::InvalidArgument,
                "encrypted payload size does not match declared Content-Length",
              )),
            )
            .await;
            break;
          }
          match digest_acc.finish() {
            Ok((etag, checksum)) => {
              *stats_out.borrow_mut() = Some(StreamFinishStats {
                crc32c: stats.crc32c,
                plain_size: plain_len,
                stored_size: expected_stored,
                etag,
                checksum,
              });
            }
            Err(err) => {
              let _ = send_or_abort(&tx, &abort_tok, Err(err)).await;
            }
          }
          break;
        }
        Err(err) => {
          let _ = send_or_abort(&tx, &abort_tok, Err(err)).await;
          break;
        }
      }
    }
    drop(tx);
  })
  .detach();
}

async fn push_ssec_slice_stream(
  co: &mut ChunkCoalescer,
  slice: &[u8],
  tx: &mpsc::Sender<S3Result<Vec<u8>>>,
  abort_tok: &AbortToken,
) -> S3Result<bool> {
  let mut off = 0_usize;
  while off < slice.len() {
    while let Some(chunk) = co.pop_ready_chunk() {
      if !send_or_abort(tx, abort_tok, Ok(chunk)).await {
        return Ok(false);
      }
    }
    let n = co.push_plain_step(&slice[off..]).map_err(map_chunk_err)?;
    if n == 0 && co.pop_ready_chunk().is_none() {
      return Err(S3Error::new(
        S3ErrCode::InternalError,
        "ChunkCoalescer stalled without ready chunk",
      ));
    }
    off += n;
  }
  while let Some(chunk) = co.pop_ready_chunk() {
    if !send_or_abort(tx, abort_tok, Ok(chunk)).await {
      return Ok(false);
    }
  }
  Ok(true)
}

fn push_ssec_slice_queued(
  co: &mut ChunkCoalescer,
  slice: &[u8],
  out: &mut VecDeque<Vec<u8>>,
) -> S3Result<()> {
  let mut off = 0_usize;
  while off < slice.len() {
    while let Some(chunk) = co.pop_ready_chunk() {
      out.push_back(chunk);
    }
    let n = co.push_plain_step(&slice[off..]).map_err(map_chunk_err)?;
    if n == 0 && co.pop_ready_chunk().is_none() {
      return Err(S3Error::new(
        S3ErrCode::InternalError,
        "ChunkCoalescer stalled without ready chunk",
      ));
    }
    off += n;
  }
  while let Some(chunk) = co.pop_ready_chunk() {
    out.push_back(chunk);
  }
  Ok(())
}

fn push_ssec_chunk_step(
  res: S3Result<Option<PayloadChunk>>,
  plain_len: u64,
  coalescer: &RefCell<ChunkCoalescer>,
  digest_cell: &RefCell<Option<PayloadDigestAcc>>,
  ready_out: &mut VecDeque<Vec<u8>>,
) -> S3Result<()> {
  match res? {
    Some(chunk) => {
      let mut co = coalescer.borrow_mut();
      let slice = chunk.as_slice();
      if co.queued_plain_total().saturating_add(slice.len() as u64) > plain_len {
        return Err(S3Error::new(
          S3ErrCode::InvalidArgument,
          "encrypted payload exceeds declared Content-Length",
        ));
      }
      if let Some(acc) = digest_cell.borrow_mut().as_mut() {
        acc.update(slice);
      }
      push_ssec_slice_queued(&mut co, slice, ready_out)
    }
    None => coalescer.borrow_mut().finish().map_err(map_chunk_err),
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
