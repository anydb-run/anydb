//! S3 `GetObject` and `HeadObject` execution, byte ranges, and streaming SSE-C decryption.

mod mp_serve;

use core::{
  cell::Cell,
  future::{Future, poll_fn, ready},
  mem,
  pin::pin,
  task::Poll,
};
use std::rc::Rc;

use anydb_obj_s3::Placement;
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_obj::{
  ChecksumAlg, DEFAULT_CHUNK_BYTE, DirectTransferProbe, MAX_INFLIGHT_CHUNKS, MAX_SMALL_OBJ_BYTE,
  ObjErr, ObjKey, ObjStore, ObjStreamStore, PinnedClone, PinnedSource, RangeSpec, StreamGetReq,
};
use anydb_spi_tenant::CapMask;
use crc32c_simd::{crc32c, crc32c_append};
use hio::{
  buf::LocalBuf,
  spawn_local,
  srv::{ChunkSendErr, ChunkTx, Ctx, Response, StatusCode, StreamBody},
};

use self::mp_serve::SsecMpServeSpec;
use crate::{
  auth::{CAP_S3_READ, QueryParams, now_ms},
  checksum::{
    ChunkedOpenReq, content_range_header, open_chunked_stored_checked, parse_byte_range,
    parse_sse_c_headers, unsatisfied_content_range_header, verify_ssec_object_headers,
  },
  direct_file::{DirectFileBody, DirectFileDuplicate},
  error::{S3ErrCode, S3Error, S3Result},
  meta::{S3Store, SseAlg, SseCAlg, format_etag_bytes},
  object::{apply_object_headers, check_read_preconditions, validate_object_key},
  pack_ops::{PackedEncServe, PackedPlainServe},
  policy_eval::CallerSession,
  ssec_mp::{
    SsecChunkSpanReq, SsecObjLayout, read_range_checked_with, read_ssec_chunk_span,
    stream_ssec_chunk_span,
  },
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
};

/// Request parameters for S3 `GET` / `HEAD /{bucket}/{key}`.
pub(crate) struct ObjectGetReq<'a, G> {
  pub(crate) ctx: &'a Ctx<G>,
  pub(crate) caller: CallerSession<'a>,
  pub(crate) bucket: &'a str,
  pub(crate) key: &'a str,
  pub(crate) query: &'a QueryParams,
  pub(crate) is_head: bool,
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  pub(crate) async fn read_range_checked(
    &self,
    obj_key: &ObjKey,
    off: u64,
    len: u32,
  ) -> S3Result<Vec<u8>> {
    read_range_checked_with(&self.obj, obj_key, off, len, "short read from object store").await
  }

  async fn try_direct_file_response(
    &self,
    obj_key: &ObjKey,
    range_bounds: Option<(u64, u64)>,
    status: StatusCode,
    slice_len: u64,
    expected_crc: u32,
  ) -> S3Result<Option<Response>>
  where
    DirectFileDuplicate<O>: DirectFileBody,
  {
    let probe_range = match range_bounds {
      Some((start, _end)) => match u32::try_from(slice_len) {
        Ok(len) => Some(RangeSpec { off: start, len }),
        Err(_) => return Ok(None),
      },
      None => None,
    };
    let probe = match self.obj.probe_direct_transfer(obj_key, probe_range).await {
      Ok(probe) => probe,
      Err(err) => return Err(err.into()),
    };
    let DirectTransferProbe::Direct {
      file,
      file_offset,
      len,
      checksum,
      bitrot,
    } = probe
    else {
      return Ok(None);
    };
    if expected_crc != 0 {
      if checksum.alg == ChecksumAlg::Crc32c {
        if checksum.value != expected_crc {
          return Err(S3Error::new(
            S3ErrCode::InternalError,
            "direct transfer payload failed CRC32C integrity check",
          ));
        }
      } else if range_bounds.is_none() {
        return Ok(None);
      }
    }
    if bitrot.is_some() {
      return Ok(None);
    }
    if len != slice_len {
      return Ok(None);
    }
    let PinnedClone::Duplicated(handle) = file.clone_pinned() else {
      return Ok(None);
    };
    let Some(std_file) = handle.into_direct_file() else {
      return Ok(None);
    };
    Ok(Some(
      Response::new(status)
        .file_body(std_file, file_offset, len)
        .with_file_guard(file),
    ))
  }

  /// `GET` / `HEAD /{bucket}/{key}` with caller context, `versionId`, `Range`, conditionals, SSE-C, and streaming.
  pub(crate) async fn get_or_head_object_caller<G>(
    &self,
    req: ObjectGetReq<'_, G>,
  ) -> S3Result<Response>
  where
    DirectFileDuplicate<O>: DirectFileBody,
  {
    let ObjectGetReq {
      ctx,
      caller,
      bucket,
      key,
      query,
      is_head,
    } = req;
    validate_object_key(key)?;
    let session = caller.session;
    let req_vid = query.get("versionId");
    let action = if req_vid.is_some() {
      "s3:GetObjectVersion"
    } else {
      "s3:GetObject"
    };
    let res = self
      .authorize_object_caller(caller, bucket, key, action, CapMask::from_raw(CAP_S3_READ))
      .await?;
    let Some((cur, ex, is_delete_marker)) = self
      .load_object_by_version(res.resource_id, key, req_vid)
      .await?
    else {
      if let Some(dm_vid) = self.latest_is_delete_marker(res.resource_id, key).await? {
        return Ok(
          S3Error::new(S3ErrCode::NoSuchKey, "object key does not exist")
            .into_response(ctx.method(), ctx.head().path(), "s3-dm")
            .header("x-amz-delete-marker", "true")
            .header("x-amz-version-id", dm_vid),
        );
      }
      return Err(S3Error::new(
        S3ErrCode::NoSuchKey,
        "object key does not exist",
      ));
    };
    if is_delete_marker {
      let mut resp = S3Error::new(
        S3ErrCode::MethodNotAllowed,
        "The specified method is not allowed against this resource.",
      )
      .into_response(ctx.method(), ctx.head().path(), "s3-dm")
      .header("x-amz-delete-marker", "true");
      if let Some(dm_vid) = ex.as_ref().and_then(|e| {
        e.stored_version(cur.updated_ms, cur.version_seq)
          .format_http()
      }) {
        resp = resp.header("x-amz-version-id", dm_vid);
      }
      return Ok(resp);
    }

    let req_ssec = parse_sse_c_headers(ctx, false)?;
    verify_ssec_object_headers(
      req_ssec.as_ref(),
      ex.as_ref().map_or(SseCAlg::None, |e| e.sse.sse_c_alg()),
      ex.as_ref().and_then(|e| e.sse.sse_c_key_md5()),
      false,
    )?;
    let cipher =
      self.resolve_read_cipher(res.resource_id, key, &cur, ex.as_ref(), req_ssec.as_ref())?;

    let etag = format_etag_bytes(&cur.etag, cur.multipart_parts);

    if let Some(cond_resp) = check_read_preconditions(ctx, &etag, cur.updated_ms, false)? {
      return Ok(cond_resp);
    }

    let range_bounds = if let Some(range_hdr) = ctx.header("range") {
      match parse_byte_range(range_hdr, cur.size_byte) {
        Ok(bounds) => Some(bounds),
        Err(err) => {
          return Ok(
            err
              .into_response(ctx.method(), ctx.head().path(), "s3-range")
              .header(
                "content-range",
                unsatisfied_content_range_header(cur.size_byte),
              ),
          );
        }
      }
    } else {
      None
    };

    let (status, slice_len) = match range_bounds {
      Some((start, end)) => (StatusCode::from_u16(206), end - start + 1),
      None => (StatusCode::OK, cur.size_byte),
    };

    if is_head {
      let mut resp = Response::new(status).without_body_content_length(slice_len);
      if let Some((start, end)) = range_bounds {
        resp = resp.header(
          "content-range",
          content_range_header(start, end, cur.size_byte),
        );
      }
      self.record_read_usage(session.tenant_id, &res, 0, now_ms());
      return Ok(apply_object_headers(
        resp,
        query,
        &etag,
        cur.updated_ms,
        cur.version_seq,
        ex.as_ref(),
      ));
    }

    if let Some((dec_key, base_aad)) = cipher {
      let sse_alg = ex.as_ref().map_or(SseAlg::None, |e| e.sse.sse_alg());
      let kms_key_id = ex.as_ref().map_or("", |e| e.sse.kms_key_id()).to_owned();
      let mut resp = if cur.placement == Placement::Inline {
        let plain = open_chunked_stored_checked(
          &ChunkedOpenReq {
            key: &dec_key,
            bucket_id: res.resource_id,
            obj_key: key,
            sse_alg,
            kms_key_id: &kms_key_id,
            aad: &base_aad,
            multipart_parts: cur.multipart_parts,
            expected_plain_len: Some(cur.size_byte),
          },
          &cur.inline_data,
        )?;
        let payload = match range_bounds {
          Some((start, end)) => plain
            .get(start as usize..=end as usize)
            .ok_or_else(|| S3Error::new(S3ErrCode::InvalidRange, "encrypted slice out of bounds"))?
            .to_vec(),
          None => plain,
        };
        Response::from_vec(status, payload)
      } else {
        let extra = ex.as_ref().ok_or_else(|| {
          S3Error::new(
            S3ErrCode::InternalError,
            "missing ObjectExtraMeta for out-of-line object",
          )
        })?;
        let coord = extra.blob_coord.ok_or_else(|| {
          S3Error::new(
            S3ErrCode::InternalError,
            "missing ScopedBlobCoord for out-of-line object",
          )
        })?;
        let obj_key = coord.to_obj_key()?;
        if let Some(bref) = cur.blob_ref.as_ref().filter(|b| b.packed) {
          self
            .serve_packed_encrypted_object(PackedEncServe {
              bucket_id: res.resource_id,
              key,
              version_id: req_vid,
              version_seq: cur.version_seq,
              bref,
              crc32c: extra.crc32c,
              dec_key: &dec_key,
              aad: &base_aad,
              sse_alg,
              kms_key_id: &kms_key_id,
              multipart_parts: cur.multipart_parts,
              plain_len: cur.size_byte,
              status,
              range_bounds,
            })
            .await?
        } else {
          match self
            .probe_ssec_layout(&obj_key, cur.multipart_parts, cur.size_byte)
            .await?
          {
            SsecObjLayout::Chunked { hdr } => {
              let (start, end) = range_bounds.unwrap_or((0, hdr.plain_len.saturating_sub(1)));
              if hdr.plain_len == 0 {
                Response::from_vec(status, Vec::new())
              } else if slice_len <= MAX_SMALL_OBJ_BYTE as u64 {
                let mut payload = Vec::new();
                read_ssec_chunk_span(
                  &self.obj,
                  &SsecChunkSpanReq {
                    obj_key: &obj_key,
                    ssec_key: &dec_key,
                    aad: &base_aad,
                    data_off: 0,
                    hdr,
                    p_start: start,
                    p_end: end,
                  },
                  &mut payload,
                )
                .await?;
                Response::from_vec(status, payload)
              } else {
                let (tx, stream_body) = StreamBody::channel(8);
                let obj = self.obj.clone();
                spawn_local(async move {
                  if let Err(err) = stream_ssec_chunk_span(
                    &obj,
                    &SsecChunkSpanReq {
                      obj_key: &obj_key,
                      ssec_key: &dec_key,
                      aad: &base_aad,
                      data_off: 0,
                      hdr,
                      p_start: start,
                      p_end: end,
                    },
                    &tx,
                  )
                  .await
                  {
                    log::error!("s3 encrypted stream read failed: {}", err.message());
                    tx.abort();
                  }
                  drop(tx);
                })
                .detach();
                Response::stream_with(status, stream_body)
              }
            }
            SsecObjLayout::Multipart { upload_id, spans } => {
              self
                .serve_ssec_multipart_object(SsecMpServeSpec {
                  obj_key,
                  key: key.to_owned(),
                  sse_alg,
                  kms_key_id,
                  upload_id,
                  spans,
                  bucket_id: res.resource_id,
                  ssec_key: dec_key,
                  status,
                  slice_len,
                  range_bounds,
                  total_plain_len: cur.size_byte,
                })
                .await?
            }
          }
        }
      };
      if let Some((start, end)) = range_bounds {
        resp = resp.header(
          "content-range",
          content_range_header(start, end, cur.size_byte),
        );
      }
      self.record_read_usage(session.tenant_id, &res, slice_len, now_ms());
      return Ok(apply_object_headers(
        resp,
        query,
        &etag,
        cur.updated_ms,
        cur.version_seq,
        ex.as_ref(),
      ));
    }

    if cur.placement == Placement::Inline {
      let payload = match range_bounds {
        Some((start, end)) => cur
          .inline_data
          .get(start as usize..=end as usize)
          .ok_or_else(|| S3Error::new(S3ErrCode::InvalidRange, "inline slice out of bounds"))?
          .to_vec(),
        None => cur.inline_data,
      };
      let mut resp = Response::from_vec(status, payload);
      if let Some((start, end)) = range_bounds {
        resp = resp.header(
          "content-range",
          content_range_header(start, end, cur.size_byte),
        );
      }
      self.record_read_usage(session.tenant_id, &res, slice_len, now_ms());
      return Ok(apply_object_headers(
        resp,
        query,
        &etag,
        cur.updated_ms,
        cur.version_seq,
        ex.as_ref(),
      ));
    }

    let extra = ex.as_ref().ok_or_else(|| {
      S3Error::new(
        S3ErrCode::InternalError,
        "missing ObjectExtraMeta for out-of-line object",
      )
    })?;
    let coord = extra.blob_coord.ok_or_else(|| {
      S3Error::new(
        S3ErrCode::InternalError,
        "missing ScopedBlobCoord for out-of-line object",
      )
    })?;
    let obj_key = coord.to_obj_key()?;
    let packed = cur.blob_ref.as_ref().filter(|b| b.packed);
    if packed.is_none()
      && let Some(mut resp) = self
        .try_direct_file_response(&obj_key, range_bounds, status, slice_len, extra.crc32c)
        .await?
    {
      if let Some((start, end)) = range_bounds {
        resp = resp.header(
          "content-range",
          content_range_header(start, end, cur.size_byte),
        );
      }
      self.record_read_usage(session.tenant_id, &res, slice_len, now_ms());
      return Ok(apply_object_headers(
        resp,
        query,
        &etag,
        cur.updated_ms,
        cur.version_seq,
        Some(extra),
      ));
    }
    if slice_len <= MAX_SMALL_OBJ_BYTE as u64 {
      let payload = if let Some(bref) = packed {
        self
          .serve_packed_plain_object(
            PackedPlainServe {
              bucket_id: res.resource_id,
              key,
              version_id: req_vid,
              version_seq: cur.version_seq,
              bref,
              crc32c: extra.crc32c,
            },
            range_bounds,
            slice_len,
          )
          .await?
      } else {
        match range_bounds {
          Some((start, _end)) => {
            let len = u32::try_from(slice_len)
              .map_err(|_| S3Error::new(S3ErrCode::InvalidRange, "range exceeds u32"))?;
            self.read_range_checked(&obj_key, start, len).await?
          }
          None => {
            let obj_data = self.obj.get(&obj_key).await?;
            if extra.crc32c != 0 && crc32c(&obj_data.data) != extra.crc32c {
              return Err(S3Error::new(
                S3ErrCode::InternalError,
                "object payload failed CRC32C integrity check",
              ));
            }
            obj_data.data
          }
        }
      };
      let mut resp = Response::from_vec(status, payload);
      if let Some((start, end)) = range_bounds {
        resp = resp.header(
          "content-range",
          content_range_header(start, end, cur.size_byte),
        );
      }
      self.record_read_usage(session.tenant_id, &res, slice_len, now_ms());
      return Ok(apply_object_headers(
        resp,
        query,
        &etag,
        cur.updated_ms,
        cur.version_seq,
        Some(extra),
      ));
    }

    let expected_crc = if range_bounds.is_none() && extra.crc32c != 0 {
      let obj_meta = self.obj.head(&obj_key).await?;
      if obj_meta.size_byte != cur.size_byte
        || (obj_meta.checksum.alg == ChecksumAlg::Crc32c && obj_meta.checksum.value != extra.crc32c)
      {
        return Err(S3Error::new(
          S3ErrCode::InternalError,
          "object payload failed pre-stream integrity check",
        ));
      }
      Some(extra.crc32c)
    } else {
      None
    };
    let (tx, stream_body) = StreamBody::channel(MAX_INFLIGHT_CHUNKS);
    let obj = self.obj.clone();
    let window_byte = self.stream_range_window_bytes.get();
    spawn_local(async move {
      let mut crc_for_check: Option<Rc<Cell<u32>>> = None;
      let res = if let Some((start, end)) = range_bounds {
        stream_obj_range_windows(&obj, &obj_key, start, end, window_byte, &tx).await
      } else {
        let crc_acc = expected_crc.map(|_| Rc::new(Cell::new(0_u32)));
        crc_for_check = crc_acc.clone();
        let tx_chunk = tx.clone();
        let req = StreamGetReq {
          key: obj_key,
          range: None,
          chunk_byte: DEFAULT_CHUNK_BYTE,
          max_inflight: MAX_INFLIGHT_CHUNKS,
        };
        obj
          .get_stream(req, move |chunk| {
            let cancelled = tx_chunk.is_closed();
            let pending = if cancelled {
              Err(ObjErr::Cancelled)
            } else {
              if let Some(crc) = &crc_acc {
                crc.set(crc32c_append(crc.get(), &chunk));
              }
              match tx_chunk.try_send(LocalBuf::from_vec(chunk)) {
                Ok(()) => Ok(None),
                Err(ChunkSendErr::Closed) => Err(ObjErr::Cancelled),
                Err(ChunkSendErr::Full(buf)) => Ok(Some((tx_chunk.clone(), buf))),
              }
            };
            async move {
              if let Some((tx_inner, buf)) = pending? {
                tx_inner.send(buf).await.map_err(|_| ObjErr::Cancelled)?;
              }
              Ok(())
            }
          })
          .await
      };
      if let Err(err) = res {
        if !matches!(err, ObjErr::Cancelled) {
          log::error!("s3 get_stream failed: {err}");
        }
        tx.abort();
      } else if let (Some(expected), Some(crc)) = (expected_crc, crc_for_check)
        && crc.get() != expected
      {
        log::error!("s3 streamed object CRC32C mismatch");
        tx.abort();
      }
      drop(tx);
    })
    .detach();

    let mut resp = Response::stream_with(status, stream_body);
    if let Some((start, end)) = range_bounds {
      resp = resp.header(
        "content-range",
        content_range_header(start, end, cur.size_byte),
      );
    }
    self.record_read_usage(session.tenant_id, &res, slice_len, now_ms());
    Ok(apply_object_headers(
      resp,
      query,
      &etag,
      cur.updated_ms,
      cur.version_seq,
      Some(extra),
    ))
  }
}

async fn read_verified_range_window<O: ObjStreamStore>(
  obj: &O,
  obj_key: &ObjKey,
  pos: u64,
  win_len: u64,
  tx: &ChunkTx,
) -> Result<Vec<LocalBuf>, ObjErr> {
  let len =
    u32::try_from(win_len).map_err(|_| ObjErr::InvalidArg("range window overflow".into()))?;
  let req = StreamGetReq {
    key: obj_key.clone(),
    range: Some(RangeSpec { off: pos, len }),
    chunk_byte: DEFAULT_CHUNK_BYTE,
    max_inflight: MAX_INFLIGHT_CHUNKS,
  };
  let mut out = Vec::with_capacity((len as usize).div_ceil(DEFAULT_CHUNK_BYTE));
  let mut pending_tail: Vec<u8> = Vec::new();
  let mut remaining = Some(len as usize);
  let sent = obj
    .get_stream(req, |chunk| {
      if tx.is_closed() {
        return ready(Err(ObjErr::Cancelled));
      }
      let left_opt = remaining
        .filter(|_| (1..=DEFAULT_CHUNK_BYTE).contains(&chunk.len()))
        .and_then(|left| left.checked_sub(chunk.len()));
      remaining = left_opt;
      let Some(left) = left_opt else {
        return ready(Err(ObjErr::Backend("invalid streaming range chunk".into())));
      };
      // Adopt full or final-tail buffers directly without copying or reallocating.
      if pending_tail.is_empty() && (chunk.len() == DEFAULT_CHUNK_BYTE || left == 0) {
        out.push(LocalBuf::from_vec(chunk));
      } else {
        if pending_tail.is_empty() {
          let target = chunk.len().saturating_add(left).min(DEFAULT_CHUNK_BYTE);
          pending_tail.reserve(target);
        }
        let room = DEFAULT_CHUNK_BYTE - pending_tail.len();
        if chunk.len() <= room {
          pending_tail.extend_from_slice(&chunk);
          if pending_tail.len() == DEFAULT_CHUNK_BYTE {
            out.push(LocalBuf::from_vec(mem::take(&mut pending_tail)));
          }
        } else {
          pending_tail.extend_from_slice(&chunk[..room]);
          out.push(LocalBuf::from_vec(mem::take(&mut pending_tail)));
          let rem_slice = &chunk[room..];
          let next_target = rem_slice.len().saturating_add(left).min(DEFAULT_CHUNK_BYTE);
          pending_tail.reserve(next_target);
          pending_tail.extend_from_slice(rem_slice);
        }
      }
      ready(Ok(()))
    })
    .await?;
  if remaining != Some(0) || sent != win_len {
    return Err(ObjErr::Backend(
      "streaming range window length mismatch".into(),
    ));
  }
  if !pending_tail.is_empty() {
    out.push(LocalBuf::from_vec(pending_tail));
  }
  Ok(out)
}

async fn send_window_chunks(tx: &ChunkTx, chunks: Vec<LocalBuf>) -> Result<(), ObjErr> {
  for buf in chunks {
    match tx.try_send(buf) {
      Ok(()) => {}
      Err(ChunkSendErr::Closed) => return Err(ObjErr::Cancelled),
      Err(ChunkSendErr::Full(buf)) => {
        tx.send(buf).await.map_err(|_| ObjErr::Cancelled)?;
      }
    }
  }
  Ok(())
}

async fn send_and_prefetch_window<A, B, T>(send_fut: A, prefetch_fut: B) -> Result<T, ObjErr>
where
  A: Future<Output = Result<(), ObjErr>>,
  B: Future<Output = Result<T, ObjErr>>,
{
  let mut send_fut = pin!(send_fut);
  let mut prefetch_fut = pin!(prefetch_fut);
  let mut send_done = false;
  let mut prefetch_out: Option<Result<T, ObjErr>> = None;
  poll_fn(|cx| {
    if !send_done {
      match send_fut.as_mut().poll(cx) {
        Poll::Ready(Ok(())) => send_done = true,
        Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
        Poll::Pending => {}
      }
    }
    if prefetch_out.is_none()
      && let Poll::Ready(res) = prefetch_fut.as_mut().poll(cx)
    {
      prefetch_out = Some(res);
    }
    if send_done && let Some(res) = prefetch_out.take() {
      Poll::Ready(res)
    } else {
      Poll::Pending
    }
  })
  .await
}

async fn stream_obj_range_windows<O: ObjStreamStore>(
  obj: &O,
  obj_key: &ObjKey,
  start: u64,
  end: u64,
  window_byte: u64,
  tx: &ChunkTx,
) -> Result<u64, ObjErr> {
  // The configured window is a ceiling. Each window is fully verified before any
  // of its chunks are sent, while the next window is prefetched concurrently.
  let capped_win = window_byte.clamp(1, MAX_SMALL_OBJ_BYTE as u64);
  if tx.is_closed() {
    return Err(ObjErr::Cancelled);
  }
  let first_len = (end - start).min(capped_win - 1) + 1;
  let mut cur_chunks = read_verified_range_window(obj, obj_key, start, first_len, tx).await?;
  let mut cur_pos = start;
  let mut cur_len = first_len;
  let mut sent_total = 0_u64;

  loop {
    let next_start = cur_pos.checked_add(cur_len).filter(|&n| n <= end);
    let Some(next_pos) = next_start else {
      send_window_chunks(tx, cur_chunks).await?;
      sent_total = sent_total.saturating_add(cur_len);
      break;
    };
    if tx.is_closed() {
      return Err(ObjErr::Cancelled);
    }
    let next_len = (end - next_pos).min(capped_win - 1) + 1;
    let next_chunks = send_and_prefetch_window(
      send_window_chunks(tx, cur_chunks),
      read_verified_range_window(obj, obj_key, next_pos, next_len, tx),
    )
    .await?;
    sent_total = sent_total.saturating_add(cur_len);
    cur_chunks = next_chunks;
    cur_pos = next_pos;
    cur_len = next_len;
  }
  Ok(sent_total)
}
