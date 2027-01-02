//! Streaming and buffered SSE-C multipart object retrieval for S3 `GetObject`.

use core::{
  future::{Future, poll_fn},
  pin::pin,
  task::Poll,
};

use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_obj::{
  MAX_INFLIGHT_CHUNKS, MAX_SMALL_OBJ_BYTE, ObjKey, ObjReadSession, ObjStore, ObjStreamStore,
};
use chunk_aead::{CHUNK_HDR_LEN, ChunkHeader, PartSpan};
use hio::{
  spawn_local,
  srv::{Response, StatusCode, StreamBody},
};
use hio_exec::join_wave;

use crate::{
  checksum::{decode_and_check_chunk_header, map_chunk_err, sse_part_aad},
  error::{S3ErrCode, S3Error, S3Result},
  meta::{S3Store, SseAlg},
  ssec_mp::{
    SsecChunkSpanReq, read_range_checked_with_session, read_ssec_chunk_span, stream_ssec_chunk_span,
  },
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
};

const PART_HDR_CONCURRENCY: usize = 16;

struct SsecMpRangeReq<'a> {
  obj_key: &'a ObjKey,
  ssec_key: &'a [u8; 32],
  part_aad: &'a [u8],
  span: &'a PartSpan,
  hdr: ChunkHeader,
  p_start: u64,
  p_end: u64,
}

impl SsecMpRangeReq<'_> {
  fn chunk_span_req(&self) -> SsecChunkSpanReq<'_> {
    SsecChunkSpanReq {
      obj_key: self.obj_key,
      ssec_key: self.ssec_key,
      aad: self.part_aad,
      data_off: self.span.data_off,
      hdr: self.hdr,
      p_start: self.p_start,
      p_end: self.p_end,
    }
  }
}

pub(super) struct SsecMpServeSpec {
  pub(super) obj_key: ObjKey,
  pub(super) key: String,
  pub(super) sse_alg: SseAlg,
  pub(super) kms_key_id: String,
  pub(super) upload_id: String,
  pub(super) spans: Vec<PartSpan>,
  pub(super) bucket_id: u64,
  pub(super) ssec_key: [u8; 32],
  pub(super) status: StatusCode,
  pub(super) slice_len: u64,
  pub(super) range_bounds: Option<(u64, u64)>,
  pub(super) total_plain_len: u64,
}

async fn load_part_chunk_header_with_session<O: ObjStore>(
  obj: &O,
  session: &ObjReadSession,
  span: &PartSpan,
) -> S3Result<ChunkHeader> {
  let hdr_raw = read_range_checked_with_session(
    obj,
    session,
    span.data_off,
    CHUNK_HDR_LEN as u32,
    "short read on multipart part CHKAEAD1 header",
  )
  .await?;
  let hdr = decode_and_check_chunk_header(&hdr_raw, span.plain_len)?;
  let exp_stored = hdr.total_sealed_len().map_err(map_chunk_err)?;
  if span.stored_len != exp_stored {
    return Err(S3Error::new(
      S3ErrCode::InternalError,
      "CHKMP001 part stored length mismatch against CHKIDX01",
    ));
  }
  Ok(hdr)
}

async fn stream_part_and_prefetch_next_hdr<A, B>(
  stream_fut: A,
  prefetch_fut: B,
) -> (S3Result<bool>, Option<S3Result<ChunkHeader>>)
where
  A: Future<Output = S3Result<bool>>,
  B: Future<Output = S3Result<ChunkHeader>>,
{
  let mut stream_fut = pin!(stream_fut);
  let mut prefetch_fut = pin!(prefetch_fut);
  let mut stream_out: Option<S3Result<bool>> = None;
  let mut prefetch_out: Option<S3Result<ChunkHeader>> = None;
  poll_fn(|cx| {
    if stream_out.is_none()
      && let Poll::Ready(res) = stream_fut.as_mut().poll(cx)
    {
      if !matches!(res, Ok(true)) {
        return Poll::Ready((res, prefetch_out.take()));
      }
      stream_out = Some(res);
    }
    if prefetch_out.is_none()
      && let Poll::Ready(hdr_res) = prefetch_fut.as_mut().poll(cx)
    {
      prefetch_out = Some(hdr_res);
    }
    if stream_out.is_some()
      && prefetch_out.is_some()
      && let (Some(res), Some(hdr_res)) = (stream_out.take(), prefetch_out.take())
    {
      return Poll::Ready((res, Some(hdr_res)));
    }
    Poll::Pending
  })
  .await
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  pub(super) async fn serve_ssec_multipart_object(
    &self,
    spec: SsecMpServeSpec,
  ) -> S3Result<Response> {
    let SsecMpServeSpec {
      obj_key,
      key,
      sse_alg,
      kms_key_id,
      upload_id,
      spans,
      bucket_id,
      ssec_key,
      status,
      slice_len,
      range_bounds,
      total_plain_len,
    } = spec;
    if total_plain_len == 0 {
      return Ok(Response::from_vec(status, Vec::new()));
    }
    let (start, end) = range_bounds.unwrap_or((0, total_plain_len.saturating_sub(1)));
    let first_idx = spans.partition_point(|s| s.plain_off.saturating_add(s.plain_len) <= start);
    let mut matching = Vec::new();
    for span in spans.iter().skip(first_idx) {
      if span.plain_off > end {
        break;
      }
      if span.plain_len > 0 {
        matching.push(*span);
      }
    }
    if matching.is_empty() {
      return Ok(Response::from_vec(status, Vec::new()));
    }

    let session = self.obj.open_read_session(&obj_key).await?;

    if slice_len <= MAX_SMALL_OBJ_BYTE as u64 {
      let hdrs = if matching.len() == 1 {
        vec![load_part_chunk_header_with_session(&self.obj, &session, &matching[0]).await?]
      } else {
        let hdr_results = join_wave(
          matching
            .iter()
            .map(|span| load_part_chunk_header_with_session(&self.obj, &session, span)),
          PART_HDR_CONCURRENCY,
        )
        .await;
        let mut out_hdrs = Vec::with_capacity(hdr_results.len());
        for res in hdr_results {
          out_hdrs.push(res?);
        }
        out_hdrs
      };
      let mut out = Vec::with_capacity(slice_len as usize);
      for (span, hdr) in matching.iter().zip(hdrs) {
        let p_start = start.saturating_sub(span.plain_off);
        let p_end = end.saturating_sub(span.plain_off).min(span.plain_len - 1);
        let part_aad = sse_part_aad(
          bucket_id,
          &key,
          sse_alg,
          &kms_key_id,
          &upload_id,
          span.part_num,
        )?;
        let req = SsecMpRangeReq {
          obj_key: &obj_key,
          ssec_key: &ssec_key,
          part_aad: &part_aad,
          span,
          hdr,
          p_start,
          p_end,
        };
        read_ssec_chunk_span(&self.obj, &req.chunk_span_req(), &mut out).await?;
      }
      return Ok(Response::from_vec(status, out));
    }

    // Validate only the leading part header before returning headers; subsequent part
    // headers are prefetched concurrently while streaming the current part.
    let first_hdr = load_part_chunk_header_with_session(&self.obj, &session, &matching[0]).await?;

    let (tx, stream_body) = StreamBody::channel(MAX_INFLIGHT_CHUNKS);
    let obj = self.obj.clone();
    spawn_local(async move {
      let mut cur_hdr = first_hdr;
      for idx in 0..matching.len() {
        if tx.is_closed() {
          break;
        }
        let span = &matching[idx];
        let p_start = start.saturating_sub(span.plain_off);
        let p_end = end.saturating_sub(span.plain_off).min(span.plain_len - 1);
        let part_aad = match sse_part_aad(
          bucket_id,
          &key,
          sse_alg,
          &kms_key_id,
          &upload_id,
          span.part_num,
        ) {
          Ok(aad) => aad,
          Err(err) => {
            log::error!("s3 SSE-C multipart AAD build failed: {}", err.message());
            tx.abort();
            break;
          }
        };
        let req = SsecMpRangeReq {
          obj_key: &obj_key,
          ssec_key: &ssec_key,
          part_aad: &part_aad,
          span,
          hdr: cur_hdr,
          p_start,
          p_end,
        };
        if let Some(next_span) = matching.get(idx + 1) {
          let (stream_res, next_hdr_res) = stream_part_and_prefetch_next_hdr(
            stream_ssec_chunk_span(&obj, &req.chunk_span_req(), &tx),
            load_part_chunk_header_with_session(&obj, &session, next_span),
          )
          .await;
          match stream_res {
            Ok(true) => match next_hdr_res {
              Some(Ok(next_hdr)) => cur_hdr = next_hdr,
              Some(Err(err)) => {
                log::error!("s3 SSE-C multipart header read failed: {}", err.message());
                tx.abort();
                break;
              }
              None => break,
            },
            Ok(false) => break,
            Err(err) => {
              log::error!("s3 SSE-C multipart stream read failed: {}", err.message());
              tx.abort();
              break;
            }
          }
        } else {
          match stream_ssec_chunk_span(&obj, &req.chunk_span_req(), &tx).await {
            Ok(true) | Ok(false) => break,
            Err(err) => {
              log::error!("s3 SSE-C multipart stream read failed: {}", err.message());
              tx.abort();
              break;
            }
          }
        }
      }
      drop(tx);
    })
    .detach();
    Ok(Response::stream_with(status, stream_body))
  }
}
