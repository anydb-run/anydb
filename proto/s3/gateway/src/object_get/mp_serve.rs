//! Streaming and buffered SSE-C multipart object retrieval for S3 `GetObject`.

use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_obj::{MAX_SMALL_OBJ_BYTE, ObjKey, ObjStore, ObjStreamStore};
use chunk_aead::{ChunkHeader, PartSpan};
use hio::{
  spawn_local,
  srv::{Response, StatusCode, StreamBody},
};

use crate::{
  checksum::sse_part_aad,
  error::S3Result,
  meta::{S3Store, SseAlg},
  ssec_mp::{SsecChunkSpanReq, read_ssec_chunk_span, stream_ssec_chunk_span},
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
};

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

    if slice_len <= MAX_SMALL_OBJ_BYTE as u64 {
      let mut out = Vec::with_capacity(slice_len as usize);
      for span in &matching {
        let hdr = self.load_part_chunk_header(&obj_key, span).await?;
        let p_start = start.saturating_sub(span.plain_off);
        let p_end = end.saturating_sub(span.plain_off).min(span.plain_len - 1);
        let part_aad = sse_part_aad(
          bucket_id,
          &key,
          sse_alg,
          &kms_key_id,
          &upload_id,
          span.part_num,
        );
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

    let mut span_hdrs = Vec::with_capacity(matching.len());
    for span in &matching {
      let hdr = self.load_part_chunk_header(&obj_key, span).await?;
      span_hdrs.push((*span, hdr));
    }

    let (tx, stream_body) = StreamBody::channel(8);
    let obj = self.obj.clone();
    spawn_local(async move {
      for (span, hdr) in &span_hdrs {
        let p_start = start.saturating_sub(span.plain_off);
        let p_end = end.saturating_sub(span.plain_off).min(span.plain_len - 1);
        let part_aad = sse_part_aad(
          bucket_id,
          &key,
          sse_alg,
          &kms_key_id,
          &upload_id,
          span.part_num,
        );
        let req = SsecMpRangeReq {
          obj_key: &obj_key,
          ssec_key: &ssec_key,
          part_aad: &part_aad,
          span,
          hdr: *hdr,
          p_start,
          p_end,
        };
        match stream_ssec_chunk_span(&obj, &req.chunk_span_req(), &tx).await {
          Ok(true) => {}
          Ok(false) => break,
          Err(err) => {
            log::error!("s3 SSE-C multipart stream read failed: {}", err.message());
            tx.abort();
            break;
          }
        }
      }
      drop(tx);
    })
    .detach();
    Ok(Response::stream_with(status, stream_body))
  }
}
