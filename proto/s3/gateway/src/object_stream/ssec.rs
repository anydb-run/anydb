//! SSE-C / SSE-S3 chunked encrypted streaming ingestion without extra task/channel hops.

use core::cell::RefCell;
use std::collections::VecDeque;

use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_obj::{ChecksumAlg, ObjErr, ObjStore, ObjStreamStore, StreamPutInit};
use chunk_aead::{ChunkCfg, ChunkCoalescer};

use super::{
  SsecStreamWriteReq, StreamWriteParts, put_cond_for_payload, verify_stream_meta_and_digest,
};
use crate::{
  checksum::{SSEC_CHUNK_BYTE, chunked_sealed_total_len, map_chunk_err},
  error::{S3ErrCode, S3Error, S3Result},
  meta::S3Store,
  sha256_stream::PayloadDigestAcc,
  sigv4_chunked::{PayloadChunk, ReqPayloadStream},
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
};

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  pub(super) async fn stream_ssec_into_obj(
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

    // Drive encrypted chunk coalescing directly inside the pull-based `put_stream` closure.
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
    verify_stream_meta_and_digest(&meta, stats.crc32c, plain_len, expected_stored, digest_cell)
  }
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
