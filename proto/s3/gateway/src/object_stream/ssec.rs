//! SSE-C / SSE-S3 chunked encrypted streaming ingestion and producer pipeline.

use core::cell::RefCell;
use std::{collections::VecDeque, rc::Rc};

use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_obj::{
  ChecksumAlg, DEFAULT_CHUNK_BYTE, ObjErr, ObjStore, ObjStreamStore, StreamPutInit,
};
use chunk_aead::{ChunkCfg, ChunkCoalescer};
use hio::sync::{AbortGuard, AbortToken, TryRecvError, mpsc};
use hio_exec::{Either, select, spawn_local};

use super::{
  SsecStreamWriteReq, StreamFinishStats, StreamWriteParts, UPLOAD_PIPELINE_CAP,
  put_cond_for_payload, send_or_abort, verify_stream_meta_and_digest, verify_stream_meta_stats,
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
            send_or_abort(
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
              send_or_abort(&tx, &abort_tok, Err(err)).await;
              break;
            }
          }
        }
        Ok(None) => {
          if let Err(err) = coalescer.finish().map_err(map_chunk_err) {
            send_or_abort(&tx, &abort_tok, Err(err)).await;
            break;
          }
          while let Some(chunk) = coalescer.pop_ready_chunk() {
            if !send_or_abort(&tx, &abort_tok, Ok(chunk)).await {
              return;
            }
          }
          let stats = coalescer.into_stats();
          if stats.plain_total != plain_len {
            send_or_abort(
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
              send_or_abort(&tx, &abort_tok, Err(err)).await;
            }
          }
          break;
        }
        Err(err) => {
          send_or_abort(&tx, &abort_tok, Err(err)).await;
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
