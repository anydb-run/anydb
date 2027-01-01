//! Plaintext 256 KiB coalesced streaming ingestion and producer pipeline.

use core::{cell::RefCell, mem};
use std::rc::Rc;

use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_obj::{
  ChecksumAlg, DEFAULT_CHUNK_BYTE, ObjErr, ObjStore, ObjStreamStore, StreamPutInit,
};
use crc32c_simd::crc32c_append;
use hio::sync::{AbortGuard, AbortToken, TryRecvError, mpsc};
use hio_exec::{Either, select, spawn_local};

use super::{
  PlainStreamWriteReq, StreamFinishStats, StreamWriteParts, UPLOAD_PIPELINE_CAP,
  put_cond_for_payload, send_or_abort, verify_stream_meta_stats,
};
use crate::{
  error::{S3ErrCode, S3Error, S3Result},
  meta::S3Store,
  sha256_stream::PayloadDigestAcc,
  sigv4_chunked::ReqPayloadStream,
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
};

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  pub(super) async fn stream_plain_into_obj(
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
      let coalescer_cell = RefCell::new(Some(PlainChunkCoalescer::new(
        head_buf,
        payload,
        digest_acc,
        declared_len,
      )));
      let err_cell: RefCell<Option<S3Error>> = RefCell::new(None);
      let put_res = self
        .obj
        .put_stream(init, || async {
          let Some(mut co) = coalescer_cell.borrow_mut().take() else {
            return Err(ObjErr::Cancelled);
          };
          let res = co.next_chunk().await;
          *coalescer_cell.borrow_mut() = Some(co);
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
      let stats = coalescer_cell
        .into_inner()
        .ok_or_else(|| S3Error::new(S3ErrCode::InternalError, "missing plain chunk coalescer"))?
        .finish()?;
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
        let rem = d.saturating_sub(self.plain_size).min(max_add as u64) as usize;
        rem.clamp(min_add, max_add)
      }
      None => max_add.max(min_add),
    }
  }

  async fn next_chunk(&mut self) -> S3Result<Option<Vec<u8>>> {
    let mut out = Vec::new();
    if self.head_off < self.head_buf.len() {
      if self.head_off == 0 && self.head_buf.len() <= DEFAULT_CHUNK_BYTE {
        out = mem::take(&mut self.head_buf);
        self.account_slice(&out)?;
        if out.len() == DEFAULT_CHUNK_BYTE {
          return Ok(Some(out));
        }
      } else {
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
      }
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
