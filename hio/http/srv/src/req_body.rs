//! Bounded streaming request body reader for HTTP/1.1, HTTP/2 and HTTP/3.

use core::{
  cell::{Cell, RefCell},
  mem,
  result::Result as StdResult,
};
#[cfg(feature = "h2")]
use std::collections::VecDeque;
use std::rc::Rc;

use hio_buf::{LocalBuf, LocalBufMut};
use hio_sync::{
  Notify,
  mpsc::{self, Receiver, Sender},
};
use hio_trait::{ErrorKind, IoError};

#[cfg(any(
  feature = "compress-zstd",
  feature = "compress-br",
  feature = "compress-gzip"
))]
use crate::compress_req::{DecompressErr, ReqDecompressor};
use crate::error::{Result, SrvError};
#[cfg(feature = "h2")]
use crate::h2::conn::Shared;

/// Bounded chunk buffer depth for HTTP/1.1 and HTTP/3 streaming request bodies.
pub(crate) const REQ_STREAM_CAP: usize = 4;

/// Largest chunk emitted per read step so peak in-flight memory stays O(1).
pub(crate) const REQ_STREAM_CHUNK_MAX: usize = 64 * 1024;

/// Lifecycle state of a deferred HTTP/1.1 `100 Continue` response.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ExpectState {
  /// Waiting for the handler to request `100 Continue` or exit early.
  Idle,
  /// Handler requested `100 Continue`; the body pump will write and flush it.
  Pending,
  /// `100 Continue` reached the wire and body reading may proceed.
  Sent,
  /// Writing `100 Continue` failed or the body pump terminated before sending it.
  Failed,
}

/// Coordinates on-demand `100 Continue` emission between `Ctx`/`ReqBody` and
/// the HTTP/1.1 body pump task without allocating when `Expect` is absent.
pub(crate) struct ExpectGate {
  state: Cell<ExpectState>,
  req_notify: Notify,
  done_notify: Notify,
}

impl ExpectGate {
  /// Creates a new gate in the idle state.
  pub(crate) fn new() -> Rc<Self> {
    Rc::new(Self {
      state: Cell::new(ExpectState::Idle),
      req_notify: Notify::new(),
      done_notify: Notify::new(),
    })
  }

  /// Waits until a handler requests `100 Continue`, returning `false` if already
  /// settled.
  pub(crate) async fn wait_request(&self) -> bool {
    loop {
      match self.state.get() {
        ExpectState::Idle => self.req_notify.notified().await,
        ExpectState::Pending => return true,
        ExpectState::Sent | ExpectState::Failed => return false,
      }
    }
  }

  /// Records that `100 Continue` was flushed and wakes any waiting callers.
  pub(crate) fn mark_sent(&self) {
    self.state.set(ExpectState::Sent);
    self.done_notify.notify_waiter_li();
  }

  /// Records failure or premature pump exit and wakes any waiting callers.
  pub(crate) fn mark_failed(&self) {
    if self.state.get() != ExpectState::Sent {
      self.state.set(ExpectState::Failed);
      self.done_notify.notify_waiter_li();
    }
  }

  /// Triggers `100 Continue` if still idle and waits until it settles.
  pub(crate) async fn release(&self) -> Result<()> {
    loop {
      match self.state.get() {
        ExpectState::Sent => return Ok(()),
        ExpectState::Failed => {
          return Err(SrvError::Io(IoError::new(ErrorKind::ConnectionAborted)));
        }
        ExpectState::Idle => {
          self.state.set(ExpectState::Pending);
          self.req_notify.notify_one();
          self.done_notify.notified().await;
        }
        ExpectState::Pending => {
          self.done_notify.notified().await;
        }
      }
    }
  }
}

/// Shared terminal error slot bridging async body timeouts when the chunk channel is full.
type ErrSlot = Rc<RefCell<Option<SrvError>>>;

/// Sender side of a channel-backed streaming request body (HTTP/1.1 and HTTP/3).
pub(crate) struct ReqBodyTx {
  tx: Sender<Result<LocalBuf>>,
  err: ErrSlot,
}

impl ReqBodyTx {
  /// Sends one chunk or stream error to the handler, returning `Err(())` if closed.
  pub(crate) async fn send(&self, item: Result<LocalBuf>) -> StdResult<(), ()> {
    self.tx.send(item).await.map_err(|_| ())
  }

  /// Records a terminal error (such as a body timeout) so the reader observes it
  /// even if the bounded chunk channel was full at cancellation time.
  pub(crate) fn fail(self, err: SrvError) {
    let mut slot = self.err.borrow_mut();
    if slot.is_none() {
      *slot = Some(err);
    }
  }
}

/// Flow-controlled request body queue shared with an HTTP/2 stream reader.
#[cfg(feature = "h2")]
pub(crate) struct H2BodyQueue {
  buf_li: RefCell<VecDeque<LocalBuf>>,
  err: RefCell<Option<SrvError>>,
  eof: Cell<bool>,
  closed: Cell<bool>,
  notify: Notify,
  shared: Rc<Shared>,
  stream_id: u32,
}

#[cfg(feature = "h2")]
impl H2BodyQueue {
  /// Creates a bounded HTTP/2 body queue tied to `stream_id`.
  pub(crate) fn new(shared: Rc<Shared>, stream_id: u32) -> Rc<Self> {
    Rc::new(Self {
      buf_li: RefCell::new(VecDeque::new()),
      err: RefCell::new(None),
      eof: Cell::new(false),
      closed: Cell::new(false),
      notify: Notify::new(),
      shared,
      stream_id,
    })
  }

  /// Pushes one `DATA` frame payload into the stream queue.
  pub(crate) fn push(&self, data: LocalBuf) {
    if self.closed.get() {
      // Handler already dropped `ReqBody`; still credit flow control so
      // remaining inbound frames do not wedge the connection window.
      let len = data.len();
      drop(data);
      self.shared.credit_stream_rx(self.stream_id, len);
      return;
    }
    if !data.is_empty() {
      self.buf_li.borrow_mut().push_back(data);
      self.notify.notify_one();
    }
  }

  /// Marks clean `END_STREAM` completion.
  pub(crate) fn finish(&self) {
    self.eof.set(true);
    self.notify.notify_one();
  }

  /// Marks a terminal stream error (body limit, reset, or timeout).
  pub(crate) fn fail(&self, err: SrvError) {
    {
      let mut slot = self.err.borrow_mut();
      if slot.is_none() {
        *slot = Some(err);
      }
    }
    self.notify.notify_one();
  }

  /// Returns whether the handler dropped `ReqBody`.
  #[inline]
  pub(crate) fn is_closed(&self) -> bool {
    self.closed.get()
  }

  async fn next_chunk(&self) -> Result<Option<LocalBuf>> {
    loop {
      if let Some(chunk) = self.buf_li.borrow_mut().pop_front() {
        self.shared.credit_stream_rx(self.stream_id, chunk.len());
        return Ok(Some(chunk));
      }
      if let Some(err) = self.err.borrow_mut().take() {
        return Err(err);
      }
      if self.eof.get() {
        return Ok(None);
      }
      self.notify.notified().await;
    }
  }
}

/// Backing source of [`ReqBody`].
enum Source {
  /// Completed empty stream.
  Empty,
  /// Bounded channel fed by HTTP/1.1 or HTTP/3 reader loop.
  Chan {
    rx: Receiver<Result<LocalBuf>>,
    err: ErrSlot,
  },
  /// HTTP/2 flow-controlled queue crediting `WINDOW_UPDATE` as chunks are read.
  #[cfg(feature = "h2")]
  H2(Rc<H2BodyQueue>),
}

/// Bounded streaming request body consumed by a handler in chunks.
///
/// Chunks are pulled sequentially via [`ReqBody::next_chunk`] with O(1) memory
/// overhead, or collected up to an explicit limit via [`ReqBody::read_all`].
pub struct ReqBody {
  src: Source,
  len_hint: Option<u64>,
  max_len: Option<usize>,
  bytes_read: u64,
  done: bool,
  expect: Option<Rc<ExpectGate>>,
  /// Incremental `Content-Encoding` decoder when request decoding is active.
  #[cfg(any(
    feature = "compress-zstd",
    feature = "compress-br",
    feature = "compress-gzip"
  ))]
  decode: Option<DecodeState>,
}

/// Decoder state attached to a streaming request body.
#[cfg(any(
  feature = "compress-zstd",
  feature = "compress-br",
  feature = "compress-gzip"
))]
struct DecodeState {
  /// Layered decoder owned by this body.
  decoder: ReqDecompressor,
  /// Decoded bytes produced but not handed to the handler yet.
  pending: Vec<u8>,
  /// Offset of the next pending byte to emit.
  off: usize,
  /// Whether the decoder saw the end of the compressed input.
  finished: bool,
}

#[cfg(any(
  feature = "compress-zstd",
  feature = "compress-br",
  feature = "compress-gzip"
))]
impl DecodeState {
  /// Decodes one compressed chunk into `pending`.
  fn push(&mut self, src: &[u8]) -> StdResult<(), DecompressErr> {
    self.decoder.push(src, &mut self.pending)
  }

  /// Flushes the decoder after the compressed input ended.
  fn finish(&mut self) -> StdResult<(), DecompressErr> {
    self.decoder.finish(&mut self.pending)
  }

  /// Pops one bounded decoded chunk from the pending buffer.
  fn take_chunk(&mut self) -> Option<LocalBuf> {
    if self.off >= self.pending.len() {
      self.pending.clear();
      self.off = 0;
      return None;
    }
    let end = (self.off + REQ_STREAM_CHUNK_MAX).min(self.pending.len());
    let chunk = LocalBuf::copy_from_slice(&self.pending[self.off..end]);
    self.off = end;
    if self.off == self.pending.len() {
      self.pending.clear();
      self.off = 0;
    }
    Some(chunk)
  }
}

/// Maps a streaming decoder failure onto the server error vocabulary.
#[cfg(any(
  feature = "compress-zstd",
  feature = "compress-br",
  feature = "compress-gzip"
))]
fn decode_srv_err(err: DecompressErr) -> SrvError {
  match err {
    DecompressErr::TooLarge => SrvError::BodyTooLarge,
    DecompressErr::Busy => SrvError::ServiceUnavailable,
    DecompressErr::Unsupported | DecompressErr::Corrupt => {
      SrvError::BadRequest("invalid content coding")
    }
  }
}

impl ReqBody {
  /// Creates an already-completed empty streaming body.
  #[inline]
  pub fn empty() -> Self {
    Self {
      src: Source::Empty,
      len_hint: Some(0),
      max_len: None,
      bytes_read: 0,
      done: true,
      expect: None,
      #[cfg(any(
        feature = "compress-zstd",
        feature = "compress-br",
        feature = "compress-gzip"
      ))]
      decode: None,
    }
  }

  /// Creates a channel-backed streaming body pair with capacity `cap`.
  pub(crate) fn channel(cap: usize, len_hint: Option<u64>) -> (ReqBodyTx, Self) {
    let (tx, rx) = mpsc::channel(cap);
    let err = Rc::new(RefCell::new(None));
    (
      ReqBodyTx {
        tx,
        err: Rc::clone(&err),
      },
      Self {
        src: Source::Chan { rx, err },
        len_hint,
        max_len: None,
        bytes_read: 0,
        done: false,
        expect: None,
        #[cfg(any(
          feature = "compress-zstd",
          feature = "compress-br",
          feature = "compress-gzip"
        ))]
        decode: None,
      },
    )
  }

  /// Creates an HTTP/2 flow-controlled streaming body backed by `queue`.
  #[cfg(feature = "h2")]
  pub(crate) fn from_h2(queue: Rc<H2BodyQueue>, len_hint: Option<u64>) -> Self {
    Self {
      src: Source::H2(queue),
      len_hint,
      max_len: None,
      bytes_read: 0,
      done: false,
      expect: None,
      #[cfg(any(
        feature = "compress-zstd",
        feature = "compress-br",
        feature = "compress-gzip"
      ))]
      decode: None,
    }
  }

  /// Attaches an upper byte limit enforced across chunk pulls and full reads.
  #[cfg(feature = "mw")]
  #[inline]
  pub(crate) fn cap_limit(&mut self, max_len: usize) {
    self.max_len = Some(self.max_len.map_or(max_len, |cur| cur.min(max_len)));
  }

  /// Attaches an on-demand `100 Continue` gate released on the first pull.
  #[inline]
  pub(crate) fn with_expect(mut self, expect: Option<Rc<ExpectGate>>) -> Self {
    self.expect = expect;
    self
  }

  /// Attaches a streaming `Content-Encoding` decoder.
  ///
  /// The wire `Content-Length` describes compressed bytes, so the decoded
  /// length hint becomes unknown once a decoder is installed.
  #[cfg(any(
    feature = "compress-zstd",
    feature = "compress-br",
    feature = "compress-gzip"
  ))]
  pub(crate) fn with_decompressor(mut self, decoder: ReqDecompressor) -> Self {
    self.len_hint = None;
    // An empty wire body still needs the decoder to flush its final frame.
    self.done = false;
    self.decode = Some(DecodeState {
      decoder,
      pending: Vec::new(),
      off: 0,
      finished: false,
    });
    self
  }

  /// Declared `Content-Length`, when provided by the request headers.
  #[inline]
  pub const fn len_hint(&self) -> Option<u64> {
    self.len_hint
  }

  /// Cumulative payload bytes returned by [`ReqBody::next_chunk`] so far.
  #[inline]
  pub const fn bytes_read(&self) -> u64 {
    self.bytes_read
  }

  /// Reads the next non-empty payload chunk, or `None` once the body ended.
  ///
  /// # Errors
  ///
  /// Propagates [`SrvError::BodyTooLarge`], [`SrvError::Timeout`],
  /// [`SrvError::BadRequest`], [`SrvError::UnexpectedEof`], or [`SrvError::Io`]
  /// when reading fails or the connection aborts before completion.
  pub async fn next_chunk(&mut self) -> Result<Option<LocalBuf>> {
    if self.done {
      return Ok(None);
    }
    if let Some(gate) = self.expect.as_ref() {
      if let Err(err) = gate.release().await {
        self.done = true;
        return Err(err);
      }
      self.expect = None;
    }
    loop {
      #[cfg(any(
        feature = "compress-zstd",
        feature = "compress-br",
        feature = "compress-gzip"
      ))]
      if let Some(decode) = self.decode.as_mut() {
        if let Some(chunk) = decode.take_chunk() {
          if let Some(limit) = self.max_len
            && chunk.len() as u64 > (limit as u64).saturating_sub(self.bytes_read)
          {
            self.done = true;
            return Err(SrvError::BodyTooLarge);
          }
          self.bytes_read = self.bytes_read.saturating_add(chunk.len() as u64);
          return Ok(Some(chunk));
        }
        if decode.finished {
          self.done = true;
          return Ok(None);
        }
      }
      let next = match &mut self.src {
        Source::Empty => Ok(None),
        Source::Chan { rx, err } => match rx.recv().await {
          Some(Ok(buf)) => Ok(Some(buf)),
          Some(Err(e)) => Err(e),
          None => match err.borrow_mut().take() {
            Some(e) => Err(e),
            None => Ok(None),
          },
        },
        #[cfg(feature = "h2")]
        Source::H2(queue) => queue.next_chunk().await,
      };
      match next {
        Ok(Some(buf)) if buf.is_empty() => continue,
        Ok(Some(buf)) => {
          #[cfg(any(
            feature = "compress-zstd",
            feature = "compress-br",
            feature = "compress-gzip"
          ))]
          if let Some(decode) = self.decode.as_mut() {
            if let Err(err) = decode.push(buf.as_slice()) {
              self.done = true;
              return Err(decode_srv_err(err));
            }
            continue;
          }
          if let Some(limit) = self.max_len
            && buf.len() as u64 > (limit as u64).saturating_sub(self.bytes_read)
          {
            self.done = true;
            return Err(SrvError::BodyTooLarge);
          }
          self.bytes_read = self.bytes_read.saturating_add(buf.len() as u64);
          return Ok(Some(buf));
        }
        Ok(None) => {
          #[cfg(any(
            feature = "compress-zstd",
            feature = "compress-br",
            feature = "compress-gzip"
          ))]
          if let Some(decode) = self.decode.as_mut() {
            if let Err(err) = decode.finish() {
              self.done = true;
              return Err(decode_srv_err(err));
            }
            decode.finished = true;
            continue;
          }
          self.done = true;
          return Ok(None);
        }
        Err(err) => {
          self.done = true;
          return Err(err);
        }
      }
    }
  }

  /// Collects the remaining body into one buffer, enforcing `max_len`.
  ///
  /// # Errors
  ///
  /// Returns [`SrvError::BodyTooLarge`] as soon as `len_hint` or accumulated
  /// bytes exceed `max_len`, or forwards any stream read error.
  pub async fn read_all(&mut self, max_len: usize) -> Result<LocalBuf> {
    let eff_max = self.max_len.map_or(max_len, |limit| limit.min(max_len));
    if let Some(hint) = self.len_hint
      && hint > eff_max as u64
    {
      return Err(SrvError::BodyTooLarge);
    }
    let Some(first) = self.next_chunk().await? else {
      return Ok(LocalBuf::new());
    };
    if first.len() > eff_max {
      return Err(SrvError::BodyTooLarge);
    }
    let Some(second) = self.next_chunk().await? else {
      return Ok(first);
    };
    let cap = self
      .len_hint
      .and_then(|n| usize::try_from(n).ok())
      .map_or(first.len().saturating_add(second.len()), |n| n.min(eff_max));
    let mut out = LocalBufMut::with_cap(cap);
    out.put_slice(first.as_slice());
    if second.len() > eff_max.saturating_sub(out.len()) {
      return Err(SrvError::BodyTooLarge);
    }
    out.put_slice(second.as_slice());
    while let Some(chunk) = self.next_chunk().await? {
      if chunk.len() > eff_max.saturating_sub(out.len()) {
        return Err(SrvError::BodyTooLarge);
      }
      out.put_slice(chunk.as_slice());
    }
    Ok(mem::take(&mut out).freeze())
  }
}

#[cfg(feature = "h2")]
impl Drop for ReqBody {
  fn drop(&mut self) {
    if let Source::H2(queue) = &self.src {
      queue.closed.set(true);
      // Drain buffered frames so any pending window credit returns and buffers
      // release immediately.
      let mut drained = 0_usize;
      for buf in queue.buf_li.borrow_mut().drain(..) {
        drained = drained.saturating_add(buf.len());
      }
      queue.shared.credit_stream_rx(queue.stream_id, drained);
    }
  }
}
