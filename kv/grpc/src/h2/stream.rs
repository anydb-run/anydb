//! Per-stream handles: write half, read half and the shared state slot.

use core::cell::Cell;
use std::{collections::VecDeque, rc::Rc};

use hio::{
  buf::{LocalBuf, LocalBufMut},
  sync::{Mutex, Watch},
};

use super::{CODE_CANCEL, H2Event, conn::H2Shared};
use crate::{
  error::GrpcError,
  grpc::{WireEncoding, encode_msg_with},
};

/// Per-stream state owned by the single core.
pub(super) struct StreamSlot {
  pub(super) event_li: VecDeque<H2Event>,
  pub(super) gate: Rc<Watch<u64>>,
  pub(super) head_seen: bool,
  pub(super) ended: bool,
  pub(super) info_cnt: u8,
  pub(super) send_win: i64,
  pub(super) recv_win: i64,
  pub(super) recv_credit: usize,
  pub(super) wire: WireEncoding,
}

impl StreamSlot {
  /// Builds the slot of a freshly opened stream.
  pub(super) fn new(send_win: i64, recv_win: i64) -> Self {
    Self {
      event_li: VecDeque::new(),
      gate: Rc::new(Watch::new(0)),
      head_seen: false,
      ended: false,
      info_cnt: 0,
      send_win,
      recv_win,
      recv_credit: 0,
      wire: WireEncoding::Identity,
    }
  }
}

/// One HTTP/2 stream owned by a caller.
pub(crate) struct GrpcStream {
  shared: Rc<H2Shared>,
  id: u32,
  cancelled: Rc<Cell<bool>>,
  done: bool,
}

impl GrpcStream {
  /// Creates a stream handle after [`H2Shared::open`] allocated its slot.
  pub(super) fn new(shared: Rc<H2Shared>, id: u32) -> Self {
    Self {
      shared,
      id,
      cancelled: Rc::new(Cell::new(false)),
      done: false,
    }
  }

  /// Declared `grpc-encoding` of the response stream.
  #[inline]
  pub(crate) fn wire_encoding(&self) -> WireEncoding {
    self.shared.wire_encoding(self.id)
  }

  /// Sends the whole body as one `DATA` stream.
  pub(crate) async fn send_body(&self, body: LocalBuf, end_stream: bool) -> Result<(), GrpcError> {
    let sent = Cell::new(0);
    self
      .shared
      .send_data(self.id, body, end_stream, &sent)
      .await
  }

  /// Waits for the next stream event.
  pub(crate) async fn recv_event(&mut self) -> Result<H2Event, GrpcError> {
    let event = self.shared.next_event(self.id).await?;
    if matches!(
      &event,
      H2Event::End(_) | H2Event::Reset(_) | H2Event::Closed
    ) {
      self.done = true;
      self.cancelled.set(true);
      self.shared.remove(self.id);
    }
    Ok(event)
  }

  /// Marks the exchange finished so dropping the handle sends no reset.
  pub(crate) fn finish(&mut self) {
    self.done = true;
    self.cancelled.set(true);
    self.shared.remove(self.id);
  }

  /// Splits the stream into a write handle and a read handle for a bidi call.
  pub(crate) fn into_bidi(mut self) -> (GrpcSender, GrpcReceiver) {
    self.done = true;
    let cancelled = Rc::clone(&self.cancelled);
    let sender = GrpcSender {
      shared: Rc::clone(&self.shared),
      id: self.id,
      ended: Cell::new(false),
      cancelled: Rc::clone(&cancelled),
      lock: Rc::new(Mutex::new(())),
    };
    let receiver = GrpcReceiver {
      shared: Rc::clone(&self.shared),
      id: self.id,
      ended: false,
      cancelled,
      wire: WireEncoding::Identity,
      pending: LocalBufMut::new(),
      scratch: Vec::new(),
    };
    (sender, receiver)
  }
}

impl Drop for GrpcStream {
  fn drop(&mut self) {
    if !self.done {
      if !self.cancelled.replace(true) {
        self.shared.cancel(self.id, CODE_CANCEL);
      }
      self.shared.remove(self.id);
    }
  }
}

/// Cancels a stream whose gRPC message was only partially queued.
///
/// A cancelled future that already emitted `0 < sent < total` bytes leaves a
/// truncated message on the wire, so the stream can never carry another
/// request; closing it keeps later multiplexed messages parseable. A future
/// cancelled before the first byte leaves the framing intact.
struct PartialSendGuard<'a> {
  shared: &'a H2Shared,
  cancelled: &'a Cell<bool>,
  id: u32,
  sent: &'a Cell<usize>,
  total: usize,
}

impl Drop for PartialSendGuard<'_> {
  fn drop(&mut self) {
    let sent = self.sent.get();
    if sent > 0 && sent < self.total && !self.cancelled.replace(true) {
      self.shared.cancel(self.id, CODE_CANCEL);
      self.shared.remove(self.id);
    }
  }
}

/// Write half of a bidirectional gRPC stream.
pub struct GrpcSender {
  shared: Rc<H2Shared>,
  id: u32,
  ended: Cell<bool>,
  cancelled: Rc<Cell<bool>>,
  lock: Rc<Mutex<()>>,
}

impl GrpcSender {
  /// Encodes and sends one message with its gRPC length prefix.
  pub async fn send_msg<M: prost::Message>(&self, msg: &M) -> Result<(), GrpcError> {
    let body = encode_msg_with(msg, self.shared.cfg.compression)?;
    self.send_body(body).await
  }

  /// Sends one length-prefixed message.
  pub(crate) async fn send_body(&self, body: LocalBuf) -> Result<(), GrpcError> {
    let _guard = self.lock.lock().await;
    if self.ended.get() {
      return Err(GrpcError::Protocol("stream already sent END_STREAM"));
    }
    let sent = Cell::new(0);
    let partial = PartialSendGuard {
      shared: &self.shared,
      cancelled: &self.cancelled,
      id: self.id,
      sent: &sent,
      total: body.len(),
    };
    let res = self.shared.send_data(self.id, body, false, &sent).await;
    drop(partial);
    res
  }

  /// Ends the request direction with an empty `DATA` frame.
  pub async fn close_send(&self) -> Result<(), GrpcError> {
    let _guard = self.lock.lock().await;
    if self.ended.get() {
      return Ok(());
    }
    let sent = Cell::new(0);
    self
      .shared
      .send_data(self.id, LocalBuf::new(), true, &sent)
      .await?;
    // Only a successfully queued END_STREAM makes later drops idempotent.
    self.ended.set(true);
    Ok(())
  }
}

impl Drop for GrpcSender {
  fn drop(&mut self) {
    // A half-closed request direction keeps the stream alive for its receiver.
    if self.ended.get() {
      return;
    }
    if !self.cancelled.replace(true) {
      self.shared.cancel(self.id, CODE_CANCEL);
      self.shared.remove(self.id);
    }
  }
}

/// Read half of a bidirectional gRPC stream.
pub struct GrpcReceiver {
  shared: Rc<H2Shared>,
  id: u32,
  ended: bool,
  cancelled: Rc<Cell<bool>>,
  wire: WireEncoding,
  pending: LocalBufMut,
  scratch: Vec<u8>,
}

impl GrpcReceiver {
  /// Mutable access to the pending body bytes.
  pub(crate) fn pending_buffer(&mut self) -> &mut LocalBufMut {
    &mut self.pending
  }

  /// Declared `grpc-encoding` of the response stream, cached when the head
  /// arrives so decoding one message costs no extra borrow or map lookup.
  #[inline]
  pub(crate) fn wire_encoding(&self) -> WireEncoding {
    self.wire
  }

  /// Hard cap of one decompressed response frame.
  #[inline]
  pub(crate) fn max_decode_byte_cnt(&self) -> usize {
    self.shared.cfg.compression.max_decode_byte_cnt
  }

  /// Reusable decompression scratch buffer.
  #[inline]
  pub(crate) fn scratch_buffer(&mut self) -> &mut Vec<u8> {
    &mut self.scratch
  }

  /// Waits for the next body chunk or the end of the stream.
  pub(crate) async fn recv_event(&mut self) -> Result<H2Event, GrpcError> {
    let event = self.shared.next_event(self.id).await?;
    match &event {
      H2Event::Head(_) => self.wire = self.shared.wire_encoding(self.id),
      H2Event::End(_) | H2Event::Reset(_) | H2Event::Closed => {
        self.ended = true;
        self.cancelled.set(true);
        self.shared.remove(self.id);
      }
      H2Event::Data(..) => {}
    }
    Ok(event)
  }
}

impl Drop for GrpcReceiver {
  fn drop(&mut self) {
    // A receiver dropped before the remote END_STREAM cancels the call even
    // when the local request direction was already half-closed.
    if !self.ended && !self.cancelled.replace(true) {
      self.shared.cancel(self.id, CODE_CANCEL);
    }
    self.shared.remove(self.id);
  }
}
