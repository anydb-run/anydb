//! Per-stream handles: write half, read half and the shared state slot.

use core::cell::{Cell, RefCell};
use std::{collections::VecDeque, rc::Rc};

use hio::{
  buf::{LocalBuf, LocalBufMut},
  sync::Mutex,
};
use hio_h2::{
  frame::CODE_CANCEL,
  mux::send::{SendEnd, SendSlot, send_body},
};

use super::{
  EndStatus, H2Event, MAX_INFO_CNT,
  conn::{H2Shared, StreamSlot},
};
use crate::{
  error::GrpcError,
  grpc::{WireEncoding, encode_msg_with},
};

/// Mutable receive queues and response state inside one [`StreamExtra`].
struct StreamInner {
  event_li: VecDeque<H2Event>,
  wire: WireEncoding,
  info_cnt: u8,
}

/// Per-stream state stored inside `hio_h2::mux::Slot`.
pub(super) struct StreamExtra {
  inner: RefCell<StreamInner>,
  ended: Cell<bool>,
  head_seen: Cell<bool>,
  send_off: Cell<usize>,
}

impl StreamExtra {
  /// Builds the state of a freshly opened stream.
  pub(super) fn new() -> Self {
    Self {
      inner: RefCell::new(StreamInner {
        event_li: VecDeque::new(),
        wire: WireEncoding::Identity,
        info_cnt: 0,
      }),
      ended: Cell::new(false),
      head_seen: Cell::new(false),
      send_off: Cell::new(0),
    }
  }

  /// Whether a terminal event has already been queued.
  #[inline]
  pub(super) fn is_ended(&self) -> bool {
    self.ended.get()
  }

  /// Whether the initial response headers arrived.
  #[inline]
  pub(super) fn head_seen(&self) -> bool {
    self.head_seen.get()
  }

  /// Declared `grpc-encoding` of the response stream.
  #[inline]
  pub(super) fn wire(&self) -> WireEncoding {
    self.inner.borrow().wire
  }

  /// Counts one informational `1xx` response, rejecting an excess.
  pub(super) fn bump_info(&self) -> bool {
    let mut inner = self.inner.borrow_mut();
    inner.info_cnt = inner.info_cnt.saturating_add(1);
    inner.info_cnt <= MAX_INFO_CNT
  }

  /// Records the initial response status and compression coding.
  pub(super) fn accept_head(&self, wire: WireEncoding, status: u16) {
    let mut inner = self.inner.borrow_mut();
    inner.wire = wire;
    self.head_seen.set(true);
    inner.event_li.push_back(H2Event::Head(status));
  }

  /// Appends one event and returns whether it ends the stream.
  pub(super) fn push_event(&self, event: H2Event) -> bool {
    let terminal = matches!(
      &event,
      H2Event::End(_) | H2Event::Reset(_) | H2Event::Closed
    );
    let mut inner = self.inner.borrow_mut();
    inner.event_li.push_back(event);
    if terminal {
      self.ended.set(true);
    }
    terminal
  }

  /// Appends a body chunk and, when `end` is set, the missing-trailer end event.
  pub(super) fn push_data_and_maybe_end(&self, data: LocalBuf, wire: usize, end: bool) {
    let mut inner = self.inner.borrow_mut();
    inner.event_li.push_back(H2Event::Data(data, wire));
    if end {
      // gRPC always ends a response with trailers; a bare `END_STREAM` on
      // `DATA` leaves the caller without a status.
      inner.event_li.push_back(H2Event::End(EndStatus::Missing));
      self.ended.set(true);
    }
  }

  /// Pops the next queued event.
  pub(super) fn pop_event(&self) -> Option<H2Event> {
    self.inner.borrow_mut().event_li.pop_front()
  }
}

impl SendSlot for StreamExtra {
  #[inline]
  fn queued(&self, off: usize, _data: &LocalBuf) {
    self.send_off.set(off);
  }
}

/// One HTTP/2 stream owned by a caller.
pub(crate) struct GrpcStream {
  shared: Rc<H2Shared>,
  slot: Rc<StreamSlot>,
  cancelled: Rc<Cell<bool>>,
  done: bool,
}

impl GrpcStream {
  /// Creates a stream handle after [`H2CoreConn::open`] allocated its slot.
  pub(super) fn new(shared: Rc<H2Shared>, slot: Rc<StreamSlot>) -> Self {
    Self {
      shared,
      slot,
      cancelled: Rc::new(Cell::new(false)),
      done: false,
    }
  }

  /// Declared `grpc-encoding` of the response stream.
  #[inline]
  pub(crate) fn wire_encoding(&self) -> WireEncoding {
    self.slot.extra.wire()
  }

  /// Sends the whole body as one `DATA` stream.
  pub(crate) async fn send_body(&self, body: LocalBuf, end_stream: bool) -> Result<(), GrpcError> {
    if self.slot.extra.is_ended() {
      return Err(GrpcError::Closed);
    }
    self.slot.extra.send_off.set(0);
    match send_body(&*self.shared, &self.slot, &body, 0, end_stream, 0).await {
      Ok(SendEnd::Done) => Ok(()),
      Ok(SendEnd::Closed | SendEnd::Aborted) | Err(_) => Err(GrpcError::Closed),
    }
  }

  /// Waits for the next stream event.
  pub(crate) async fn recv_event(&mut self) -> Result<H2Event, GrpcError> {
    let event = self.shared.next_event(&self.slot).await?;
    if matches!(
      &event,
      H2Event::End(_) | H2Event::Reset(_) | H2Event::Closed
    ) {
      self.done = true;
      self.cancelled.set(true);
      self.shared.remove_slot(&self.slot);
    }
    Ok(event)
  }

  /// Marks the exchange finished so dropping the handle sends no reset.
  pub(crate) fn finish(&mut self) {
    self.done = true;
    self.cancelled.set(true);
    self.shared.remove_slot(&self.slot);
  }

  /// Splits the stream into a write handle and a read handle for a bidi call.
  pub(crate) fn into_bidi(mut self) -> (GrpcSender, GrpcReceiver) {
    self.done = true;
    let cancelled = Rc::clone(&self.cancelled);
    let sender = GrpcSender {
      shared: Rc::clone(&self.shared),
      slot: Rc::clone(&self.slot),
      ended: Cell::new(false),
      cancelled: Rc::clone(&cancelled),
      lock: Rc::new(Mutex::new(())),
    };
    let receiver = GrpcReceiver {
      shared: Rc::clone(&self.shared),
      slot: Rc::clone(&self.slot),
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
        self.shared.cancel_slot(&self.slot, CODE_CANCEL);
      } else {
        self.shared.remove_slot(&self.slot);
      }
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
  slot: &'a Rc<StreamSlot>,
  cancelled: &'a Cell<bool>,
  total: usize,
}

impl Drop for PartialSendGuard<'_> {
  fn drop(&mut self) {
    let sent = self.slot.extra.send_off.get();
    if sent > 0 && sent < self.total && !self.cancelled.replace(true) {
      self.shared.cancel_slot(self.slot, CODE_CANCEL);
    }
  }
}

/// Write half of a bidirectional gRPC stream.
pub struct GrpcSender {
  shared: Rc<H2Shared>,
  slot: Rc<StreamSlot>,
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
    if self.slot.extra.is_ended() {
      return Err(GrpcError::Closed);
    }
    self.slot.extra.send_off.set(0);
    let partial = PartialSendGuard {
      shared: &self.shared,
      slot: &self.slot,
      cancelled: &self.cancelled,
      total: body.len(),
    };
    let res = send_body(&*self.shared, &self.slot, &body, 0, false, 0).await;
    drop(partial);
    match res {
      Ok(SendEnd::Done) => Ok(()),
      Ok(SendEnd::Closed | SendEnd::Aborted) | Err(_) => Err(GrpcError::Closed),
    }
  }

  /// Queues one complete message straight into the outbound queue without
  /// taking the async send lock or waiting for flow-control credit.
  ///
  /// Returns `Ok(true)` when the entire frame was queued and the writer gate
  /// was bumped, or `Ok(false)` when the caller must fall back to
  /// [`Self::send_body`].
  pub(crate) fn try_push_inline(&self, body: &LocalBuf) -> Result<bool, GrpcError> {
    let Ok(_guard) = self.lock.try_lock() else {
      return Ok(false);
    };
    if self.ended.get() {
      return Err(GrpcError::Protocol("stream already sent END_STREAM"));
    }
    if self.slot.extra.is_ended() {
      return Err(GrpcError::Closed);
    }
    self.shared.try_push_data_inline(&self.slot, body)
  }

  /// Ends the request direction with an empty `DATA` frame.
  pub async fn close_send(&self) -> Result<(), GrpcError> {
    let _guard = self.lock.lock().await;
    if self.ended.get() {
      return Ok(());
    }
    if self.slot.extra.is_ended() {
      return Err(GrpcError::Closed);
    }
    self.slot.extra.send_off.set(0);
    match send_body(&*self.shared, &self.slot, &LocalBuf::new(), 0, true, 0).await {
      Ok(SendEnd::Done) => {
        // Only a successfully queued END_STREAM makes later drops idempotent.
        self.ended.set(true);
        Ok(())
      }
      Ok(SendEnd::Closed | SendEnd::Aborted) | Err(_) => Err(GrpcError::Closed),
    }
  }
}

impl Drop for GrpcSender {
  fn drop(&mut self) {
    // A half-closed request direction keeps the stream alive for its receiver.
    if self.ended.get() {
      return;
    }
    if !self.cancelled.replace(true) {
      self.shared.cancel_slot(&self.slot, CODE_CANCEL);
    } else {
      self.shared.remove_slot(&self.slot);
    }
  }
}

/// Read half of a bidirectional gRPC stream.
pub struct GrpcReceiver {
  shared: Rc<H2Shared>,
  slot: Rc<StreamSlot>,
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
    let event = self.shared.next_event(&self.slot).await?;
    match &event {
      H2Event::Head(_) => self.wire = self.slot.extra.wire(),
      H2Event::End(_) | H2Event::Reset(_) | H2Event::Closed => {
        self.ended = true;
        self.cancelled.set(true);
        self.shared.remove_slot(&self.slot);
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
      self.shared.cancel_slot(&self.slot, CODE_CANCEL);
    } else {
      self.shared.remove_slot(&self.slot);
    }
  }
}
