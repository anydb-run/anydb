//! Single-core HTTP/2 client with explicit response trailer handling.
//!
//! One reader task and one writer task own the two halves of a TCP connection.
//! Incoming frames land in a per-stream `VecDeque`; the reader never waits on a
//! caller and never sends credit before the caller consumed the bytes. The
//! writer drains queued frames in batches with `write_vec_all`, and the
//! outbound flow-control windows suspend `send_data` on a `Notify` until the
//! peer grants more credit.

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  mem,
  rc::Rc,
  str,
};

use hio::{
  JoinHandle,
  buf::{AsyncReadRent, AsyncWriteRent, IoBufMutExt, LocalBuf, LocalBufMut, WriteRentExt},
  sync::{Mutex, Notify},
  tcp::connect_host,
  try_spawn_local_in,
};
use hio_req::{HpackDecoder, HpackEncoder};
use ihash::{HashMap, HashMapExt};

use crate::{
  error::{GrpcError, GrpcStatus, STATUS_CANCELLED, STATUS_UNAVAILABLE, STATUS_UNKNOWN},
  grpc::{GrpcCompression, GrpcCompressionCfg, WireEncoding, check_http_status, encode_msg_with},
  sched::OLTP_GROUP,
};

/// Client preface of RFC 9113 section 3.4.
const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

/// Default per-stream receive window: 4 MiB.
const DEFAULT_WINDOW: u32 = 4 * 1024 * 1024;

/// Connection receive window: larger than any single stream so one stalled
/// consumer cannot starve the streams multiplexed beside it.
const CONN_RECV_WINDOW: u32 = 16 * 1024 * 1024;

/// Largest frame this client accepts from a peer.
const MAX_FRAME_SIZE: usize = 16_384;

/// Smallest frame size a peer may advertise.
const MIN_PEER_FRAME: usize = 16_384;

/// Length of one frame header.
const FRAME_HEAD_LEN: usize = 9;

/// Largest payload a frame header can describe: its length field is 24 bits.
const MAX_FRAME_LEN: usize = 0x00ff_ffff;

/// Effective connection receive window advertised at startup.
#[inline]
const fn conn_initial_win(cfg: H2Cfg) -> u32 {
  if cfg.initial_window > CONN_RECV_WINDOW {
    cfg.initial_window
  } else {
    CONN_RECV_WINDOW
  }
}

/// Bytes one read-ahead block holds.
const READ_AHEAD: usize = 2 * (MAX_FRAME_SIZE + FRAME_HEAD_LEN);

/// Spare bytes a refill keeps writable.
const MIN_READ: usize = 4096;

/// Largest header block assembled across `CONTINUATION` frames.
const MAX_HEADER_BLOCK: usize = 64 * 1024;

/// Outbound frames per `write_vec_all` call.
const WRITE_BATCH_CNT: usize = 64;

/// Outbound bytes per `write_vec_all` call.
const WRITE_BATCH_BYTE_CNT: usize = 64 * 1024;

/// Frame types.
const FRAME_DATA: u8 = 0x0;
const FRAME_HEADER: u8 = 0x1;
const FRAME_PRIORITY: u8 = 0x2;
const FRAME_RST_STREAM: u8 = 0x3;
const FRAME_SETTING: u8 = 0x4;
const FRAME_PUSH_PROMISE: u8 = 0x5;
const FRAME_PING: u8 = 0x6;
const FRAME_GOAWAY: u8 = 0x7;
const FRAME_WINDOW_UPDATE: u8 = 0x8;
const FRAME_CONTINUATION: u8 = 0x9;

/// Frame flags.
const FLAG_END_STREAM: u8 = 0x1;
const FLAG_ACK: u8 = 0x1;
const FLAG_END_HEADER: u8 = 0x4;
const FLAG_PADDED: u8 = 0x8;
const FLAG_PRIORITY: u8 = 0x20;

/// Setting identifiers.
const SETTING_HEADER_TABLE: u16 = 0x1;
const SETTING_ENABLE_PUSH: u16 = 0x2;
const SETTING_MAX_CONCURRENT_STREAM: u16 = 0x3;
const SETTING_INITIAL_WINDOW: u16 = 0x4;
const SETTING_MAX_FRAME: u16 = 0x5;

/// `NO_ERROR` code.
const CODE_NO_ERROR: u32 = 0x0;
/// `PROTOCOL_ERROR` code.
const CODE_PROTOCOL: u32 = 0x1;
/// `FLOW_CONTROL_ERROR` code.
const CODE_FLOW: u32 = 0x3;
/// `FRAME_SIZE_ERROR` code.
const CODE_FRAME_SIZE: u32 = 0x6;
/// `REFUSED_STREAM` code.
const CODE_REFUSED: u32 = 0x7;
/// `CANCEL` reset code.
const CODE_CANCEL: u32 = 0x8;
/// `STREAM_CLOSED` code.
const CODE_STREAM_CLOSED: u32 = 0x5;
/// `COMPRESSION_ERROR` code.
const CODE_COMPRESSION: u32 = 0x9;

/// Largest legal stream identifier.
const MAX_STREAM_ID: u32 = 0x7fff_ffff;

/// Largest 31-bit flow-control window.
const MAX_WINDOW: i64 = 0x7fff_ffff;

/// Largest 31-bit flow-control increment.
const MAX_WINDOW_INC: u32 = 0x7fff_ffff;

/// One decoded frame.
struct Frame {
  kind: u8,
  flag: u8,
  id: u32,
  payload: LocalBuf,
}

/// Configuration of a fresh HTTP/2 connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct H2Cfg {
  /// Per-stream receive window advertised to the peer.
  pub initial_window: u32,
  /// Largest header block the decoder accepts.
  pub max_header_block: usize,
  /// Request and response compression policy.
  pub compression: GrpcCompressionCfg,
}

impl Default for H2Cfg {
  fn default() -> Self {
    Self {
      initial_window: DEFAULT_WINDOW,
      max_header_block: MAX_HEADER_BLOCK,
      compression: GrpcCompressionCfg::default(),
    }
  }
}

/// Event delivered to one stream.
pub(crate) enum H2Event {
  /// Final response `:status` pseudo-header.
  Head(u16),
  /// A body chunk together with the wire bytes it occupied.
  Data(LocalBuf, usize),
  /// End of the stream with the gRPC status from the trailers.
  End(Option<GrpcStatus>),
  /// Stream was reset by the peer.
  Reset(u32),
  /// The connection ended before the stream finished.
  Closed,
}

/// Per-stream state owned by the single core.
struct StreamSlot {
  event_li: VecDeque<H2Event>,
  notify: Rc<Notify>,
  head_seen: bool,
  ended: bool,
  send_win: i64,
  recv_win: i64,
  recv_credit: usize,
  wire: WireEncoding,
}

/// Connection-wide mutable state owned by the single core.
struct H2State {
  next_id: u32,
  stream_map: HashMap<u32, StreamSlot>,
  goaway: bool,
  closed: bool,
  peer_max_stream: u32,
  peer_initial_win: u32,
  peer_max_frame: usize,
  conn_send_win: i64,
  conn_recv_win: i64,
  conn_recv_credit: usize,
  initial_win: u32,
}

/// State shared by the connection facade, the reader and the callers.
struct H2Shared {
  state: RefCell<H2State>,
  enc: RefCell<HpackEncoder>,
  out: RefCell<VecDeque<LocalBuf>>,
  write_notify: Notify,
  send_notify: Notify,
  host: String,
  live: Cell<bool>,
  cfg: H2Cfg,
}

impl H2Shared {
  /// Queues one already encoded chunk for the writer.
  fn push_chunk(&self, chunk: LocalBuf) {
    self.out.borrow_mut().push_back(chunk);
    self.write_notify.notify_one();
  }

  /// Queues one complete frame.
  fn push_frame(&self, frame: LocalBuf) {
    self.push_chunk(frame);
  }

  /// Encodes a request head, splitting it into `HEADERS` and `CONTINUATION`
  /// frames when it exceeds the peer's maximum frame size.
  fn encode_head(
    &self,
    id: u32,
    path: &str,
    extra_li: &[(&str, &str)],
    end_stream: bool,
  ) -> Vec<LocalBuf> {
    let mut block = LocalBufMut::with_shared_cap(256 + path.len());
    {
      let mut enc = self.enc.borrow_mut();
      enc.encode_header(&mut block, ":method", "POST");
      enc.encode_header(&mut block, ":scheme", "http");
      enc.encode_header(&mut block, ":path", path);
      enc.encode_header(&mut block, ":authority", &self.host);
      enc.encode_header(&mut block, "content-type", "application/grpc");
      enc.encode_header(&mut block, "te", "trailers");
      enc.encode_header(&mut block, "user-agent", "anydb/0.1");
      enc.encode_header(
        &mut block,
        "grpc-accept-encoding",
        if self.cfg.compression.accept_encoding {
          "identity,gzip"
        } else {
          "identity"
        },
      );
      if matches!(self.cfg.compression.outbound, GrpcCompression::Gzip { .. }) {
        enc.encode_header(&mut block, "grpc-encoding", "gzip");
      }
      for &(name, val) in extra_li {
        enc.encode_header(&mut block, name, val);
      }
    }
    let peer_max_frame = self.state.borrow().peer_max_frame.max(1);
    let raw = block.as_slice();
    let mut frame_li = Vec::with_capacity(raw.len() / peer_max_frame + 1);
    let mut off = 0usize;
    while off < raw.len() {
      let end = (off + peer_max_frame).min(raw.len());
      let last = end == raw.len();
      let (kind, flag) = if off == 0 {
        let mut flag = if end_stream { FLAG_END_STREAM } else { 0 };
        if last {
          flag |= FLAG_END_HEADER;
        }
        (FRAME_HEADER, flag)
      } else {
        (FRAME_CONTINUATION, if last { FLAG_END_HEADER } else { 0 })
      };
      frame_li.push(frame_buf(kind, flag, id, &raw[off..end]));
      off = end;
    }
    if raw.is_empty() {
      frame_li.push(frame_buf(
        FRAME_HEADER,
        FLAG_END_HEADER | if end_stream { FLAG_END_STREAM } else { 0 },
        id,
        &[],
      ));
    }
    frame_li
  }

  /// Sends `body` as `DATA` frames, splitting by frame size and both windows.
  async fn send_data(
    &self,
    id: u32,
    body: LocalBuf,
    end_stream: bool,
    sent: &Cell<usize>,
  ) -> Result<(), GrpcError> {
    let total = body.len();
    if total == 0 {
      if end_stream {
        let open = {
          let st = self.state.borrow();
          !st.closed && st.stream_map.get(&id).is_some_and(|slot| !slot.ended)
        };
        if !open {
          return Err(GrpcError::Closed);
        }
        self.push_frame(data_head(0, FLAG_END_STREAM, id));
      }
      return Ok(());
    }
    let mut off = 0usize;
    loop {
      let (allowed, last) = {
        let mut st = self.state.borrow_mut();
        if st.closed {
          return Err(GrpcError::Closed);
        }
        let (conn_win, frame_max) = (st.conn_send_win, st.peer_max_frame);
        let Some(slot) = st.stream_map.get(&id) else {
          return Err(GrpcError::Closed);
        };
        if slot.ended {
          return Err(GrpcError::Closed);
        }
        let win = conn_win.min(slot.send_win).max(0) as usize;
        let allowed = win.min(frame_max).min(total - off);
        if allowed > 0 {
          st.conn_send_win -= allowed as i64;
          if let Some(slot) = st.stream_map.get_mut(&id) {
            slot.send_win -= allowed as i64;
          }
        }
        (allowed, off + allowed == total)
      };
      if allowed == 0 {
        if off == total {
          break;
        }
        self.send_notify.notified().await;
        continue;
      }
      let flag = if end_stream && last {
        FLAG_END_STREAM
      } else {
        0
      };
      self.push_frame(data_head(allowed, flag, id));
      self.push_chunk(body.slice(off..off + allowed));
      off += allowed;
      sent.set(off);
      if last {
        return Ok(());
      }
    }
    if end_stream {
      self.push_frame(data_head(0, FLAG_END_STREAM, id));
    }
    Ok(())
  }

  /// Queues `RST_STREAM` for `id`.
  fn cancel(&self, id: u32, code: u32) {
    if self.live.get() {
      self.push_frame(frame_buf(FRAME_RST_STREAM, 0, id, &code.to_be_bytes()));
    }
  }

  /// Allocates a stream identifier and its event queue.
  fn open(&self) -> Result<u32, GrpcError> {
    let mut st = self.state.borrow_mut();
    if st.closed || st.goaway {
      return Err(GrpcError::Closed);
    }
    let id = st.next_id;
    if id > MAX_STREAM_ID {
      return Err(GrpcError::Closed);
    }
    if st.stream_map.len() >= st.peer_max_stream as usize {
      return Err(GrpcError::Unavailable);
    }
    st.next_id = id + 2;
    let send_win = i64::from(st.peer_initial_win);
    let recv_win = i64::from(st.initial_win);
    st.stream_map.insert(
      id,
      StreamSlot {
        event_li: VecDeque::new(),
        notify: Rc::new(Notify::new()),
        head_seen: false,
        ended: false,
        send_win,
        recv_win,
        recv_credit: 0,
        wire: WireEncoding::Identity,
      },
    );
    Ok(id)
  }

  /// Records the response stream's declared `grpc-encoding`.
  fn set_wire(&self, id: u32, wire: WireEncoding) {
    let mut st = self.state.borrow_mut();
    if let Some(slot) = st.stream_map.get_mut(&id) {
      slot.wire = wire;
    }
  }

  /// Declared `grpc-encoding` of one stream.
  fn wire_encoding(&self, id: u32) -> WireEncoding {
    self
      .state
      .borrow()
      .stream_map
      .get(&id)
      .map_or(WireEncoding::Identity, |slot| slot.wire)
  }

  /// Pushes one event and wakes the stream reader.
  fn push_event(&self, id: u32, event: H2Event) {
    let terminal = matches!(
      &event,
      H2Event::End(_) | H2Event::Reset(_) | H2Event::Closed
    );
    {
      let mut st = self.state.borrow_mut();
      if let Some(slot) = st.stream_map.get_mut(&id) {
        slot.event_li.push_back(event);
        if terminal {
          slot.ended = true;
        }
        slot.notify.notify_one();
      }
    }
    if terminal {
      // A sender suspended on a zero flow-control window must observe that the
      // stream reached a terminal state instead of waiting forever.
      self.send_notify.notify_waiter_li();
    }
  }

  /// Whether the response head of `id` was already delivered.
  fn head_seen(&self, id: u32) -> bool {
    self
      .state
      .borrow()
      .stream_map
      .get(&id)
      .is_some_and(|slot| slot.head_seen)
  }

  /// Marks the response head of `id` as delivered.
  fn mark_head(&self, id: u32) {
    let mut st = self.state.borrow_mut();
    if let Some(slot) = st.stream_map.get_mut(&id) {
      slot.head_seen = true;
    }
  }

  /// Waits for the next event of `id`, refunding flow-control credit on data.
  async fn next_event(&self, id: u32) -> Result<H2Event, GrpcError> {
    loop {
      let (event, notify) = {
        let mut st = self.state.borrow_mut();
        match st.stream_map.get_mut(&id) {
          Some(slot) => (slot.event_li.pop_front(), Some(Rc::clone(&slot.notify))),
          None => (None, None),
        }
      };
      if let Some(event) = event {
        if let H2Event::Data(_, wire) = &event {
          self.credit(id, *wire);
        }
        return Ok(event);
      }
      let Some(notify) = notify else {
        return Err(GrpcError::Closed);
      };
      notify.notified().await;
    }
  }

  /// Refunds consumed DATA bytes to one stream.
  ///
  /// Connection-level credit is granted as soon as a frame arrives in the read
  /// pump, so a slow consumer cannot stall every other stream multiplexed on
  /// the same connection.
  fn credit(&self, id: u32, wire: usize) {
    if wire == 0 {
      return;
    }
    let mut stream_inc = None;
    {
      let mut st = self.state.borrow_mut();
      let half = ((st.initial_win / 2) as usize).max(1);
      if let Some(slot) = st.stream_map.get_mut(&id)
        && !slot.ended
      {
        slot.recv_credit += wire;
        if slot.recv_credit >= half {
          let inc = slot.recv_credit;
          slot.recv_credit = 0;
          slot.recv_win += inc as i64;
          stream_inc = Some(inc);
        }
      }
    }
    if let Some(inc) = stream_inc {
      self.push_frame(window_frame(id, inc));
    }
  }

  /// Removes a stream slot and wakes both halves of the stream.
  ///
  /// Returns whether a slot existed. The wake happens after the state borrow
  /// is released, so a parked `GrpcReceiver` re-checks the map and observes
  /// `GrpcError::Closed` instead of waiting forever, and a sender suspended on
  /// the flow-control window observes the missing slot on its next probe.
  fn remove(&self, id: u32) -> bool {
    let slot = self.state.borrow_mut().stream_map.remove(&id);
    if let Some(slot) = &slot {
      slot.notify.notify_waiter_li();
    }
    self.send_notify.notify_waiter_li();
    slot.is_some()
  }

  /// Flushes accumulated connection credit once it is non-zero.
  ///
  /// The connection window is refilled on frame arrival, so the bookkeeping
  /// value stays at the advertised size and only the peer-facing
  /// `WINDOW_UPDATE` is emitted here.
  fn flush_conn_credit(&self) {
    let inc = {
      let mut st = self.state.borrow_mut();
      let inc = st.conn_recv_credit;
      st.conn_recv_credit = 0;
      inc
    };
    if inc > 0 {
      self.push_frame(window_frame(0, inc));
    }
  }

  /// Reports every live stream as closed and stops the writer.
  fn fail_all(&self) {
    self.live.set(false);
    {
      let mut st = self.state.borrow_mut();
      st.closed = true;
      for slot in st.stream_map.values_mut() {
        slot.ended = true;
        slot.event_li.push_back(H2Event::Closed);
        slot.notify.notify_waiter_li();
      }
    }
    self.write_notify.notify_one();
    self.send_notify.notify_waiter_li();
  }

  /// Fails the connection with `code` and queues a `GOAWAY`.
  fn fail_with(&self, code: u32) {
    if self.state.borrow().closed {
      return;
    }
    self.state.borrow_mut().goaway = true;
    self.push_frame(frame_buf(FRAME_GOAWAY, 0, 0, &goaway_payload(0, code)));
    self.fail_all();
  }

  /// Applies one `WINDOW_UPDATE` increment to `id`.
  fn on_window(&self, id: u32, inc: u32) -> Result<(), u32> {
    if inc == 0 {
      return Err(CODE_PROTOCOL);
    }
    let mut st = self.state.borrow_mut();
    if id == 0 {
      let next = st.conn_send_win + i64::from(inc);
      if next > MAX_WINDOW {
        return Err(CODE_FLOW);
      }
      st.conn_send_win = next;
    } else if let Some(slot) = st.stream_map.get_mut(&id) {
      let next = slot.send_win + i64::from(inc);
      if next > MAX_WINDOW {
        return Err(CODE_FLOW);
      }
      slot.send_win = next;
    }
    self.send_notify.notify_waiter_li();
    Ok(())
  }

  /// Applies a peer `SETTINGS_INITIAL_WINDOW_SIZE` to every open stream.
  fn on_initial_window(&self, val: u32) -> Result<(), u32> {
    let mut st = self.state.borrow_mut();
    let delta = i64::from(val) - i64::from(st.peer_initial_win);
    st.peer_initial_win = val;
    for slot in st.stream_map.values_mut() {
      let next = slot.send_win + delta;
      if next > MAX_WINDOW {
        return Err(CODE_FLOW);
      }
      slot.send_win = next;
    }
    self.send_notify.notify_waiter_li();
    Ok(())
  }
}

/// One HTTP/2 stream owned by a caller.
pub struct GrpcStream {
  shared: Rc<H2Shared>,
  id: u32,
  cancelled: Rc<Cell<bool>>,
  done: bool,
}

impl GrpcStream {
  /// Stream identifier.
  #[inline]
  pub fn id(&self) -> u32 {
    self.id
  }

  /// Declared `grpc-encoding` of the response stream.
  #[inline]
  pub(crate) fn wire_encoding(&self) -> WireEncoding {
    self.shared.wire_encoding(self.id)
  }

  /// Sends the whole body as one `DATA` stream.
  pub async fn send_body(&self, body: LocalBuf, end_stream: bool) -> Result<(), GrpcError> {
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
  pub fn finish(&mut self) {
    self.done = true;
    self.cancelled.set(true);
    self.shared.remove(self.id);
  }

  /// Splits the stream into a write handle and a read handle for a bidi call.
  pub fn into_bidi(mut self) -> (GrpcSender, GrpcReceiver) {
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
  pub async fn send_body(&self, body: LocalBuf) -> Result<(), GrpcError> {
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
    if self.ended.replace(true) {
      return Ok(());
    }
    let sent = Cell::new(0);
    self
      .shared
      .send_data(self.id, LocalBuf::new(), true, &sent)
      .await
  }

  /// Stream identifier.
  #[inline]
  pub fn id(&self) -> u32 {
    self.id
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
  /// Waits for the final gRPC status after the response messages.
  pub async fn recv_status(&mut self) -> Result<GrpcStatus, GrpcError> {
    loop {
      match self.recv_event().await? {
        H2Event::Head(status) => {
          check_http_status(status)?;
          self.wire = self.shared.wire_encoding(self.id);
        }
        H2Event::Data(..) => {}
        H2Event::End(Some(status)) => return Ok(status),
        H2Event::End(None) => {
          return Ok(GrpcStatus {
            code: STATUS_UNKNOWN,
            message: String::from("missing grpc-status"),
          });
        }
        H2Event::Reset(code) => return Err(reset_error(code)),
        H2Event::Closed => return Err(GrpcError::Closed),
      }
    }
  }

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

/// Connected HTTP/2 client.
pub struct H2CoreConn {
  shared: Rc<H2Shared>,
  reader: RefCell<Option<JoinHandle<()>>>,
  writer: RefCell<Option<JoinHandle<()>>>,
}

impl H2CoreConn {
  /// Connects to `host:port` over plain HTTP/2 and starts both pumps.
  pub async fn connect(host: &str, port: u16, cfg: H2Cfg) -> Result<Self, GrpcError> {
    let stream = connect_host(host, port).await?;
    let _ = stream.set_nodelay(true);
    let (rx, tx) = stream.into_split();
    Self::from_split(host, rx, tx, cfg)
  }

  /// Wraps an already connected stream.
  ///
  /// The reader and writer tasks are spawned on the executor entered on this
  /// thread, so the call must run inside a `hio` runtime.
  pub fn from_split<Rx, Tx>(host: &str, rx: Rx, tx: Tx, cfg: H2Cfg) -> Result<Self, GrpcError>
  where
    Rx: AsyncReadRent + 'static,
    Tx: AsyncWriteRent + 'static,
  {
    if cfg.initial_window > MAX_WINDOW_INC {
      return Err(GrpcError::Protocol(
        "initial_window exceeds the HTTP/2 maximum",
      ));
    }
    let shared = Rc::new(H2Shared {
      state: RefCell::new(H2State {
        next_id: 1,
        stream_map: HashMap::new(),
        goaway: false,
        closed: false,
        peer_max_stream: u32::MAX,
        peer_initial_win: 65_535,
        peer_max_frame: MIN_PEER_FRAME,
        conn_send_win: 65_535,
        conn_recv_win: i64::from(conn_initial_win(cfg)),
        conn_recv_credit: 0,
        initial_win: cfg.initial_window,
      }),
      enc: RefCell::new(HpackEncoder::new()),
      out: RefCell::new(VecDeque::new()),
      write_notify: Notify::new(),
      send_notify: Notify::new(),
      host: String::from(host),
      live: Cell::new(true),
      cfg,
    });
    let reader = {
      let shared = Rc::clone(&shared);
      try_spawn_local_in(OLTP_GROUP, async move { read_pump(rx, shared, cfg).await })
        .map_err(|_| GrpcError::Protocol("no hio executor on this thread"))?
    };
    let writer = {
      let shared = Rc::clone(&shared);
      try_spawn_local_in(OLTP_GROUP, async move { write_pump(tx, shared, cfg).await })
        .map_err(|_| GrpcError::Protocol("no hio executor on this thread"))?
    };
    Ok(Self {
      shared,
      reader: RefCell::new(Some(reader)),
      writer: RefCell::new(Some(writer)),
    })
  }

  /// Opens a new stream and queues its request head.
  pub fn open(&self, path: &str, extra_li: &[(&str, &str)]) -> Result<GrpcStream, GrpcError> {
    let id = self.shared.open()?;
    for frame in self.shared.encode_head(id, path, extra_li, false) {
      self.shared.push_frame(frame);
    }
    Ok(GrpcStream {
      shared: Rc::clone(&self.shared),
      id,
      cancelled: Rc::new(Cell::new(false)),
      done: false,
    })
  }

  /// Whether the connection may still carry new streams.
  #[inline]
  pub fn is_usable(&self) -> bool {
    let st = self.shared.state.borrow();
    self.shared.live.get() && !st.goaway && !st.closed
  }

  /// Authority sent in `:authority`.
  #[inline]
  pub fn host(&self) -> &str {
    &self.shared.host
  }

  /// Configuration this connection was opened with.
  #[inline]
  pub fn cfg(&self) -> H2Cfg {
    self.shared.cfg
  }

  /// Compression settings this connection was opened with.
  #[inline]
  pub fn compression_cfg(&self) -> GrpcCompressionCfg {
    self.shared.cfg.compression
  }

  /// Stops both pumps and reports every stream as closed.
  pub fn close(&self) {
    self.shared.fail_all();
    self.abort_task();
  }

  /// Aborts the reader and writer task handles.
  fn abort_task(&self) {
    if let Some(handle) = self.reader.borrow_mut().take() {
      handle.abort();
    }
    if let Some(handle) = self.writer.borrow_mut().take() {
      handle.abort();
    }
  }
}

impl Drop for H2CoreConn {
  fn drop(&mut self) {
    self.shared.fail_all();
    self.abort_task();
  }
}

/// Builds one complete frame.
///
/// Frames that fit a [`LocalBuf`] inline payload stay on the stack, which keeps
/// the 9-byte DATA header and the small control frames allocation free.
fn frame_buf(kind: u8, flag: u8, id: u32, payload: &[u8]) -> LocalBuf {
  let total = FRAME_HEAD_LEN + payload.len();
  debug_assert!(payload.len() <= MAX_FRAME_LEN);
  if total <= LocalBuf::INLINE_CAP {
    let mut inline = [0u8; LocalBuf::INLINE_CAP];
    fill_frame_head(&mut inline, payload.len(), kind, flag, id);
    inline[FRAME_HEAD_LEN..total].copy_from_slice(payload);
    LocalBuf::copy_from_slice(&inline[..total])
  } else {
    let mut dst = LocalBufMut::with_shared_cap(total);
    put_frame_head(&mut dst, payload.len(), kind, flag, id);
    dst.put_slice(payload);
    dst.freeze()
  }
}

/// Builds a frame header whose payload is queued separately.
fn data_head(len: usize, flag: u8, id: u32) -> LocalBuf {
  let mut inline = [0u8; FRAME_HEAD_LEN];
  fill_frame_head(&mut inline, len, FRAME_DATA, flag, id);
  LocalBuf::copy_from_slice(&inline)
}

/// Builds a `WINDOW_UPDATE` frame.
fn window_frame(id: u32, inc: usize) -> LocalBuf {
  frame_buf(
    FRAME_WINDOW_UPDATE,
    0,
    id,
    &(inc as u32).min(MAX_WINDOW_INC).to_be_bytes(),
  )
}

/// Builds the `GOAWAY` payload.
fn goaway_payload(last_id: u32, code: u32) -> [u8; 8] {
  let mut out = [0u8; 8];
  out[..4].copy_from_slice(&(last_id & MAX_STREAM_ID).to_be_bytes());
  out[4..].copy_from_slice(&code.to_be_bytes());
  out
}

/// Writes a nine-byte frame header into `head`.
fn fill_frame_head(head: &mut [u8], len: usize, kind: u8, flag: u8, id: u32) {
  debug_assert!(head.len() >= FRAME_HEAD_LEN);
  debug_assert!(len <= MAX_FRAME_LEN);
  head[0] = (len >> 16) as u8;
  head[1] = (len >> 8) as u8;
  head[2] = len as u8;
  head[3] = kind;
  head[4] = flag;
  head[5..FRAME_HEAD_LEN].copy_from_slice(&(id & MAX_STREAM_ID).to_be_bytes());
}

/// Appends a nine-byte frame header.
fn put_frame_head(dst: &mut LocalBufMut, len: usize, kind: u8, flag: u8, id: u32) {
  let mut head = [0u8; FRAME_HEAD_LEN];
  fill_frame_head(&mut head, len, kind, flag, id);
  dst.put_slice(&head);
}

/// Builds a `SETTINGS` frame.
fn setting_frame(pair_li: &[(u16, u32)]) -> LocalBuf {
  let mut dst = LocalBufMut::with_shared_cap(FRAME_HEAD_LEN + pair_li.len() * 6);
  put_frame_head(&mut dst, pair_li.len() * 6, FRAME_SETTING, 0, 0);
  for &(key, val) in pair_li {
    dst.put_slice(&key.to_be_bytes());
    dst.put_slice(&val.to_be_bytes());
  }
  dst.freeze()
}

/// Drains up to one write batch from the outbound queue.
fn take_batch(shared: &H2Shared, mut batch: Vec<LocalBuf>) -> Vec<LocalBuf> {
  let mut queue = shared.out.borrow_mut();
  batch.clear();
  let mut byte_cnt = 0usize;
  while batch.len() < WRITE_BATCH_CNT && byte_cnt < WRITE_BATCH_BYTE_CNT {
    let Some(chunk) = queue.pop_front() else {
      break;
    };
    byte_cnt += chunk.len();
    batch.push(chunk);
  }
  batch
}

/// Writer task: preface, then batched vectored writes of queued frames.
async fn write_pump<Tx: AsyncWriteRent>(mut tx: Tx, shared: Rc<H2Shared>, cfg: H2Cfg) {
  let mut preface = LocalBufMut::with_shared_cap(256);
  preface.put_slice(PREFACE);
  preface.put_slice(
    setting_frame(&[
      (SETTING_HEADER_TABLE, 0),
      (SETTING_ENABLE_PUSH, 0),
      (SETTING_INITIAL_WINDOW, cfg.initial_window),
    ])
    .as_slice(),
  );
  let inc = conn_initial_win(cfg)
    .saturating_sub(65_535)
    .min(MAX_WINDOW_INC) as usize;
  if inc > 0 {
    preface.put_slice(window_frame(0, inc).as_slice());
  }
  let (res, _back) = tx.write_all(preface.freeze()).await;
  if res.is_err() {
    shared.fail_all();
    return;
  }
  let mut spare = Vec::new();
  loop {
    let batch = take_batch(&shared, mem::take(&mut spare));
    if batch.is_empty() {
      spare = batch;
      if !shared.live.get() {
        break;
      }
      shared.write_notify.notified().await;
      continue;
    }
    let (res, _accepted, back) = tx.write_vec_all(batch).await;
    if res.is_err() {
      shared.fail_all();
      return;
    }
    spare = back;
  }
  let _ = tx.flush().await;
}

/// Read-ahead frame reader.
struct FrameReader {
  buf: LocalBufMut,
}

impl FrameReader {
  fn new() -> Self {
    Self {
      buf: LocalBufMut::new(),
    }
  }
}

/// Reads one frame, returning `None` on a clean end of input.
async fn read_frame<Rx: AsyncReadRent>(
  rx: &mut Rx,
  fr: &mut FrameReader,
) -> Result<Option<Frame>, GrpcError> {
  loop {
    if fr.buf.len() >= FRAME_HEAD_LEN {
      let mut head = [0u8; FRAME_HEAD_LEN];
      head.copy_from_slice(&fr.buf.as_slice()[..FRAME_HEAD_LEN]);
      let len = (usize::from(head[0]) << 16) | (usize::from(head[1]) << 8) | usize::from(head[2]);
      if len > MAX_FRAME_SIZE {
        return Err(GrpcError::Protocol(
          "frame exceeds the advertised maximum size",
        ));
      }
      let total = FRAME_HEAD_LEN + len;
      if fr.buf.len() >= total {
        let kind = head[3];
        let flag = head[4];
        let id = u32::from_be_bytes([head[5], head[6], head[7], head[8]]) & MAX_STREAM_ID;
        let frozen = fr.buf.split_to_frozen(total);
        let payload = frozen.slice(FRAME_HEAD_LEN..);
        return Ok(Some(Frame {
          kind,
          flag,
          id,
          payload,
        }));
      }
      if fr.buf.cap() < total {
        fr.buf.reserve(total - fr.buf.len());
      }
    }
    if fr.buf.remaining_mut() < MIN_READ {
      let spare = fr.buf.remaining_mut();
      fr.buf.reserve(READ_AHEAD.saturating_sub(spare));
    }
    let len = fr.buf.len();
    let cap = fr.buf.cap();
    let buf = mem::take(&mut fr.buf);
    let (res, view) = rx.read(buf.slice_mut(len..cap)).await;
    fr.buf = view.into_inner();
    match res {
      Ok(0) => {
        return if fr.buf.is_empty() {
          Ok(None)
        } else {
          Err(GrpcError::Protocol("connection closed inside a frame"))
        };
      }
      Ok(_) => {}
      Err(err) => return Err(GrpcError::Io(err)),
    }
  }
}

/// Reader task: validates frames and routes them to their streams.
async fn read_pump<Rx: AsyncReadRent>(mut rx: Rx, shared: Rc<H2Shared>, cfg: H2Cfg) {
  let mut decoder = HpackDecoder::new();
  let mut fr = FrameReader::new();
  let mut pending_head: Option<(u32, LocalBufMut, bool, usize)> = None;
  let max_head_frag = (cfg.max_header_block / MAX_FRAME_SIZE) + 4;
  loop {
    let frame = match read_frame(&mut rx, &mut fr).await {
      Ok(Some(frame)) => frame,
      Ok(None) | Err(_) => {
        shared.fail_all();
        return;
      }
    };
    if pending_head.is_some() && frame.kind != FRAME_CONTINUATION {
      shared.fail_with(CODE_PROTOCOL);
      return;
    }
    match frame.kind {
      FRAME_SETTING => {
        if frame.id != 0 {
          shared.fail_with(CODE_PROTOCOL);
          return;
        }
        if frame.flag & FLAG_ACK != 0 {
          if !frame.payload.is_empty() {
            shared.fail_with(CODE_FRAME_SIZE);
            return;
          }
          continue;
        }
        if frame.payload.len() % 6 != 0 {
          shared.fail_with(CODE_FRAME_SIZE);
          return;
        }
        let mut fail = None;
        let mut pos = 0;
        while pos + 6 <= frame.payload.len() {
          let raw = frame.payload.as_slice();
          let key = u16::from_be_bytes([raw[pos], raw[pos + 1]]);
          let val = u32::from_be_bytes([raw[pos + 2], raw[pos + 3], raw[pos + 4], raw[pos + 5]]);
          pos += 6;
          match key {
            SETTING_HEADER_TABLE => shared.enc.borrow_mut().set_max_size(val as usize),
            SETTING_MAX_CONCURRENT_STREAM => {
              shared.state.borrow_mut().peer_max_stream = val;
            }
            SETTING_ENABLE_PUSH if val != 0 => fail = Some(CODE_PROTOCOL),
            SETTING_INITIAL_WINDOW => {
              if val > MAX_STREAM_ID {
                fail = Some(CODE_FLOW);
              } else if let Err(code) = shared.on_initial_window(val) {
                fail = Some(code);
              }
            }
            SETTING_MAX_FRAME => {
              if !(MIN_PEER_FRAME as u32..=0x00ff_ffff).contains(&val) {
                fail = Some(CODE_PROTOCOL);
              } else {
                shared.state.borrow_mut().peer_max_frame = val as usize;
              }
            }
            _ => {}
          }
        }
        if let Some(code) = fail {
          shared.fail_with(code);
          return;
        }
        shared.push_frame(frame_buf(FRAME_SETTING, FLAG_ACK, 0, &[]));
      }
      FRAME_PING => {
        if frame.id != 0 || frame.payload.len() != 8 {
          shared.fail_with(if frame.id != 0 {
            CODE_PROTOCOL
          } else {
            CODE_FRAME_SIZE
          });
          return;
        }
        if frame.flag & FLAG_ACK == 0 {
          shared.push_frame(frame_buf(FRAME_PING, FLAG_ACK, 0, frame.payload.as_slice()));
        }
      }
      FRAME_WINDOW_UPDATE => {
        if frame.payload.len() != 4 {
          shared.fail_with(CODE_FRAME_SIZE);
          return;
        }
        let raw = frame.payload.as_slice();
        let inc = u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]) & MAX_STREAM_ID;
        if frame.id != 0 {
          let idle = {
            let st = shared.state.borrow();
            frame.id >= st.next_id || frame.id % 2 == 0
          };
          if idle {
            shared.fail_with(CODE_PROTOCOL);
            return;
          }
        }
        if inc == 0 {
          if frame.id == 0 {
            shared.fail_with(CODE_PROTOCOL);
            return;
          }
          shared.cancel(frame.id, CODE_PROTOCOL);
          shared.push_event(frame.id, H2Event::Reset(CODE_PROTOCOL));
          continue;
        }
        if let Err(code) = shared.on_window(frame.id, inc) {
          if frame.id == 0 {
            shared.fail_with(code);
            return;
          }
          shared.cancel(frame.id, code);
          shared.push_event(frame.id, H2Event::Reset(code));
          continue;
        }
      }
      FRAME_GOAWAY => {
        if frame.id != 0 || frame.payload.len() < 8 {
          shared.fail_with(if frame.id != 0 {
            CODE_PROTOCOL
          } else {
            CODE_FRAME_SIZE
          });
          return;
        }
        let raw = frame.payload.as_slice();
        let last = u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]) & MAX_STREAM_ID;
        let code = u32::from_be_bytes([raw[4], raw[5], raw[6], raw[7]]);
        {
          let mut st = shared.state.borrow_mut();
          st.goaway = true;
        }
        let over: Vec<u32> = shared
          .state
          .borrow()
          .stream_map
          .keys()
          .copied()
          .filter(|id| *id > last)
          .collect();
        for id in over {
          shared.push_event(id, H2Event::Reset(code));
        }
        if code != CODE_NO_ERROR {
          shared.fail_all();
          return;
        }
      }
      FRAME_RST_STREAM => {
        if frame.id == 0 || frame.payload.len() != 4 {
          shared.fail_with(if frame.id == 0 {
            CODE_PROTOCOL
          } else {
            CODE_FRAME_SIZE
          });
          return;
        }
        let raw = frame.payload.as_slice();
        let code = u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]);
        shared.push_event(frame.id, H2Event::Reset(code));
      }
      FRAME_PRIORITY => {
        if frame.id == 0 {
          shared.fail_with(CODE_PROTOCOL);
          return;
        }
        if frame.payload.len() != 5 {
          shared.fail_with(CODE_FRAME_SIZE);
          return;
        }
      }
      FRAME_DATA => {
        let id = frame.id;
        if id == 0 {
          shared.fail_with(CODE_PROTOCOL);
          return;
        }
        let idle = {
          let st = shared.state.borrow();
          id >= st.next_id || id % 2 == 0
        };
        if idle {
          shared.fail_with(CODE_PROTOCOL);
          return;
        }
        let wire = frame.payload.len();
        let end = frame.flag & FLAG_END_STREAM != 0;
        let body = match data_body(frame) {
          Ok(body) => body,
          Err(code) => {
            shared.fail_with(code);
            return;
          }
        };
        let mut reset = None;
        let mut ended = false;
        let mut conn_over = false;
        let flush = {
          let mut st = shared.state.borrow_mut();
          // Refill the connection window on arrival so one stalled stream
          // cannot starve every other stream multiplexed on the connection.
          st.conn_recv_win -= wire as i64;
          if st.conn_recv_win < 0 {
            conn_over = true;
          } else {
            st.conn_recv_win += wire as i64;
            st.conn_recv_credit += wire;
          }
          let half = ((st.initial_win / 2) as usize).max(1);
          let flush = st.conn_recv_credit >= half;
          if let Some(slot) = st.stream_map.get_mut(&id) {
            if slot.ended {
              reset = Some(CODE_STREAM_CLOSED);
            } else {
              slot.recv_win -= wire as i64;
              if slot.recv_win < 0 {
                reset = Some(CODE_FLOW);
              } else {
                slot.event_li.push_back(H2Event::Data(body, wire));
                if end {
                  slot.event_li.push_back(H2Event::End(None));
                  slot.ended = true;
                  ended = true;
                }
                slot.notify.notify_one();
              }
            }
          }
          flush
        };
        if conn_over {
          shared.fail_with(CODE_FLOW);
          return;
        }
        if flush {
          shared.flush_conn_credit();
        }
        if let Some(code) = reset {
          // A stream-level flow-control error only resets that stream; the
          // connection stays usable for every other multiplexed call.
          shared.cancel(id, code);
          shared.push_event(id, H2Event::Reset(code));
        } else if ended {
          shared.send_notify.notify_waiter_li();
        }
      }
      FRAME_HEADER => {
        if frame.id == 0 {
          shared.fail_with(CODE_PROTOCOL);
          return;
        }
        let idle = {
          let st = shared.state.borrow();
          frame.id >= st.next_id || frame.id % 2 == 0
        };
        if idle {
          shared.fail_with(CODE_PROTOCOL);
          return;
        }
        let ended = shared
          .state
          .borrow()
          .stream_map
          .get(&frame.id)
          .is_none_or(|slot| slot.ended);
        if ended {
          shared.cancel(frame.id, CODE_STREAM_CLOSED);
          shared.push_event(frame.id, H2Event::Reset(CODE_STREAM_CLOSED));
          continue;
        }
        let block = match strip_head_padding(&frame) {
          Ok(block) => block,
          Err(code) => {
            shared.fail_with(code);
            return;
          }
        };
        let end_stream = frame.flag & FLAG_END_STREAM != 0;
        if frame.flag & FLAG_END_HEADER != 0 {
          if let Err(code) = finish_head(&shared, &mut decoder, cfg, frame.id, &block, end_stream) {
            shared.fail_with(code);
            return;
          }
        } else {
          if block.len() > cfg.max_header_block {
            shared.fail_with(CODE_PROTOCOL);
            return;
          }
          let mut acc = LocalBufMut::with_shared_cap(block.len().max(1));
          acc.put_slice(block.as_slice());
          pending_head = Some((frame.id, acc, end_stream, 1));
        }
      }
      FRAME_CONTINUATION => {
        let Some((id, mut acc, end_stream, frag)) = pending_head.take() else {
          shared.fail_with(CODE_PROTOCOL);
          return;
        };
        if id != frame.id
          || acc.len() + frame.payload.len() > cfg.max_header_block
          || frag >= max_head_frag
        {
          shared.fail_with(CODE_PROTOCOL);
          return;
        }
        acc.put_slice(frame.payload.as_slice());
        if frame.flag & FLAG_END_HEADER != 0 {
          let block = acc.freeze();
          if let Err(code) = finish_head(&shared, &mut decoder, cfg, id, &block, end_stream) {
            shared.fail_with(code);
            return;
          }
        } else {
          pending_head = Some((id, acc, end_stream, frag + 1));
        }
      }
      FRAME_PUSH_PROMISE => {
        shared.fail_with(CODE_PROTOCOL);
        return;
      }
      _ => {}
    }
  }
}

/// Payload bytes after padding, or the connection error code.
fn data_body(frame: Frame) -> Result<LocalBuf, u32> {
  if frame.flag & FLAG_PADDED == 0 {
    return Ok(frame.payload);
  }
  let raw = frame.payload.as_slice();
  let Some(&pad) = raw.first() else {
    return Err(CODE_PROTOCOL);
  };
  let pad = usize::from(pad);
  if pad >= raw.len() {
    return Err(CODE_PROTOCOL);
  }
  Ok(frame.payload.slice(1..raw.len() - pad))
}

/// Header block payload after padding and a priority block.
fn strip_head_padding(frame: &Frame) -> Result<LocalBuf, u32> {
  let raw = frame.payload.as_slice();
  let mut start = 0usize;
  let mut end = raw.len();
  if frame.flag & FLAG_PADDED != 0 {
    let Some(&pad) = raw.first() else {
      return Err(CODE_PROTOCOL);
    };
    let pad = usize::from(pad);
    if pad >= raw.len() {
      return Err(CODE_PROTOCOL);
    }
    start = 1;
    end = raw.len() - pad;
  }
  if frame.flag & FLAG_PRIORITY != 0 {
    if start + 5 > end {
      return Err(CODE_PROTOCOL);
    }
    start += 5;
  }
  Ok(frame.payload.slice(start..end))
}

/// Header names that HTTP/2 forbids on the wire.
fn is_forbidden_header(name: &[u8]) -> bool {
  matches!(
    name,
    b"connection" | b"keep-alive" | b"proxy-connection" | b"transfer-encoding" | b"upgrade"
  )
}

/// Parses a three-digit `:status` value.
fn parse_status(val: &[u8]) -> Option<u16> {
  if val.len() != 3 || !val.iter().all(u8::is_ascii_digit) {
    return None;
  }
  let mut out = 0u16;
  for digit in val {
    out = out * 10 + u16::from(*digit - b'0');
  }
  Some(out)
}

/// Combines the gRPC status fields decoded from one block.
fn combine_status(code: Option<i32>, message: Option<String>) -> Option<GrpcStatus> {
  match (code, message) {
    (Some(code), message) => Some(GrpcStatus {
      code,
      message: message.unwrap_or_default(),
    }),
    (None, Some(message)) => Some(GrpcStatus {
      code: STATUS_UNKNOWN,
      message,
    }),
    (None, None) => None,
  }
}

/// Decodes one complete header block and routes it to its stream.
///
/// The block is decoded in place from its [`LocalBuf`], and only the payload
/// values that matter (`grpc-message`) allocate.
fn finish_head(
  shared: &H2Shared,
  decoder: &mut HpackDecoder,
  cfg: H2Cfg,
  id: u32,
  block: &LocalBuf,
  end_stream: bool,
) -> Result<(), u32> {
  let field_li = decoder
    .decode_buf(block, cfg.max_header_block)
    .map_err(|_| CODE_COMPRESSION)?;
  let trailing = shared.head_seen(id);
  let mut grpc_status: Option<i32> = None;
  let mut grpc_message: Option<String> = None;
  let mut status_code: Option<u16> = None;
  let mut wire = WireEncoding::Identity;
  for field in field_li {
    let name = field.name.as_slice();
    if name.is_empty() || is_forbidden_header(name) {
      return Err(CODE_PROTOCOL);
    }
    if name.starts_with(b":") {
      if trailing {
        return Err(CODE_PROTOCOL);
      }
      if name == b":status" {
        status_code = parse_status(field.val.as_slice());
      }
      continue;
    }
    match name {
      b"grpc-status" => {
        grpc_status = str::from_utf8(field.val.as_slice())
          .ok()
          .and_then(|val| val.parse::<i32>().ok());
      }
      b"grpc-message" => grpc_message = Some(percent_decode(field.val.as_slice())),
      b"grpc-encoding" if !trailing => {
        wire = str::from_utf8(field.val.as_slice())
          .map_or(WireEncoding::Unsupported, WireEncoding::from_header);
      }
      _ => {}
    }
  }
  if trailing {
    if !end_stream {
      return Err(CODE_PROTOCOL);
    }
    shared.push_event(id, H2Event::End(combine_status(grpc_status, grpc_message)));
    return Ok(());
  }
  let http_status = status_code.ok_or(CODE_PROTOCOL)?;
  if (100..200).contains(&http_status) {
    if end_stream {
      return Err(CODE_PROTOCOL);
    }
    return Ok(());
  }
  shared.set_wire(id, wire);
  shared.mark_head(id);
  if end_stream {
    let status = combine_status(grpc_status, grpc_message).or(Some(GrpcStatus {
      code: STATUS_UNKNOWN,
      message: String::from("missing grpc-status"),
    }));
    shared.push_event(id, H2Event::Head(http_status));
    shared.push_event(id, H2Event::End(status));
  } else {
    shared.push_event(id, H2Event::Head(http_status));
  }
  Ok(())
}

/// Maps an HTTP/2 reset or `GOAWAY` code to a gRPC failure.
pub(crate) fn reset_error(code: u32) -> GrpcError {
  match code {
    CODE_NO_ERROR => GrpcError::Closed,
    CODE_CANCEL => GrpcError::Status(GrpcStatus {
      code: STATUS_CANCELLED,
      message: String::from("stream cancelled"),
    }),
    CODE_REFUSED => GrpcError::Status(GrpcStatus {
      code: STATUS_UNAVAILABLE,
      message: String::from("stream refused"),
    }),
    _ => GrpcError::Unavailable,
  }
}

/// Decodes percent escapes used by `grpc-message`.
fn percent_decode(raw: &[u8]) -> String {
  let mut out = Vec::with_capacity(raw.len());
  let mut pos = 0;
  while pos < raw.len() {
    if raw[pos] == b'%' && pos + 2 < raw.len() {
      let hi = hex_val(raw[pos + 1]);
      let lo = hex_val(raw[pos + 2]);
      if let (Some(hi), Some(lo)) = (hi, lo) {
        out.push((hi << 4) | lo);
        pos += 3;
        continue;
      }
    }
    out.push(raw[pos]);
    pos += 1;
  }
  String::from_utf8_lossy(&out).into_owned()
}

/// Value of one hexadecimal digit.
fn hex_val(byte: u8) -> Option<u8> {
  match byte {
    b'0'..=b'9' => Some(byte - b'0'),
    b'a'..=b'f' => Some(byte - b'a' + 10),
    b'A'..=b'F' => Some(byte - b'A' + 10),
    _ => None,
  }
}
