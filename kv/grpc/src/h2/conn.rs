//! Connection facade, shared connection state and outbound flow control.

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  rc::Rc,
  time::{Duration, Instant},
};

use hio::{
  JoinHandle,
  buf::{AsyncReadRent, AsyncWriteRentVec, LocalBuf, LocalBufMut},
  http::h2::{
    frame::{data_head, frame_buf, goaway_payload, head_buf},
    hpack::HpackEncoder,
  },
  sync::Watch,
  tcp::connect_host,
  time::timeout_at,
  try_spawn_local_in,
};
use ihash::{HashMap, HashMapExt};

use super::{
  CODE_FLOW, CODE_PROTOCOL, DEFAULT_WINDOW, FLAG_END_HEADER, FLAG_END_STREAM, FRAME_CONTINUATION,
  FRAME_GOAWAY, FRAME_HEADER, FRAME_RST_STREAM, H2Event, MAX_FRAME_SIZE, MAX_HEADER_BLOCK,
  MAX_INFO_CNT, MAX_STREAM_ID, MAX_WINDOW, MAX_WINDOW_INC, conn_initial_win, gate_bump, gate_wait,
  pump::{read_pump, write_pump},
  stream::{GrpcStream, StreamSlot},
  window_frame,
};
use crate::{
  error::GrpcError,
  grpc::{GrpcCompression, GrpcCompressionCfg, WireEncoding},
  sched::OLTP_GROUP,
};

/// Bound on how long a closing connection waits for its writer to drain.
const WRITER_DRAIN_TIMEOUT: Duration = Duration::from_millis(250);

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

/// Connection-wide mutable state owned by the single core.
pub(super) struct H2State {
  pub(super) next_id: u32,
  pub(super) stream_map: HashMap<u32, StreamSlot>,
  pub(super) goaway: bool,
  pub(super) closed: bool,
  pub(super) peer_max_stream: u32,
  pub(super) peer_initial_win: u32,
  pub(super) peer_max_frame: usize,
  pub(super) conn_send_win: i64,
  pub(super) conn_recv_win: i64,
  pub(super) conn_recv_credit: usize,
  pub(super) initial_win: u32,
}

/// State shared by the connection facade, the reader and the callers.
pub(super) struct H2Shared {
  pub(super) state: RefCell<H2State>,
  pub(super) enc: RefCell<HpackEncoder>,
  pub(super) out: RefCell<VecDeque<LocalBuf>>,
  pub(super) write_gate: Watch<u64>,
  pub(super) send_gate: Watch<u64>,
  pub(super) host: String,
  pub(super) live: Cell<bool>,
  pub(super) cfg: H2Cfg,
}

impl H2Shared {
  /// Queues one already encoded chunk for the writer.
  pub(super) fn push_chunk(&self, chunk: LocalBuf) {
    self.out.borrow_mut().push_back(chunk);
    gate_bump(&self.write_gate);
  }

  /// Queues one complete frame.
  pub(super) fn push_frame(&self, frame: LocalBuf) {
    self.push_chunk(frame);
  }

  /// Encodes a request head, splitting it into `HEADERS` and `CONTINUATION`
  /// frames when it exceeds the peer's maximum frame size.
  ///
  /// The block is frozen once and every fragment is queued as a zero-copy
  /// slice of it, so a large head costs no second copy per frame.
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
    let block = block.freeze();
    let raw_len = block.len();
    let end_flag = if end_stream { FLAG_END_STREAM } else { 0 };
    if raw_len == 0 {
      return vec![head_buf(0, FRAME_HEADER, FLAG_END_HEADER | end_flag, id)];
    }
    let peer_max_frame = self.state.borrow().peer_max_frame.max(1);
    let mut chunk_li = Vec::with_capacity((raw_len / peer_max_frame + 1) * 2);
    let mut off = 0usize;
    while off < raw_len {
      let end = (off + peer_max_frame).min(raw_len);
      let last = end == raw_len;
      let (kind, flag) = if off == 0 {
        let mut flag = end_flag;
        if last {
          flag |= FLAG_END_HEADER;
        }
        (FRAME_HEADER, flag)
      } else {
        (FRAME_CONTINUATION, if last { FLAG_END_HEADER } else { 0 })
      };
      chunk_li.push(head_buf(end - off, kind, flag, id));
      chunk_li.push(block.slice(off..end));
      off = end;
    }
    chunk_li
  }

  /// Sends `body` as `DATA` frames, splitting by frame size and both windows.
  pub(super) async fn send_data(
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
        gate_wait(&self.send_gate).await;
        continue;
      }
      let flag = if end_stream && last {
        FLAG_END_STREAM
      } else {
        0
      };
      self.push_frame(data_head(allowed, flag, id));
      if off == 0 && allowed == total {
        // A single-block body is queued as-is, without slicing or copying.
        self.push_chunk(body);
        sent.set(total);
        return Ok(());
      }
      self.push_chunk(body.slice(off..off + allowed));
      off += allowed;
      sent.set(off);
      if last {
        return Ok(());
      }
    }
  }

  /// Queues `RST_STREAM` for `id`.
  pub(super) fn cancel(&self, id: u32, code: u32) {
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
    st.stream_map
      .insert(id, StreamSlot::new(send_win, recv_win));
    Ok(id)
  }

  /// Records the response stream's declared `grpc-encoding`.
  pub(super) fn set_wire(&self, id: u32, wire: WireEncoding) {
    let mut st = self.state.borrow_mut();
    if let Some(slot) = st.stream_map.get_mut(&id) {
      slot.wire = wire;
    }
  }

  /// Declared `grpc-encoding` of one stream.
  pub(super) fn wire_encoding(&self, id: u32) -> WireEncoding {
    self
      .state
      .borrow()
      .stream_map
      .get(&id)
      .map_or(WireEncoding::Identity, |slot| slot.wire)
  }

  /// Pushes one event and wakes the stream reader.
  pub(super) fn push_event(&self, id: u32, event: H2Event) {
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
        gate_bump(&slot.gate);
      }
    }
    if terminal {
      // A sender suspended on a zero flow-control window must observe that the
      // stream reached a terminal state instead of waiting forever.
      gate_bump(&self.send_gate);
    }
  }

  /// Whether the response head of `id` was already delivered.
  pub(super) fn head_seen(&self, id: u32) -> bool {
    self
      .state
      .borrow()
      .stream_map
      .get(&id)
      .is_some_and(|slot| slot.head_seen)
  }

  /// Marks the response head of `id` as delivered.
  pub(super) fn mark_head(&self, id: u32) {
    let mut st = self.state.borrow_mut();
    if let Some(slot) = st.stream_map.get_mut(&id) {
      slot.head_seen = true;
    }
  }

  /// Counts one informational `1xx` response, rejecting an excess.
  pub(super) fn bump_info(&self, id: u32) -> bool {
    let mut st = self.state.borrow_mut();
    match st.stream_map.get_mut(&id) {
      Some(slot) => {
        slot.info_cnt = slot.info_cnt.saturating_add(1);
        slot.info_cnt <= MAX_INFO_CNT
      }
      None => false,
    }
  }

  /// Waits for the next event of `id`, refunding flow-control credit on data.
  pub(super) async fn next_event(&self, id: u32) -> Result<H2Event, GrpcError> {
    loop {
      let (event, gate) = {
        let mut st = self.state.borrow_mut();
        match st.stream_map.get_mut(&id) {
          Some(slot) => (slot.event_li.pop_front(), Some(Rc::clone(&slot.gate))),
          None => (None, None),
        }
      };
      if let Some(event) = event {
        if let H2Event::Data(_, wire) = &event {
          self.credit(id, *wire);
        }
        return Ok(event);
      }
      let Some(gate) = gate else {
        return Err(GrpcError::Closed);
      };
      gate_wait(&gate).await;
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
  pub(super) fn remove(&self, id: u32) -> bool {
    let slot = self.state.borrow_mut().stream_map.remove(&id);
    if let Some(slot) = &slot {
      gate_bump(&slot.gate);
    }
    gate_bump(&self.send_gate);
    slot.is_some()
  }

  /// Flushes accumulated connection credit once it is non-zero.
  ///
  /// The window is restored only when the matching `WINDOW_UPDATE` is actually
  /// queued, so the bookkeeping always reflects credit the peer really holds.
  pub(super) fn flush_conn_credit(&self) {
    let inc = {
      let mut st = self.state.borrow_mut();
      let inc = st.conn_recv_credit;
      st.conn_recv_credit = 0;
      if inc > 0 {
        st.conn_recv_win += inc as i64;
      }
      inc
    };
    if inc > 0 {
      self.push_frame(window_frame(0, inc));
    }
  }

  /// Reports every live stream as closed and stops the writer.
  pub(super) fn fail_all(&self) {
    self.live.set(false);
    {
      let mut st = self.state.borrow_mut();
      st.closed = true;
      for slot in st.stream_map.values_mut() {
        slot.ended = true;
        slot.event_li.push_back(H2Event::Closed);
        gate_bump(&slot.gate);
      }
    }
    gate_bump(&self.write_gate);
    gate_bump(&self.send_gate);
  }

  /// Fails the connection with `code` and queues a `GOAWAY`.
  pub(super) fn fail_with(&self, code: u32) {
    if self.state.borrow().closed {
      return;
    }
    self.state.borrow_mut().goaway = true;
    self.push_frame(frame_buf(FRAME_GOAWAY, 0, 0, &goaway_payload(0, code)));
    self.fail_all();
  }

  /// Applies one `WINDOW_UPDATE` increment to `id`.
  pub(super) fn on_window(&self, id: u32, inc: u32) -> Result<(), u32> {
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
    drop(st);
    gate_bump(&self.send_gate);
    Ok(())
  }

  /// Applies a peer `SETTINGS_INITIAL_WINDOW_SIZE` to every open stream.
  pub(super) fn on_initial_window(&self, val: u32) -> Result<(), u32> {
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
    drop(st);
    gate_bump(&self.send_gate);
    Ok(())
  }
}

/// Connected HTTP/2 client.
pub(crate) struct H2CoreConn {
  shared: Rc<H2Shared>,
  reader: RefCell<Option<JoinHandle<()>>>,
  writer: RefCell<Option<JoinHandle<()>>>,
}

impl H2CoreConn {
  /// Connects to `host:port` over plain HTTP/2 and starts both pumps.
  pub(crate) async fn connect(host: &str, port: u16, cfg: H2Cfg) -> Result<Self, GrpcError> {
    let stream = connect_host(host, port).await?;
    let _ = stream.set_nodelay(true);
    let (rx, tx) = stream.into_split();
    Self::from_split(host, rx, tx, cfg)
  }

  /// Wraps an already connected stream.
  ///
  /// The reader and writer tasks are spawned on the executor entered on this
  /// thread, so the call must run inside a `hio` runtime. If the writer cannot
  /// start, the already running reader is cancelled before the error escapes.
  pub(crate) fn from_split<Rx, Tx>(
    host: &str,
    rx: Rx,
    tx: Tx,
    cfg: H2Cfg,
  ) -> Result<Self, GrpcError>
  where
    Rx: AsyncReadRent + 'static,
    Tx: AsyncWriteRentVec + 'static,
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
        peer_max_frame: MAX_FRAME_SIZE,
        conn_send_win: 65_535,
        conn_recv_win: i64::from(conn_initial_win(cfg)),
        conn_recv_credit: 0,
        initial_win: cfg.initial_window,
      }),
      enc: RefCell::new(HpackEncoder::new()),
      out: RefCell::new(VecDeque::new()),
      write_gate: Watch::new(0),
      send_gate: Watch::new(0),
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
      match try_spawn_local_in(OLTP_GROUP, async move { write_pump(tx, shared, cfg).await }) {
        Ok(writer) => writer,
        Err(_) => {
          // The reader already owns the other half, so cancel it instead of
          // leaving a task behind that fails the whole shared state later.
          reader.abort();
          return Err(GrpcError::Protocol("no hio executor on this thread"));
        }
      }
    };
    Ok(Self {
      shared,
      reader: RefCell::new(Some(reader)),
      writer: RefCell::new(Some(writer)),
    })
  }

  /// Opens a new stream and queues its request head.
  pub(crate) fn open(
    &self,
    path: &str,
    extra_li: &[(&str, &str)],
  ) -> Result<GrpcStream, GrpcError> {
    let id = self.shared.open()?;
    for chunk in self.shared.encode_head(id, path, extra_li, false) {
      self.shared.push_chunk(chunk);
    }
    Ok(GrpcStream::new(Rc::clone(&self.shared), id))
  }

  /// Whether the connection may still carry new streams.
  #[inline]
  pub(crate) fn is_usable(&self) -> bool {
    let st = self.shared.state.borrow();
    self.shared.live.get() && !st.goaway && !st.closed
  }

  /// Configuration this connection was opened with.
  #[inline]
  pub(crate) fn cfg(&self) -> H2Cfg {
    self.shared.cfg
  }

  /// Compression settings this connection was opened with.
  #[inline]
  pub(crate) fn compression_cfg(&self) -> GrpcCompressionCfg {
    self.shared.cfg.compression
  }

  /// Stops the reader and gives the writer a bounded chance to drain queued
  /// `GOAWAY`/`RST_STREAM` frames before it shuts the transport down.
  fn close(&self) {
    self.shared.fail_all();
    if let Some(reader) = self.reader.borrow_mut().take() {
      reader.abort();
    }
    let Some(writer) = self.writer.borrow_mut().take() else {
      return;
    };
    // The writer flushes the queue and shuts the transport down, but a peer
    // that stops reading could suspend it forever, so the reaper cancels it
    // once the drain bound expires. The slot lets the fallback path recover
    // the handle when no executor is entered on this thread.
    let slot = Rc::new(RefCell::new(Some(writer)));
    let reaper = {
      let slot = Rc::clone(&slot);
      try_spawn_local_in(OLTP_GROUP, async move {
        let Some(mut writer) = slot.borrow_mut().take() else {
          return;
        };
        if timeout_at(Instant::now() + WRITER_DRAIN_TIMEOUT, &mut writer)
          .await
          .is_err()
        {
          writer.cancel();
        }
      })
    };
    if reaper.is_err()
      && let Some(writer) = slot.borrow_mut().take()
    {
      writer.abort();
    }
  }
}

impl Drop for H2CoreConn {
  fn drop(&mut self) {
    self.close();
  }
}
