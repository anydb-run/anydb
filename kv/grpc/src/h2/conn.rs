//! Connection facade and shared `hio_h2::mux` state.

use std::{cell::RefCell, rc::Rc, time::Duration};

use hio::{
  JoinHandle,
  buf::{AsyncReadRent, AsyncWriteRentVec, LocalBuf, LocalBufMut},
  tcp::connect_host,
  time::timeout,
  try_spawn_local_in,
};
use hio_h2::{
  frame::{
    CODE_INTERNAL, CODE_NO_ERROR, FRAME_RST_STREAM, Frame, INITIAL_WINDOW, MAX_HEADER_BLOCK,
    MAX_WINDOW, PREFACE, SETTING_ENABLE_PUSH, SETTING_HEADER_TABLE, SETTING_INITIAL_WINDOW,
  },
  gate::Gate,
  mux::{
    conn::{Conn, Fail, Slot},
    pump::write_pump,
  },
};

use super::{
  DEFAULT_MAX_FRAME_SIZE, DEFAULT_WINDOW, H2Event, conn_initial_win,
  proto::GrpcRole,
  pump::read_pump,
  stream::{GrpcStream, StreamExtra},
};
use crate::{
  error::GrpcError,
  grpc::{GrpcCompression, GrpcCompressionCfg},
  sched::OLTP_GROUP,
};

/// Initial HPACK capacity for the request fields besides the path.
const HEAD_RESERVE: usize = 256;

/// Bound on how long a closing connection waits for its writer to drain.
const WRITER_DRAIN_TIMEOUT: Duration = Duration::from_millis(250);

/// Local connection close without a peer `GOAWAY`.
const TXT_LINK_CLOSED: &str = "connection closed";

/// Shared stream slot stored inside `Conn::stream_map`.
pub(super) type StreamSlot = Slot<StreamExtra>;

/// Multiplexer state shared by the reader, writer and stream handles.
pub(super) type State = Conn<StreamExtra, ()>;

/// Configuration of a fresh HTTP/2 connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct H2Cfg {
  /// Per-stream receive window advertised to the peer.
  pub initial_window: u32,
  /// Largest header block the decoder accepts.
  pub max_header_block: usize,
  /// Largest inbound HTTP/2 frame payload accepted and advertised via
  /// `SETTINGS_MAX_FRAME_SIZE`.
  pub max_frame_size: usize,
  /// Request and response compression policy.
  pub compression: GrpcCompressionCfg,
}

impl Default for H2Cfg {
  fn default() -> Self {
    Self {
      initial_window: DEFAULT_WINDOW,
      max_header_block: MAX_HEADER_BLOCK,
      max_frame_size: DEFAULT_MAX_FRAME_SIZE,
      compression: GrpcCompressionCfg::default(),
    }
  }
}

/// State shared by the connection facade, the tasks and every stream handle.
pub(super) struct H2Shared {
  pub(super) state: RefCell<State>,
  pub(super) write_gate: Gate,
  pub(super) send_gate: Gate,
  pub(super) host: String,
  pub(super) cfg: H2Cfg,
}

impl H2Shared {
  /// Builds the endpoint role binding gates and window configuration.
  #[inline]
  pub(super) fn role(&self) -> GrpcRole<'_> {
    GrpcRole {
      initial_window: self.cfg.initial_window,
      send: &self.send_gate,
      write: &self.write_gate,
    }
  }

  /// Dispatches one decoded wire frame and reports whether the reader stays live.
  pub(super) fn handle_frame(&self, frame: Frame) -> bool {
    let mut role = self.role();
    self.state.borrow_mut().handle_frame(frame, &mut role)
  }

  /// Fails the connection with `GOAWAY`, waking all active streams and tasks.
  pub(super) fn fail_conn(&self, code: u32, detail: &'static str) {
    let mut role = self.role();
    self.state.borrow_mut().fail_conn(&mut role, code, detail);
  }

  /// Fails every stream without sending `GOAWAY`.
  pub(super) fn fail_link(&self, fail: Fail) {
    let mut role = self.role();
    self.state.borrow_mut().fail_link(&mut role, fail);
  }

  /// Opens a stream slot and queues its initial gRPC request headers.
  fn open_stream(
    &self,
    path: &str,
    extra_li: &[(&str, &str)],
  ) -> Result<Rc<StreamSlot>, GrpcError> {
    let mut block = HEAD_RESERVE
      .checked_add(path.len())
      .and_then(|cap| LocalBufMut::try_with_shared_cap(cap).ok())
      .ok_or(GrpcError::Protocol("request headers too large"))?;
    let slot = {
      let mut st = self.state.borrow_mut();
      if st.closed || st.goaway {
        return Err(GrpcError::Closed);
      }
      if st.stream_map.len() >= st.peer_max_stream as usize {
        return Err(GrpcError::Unavailable);
      }
      let id = st.ids.alloc().ok_or(GrpcError::Closed)?;
      st.encoder.encode_header(&mut block, ":method", "POST");
      st.encoder.encode_header(&mut block, ":scheme", "http");
      st.encoder.encode_header(&mut block, ":path", path);
      st.encoder
        .encode_header(&mut block, ":authority", &self.host);
      st.encoder
        .encode_header(&mut block, "content-type", "application/grpc");
      st.encoder.encode_header(&mut block, "te", "trailers");
      st.encoder
        .encode_header(&mut block, "user-agent", "anydb/0.1");
      st.encoder.encode_header(
        &mut block,
        "grpc-accept-encoding",
        if self.cfg.compression.accept_encoding {
          "identity,gzip"
        } else {
          "identity"
        },
      );
      if matches!(self.cfg.compression.outbound, GrpcCompression::Gzip { .. }) {
        st.encoder
          .encode_header(&mut block, "grpc-encoding", "gzip");
      }
      for &(name, val) in extra_li {
        st.encoder.encode_header(&mut block, name, val);
      }
      let peer_max_frame = st.peer_max_frame.max(1);
      let slot = Rc::new(Slot::with_recv_win(
        id,
        st.peer_win,
        i64::from(self.cfg.initial_window),
        StreamExtra::new(),
      ));
      st.stream_map.insert(id, Rc::clone(&slot));
      st.out.push_head(id, &block.freeze(), false, peer_max_frame);
      slot
    };
    self.write_gate.bump();
    Ok(slot)
  }

  /// Waits for the next event of `slot`, returning per-stream credit on data.
  pub(super) async fn next_event(&self, slot: &Rc<StreamSlot>) -> Result<H2Event, GrpcError> {
    loop {
      let seen = slot.gate.ver();
      if let Some(event) = slot.extra.pop_event() {
        if let H2Event::Data(_, wire) = &event {
          let mut role = self.role();
          let mut st = self.state.borrow_mut();
          if !st.closed && !slot.removed.get() && !slot.extra.is_ended() {
            st.credit_stream(&mut role, slot, *wire);
          }
        }
        return Ok(event);
      }
      if slot.removed.get() || self.state.borrow().closed {
        return Err(GrpcError::Closed);
      }
      slot.gate.wait(seen).await;
    }
  }

  /// Queues `RST_STREAM` for an open stream and removes its slot.
  pub(super) fn cancel_slot(&self, slot: &Rc<StreamSlot>, code: u32) {
    {
      let mut st = self.state.borrow_mut();
      let send_reset = !st.closed && !slot.removed.get() && !slot.extra.is_ended();
      let mut role = self.role();
      if send_reset {
        st.push_frame(&mut role, FRAME_RST_STREAM, 0, slot.id, &code.to_be_bytes());
      }
      slot.extra.push_event(H2Event::Reset(code));
      st.remove_slot(slot);
    }
    slot.gate.bump();
    self.send_gate.bump();
  }

  /// Removes `slot` from the active stream table and wakes blocked waiters.
  pub(super) fn remove_slot(&self, slot: &Rc<StreamSlot>) -> bool {
    let removed = self.state.borrow_mut().remove_slot(slot);
    if removed {
      slot.gate.bump();
      self.send_gate.bump();
    }
    removed
  }

  /// Queues `body` as one `DATA` frame when flow control and `peer_max_frame`
  /// admit the whole buffer synchronously, then wakes the writer task.
  pub(super) fn try_push_data_inline(
    &self,
    slot: &Rc<StreamSlot>,
    body: &LocalBuf,
  ) -> Result<bool, GrpcError> {
    let len = body.len();
    {
      let mut st = self.state.borrow_mut();
      if st.closed || slot.removed.get() {
        return Err(GrpcError::Closed);
      }
      if len > st.peer_max_frame {
        return Ok(false);
      }
      let win = st.flow.send.min(slot.flow.send.get()).max(0) as usize;
      if len > win {
        return Ok(false);
      }
      st.flow.send -= len as i64;
      slot.flow.send.set(slot.flow.send.get() - len as i64);
      st.out.push_data(slot.id, body, 0, len, 0);
    }
    self.write_gate.bump();
    Ok(true)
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
    stream.set_nodelay(true)?;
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
    if i64::from(cfg.initial_window) > MAX_WINDOW {
      return Err(GrpcError::Protocol(
        "initial_window exceeds the HTTP/2 maximum",
      ));
    }
    let conn = Conn::with_cfg((), i64::from(conn_initial_win(cfg)), cfg.max_header_block)
      .with_max_frame_size(cfg.max_frame_size)
      .map_err(|_| GrpcError::Protocol("max_frame_size outside the HTTP/2 range"))?;
    let shared = Rc::new(H2Shared {
      state: RefCell::new(conn),
      write_gate: Gate::new(),
      send_gate: Gate::new(),
      host: host.to_owned(),
      cfg,
    });
    {
      let mut st = shared.state.borrow_mut();
      st.out.push(LocalBuf::from_static(PREFACE));
      st.push_init_settings(&[
        (SETTING_HEADER_TABLE, 0),
        (SETTING_ENABLE_PUSH, 0),
        (SETTING_INITIAL_WINDOW, cfg.initial_window),
      ]);
      let inc = conn_initial_win(cfg).saturating_sub(INITIAL_WINDOW as u32) as usize;
      if inc > 0 {
        st.out.push_window(0, inc);
      }
    }
    let reader = {
      let shared = Rc::clone(&shared);
      try_spawn_local_in(OLTP_GROUP, async move { read_pump(rx, shared).await })
        .map_err(|_| GrpcError::Protocol("no hio executor on this thread"))?
    };
    let writer = {
      let shared = Rc::clone(&shared);
      match try_spawn_local_in(OLTP_GROUP, async move { write_pump(tx, shared).await }) {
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
    let slot = self.shared.open_stream(path, extra_li)?;
    Ok(GrpcStream::new(Rc::clone(&self.shared), slot))
  }

  /// Whether the connection may still carry new streams.
  #[inline]
  pub(crate) fn is_usable(&self) -> bool {
    let st = self.shared.state.borrow();
    !st.goaway && !st.closed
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
    self.shared.fail_link(Fail {
      code: CODE_NO_ERROR,
      detail: TXT_LINK_CLOSED,
      link_eof: false,
    });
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
        if timeout(WRITER_DRAIN_TIMEOUT, &mut writer).await.is_err() {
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

pub(super) const fn internal_eof_fail() -> Fail {
  Fail {
    code: CODE_INTERNAL,
    detail: TXT_LINK_CLOSED,
    link_eof: true,
  }
}
