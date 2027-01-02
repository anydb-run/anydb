//! Application handles over the endpoint's shared state.
//!
//! A handle holds the endpoint's `Rc<RefCell<Inner>>` and a connection id; the
//! endpoint loop is the only writer that touches the socket, while handle
//! methods mutate protocol state directly and then bump the notification
//! generation. Waiting is a condition check followed by a park on that
//! generation, so no lock, atomic or channel sits on the path.

use std::{cell::RefCell, net::SocketAddr, rc::Rc};

use hio_exec::now_instant;
use hio_quic_core::{frame::Dir, recovery::PathTelemetry, stream::MAX_SEND_BUF};

use crate::{
  conn::{Conn, ConnStat},
  endpoint::{ConnNotify, Inner},
  error::{Error, Result},
  frame::Frame,
};

/// One accepted or dialled QUIC connection.
#[derive(Clone)]
pub struct QuicConn {
  /// Endpoint state.
  inner: Rc<RefCell<Inner>>,
  /// Connection identity inside the endpoint.
  id: u64,
  /// Wakes tasks waiting on this connection only.
  notify: ConnNotify,
}

impl QuicConn {
  /// Wraps an endpoint state, connection id and its notification state.
  pub(crate) fn new(inner: Rc<RefCell<Inner>>, id: u64, notify: ConnNotify) -> Self {
    Self { inner, id, notify }
  }

  /// Parks until the endpoint changes state.
  pub(crate) async fn wait(&self) {
    self.notify.wait().await;
  }

  /// Parks until the endpoint changes state, from outside a handle.
  pub(crate) async fn wait_notify(inner: &Rc<RefCell<Inner>>) {
    let notify = Rc::clone(&inner.borrow().notify);
    notify.wait().await;
  }

  /// Wakes this connection's waiters and the endpoint loop.
  fn wake(&self) {
    self.notify.bump();
    let mut inner = self.inner.borrow_mut();
    inner.schedule(self.id, now_instant());
    inner.notify.bump();
  }

  /// Runs `f` on the connection, or reports that it is gone.
  fn with<T>(&self, f: impl FnOnce(&mut Conn) -> Result<T>) -> Result<T> {
    let mut inner = self.inner.borrow_mut();
    let entry = inner.conn.get_mut(&self.id).ok_or(Error::Closed)?;
    f(&mut entry.conn)
  }

  /// Runs `f` on the connection without requiring an open state.
  fn read<T>(&self, f: impl FnOnce(&Conn) -> T) -> Option<T> {
    self
      .inner
      .borrow()
      .conn
      .get(&self.id)
      .map(|entry| f(&entry.conn))
  }

  /// Observable counters.
  pub fn stat(&self) -> Option<ConnStat> {
    self.read(|conn| conn.stat)
  }

  /// Returns the number of live stream entries currently retained on this connection.
  #[must_use]
  pub fn active_stream_cnt(&self) -> usize {
    self.read(|conn| conn.stream.len()).unwrap_or(0)
  }

  /// Returns the peer's current bidirectional stream limit (`MAX_STREAMS`).
  #[must_use]
  pub fn peer_max_streams_bidi(&self) -> u64 {
    self.read(|conn| conn.peer_max_stream_bidi).unwrap_or(0)
  }

  /// Negotiated ALPN protocol.
  pub fn alpn_protocol(&self) -> Option<Vec<u8>> {
    self.read(|conn| conn.alpn().map(<[u8]>::to_vec)).flatten()
  }

  /// Primary peer address.
  pub fn peer_addr(&self) -> Option<SocketAddr> {
    self.read(Conn::peer_addr)
  }

  /// Whether the handshake completed.
  pub fn is_established(&self) -> bool {
    self.read(Conn::established).unwrap_or(false)
  }

  /// Returns `true` when the connection is draining or closed.
  #[must_use]
  pub fn is_closed(&self) -> bool {
    !self.read(Conn::is_open).unwrap_or(false)
  }

  /// Returns `true` when the peer signaled close/drain via `CONNECTION_CLOSE`.
  #[must_use]
  pub fn is_peer_draining(&self) -> bool {
    if let Some(draining) = self.read(Conn::is_peer_draining) {
      return draining;
    }
    self.inner.borrow().peer_drained.contains(&self.id)
  }

  /// Returns a zero-overhead read-only congestion and RTT telemetry snapshot.
  #[must_use]
  pub fn telemetry(&self) -> Option<PathTelemetry> {
    self.read(|conn| conn.recovery.telemetry())
  }

  /// Starts a local 1-RTT key update; used by tests and diagnostics.
  #[cfg(feature = "test-support")]
  #[doc(hidden)]
  pub fn update_key_phase(&self) -> Result<()> {
    self.with(Conn::update_key_phase)?;
    self.wake();
    Ok(())
  }

  /// Stateless reset token the peer bound to its current connection ID.
  pub fn reset_token(&self) -> Option<[u8; 16]> {
    self.read(Conn::peer_reset_token).flatten()
  }

  /// Whether the connection is closed and why.
  ///
  /// The cause outlives the connection object, so a handle that was parked when
  /// the endpoint reclaimed its state still observes why it ended.
  pub fn close_reason(&self) -> Option<(bool, u64, String)> {
    let live = self.read(Conn::close_cause).flatten();
    if live.is_some() {
      return live;
    }
    self.inner.borrow().closed_note.get(&self.id).cloned()
  }

  /// Opens a bidirectional stream synchronously without parking.
  ///
  /// Returns [`Error::StreamLimit`] if the peer's stream credit is exhausted
  /// (after queueing a `STREAMS_BLOCKED` frame), [`Error::NotEstablished`] while
  /// the handshake is still pending, [`Error::Draining`] if the peer signaled
  /// drain, or [`Error::Closed`] if the connection is closed.
  pub fn try_open_bidi(&self) -> Result<QuicStream> {
    let mut wake = false;
    let res = self.with(|conn| {
      if conn.is_peer_draining() {
        return Err(Error::Draining);
      }
      match conn.open_bidi() {
        Ok(id) => {
          wake = true;
          Ok(id)
        }
        // Only an established, open connection can run out of credit, so the
        // blocked signal and the wake are always warranted here.
        Err(Error::StreamLimit) => {
          wake = true;
          let limit = conn.peer_max_stream_bidi;
          conn.push_ctrl_dedup(Frame::StreamsBlocked {
            dir: Dir::Bidi,
            limit,
          });
          Err(Error::StreamLimit)
        }
        Err(err) => Err(err),
      }
    });
    if wake {
      self.wake();
    }
    let id = res?;
    Ok(QuicStream::new(self.clone(), id))
  }

  /// Opens a unidirectional stream synchronously without parking.
  ///
  /// Reports the same errors as [`Self::try_open_bidi`] for a unidirectional
  /// stream.
  pub fn try_open_uni(&self) -> Result<QuicSendStream> {
    let mut wake = false;
    let res = self.with(|conn| {
      if conn.is_peer_draining() {
        return Err(Error::Draining);
      }
      match conn.open_uni() {
        Ok(id) => {
          wake = true;
          Ok(id)
        }
        Err(Error::StreamLimit) => {
          wake = true;
          let limit = conn.peer_max_stream_uni;
          conn.push_ctrl_dedup(Frame::StreamsBlocked {
            dir: Dir::Uni,
            limit,
          });
          Err(Error::StreamLimit)
        }
        Err(err) => Err(err),
      }
    });
    if wake {
      self.wake();
    }
    let id = res?;
    Ok(QuicSendStream::new(self.clone(), id))
  }

  /// Opens a bidirectional stream, waiting for the peer's stream grant.
  pub async fn open_bidi(&self) -> Result<QuicStream> {
    let id = self.open(true).await?;
    Ok(QuicStream::new(self.clone(), id))
  }

  /// Opens a unidirectional stream, waiting for the peer's stream grant.
  pub async fn open_uni(&self) -> Result<QuicSendStream> {
    let id = self.open(false).await?;
    Ok(QuicSendStream::new(self.clone(), id))
  }

  /// Allocates a stream id once the peer's grant and handshake allow it.
  async fn open(&self, bidi: bool) -> Result<u64> {
    loop {
      let res = self.with(|conn| {
        if bidi {
          conn.open_bidi()
        } else {
          conn.open_uni()
        }
      });
      match res {
        Ok(id) => {
          self.wake();
          return Ok(id);
        }
        // Both a pending handshake and an exhausted peer window clear on a
        // later wake-up, so the caller parks instead of failing.
        Err(Error::StreamLimit | Error::NotEstablished) => {
          if self.read(|conn| conn.is_open()) == Some(false) {
            return Err(Error::Closed);
          }
          self.wait().await;
        }
        Err(err) => return Err(err),
      }
    }
  }

  /// Accepts the next peer-initiated bidirectional stream.
  pub async fn accept_bidi(&self) -> Result<QuicStream> {
    let id = self.accept(true).await?;
    Ok(QuicStream::new(self.clone(), id))
  }

  /// Accepts the next peer-initiated unidirectional stream.
  pub async fn accept_uni(&self) -> Result<QuicRecvStream> {
    let id = self.accept(false).await?;
    Ok(QuicRecvStream::new(self.clone(), id))
  }

  /// Pops an accepted stream, parking until one arrives.
  async fn accept(&self, bidi: bool) -> Result<u64> {
    loop {
      let taken = self.with(|conn| {
        let id = if bidi {
          conn.take_bidi()
        } else {
          conn.take_uni()
        };
        Ok(id)
      })?;
      if let Some(id) = taken {
        return Ok(id);
      }
      if !self.read(Conn::is_open).unwrap_or(false) {
        return Err(Error::Closed);
      }
      self.wait().await;
    }
  }

  /// Queues `data` on `id`, waiting for buffer and flow-control space.
  pub(crate) async fn write(&self, id: u64, data: &[u8]) -> Result<usize> {
    let mut off = 0;
    while off < data.len() {
      let n = self.with(|conn| conn.write_stream(id, &data[off..]))?;
      if n == 0 {
        if !self.read(Conn::is_open).unwrap_or(false) {
          return Err(Error::Closed);
        }
        self.wake();
        self.wait().await;
        continue;
      }
      off += n;
      self.wake();
    }
    Ok(off)
  }

  /// Queues `head`, `body`, and optional `FIN` on `id`, coalescing into one wake when buffered.
  pub(crate) async fn send_pair(
    &self,
    id: u64,
    head: &[u8],
    body: &[u8],
    finish: bool,
  ) -> Result<()> {
    let total = head.len().saturating_add(body.len());
    let fast_done = if total <= MAX_SEND_BUF {
      self.with(|conn| {
        if !conn.is_open() {
          return Err(if conn.is_peer_draining() {
            Error::Draining
          } else {
            Error::Closed
          });
        }
        let stream = conn.stream.get_mut(&id).ok_or(Error::StreamState)?;
        let send = stream.send.as_mut().ok_or(Error::StreamState)?;
        if let Some(code) = send.stop_sending {
          return Err(Error::StreamStop(code));
        }
        if send.reset.is_some() || send.fin_off.is_some() {
          return Err(Error::StreamState);
        }
        let room = MAX_SEND_BUF.saturating_sub(send.buf.len());
        if room < total {
          return Ok(false);
        }
        if !head.is_empty() {
          send.push(head);
        }
        if !body.is_empty() {
          send.push(body);
        }
        if finish {
          send.finish();
        }
        if total > 0 || finish {
          conn.queue_send(id);
        }
        Ok(true)
      })?
    } else {
      false
    };
    if fast_done {
      if total > 0 || finish {
        self.wake();
      }
      return Ok(());
    }
    if !head.is_empty() {
      self.write(id, head).await?;
    }
    if !body.is_empty() {
      self.write(id, body).await?;
    }
    if finish {
      self.finish(id)?;
    }
    Ok(())
  }

  /// Reads exactly `len` bytes from `id`, returning [`Error::Short`] on early EOF.
  pub(crate) async fn recv_exact(&self, id: u64, len: usize) -> Result<Vec<u8>> {
    if len == 0 {
      return Ok(Vec::new());
    }
    let mut out = Vec::with_capacity(len.min(64 * 1024));
    while out.len() < len {
      let prev = out.len();
      let step = (len - prev).min(64 * 1024);
      out.resize(prev + step, 0);
      match self.read_stream(id, &mut out[prev..]).await {
        Ok(0) => {
          out.truncate(prev);
          return Err(Error::Short);
        }
        Ok(n) => out.truncate(prev + n),
        Err(err) => {
          out.truncate(prev);
          return Err(err);
        }
      }
    }
    Ok(out)
  }

  /// Aborts unfinished send/receive halves of `id` and retires drained streams.
  pub(crate) fn abort_unfinished(&self, id: u64) {
    let Ok(changed) = self.with(|conn| Ok(finish_or_abort_stream(conn, id))) else {
      return;
    };
    if changed {
      self.wake();
    }
  }

  /// Releases stream state when the last application handle drops.
  pub(crate) fn release_stream_handle(&self, id: u64) {
    let need_wake = {
      let Ok(mut inner) = self.inner.try_borrow_mut() else {
        return;
      };
      let Some(entry) = inner.conn.get_mut(&self.id) else {
        return;
      };
      finish_or_abort_stream(&mut entry.conn, id)
    };
    if need_wake {
      self.wake();
    }
  }

  /// Queues a FIN on `id`.
  pub(crate) fn finish(&self, id: u64) -> Result<()> {
    self.with(|conn| conn.finish_stream(id))?;
    self.wake();
    Ok(())
  }

  /// Aborts the send direction of `id`.
  pub(crate) fn reset(&self, id: u64, code: u64) -> Result<()> {
    self.with(|conn| conn.reset_stream(id, code))?;
    self.wake();
    Ok(())
  }

  /// Aborts the receive direction of `id`.
  pub(crate) fn stop_sending(&self, id: u64, code: u64) -> Result<()> {
    self.with(|conn| conn.stop_stream(id, code))?;
    self.wake();
    Ok(())
  }

  /// Waits until the peer stops the send direction of `id`.
  ///
  /// Returns the peer's application error code. A local reset, a closed
  /// connection or a reclaimed stream ends the wait with the matching error.
  pub(crate) async fn stopped(&self, id: u64) -> Result<u64> {
    loop {
      match self.with(|conn| Ok(conn.stop_signal(id)))? {
        Some(result) => return result,
        None => {
          if !self.read(Conn::is_open).unwrap_or(false) {
            return Err(Error::Closed);
          }
          self.wait().await;
        }
      }
    }
  }

  /// Reads stream bytes, parking until data, EOF or an error arrives.
  pub(crate) async fn read_stream(&self, id: u64, out: &mut [u8]) -> Result<usize> {
    if out.is_empty() {
      return Ok(0);
    }
    loop {
      let res = self.with(|conn| conn.read_stream(id, out));
      match res {
        Ok(0) => return Ok(0),
        Ok(n) => {
          self.wake();
          return Ok(n);
        }
        Err(Error::Pending) => {
          if !self.read(Conn::is_open).unwrap_or(false) {
            return Err(Error::Closed);
          }
          self.wait().await;
        }
        Err(err) => return Err(err),
      }
    }
  }

  /// Closes the connection with an application error code.
  pub fn close(&self, app_err: u64, reason: &[u8]) -> Result<()> {
    let now = now_instant();
    self.with(|conn| {
      conn.close_app(app_err, reason, now);
      Ok(())
    })?;
    self.wake();
    Ok(())
  }
}

/// Watch handle that resolves when the peer resets this stream or the connection closes.
#[derive(Clone)]
pub struct QuicResetWatch {
  conn: QuicConn,
  id: u64,
}

impl QuicResetWatch {
  /// Waits until the peer resets the stream, requests `STOP_SENDING`, or closes the connection.
  pub async fn wait(&self) {
    loop {
      let done = self
        .conn
        .read(|conn| {
          if !conn.is_open() {
            return true;
          }
          let Some(st) = conn.stream.get(&self.id) else {
            return true;
          };
          st.recv.as_ref().is_some_and(|r| r.reset.is_some())
            || st.send.as_ref().is_some_and(|s| s.stop_sending.is_some())
        })
        .unwrap_or(true);
      if done {
        return;
      }
      self.conn.wait().await;
    }
  }
}

struct StreamHandleDrop {
  conn: QuicConn,
  id: u64,
}

impl Drop for StreamHandleDrop {
  fn drop(&mut self) {
    self.conn.release_stream_handle(self.id);
  }
}

fn finish_or_abort_stream(conn: &mut Conn, id: u64) -> bool {
  let had_grant = conn.ctrl.max_streams_bidi.is_some() || conn.ctrl.max_streams_uni.is_some();
  let before = conn.stream.len();
  let mut changed = conn.mark_recv_reported_if_drained(id);
  if conn.is_open() {
    let (need_reset, need_stop) = match conn.stream.get(&id) {
      Some(st) => (
        st.send
          .as_ref()
          .is_some_and(|s| s.fin_off.is_none() && s.reset.is_none()),
        st.recv
          .as_ref()
          .is_some_and(|r| !r.asm.complete() && !r.stop_sent && r.reset.is_none()),
      ),
      None => (false, false),
    };
    if need_reset && conn.reset_stream(id, 0).is_ok() {
      changed = true;
    }
    if need_stop && conn.stop_stream(id, 0).is_ok() {
      changed = true;
    }
  }
  conn.reap_stream();
  let grant_added =
    !had_grant && (conn.ctrl.max_streams_bidi.is_some() || conn.ctrl.max_streams_uni.is_some());
  changed || conn.stream.len() < before || grant_added
}

/// A bidirectional stream with both directions available.
#[derive(Clone)]
pub struct QuicStream {
  /// Owning connection handle.
  conn: QuicConn,
  /// Stream identifier.
  id: u64,
  /// Shared retirement guard across clones and split halves.
  _handle: Rc<StreamHandleDrop>,
}

impl QuicStream {
  fn new(conn: QuicConn, id: u64) -> Self {
    let _handle = Rc::new(StreamHandleDrop {
      conn: conn.clone(),
      id,
    });
    Self { conn, id, _handle }
  }

  /// Stream identifier.
  #[inline]
  pub fn id(&self) -> u64 {
    self.id
  }

  /// Owning connection.
  #[inline]
  pub fn conn(&self) -> &QuicConn {
    &self.conn
  }

  /// Writes every byte of `data`.
  pub async fn send(&self, data: &[u8]) -> Result<usize> {
    self.conn.write(self.id, data).await
  }

  /// Writes `head` then `body` (and optional `FIN`), coalescing into one wake when buffered.
  pub async fn send_pair(&self, head: &[u8], body: &[u8], finish: bool) -> Result<()> {
    self.conn.send_pair(self.id, head, body, finish).await
  }

  /// Queues a FIN after the bytes written so far.
  pub fn finish(&self) -> Result<()> {
    self.conn.finish(self.id)
  }

  /// Reads at most `out.len()` bytes; zero means end of stream.
  pub async fn recv(&self, out: &mut [u8]) -> Result<usize> {
    self.conn.read_stream(self.id, out).await
  }

  /// Reads exactly `len` bytes, failing with [`Error::Short`] on early EOF.
  pub async fn recv_exact(&self, len: usize) -> Result<Vec<u8>> {
    self.conn.recv_exact(self.id, len).await
  }

  /// Creates a detached watcher that resolves when the peer resets this stream.
  #[must_use]
  pub fn reset_watch(&self) -> QuicResetWatch {
    QuicResetWatch {
      conn: self.conn.clone(),
      id: self.id,
    }
  }

  /// Aborts unfinished send or receive directions without blocking.
  pub fn abort_unfinished(&self) {
    self.conn.abort_unfinished(self.id);
  }

  /// Aborts the send direction.
  pub fn reset(&self, code: u64) -> Result<()> {
    self.conn.reset(self.id, code)
  }

  /// Waits until the peer stops this send direction, returning its error code.
  ///
  /// An HTTP/3 writer can await this while no chunk is pending, so a peer
  /// `STOP_SENDING` or a connection close wakes it immediately instead of
  /// waiting for the next write.
  pub async fn stopped(&self) -> Result<u64> {
    self.conn.stopped(self.id).await
  }

  /// Asks the peer to stop sending.
  pub fn stop_sending(&self, code: u64) -> Result<()> {
    self.conn.stop_sending(self.id, code)
  }

  /// Splits the stream into its two directions.
  pub fn split(&self) -> (QuicSendStream, QuicRecvStream) {
    (
      QuicSendStream {
        conn: self.conn.clone(),
        id: self.id,
        _handle: Rc::clone(&self._handle),
      },
      QuicRecvStream {
        conn: self.conn.clone(),
        id: self.id,
        _handle: Rc::clone(&self._handle),
      },
    )
  }
}

/// Send half of a unidirectional or bidirectional stream.
#[derive(Clone)]
pub struct QuicSendStream {
  /// Owning connection handle.
  conn: QuicConn,
  /// Stream identifier.
  id: u64,
  /// Shared retirement guard across clones and split halves.
  _handle: Rc<StreamHandleDrop>,
}

impl QuicSendStream {
  fn new(conn: QuicConn, id: u64) -> Self {
    let _handle = Rc::new(StreamHandleDrop {
      conn: conn.clone(),
      id,
    });
    Self { conn, id, _handle }
  }

  /// Stream identifier.
  #[inline]
  pub fn id(&self) -> u64 {
    self.id
  }

  /// Writes every byte of `data`.
  pub async fn send(&self, data: &[u8]) -> Result<usize> {
    self.conn.write(self.id, data).await
  }

  /// Queues a FIN after the bytes written so far.
  pub fn finish(&self) -> Result<()> {
    self.conn.finish(self.id)
  }

  /// Aborts the send direction.
  pub fn reset(&self, code: u64) -> Result<()> {
    self.conn.reset(self.id, code)
  }

  /// Waits until the peer stops this send direction, returning its error code.
  ///
  /// A peer `STOP_SENDING` wakes the wait with `Ok(code)`; a local reset or a
  /// dropped connection returns the matching error. This is what lets an
  /// HTTP/3 sender notice a cancelled response while it has no chunk in flight.
  pub async fn stopped(&self) -> Result<u64> {
    self.conn.stopped(self.id).await
  }
}

/// Receive half of a bidirectional stream or a peer-opened unidirectional
/// stream.
#[derive(Clone)]
pub struct QuicRecvStream {
  /// Owning connection handle.
  conn: QuicConn,
  /// Stream identifier.
  id: u64,
  /// Shared retirement guard across clones and split halves.
  _handle: Rc<StreamHandleDrop>,
}

impl QuicRecvStream {
  fn new(conn: QuicConn, id: u64) -> Self {
    let _handle = Rc::new(StreamHandleDrop {
      conn: conn.clone(),
      id,
    });
    Self { conn, id, _handle }
  }

  /// Stream identifier.
  #[inline]
  pub fn id(&self) -> u64 {
    self.id
  }

  /// Reads at most `out.len()` bytes; zero means end of stream.
  pub async fn recv(&self, out: &mut [u8]) -> Result<usize> {
    self.conn.read_stream(self.id, out).await
  }

  /// Asks the peer to stop sending.
  pub fn stop_sending(&self, code: u64) -> Result<()> {
    self.conn.stop_sending(self.id, code)
  }
}
