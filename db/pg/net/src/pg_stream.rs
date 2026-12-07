//! Zero-buffer PostgreSQL frame channel over a pooled receive buffer.
//!
//! Reads lease a block from the per-core [`BufPool`] and append into its spare
//! tail, so a frame that arrives in one call is returned as a borrowed slice
//! without a per-frame copy. The block starts at the 4 KiB class and only grows
//! while a larger frame is in flight; an idle channel holds no receive buffer
//! and no write buffer at all.
//!
//! Writes accumulate in one pooled byte buffer and drain in one `write_all`
//! when the batch crosses [`StreamCfg::flush_threshold`]. A batch that outgrows
//! that block opens a second one instead of copying, and both drain through one
//! `hio_buf::IoPair` vectored submission. The blocks return to the pool as soon
//! as the flush leaves them empty.
//!
//! An idle wait first parks on [`AsyncReadable::readable`], so a timeout
//! wrapper cancels only the readiness wait. A cancelled `io.read` would lose
//! the bytes it already pulled from the socket and poison the channel.

use core::{cell::Cell, fmt, time::Duration};
use std::rc::Rc;

use anydb_engine_spi::IdleTls;
use anydb_net::{IdleTransport, IoStream, NetConn, RecvBuf};
use anydb_pg_proto::{MAX_STARTUP_PACKET_LEN, MAX_UNAUTH_FRAME_LEN, ProtoError, SSL_REQUEST_CODE};
use hio::{
  buf::{AsyncReadRent, AsyncWriteRent, BufPool, SizeClass},
  net::{AsyncReadable, current_net_core},
  tcp::TcpStream,
  time::timeout,
};

use crate::{
  cfg::{FRAME_HEADER_LEN, LEN_FIELD_LEN, MIN_FRAME_LEN, MIN_STARTUP_LEN, StreamCfg},
  error::{Error, Result},
  proto::{TLS_ACCEPT, TLS_REJECT},
};

/// Restores the poisoning contract of one in-flight buffer transfer.
struct TransferGuard<'a> {
  /// Latch owned by the channel.
  poisoned: &'a Cell<bool>,
  /// Whether the transfer completed and the buffer was reinstalled.
  done: bool,
}

impl Drop for TransferGuard<'_> {
  fn drop(&mut self) {
    if !self.done {
      self.poisoned.set(true);
    }
  }
}

/// Read buffers above this many read chunks are released once consumed.
const KEEP_CHUNK_CNT: usize = 4;
/// Class of a fresh receive or write block.
const INITIAL_BLOCK: SizeClass = SizeClass::K4;
/// Backend tag shared by every authentication request.
const AUTH_TAG: u8 = b'R';

/// One typed frame borrowed from the channel's read buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Frame<'a> {
  /// Message type byte.
  pub tag: u8,
  /// Payload after the length field; the length field is not included.
  pub body: &'a [u8],
}

/// One untyped startup packet borrowed from the channel's read buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StartupPacket<'a> {
  /// Protocol code or request code that follows the length field.
  pub code: u32,
  /// Packet payload after the code; key/value pairs for a startup message.
  pub body: &'a [u8],
}

/// A dehydrated idle channel.
///
/// The stream, its optional userspace TLS state, its tuning and its pool are
/// everything [`PgStream::from_idle`] needs to rebuild the channel. Parking the
/// stream itself is the caller's job through [`hio::tcp::IdleTcpSet`].
pub struct IdleState {
  /// Plain TCP transport below TLS.
  pub io: TcpStream,
  /// Parked TLS mode and optional userspace state.
  pub tls: IdleTls,
  /// Channel tuning.
  pub cfg: StreamCfg,
  /// Per-core pool the rebuilt channel leases from.
  pub pool: Rc<BufPool>,
}

/// Buffered frame reader and batched frame writer over one transport.
pub struct PgStream<S> {
  /// Underlying plain or TLS transport.
  io: S,
  /// Per-core pool every buffer is leased from.
  pool: Rc<BufPool>,
  /// Bytes received but not yet consumed; `None` before the first read.
  rbuf: Option<RecvBuf>,
  /// Offset of the first unconsumed byte of `rbuf`.
  rpos: usize,
  /// First segment of frames queued for the next flush; `None` while nothing
  /// is pending.
  wbuf: Option<RecvBuf>,
  /// Second segment of the pending batch; `None` until a frame no longer fits
  /// the first segment, at which point both segments drain through one
  /// vectored write.
  wbuf_b: Option<RecvBuf>,
  /// Channel tuning.
  cfg: StreamCfg,
  /// Set while inbound frames are still limited to [`MAX_UNAUTH_FRAME_LEN`].
  unauth: bool,
  /// Set when a cancelled transfer lost buffered bytes.
  poisoned: Cell<bool>,
}

impl<S: AsyncReadRent + AsyncWriteRent> PgStream<S> {
  /// Builds a channel over the current core's shared pool.
  #[inline]
  pub fn new(io: S, cfg: StreamCfg) -> Self {
    Self::with_pool(io, cfg, current_net_core().shared_pool())
  }

  /// Builds a channel over an explicit per-core pool.
  ///
  /// The receive buffer is allocated on the first read, so a rehydrated idle
  /// channel holds no user-space buffer until it actually reads.
  pub fn with_pool(io: S, cfg: StreamCfg, pool: Rc<BufPool>) -> Self {
    let cfg = cfg.normalized();
    Self {
      io,
      pool,
      rbuf: None,
      rpos: 0,
      wbuf: None,
      wbuf_b: None,
      cfg,
      unauth: false,
      poisoned: Cell::new(false),
    }
  }

  /// Builds a channel that treats `prelude` as already received.
  pub(crate) fn with_prelude(io: S, cfg: StreamCfg, pool: Rc<BufPool>, prelude: &[u8]) -> Self {
    let cfg = cfg.normalized();
    let mut rbuf = RecvBuf::alloc(&pool, initial_size(cfg).max(prelude.len()));
    rbuf.push(prelude);
    Self {
      io,
      pool,
      rbuf: Some(rbuf),
      rpos: 0,
      wbuf: None,
      wbuf_b: None,
      cfg,
      unauth: false,
      poisoned: Cell::new(false),
    }
  }

  /// Restricts inbound frames to [`MAX_UNAUTH_FRAME_LEN`] until the channel
  /// writes `AuthenticationOk` or the session calls [`Self::mark_authenticated`].
  ///
  /// A listener calls this on every accepted session, so the password and SASL
  /// exchange cannot make the server buffer a frame larger than 16 KiB.
  #[inline]
  pub fn limit_unauth(&mut self) {
    self.unauth = true;
  }

  /// Lifts the pre-authentication frame cap.
  ///
  /// The server marks the session once the password exchange succeeded; a
  /// channel that writes `AuthenticationOk` does the same automatically.
  #[inline]
  pub fn mark_authenticated(&mut self) {
    self.unauth = false;
  }

  /// Per-frame byte limit of the current authentication stage.
  #[inline]
  fn frame_limit(&self) -> usize {
    if self.unauth {
      self.cfg.max_frame.min(MAX_UNAUTH_FRAME_LEN)
    } else {
      self.cfg.max_frame
    }
  }

  /// Borrows the underlying transport.
  #[inline]
  pub const fn io(&self) -> &S {
    &self.io
  }

  /// Mutably borrows the underlying transport.
  #[inline]
  pub fn io_mut(&mut self) -> &mut S {
    &mut self.io
  }

  /// Consumes the channel and returns the transport.
  #[inline]
  pub fn into_inner(self) -> S {
    self.io
  }

  /// Per-core pool the buffers are leased from.
  #[inline]
  pub fn pool(&self) -> &Rc<BufPool> {
    &self.pool
  }

  /// Bytes queued for the next flush across both segments.
  #[inline]
  pub fn pending_out(&self) -> usize {
    self.wbuf.as_ref().map_or(0, RecvBuf::len) + self.wbuf_b.as_ref().map_or(0, RecvBuf::len)
  }

  /// Write segments currently queued for the next flush.
  ///
  /// A value of two means the next flush takes the vectored path.
  #[inline]
  pub fn write_segment_cnt(&self) -> usize {
    usize::from(self.wbuf.is_some()) + usize::from(self.wbuf_b.is_some())
  }

  /// Channel tuning actually in effect.
  #[inline]
  pub const fn cfg(&self) -> StreamCfg {
    self.cfg
  }

  /// Replaces the per-frame read deadline.
  #[inline]
  pub fn set_idle_timeout(&mut self, idle_timeout: Option<Duration>) {
    self.cfg.idle_timeout = idle_timeout;
  }

  /// Bytes buffered but not yet consumed as frames.
  #[inline]
  pub fn buffered_in(&self) -> usize {
    self.rbuf.as_ref().map_or(0, |rbuf| rbuf.len() - self.rpos)
  }

  /// Whether a cancelled transfer left this channel desynchronized.
  #[inline]
  pub fn is_poisoned(&self) -> bool {
    self.poisoned.get()
  }

  /// Rejects use after a cancelled transfer.
  #[inline]
  fn ensure_live(&self) -> Result<()> {
    if self.poisoned.get() {
      Err(Error::Cancelled)
    } else {
      Ok(())
    }
  }

  /// Reads the next untyped startup packet.
  ///
  /// # Errors
  ///
  /// Returns [`Error::StartupTooShort`] for a length below eight,
  /// [`Error::FrameTooLarge`] above the configured ceiling,
  /// [`Error::UnexpectedEof`] when the peer closes inside the packet,
  /// [`Error::Cancelled`] after a prior transfer was cancelled, and any
  /// transport failure.
  pub async fn read_startup(&mut self) -> Result<StartupPacket<'_>> {
    self.ensure_live()?;
    self.need(LEN_FIELD_LEN).await?;
    let len = self.be_u32(self.rpos);
    let total = len as usize;
    if len < MIN_STARTUP_LEN {
      return Err(Error::StartupTooShort(total));
    }
    // An unauthenticated peer must not be able to force a large buffer before
    // the first password exchange.
    let max_startup = self.cfg.max_frame.min(MAX_STARTUP_PACKET_LEN);
    if total > max_startup {
      return Err(Error::FrameTooLarge(total, max_startup));
    }
    self.need(total).await?;
    let start = self.rpos + LEN_FIELD_LEN;
    let end = self.rpos + total;
    let code = self.be_u32(start);
    self.rpos = end;
    let rbuf = self.rbuf.as_ref().ok_or(Error::UnexpectedEof)?;
    Ok(StartupPacket {
      code,
      body: &rbuf.as_slice()[start + LEN_FIELD_LEN..end],
    })
  }

  /// Reads the next typed frame, or `None` on a clean end of stream.
  ///
  /// The configured idle deadline wraps only the readiness wait. Once the
  /// socket is readable the frame body is read without a cancellable timeout,
  /// so a slow peer cannot poison the channel.
  ///
  /// # Errors
  ///
  /// Returns [`Error::FrameLength`] for a length that cannot hold its own
  /// field, [`Error::FrameTooLarge`] above the configured ceiling,
  /// [`Error::UnexpectedEof`] when the peer closes inside a frame,
  /// [`Error::IdleTimeout`] when a configured deadline elapses,
  /// [`Error::Cancelled`] after a prior transfer was cancelled, and any
  /// transport failure.
  pub async fn read_frame(&mut self) -> Result<Option<Frame<'_>>>
  where
    S: AsyncReadable,
  {
    self.ensure_live()?;
    if self.buffered_in() > 0 {
      return self.read_frame_body().await;
    }
    self.wait_readable().await?;
    self.read_frame_ready().await
  }

  /// Completes reading one frame assuming bytes are buffered or the socket is readable.
  ///
  /// Intended for callers that raced [`Self::wait_readable`] inside a `select`
  /// and now must complete the frame read without cancelling an in-flight read.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Cancelled`] after a prior cancelled transfer and any
  /// framing or transport failure of [`Self::read_frame`].
  pub async fn read_frame_ready(&mut self) -> Result<Option<Frame<'_>>> {
    self.ensure_live()?;
    self.read_frame_body().await
  }

  /// Queues one frame without flushing.
  ///
  /// # Errors
  ///
  /// Returns [`Error::FrameTooLarge`] when the encoded frame exceeds the
  /// configured ceiling, and [`Error::Cancelled`] after a cancelled transfer.
  pub fn push_frame(&mut self, tag: u8, body: &[u8]) -> Result<()> {
    self.ensure_live()?;
    if tag == AUTH_TAG && body == [0, 0, 0, 0] {
      // Every authentication request uses tag `R`; only `AuthenticationOk`
      // carries the four-byte code zero. That message ends the password
      // exchange, so the pre-auth frame cap no longer applies.
      self.mark_authenticated();
    }
    let len = body
      .len()
      .checked_add(LEN_FIELD_LEN)
      .ok_or(Error::FrameTooLarge(usize::MAX, self.cfg.max_frame))?;
    let total = len
      .checked_add(1)
      .ok_or(Error::FrameTooLarge(usize::MAX, self.cfg.max_frame))?;
    if total > self.cfg.max_frame {
      return Err(Error::FrameTooLarge(total, self.cfg.max_frame));
    }
    let len = u32::try_from(len).map_err(|_| Error::FrameTooLarge(total, self.cfg.max_frame))?;
    self.reserve_out(total);
    // `reserve_out` guarantees the tail segment holds the whole frame.
    let wbuf = match self.wbuf_b.as_mut() {
      Some(second) => second,
      None => self.wbuf.as_mut().ok_or(Error::Cancelled)?,
    };
    wbuf.push(&[tag]);
    wbuf.push(&len.to_be_bytes());
    wbuf.push(body);
    Ok(())
  }

  /// Queues one frame and flushes when the batch crosses the threshold.
  ///
  /// # Errors
  ///
  /// Returns a framing failure from [`Self::push_frame`] or the transport
  /// failure of the flush.
  pub async fn write_frame(&mut self, tag: u8, body: &[u8]) -> Result<()> {
    self.push_frame(tag, body)?;
    if self.pending_out() >= self.cfg.flush_threshold {
      self.flush().await?;
    }
    Ok(())
  }

  /// Queues raw bytes, such as a startup packet, and flushes them.
  ///
  /// The bytes still travel through the pooled write buffer and the poisoning
  /// guard, so they cannot be interleaved with queued frames.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Cancelled`] after a cancelled transfer or the transport
  /// failure of the flush.
  pub async fn write_raw(&mut self, raw: &[u8]) -> Result<()> {
    self.ensure_live()?;
    self.reserve_out(raw.len());
    let wbuf = match self.wbuf_b.as_mut() {
      Some(second) => second,
      None => self.wbuf.as_mut().ok_or(Error::Cancelled)?,
    };
    wbuf.push(raw);
    self.flush().await
  }

  /// Writes every queued frame to the transport.
  ///
  /// A batch that overflowed the first segment drains both segments through
  /// one `hio_buf::IoPair` vectored submission; a single-segment batch keeps
  /// the plain write. A successful flush returns the pooled blocks to the pool
  /// immediately.
  ///
  /// # Errors
  ///
  /// Returns the transport failure; queued bytes are dropped because a failed
  /// flush leaves the connection unusable. Cancelling this future also poisons
  /// the channel, because a partial write may have reached the peer.
  pub async fn flush(&mut self) -> Result<()> {
    self.ensure_live()?;
    let Some(first) = self.wbuf.take() else {
      return Ok(());
    };
    let second = self.wbuf_b.take();
    if first.is_empty() && second.as_ref().is_none_or(RecvBuf::is_empty) {
      return Ok(());
    }
    let poisoned = &self.poisoned;
    let res = {
      let mut guard = TransferGuard {
        poisoned,
        done: false,
      };
      let out = match second {
        Some(second) => RecvBuf::write_pair_all(first, second, &mut self.io).await.0,
        None => first.write_all(&mut self.io).await.0,
      };
      guard.done = true;
      out
    };
    if res.is_err() {
      self.poisoned.set(true);
    }
    res?;
    Ok(())
  }

  /// Flushes queued frames and half-closes the transport.
  ///
  /// # Errors
  ///
  /// Returns the flush failure or the shutdown failure.
  pub async fn shutdown(&mut self) -> Result<()> {
    self.flush().await?;
    self.io.shutdown().await?;
    Ok(())
  }

  /// Sends a PostgreSQL `SSLRequest` and reports whether the server accepted.
  ///
  /// Must be the first exchange of a client connection: the raw write bypasses
  /// the frame buffer, and the single reply byte is read directly.
  ///
  /// # Errors
  ///
  /// Returns the transport failure of the request or the reply.
  pub async fn request_ssl(&mut self) -> Result<bool> {
    self.ensure_live()?;
    let mut req = [0u8; LEN_FIELD_LEN * 2];
    let req_len = req.len() as u32;
    req[..LEN_FIELD_LEN].copy_from_slice(&req_len.to_be_bytes());
    req[LEN_FIELD_LEN..].copy_from_slice(&SSL_REQUEST_CODE.to_be_bytes());
    // The request goes through the pooled write buffer so the first exchange
    // does not allocate a throwaway vector.
    self.reserve_out(req.len());
    let wbuf = match self.wbuf_b.as_mut() {
      Some(second) => second,
      None => self.wbuf.as_mut().ok_or(Error::Cancelled)?,
    };
    wbuf.push(&req);
    self.flush().await?;
    self.need(1).await?;
    let reply = self
      .rbuf
      .as_ref()
      .map(|rbuf| rbuf.as_slice()[self.rpos])
      .ok_or(Error::UnexpectedEof)?;
    self.rpos += 1;
    match reply {
      TLS_ACCEPT => Ok(true),
      TLS_REJECT => Ok(false),
      _ => Err(Error::Proto(ProtoError::BadValue("SSL reply"))),
    }
  }

  /// Waits until a read would make progress without consuming a byte.
  ///
  /// The configured idle deadline wraps only this readiness wait, so a timeout
  /// never cancels an in-flight `io.read` that already owns the buffer.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Cancelled`] after a prior cancelled transfer,
  /// [`Error::IdleTimeout`] when a configured deadline elapses, and any
  /// transport readiness failure.
  pub async fn wait_readable(&mut self) -> Result<()>
  where
    S: AsyncReadable,
  {
    self.ensure_live()?;
    if self.buffered_in() > 0 || self.io.has_buffered_read() {
      return Ok(());
    }
    // Drop a consumed pooled or heap block before parking so an idle session
    // holds no receive buffer for the whole wait.
    self.rbuf = None;
    self.rpos = 0;
    match self.cfg.idle_timeout {
      Some(dur) => match timeout(dur, self.io.readable()).await {
        Ok(res) => res?,
        Err(_) => return Err(Error::IdleTimeout),
      },
      None => self.io.readable().await?,
    }
    Ok(())
  }

  /// Reads until a complete frame is buffered.
  async fn read_frame_body(&mut self) -> Result<Option<Frame<'_>>> {
    loop {
      if self.buffered_in() == 0 && self.fill_chunk(self.cfg.read_chunk).await? == 0 {
        return Ok(None);
      }
      let avail = self.buffered_in();
      if avail >= FRAME_HEADER_LEN {
        let tag = self
          .rbuf
          .as_ref()
          .map_or(0, |rbuf| rbuf.as_slice()[self.rpos]);
        let len = self.be_u32(self.rpos + 1);
        if len < MIN_FRAME_LEN {
          return Err(Error::FrameLength(len, MIN_FRAME_LEN));
        }
        let total = (len as usize)
          .checked_add(1)
          .ok_or(Error::FrameTooLarge(usize::MAX, self.cfg.max_frame))?;
        let limit = self.frame_limit();
        if total > limit {
          return Err(Error::FrameTooLarge(total, limit));
        }
        if avail >= total {
          let start = self.rpos + FRAME_HEADER_LEN;
          let end = self.rpos + total;
          self.rpos = end;
          let rbuf = self.rbuf.as_ref().ok_or(Error::UnexpectedEof)?;
          return Ok(Some(Frame {
            tag,
            body: &rbuf.as_slice()[start..end],
          }));
        }
        self.need(total).await?;
      } else {
        self.need(FRAME_HEADER_LEN).await?;
      }
    }
  }

  /// Reads until at least `total` bytes are buffered.
  async fn need(&mut self, total: usize) -> Result<()> {
    let limit = self.frame_limit();
    if total > limit {
      return Err(Error::FrameTooLarge(total, limit));
    }
    while self.buffered_in() < total {
      let live = self.buffered_in();
      let want = (total - live).max(self.cfg.read_chunk);
      if self.fill_chunk(want).await? == 0 {
        return Err(Error::UnexpectedEof);
      }
    }
    Ok(())
  }

  /// Reserves room and reads one chunk into the spare tail.
  async fn fill_chunk(&mut self, want: usize) -> Result<usize> {
    // Ordinary chunks reserve exactly, so `fill` can read the whole window;
    // a wire length above that window grows progressively instead of trusting
    // the declared size up front.
    if want <= self.cfg.read_chunk.saturating_mul(KEEP_CHUNK_CNT) {
      self.reserve_exact(want);
    } else {
      self.reserve_read_window(want);
    }
    self.fill(want).await
  }

  /// Reads one chunk into spare buffer capacity, returning the byte count.
  async fn fill(&mut self, want: usize) -> Result<usize> {
    let Some(rbuf) = self.rbuf.take() else {
      return Ok(0);
    };
    let len = rbuf.len();
    let cap = rbuf.cap();
    let want = want.min(cap.saturating_sub(len));
    if want == 0 {
      self.rbuf = Some(rbuf);
      return Ok(0);
    }
    let poisoned = &self.poisoned;
    let (res, buf) = {
      let mut guard = TransferGuard {
        poisoned,
        done: false,
      };
      let out = rbuf.read_into(&mut self.io, len, len + want).await;
      guard.done = true;
      out
    };
    self.rbuf = Some(buf);
    if res.is_err() {
      self.poisoned.set(true);
    }
    Ok(res?)
  }

  /// Reclaims consumed bytes and grows the window gradually toward `want`.
  ///
  /// The requested size may come from an untrusted wire length, so a single
  /// call never allocates the full target; `fill` keeps calling until the frame
  /// is complete.
  fn reserve_read_window(&mut self, want: usize) {
    let Self {
      rbuf,
      pool,
      cfg,
      rpos,
      ..
    } = self;
    reserve_recv(rbuf, pool, *cfg, rpos, want);
  }

  /// Reclaims consumed bytes and guarantees `cap - len >= need` afterwards.
  ///
  /// Callers only pass sizes they have already bounded, so the exact
  /// reservation cannot be driven past the configured ceiling.
  fn reserve_exact(&mut self, need: usize) {
    let Self {
      rbuf,
      pool,
      cfg,
      rpos,
      ..
    } = self;
    reserve_exact_recv(rbuf, pool, *cfg, rpos, need);
  }

  /// Ensures the tail write segment can accept `need` more bytes.
  ///
  /// The first segment absorbs frames until one no longer fits while it holds
  /// bytes; that frame opens the second segment, so a large batch never copies
  /// the first segment into a grown buffer. Once the second segment exists it
  /// is the only append target and grows in place by moving its own bytes.
  fn reserve_out(&mut self, need: usize) {
    if let Some(second) = self.wbuf_b.as_mut() {
      grow_segment(second, &self.pool, self.cfg, need);
      return;
    }
    match self.wbuf.as_mut() {
      Some(first) if first.cap().saturating_sub(first.len()) >= need => {}
      Some(first) if first.is_empty() => {
        *first = RecvBuf::alloc(&self.pool, need.max(initial_size(self.cfg)));
      }
      Some(_) => {
        let second = RecvBuf::alloc(&self.pool, need.max(initial_size(self.cfg)));
        self.wbuf_b = Some(second);
      }
      None => {
        self.wbuf = Some(RecvBuf::alloc(&self.pool, need.max(initial_size(self.cfg))));
      }
    }
  }

  /// Reads the big-endian `u32` at `pos`; the caller guarantees four bytes.
  fn be_u32(&self, pos: usize) -> u32 {
    let Some(rbuf) = self.rbuf.as_ref() else {
      return 0;
    };
    let b = &rbuf.as_slice()[pos..pos + LEN_FIELD_LEN];
    u32::from_be_bytes([b[0], b[1], b[2], b[3]])
  }
}

impl PgStream<IoStream> {
  /// Dehydrates an idle channel into its transport and TLS state.
  ///
  /// # Errors
  ///
  /// Returns [`Error::IdleWouldBlock`] when receive or send bytes are still
  /// buffered, [`Error::NotTcp`] for a local socket, and
  /// [`Error::IdleWouldBlock`] when a cancelled transfer poisoned the channel.
  pub fn into_idle(self) -> Result<IdleState> {
    if self.buffered_in() != 0 || self.pending_out() != 0 || self.is_poisoned() {
      return Err(Error::IdleWouldBlock);
    }
    let Self { io, pool, cfg, .. } = self;
    let transport = NetConn::new(None, io, pool).into_idle_transport()?;
    Ok(IdleState {
      io: transport.io,
      tls: transport.tls,
      cfg,
      pool: transport.pool,
    })
  }

  /// Rebuilds an active channel from a dehydrated one.
  pub fn from_idle(idle: IdleState) -> Self {
    Self::from_idle_prefixed(idle, &[])
  }

  /// Rebuilds an active channel and treats `prefix` as already received.
  ///
  /// An inline idle attempt that fell back to unpark hands the bytes it drained
  /// back here, so the resumed session decodes the complete request before the
  /// next transport read.
  pub fn from_idle_prefixed(idle: IdleState, prefix: &[u8]) -> Self {
    let conn = NetConn::from_idle_transport(
      None,
      IdleTransport {
        io: idle.io,
        tls: idle.tls,
        pool: idle.pool,
      },
    );
    let mut stream = Self::with_pool(conn.io, idle.cfg, conn.pool);
    if !prefix.is_empty() {
      let mut rbuf = RecvBuf::alloc(&stream.pool, stream.cfg.read_chunk.max(prefix.len()));
      rbuf.push(prefix);
      stream.rbuf = Some(rbuf);
      stream.rpos = 0;
    }
    stream
  }
}

impl<S: AsyncReadRent + AsyncWriteRent> fmt::Debug for PgStream<S> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("PgStream")
      .field("buffered_in", &self.buffered_in())
      .field("pending_out", &self.pending_out())
      .field("cfg", &self.cfg)
      .finish_non_exhaustive()
  }
}

/// Reclaims consumed bytes and grows a detached receive buffer progressively.
///
/// The growth is deliberately capped per call, so an untrusted declared frame
/// length never triggers one oversized allocation.
fn reserve_recv(
  rbuf: &mut Option<RecvBuf>,
  pool: &BufPool,
  cfg: StreamCfg,
  rpos: &mut usize,
  want: usize,
) {
  let Some(mut buf) = rbuf.take() else {
    let target = want.min(cfg.read_chunk).max(initial_size(cfg));
    *rbuf = Some(RecvBuf::alloc(pool, target));
    return;
  };
  let len = buf.len();
  if *rpos == len {
    buf.clear();
    *rpos = 0;
    if buf.cap() > cfg.read_chunk.saturating_mul(KEEP_CHUNK_CNT) {
      // Shrink directly to one read chunk instead of borrowing a small block
      // and immediately replacing it, while still growing an untrusted wire
      // length gradually.
      let target = want.min(cfg.read_chunk).max(initial_size(cfg));
      *rbuf = Some(RecvBuf::alloc(pool, target));
      return;
    }
  } else if *rpos > 0 && buf.cap() - len < want {
    buf.compact(*rpos);
    *rpos = 0;
  }
  let len = buf.len();
  let spare = buf.cap() - len;
  if spare >= want {
    *rbuf = Some(buf);
    return;
  }
  let grow = (want - spare).min(buf.cap().max(cfg.read_chunk));
  let target = len + spare + grow;
  let mut next = RecvBuf::alloc(pool, target);
  next.push(&buf.as_slice()[..len]);
  *rbuf = Some(next);
}

/// Reclaims consumed bytes and guarantees `cap - len >= need` afterwards.
fn reserve_exact_recv(
  rbuf: &mut Option<RecvBuf>,
  pool: &BufPool,
  cfg: StreamCfg,
  rpos: &mut usize,
  need: usize,
) {
  let Some(mut buf) = rbuf.take() else {
    *rbuf = Some(RecvBuf::alloc(pool, need.max(initial_size(cfg))));
    return;
  };
  let len = buf.len();
  if *rpos == len {
    buf.clear();
    *rpos = 0;
  } else if *rpos > 0 {
    buf.compact(*rpos);
    *rpos = 0;
  }
  let len = buf.len();
  let spare = buf.cap() - len;
  if spare >= need {
    *rbuf = Some(buf);
    return;
  }
  let target = len.saturating_add(need).max(initial_size(cfg));
  let mut next = RecvBuf::alloc(pool, target);
  next.push(&buf.as_slice()[..len]);
  *rbuf = Some(next);
}

/// Grows `buf` so its spare capacity holds `need` more bytes.
///
/// A batch that keeps growing doubles the block, which keeps `push_frame`
/// amortized `O(1)` instead of copying the whole prefix on every append.
fn grow_segment(buf: &mut RecvBuf, pool: &BufPool, cfg: StreamCfg, need: usize) {
  let len = buf.len();
  if buf.cap().saturating_sub(len) >= need {
    return;
  }
  let target = len
    .saturating_add(need)
    .max(buf.cap().saturating_mul(2))
    .max(initial_size(cfg));
  let mut next = RecvBuf::alloc(pool, target);
  next.push(&buf.as_slice()[..len]);
  *buf = next;
}

/// Size of the first pooled block.
///
/// `cfg` is already normalized, so `read_chunk` is at least one byte.
#[inline]
fn initial_size(cfg: StreamCfg) -> usize {
  let class = INITIAL_BLOCK.block_size();
  if cfg.read_chunk < class {
    cfg.read_chunk
  } else {
    class
  }
}
