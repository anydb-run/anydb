//! Protocol-neutral framed channel over any ownership-lending transport.
//!
//! Reads lease a block from the per-core buffer pool and expose complete frames
//! as borrowed slices, so a frame that arrives in one call costs no copy. The
//! block starts at the 4 KiB class and only grows while a larger frame is in
//! flight; an idle channel holds no receive buffer and no write buffer at all.
//!
//! Writes accumulate in one pooled byte buffer and drain through one
//! `hio_buf::IoPair` vectored submission when a batch overflows that block. Both
//! blocks return to the pool as soon as the flush leaves them empty.
//!
//! A wire protocol supplies only a [`FrameCodec`] for its header layout, so
//! PostgreSQL, MariaDB and Oracle share this buffering, poisoning and shutdown
//! path instead of each carrying a private I/O wrapper.

mod grow;

use core::{cell::Cell, fmt, marker::PhantomData, time::Duration};
use std::rc::Rc;

use anydb_engine_spi::IdleTls;
use hio::{
  buf::{AsyncReadRent, AsyncWriteRentVec, BufPool},
  current_net_core,
  net::AsyncReadable,
  tcp::TcpStream,
  time::timeout,
};

use self::grow::{grow_segment, initial_size, reserve_exact_recv, reserve_recv};
use crate::{
  RecvBuf,
  error::{Error, Result},
  stream::{IdleTransport, IoStream, NetConn},
};

/// Bytes requested in one read when the buffer has no larger target.
pub const DEFAULT_READ_CHUNK: usize = 16 * 1024;
/// Pending write bytes that trigger an automatic flush.
pub const DEFAULT_FLUSH_THRESHOLD: usize = 64 * 1024;
/// Largest frame accepted by default, including its header.
pub const DEFAULT_MAX_FRAME: usize = 16 * 1024 * 1024;
/// Widest header any supported wire layout writes.
pub const FRAME_HEAD_MAX: usize = 8;

/// Width of a length-prefixed packet header field.
const LEN_FIELD_LEN: usize = 4;

/// Read buffers above this many read chunks are released once consumed.
const KEEP_CHUNK_CNT: usize = 4;

/// Tuning of one framed channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameCfg {
  /// Bytes requested per read when no larger target is known.
  pub read_chunk: usize,
  /// Pending write bytes that trigger an automatic flush.
  pub flush_threshold: usize,
  /// Largest frame accepted, including its header.
  pub max_frame: usize,
  /// Per-frame read deadline; `None` waits forever.
  pub idle_timeout: Option<Duration>,
}

impl Default for FrameCfg {
  fn default() -> Self {
    Self {
      read_chunk: DEFAULT_READ_CHUNK,
      flush_threshold: DEFAULT_FLUSH_THRESHOLD,
      max_frame: DEFAULT_MAX_FRAME,
      idle_timeout: None,
    }
  }
}

impl FrameCfg {
  /// Normalizes zero fields to the smallest value that still makes progress.
  #[must_use]
  pub const fn normalized(self) -> Self {
    Self {
      read_chunk: if self.read_chunk == 0 {
        1
      } else {
        self.read_chunk
      },
      flush_threshold: if self.flush_threshold == 0 {
        1
      } else {
        self.flush_threshold
      },
      max_frame: if self.max_frame < FRAME_HEAD_MAX {
        FRAME_HEAD_MAX
      } else {
        self.max_frame
      },
      idle_timeout: self.idle_timeout,
    }
  }
}

/// Header of one wire frame, decoded before the body is buffered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameHead {
  /// Protocol tag carried by the header, or `0` when the layout has none.
  pub tag: u8,
  /// Total frame length, including the header.
  pub total: usize,
  /// Offset of the body inside the frame.
  pub body_at: usize,
}

/// One frame borrowed from the channel's receive buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Frame<'a> {
  /// Protocol tag carried by the header.
  pub tag: u8,
  /// Body after the header.
  pub body: &'a [u8],
}

/// One length-prefixed packet: a big-endian total length, a protocol code and
/// the payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LenPacket<'a> {
  /// Protocol code that follows the length field.
  pub code: u32,
  /// Packet payload after the code.
  pub body: &'a [u8],
}

/// Static wire layout of one protocol.
///
/// Implementations are stateless: a sequence number or epoch that changes per
/// frame travels through the `tag` argument of
/// [`FramedStream::push_frame`], not through the codec.
pub trait FrameCodec: 'static {
  /// Bytes that must be buffered before [`Self::parse`] can decode a header.
  const HEAD_LEN: usize;

  /// Decodes one header; `head` holds at least [`Self::HEAD_LEN`] bytes.
  ///
  /// The returned `total` and `body_at` must satisfy
  /// `HEAD_LEN <= body_at <= total <= max_frame`.
  ///
  /// # Errors
  ///
  /// Returns a framing failure when the declared length cannot hold the header
  /// or exceeds `max_frame`.
  fn parse(head: &[u8], max_frame: usize) -> Result<FrameHead>;

  /// Writes the header of a `body_len`-byte body with `tag` into `head`.
  ///
  /// The implementation must fill exactly [`Self::HEAD_LEN`] leading bytes.
  fn encode(tag: u8, body_len: usize, head: &mut [u8; FRAME_HEAD_MAX]);
}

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

/// Dehydrated framed channel before it is rebuilt into a session.
pub struct IdleFramed {
  /// Plain TCP transport below TLS.
  pub io: TcpStream,
  /// Parked TLS mode and optional userspace state.
  pub tls: IdleTls,
  /// Per-core pool the rebuilt channel leases from.
  pub pool: Rc<BufPool>,
  /// Channel tuning retained across the park.
  pub cfg: FrameCfg,
}

/// Buffered frame reader and batched frame writer over one transport.
pub struct FramedStream<S, C: FrameCodec> {
  /// Underlying plain, local-socket or TLS transport.
  io: S,
  /// Per-core pool every buffer is leased from.
  pool: Rc<BufPool>,
  /// Bytes received but not yet consumed; `None` before the first read.
  rbuf: Option<RecvBuf>,
  /// Offset of the first unconsumed byte of `rbuf`.
  rpos: usize,
  /// First segment of frames queued for the next flush.
  wbuf: Option<RecvBuf>,
  /// Second segment of the pending batch; both drain through one vectored write.
  wbuf_b: Option<RecvBuf>,
  /// Channel tuning.
  cfg: FrameCfg,
  /// Set when a cancelled transfer lost buffered bytes.
  poisoned: Cell<bool>,
  /// Wire layout supplied by the protocol.
  codec: PhantomData<C>,
}

impl<S: AsyncReadRent + AsyncWriteRentVec, C: FrameCodec> FramedStream<S, C> {
  /// Builds a channel over the current core's shared buffer pool.
  #[inline]
  pub fn new(io: S, cfg: FrameCfg) -> Self {
    Self::with_pool(io, cfg, current_net_core().shared_pool())
  }

  /// Builds a channel over an explicit per-core buffer pool.
  ///
  /// The receive buffer is allocated on the first read, so a rehydrated idle
  /// channel holds no buffer until it actually reads.
  pub fn with_pool(io: S, cfg: FrameCfg, pool: Rc<BufPool>) -> Self {
    Self::with_recv(io, cfg, pool, &[])
  }

  /// Builds a channel that treats `prelude` as already received.
  pub fn with_prelude(io: S, cfg: FrameCfg, pool: Rc<BufPool>, prelude: &[u8]) -> Self {
    Self::with_recv(io, cfg, pool, prelude)
  }

  /// Builds a channel whose receive state already holds `prelude`.
  fn with_recv(io: S, cfg: FrameCfg, pool: Rc<BufPool>, prelude: &[u8]) -> Self {
    let cfg = cfg.normalized();
    let rbuf = (!prelude.is_empty()).then(|| {
      let mut rbuf = RecvBuf::alloc(&pool, initial_size(cfg).max(prelude.len()));
      rbuf.push(prelude);
      rbuf
    });
    Self {
      io,
      pool,
      rbuf,
      rpos: 0,
      wbuf: None,
      wbuf_b: None,
      cfg,
      poisoned: Cell::new(false),
      codec: PhantomData,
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

  /// Channel tuning actually in effect.
  #[inline]
  pub const fn cfg(&self) -> FrameCfg {
    self.cfg
  }

  /// Replaces the largest accepted frame.
  ///
  /// A protocol that lowers the ceiling for unauthenticated peers raises it
  /// again once authentication succeeds.
  #[inline]
  pub fn set_max_frame(&mut self, max_frame: usize) {
    self.cfg.max_frame = max_frame;
  }

  /// Bytes queued for the next flush across both segments.
  #[inline]
  pub fn pending_out(&self) -> usize {
    self.wbuf.as_ref().map_or(0, RecvBuf::len) + self.wbuf_b.as_ref().map_or(0, RecvBuf::len)
  }

  /// Write segments queued for the next flush; `2` means the next flush is vectored.
  #[inline]
  pub fn write_segment_cnt(&self) -> usize {
    usize::from(self.wbuf.is_some()) + usize::from(self.wbuf_b.is_some())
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

  /// Replaces the per-frame read deadline.
  #[inline]
  pub fn set_idle_timeout(&mut self, idle_timeout: Option<Duration>) {
    self.cfg.idle_timeout = idle_timeout;
  }

  /// Reads the next frame, or `None` on a clean end of stream.
  ///
  /// The configured idle deadline wraps only the readiness wait; once the socket
  /// is readable the body is read without a cancellable timeout.
  ///
  /// # Errors
  ///
  /// Returns a framing failure, [`Error::UnexpectedEof`] when the peer closes
  /// inside a frame, [`Error::IdleTimeout`] when a configured deadline elapses,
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

  /// Completes one frame assuming bytes are buffered or the socket is readable.
  ///
  /// Intended for callers that raced [`Self::wait_readable`] inside a `select`
  /// and now must complete the frame read without cancelling an in-flight read.
  ///
  /// # Errors
  ///
  /// Same failures as [`Self::read_frame`].
  pub async fn read_frame_ready(&mut self) -> Result<Option<Frame<'_>>> {
    self.ensure_live()?;
    self.read_frame_body().await
  }

  /// Reads the next length-prefixed packet.
  ///
  /// # Errors
  ///
  /// Returns [`Error::FrameLength`], [`Error::FrameTooLarge`],
  /// [`Error::UnexpectedEof`] or any transport failure.
  pub async fn read_len_packet(
    &mut self,
    min_total: usize,
    max_total: usize,
  ) -> Result<LenPacket<'_>> {
    self.ensure_live()?;
    // A packet must hold its own length field and the protocol code.
    let min_total = min_total.max(LEN_FIELD_LEN * 2);
    self.need(LEN_FIELD_LEN).await?;
    let len = self.be_u32(self.rpos)? as usize;
    if len < min_total {
      return Err(Error::FrameLength {
        len,
        min: min_total,
      });
    }
    if len > max_total {
      return Err(Error::FrameTooLarge {
        len,
        limit: max_total,
      });
    }
    self.need(len).await?;
    let start = self.rpos + LEN_FIELD_LEN;
    let end = self.rpos + len;
    let code = self.be_u32(self.rpos + LEN_FIELD_LEN)?;
    self.rpos = end;
    let rbuf = self.rbuf.as_ref().ok_or(Error::UnexpectedEof)?;
    Ok(LenPacket {
      code,
      body: &rbuf.as_slice()[start + LEN_FIELD_LEN..end],
    })
  }

  /// Reads exactly `cnt` bytes and borrows them until the next read.
  pub async fn read_slice(&mut self, cnt: usize) -> Result<&[u8]> {
    self.ensure_live()?;
    self.need(cnt).await?;
    let start = self.rpos;
    self.rpos += cnt;
    let rbuf = self.rbuf.as_ref().ok_or(Error::UnexpectedEof)?;
    Ok(&rbuf.as_slice()[start..start + cnt])
  }

  /// Waits until a read would make progress without consuming a byte.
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
    // Drop a consumed block before parking so an idle session holds no receive
    // buffer for the whole wait.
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

  /// Queues one frame without flushing.
  ///
  /// # Errors
  ///
  /// Returns [`Error::FrameTooLarge`] when the encoded frame exceeds the
  /// configured ceiling, and [`Error::Cancelled`] after a cancelled transfer.
  pub fn push_frame(&mut self, tag: u8, body: &[u8]) -> Result<()> {
    self.ensure_live()?;
    let total = body
      .len()
      .checked_add(C::HEAD_LEN)
      .ok_or(Error::FrameTooLarge {
        len: usize::MAX,
        limit: self.cfg.max_frame,
      })?;
    if total > self.cfg.max_frame {
      return Err(Error::FrameTooLarge {
        len: total,
        limit: self.cfg.max_frame,
      });
    }
    self.reserve_out(total);
    let mut head = [0_u8; FRAME_HEAD_MAX];
    C::encode(tag, body.len(), &mut head);
    let wbuf = match self.wbuf_b.as_mut() {
      Some(second) => second,
      None => self.wbuf.as_mut().ok_or(Error::Cancelled)?,
    };
    wbuf.push(&head[..C::HEAD_LEN]);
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
  /// # Errors
  ///
  /// Returns [`Error::Cancelled`] after a cancelled transfer or the transport
  /// failure of the flush.
  pub async fn write_raw(&mut self, raw: &[u8]) -> Result<()> {
    if raw.is_empty() {
      return self.flush().await;
    }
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
  /// A batch that overflowed the first segment drains both segments through one
  /// vectored submission; a single-segment batch keeps the plain write. A
  /// successful flush returns the pooled blocks to the pool immediately.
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

  /// Reserves `need` spare bytes in the tail write segment and lends it to an
  /// encoder, which avoids a scratch vector.
  pub fn with_tail<R>(&mut self, need: usize, encode: impl FnOnce(&mut RecvBuf) -> R) -> Result<R> {
    self.ensure_live()?;
    self.reserve_out(need);
    let buf = match self.wbuf_b.as_mut() {
      Some(second) => second,
      None => self.wbuf.as_mut().ok_or(Error::Cancelled)?,
    };
    Ok(encode(buf))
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

  /// Rejects use after a cancelled transfer.
  #[inline]
  fn ensure_live(&self) -> Result<()> {
    if self.poisoned.get() {
      Err(Error::Cancelled)
    } else {
      Ok(())
    }
  }

  /// Reads until a complete frame is buffered.
  async fn read_frame_body(&mut self) -> Result<Option<Frame<'_>>> {
    loop {
      if self.buffered_in() == 0 && self.fill_chunk(self.cfg.read_chunk).await? == 0 {
        return Ok(None);
      }
      let avail = self.buffered_in();
      if avail < C::HEAD_LEN {
        self.need(C::HEAD_LEN).await?;
        continue;
      }
      let head = {
        let rbuf = self.rbuf.as_ref().ok_or(Error::UnexpectedEof)?;
        let head = &rbuf.as_slice()[self.rpos..self.rpos + C::HEAD_LEN];
        C::parse(head, self.cfg.max_frame)?
      };
      if head.body_at < C::HEAD_LEN || head.body_at > head.total {
        return Err(Error::State("frame codec returned an invalid header"));
      }
      if head.total > self.cfg.max_frame {
        return Err(Error::FrameTooLarge {
          len: head.total,
          limit: self.cfg.max_frame,
        });
      }
      if avail < head.total {
        self.need(head.total).await?;
        continue;
      }
      let start = self.rpos + head.body_at;
      let end = self.rpos + head.total;
      self.rpos = end;
      let rbuf = self.rbuf.as_ref().ok_or(Error::UnexpectedEof)?;
      return Ok(Some(Frame {
        tag: head.tag,
        body: &rbuf.as_slice()[start..end],
      }));
    }
  }

  /// Reads until at least `total` bytes are buffered.
  async fn need(&mut self, total: usize) -> Result<()> {
    if total > self.cfg.max_frame {
      return Err(Error::FrameTooLarge {
        len: total,
        limit: self.cfg.max_frame,
      });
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

  /// Reads the big-endian `u32` at `pos`; the caller guarantees four bytes.
  ///
  /// # Errors
  ///
  /// Returns [`Error::State`] when the receive block is missing or too short.
  fn be_u32(&self, pos: usize) -> Result<u32> {
    decode_be_u32(self.rbuf.as_ref().map(RecvBuf::as_slice), pos)
  }

  /// Reserves room and reads one chunk into the spare tail.
  async fn fill_chunk(&mut self, want: usize) -> Result<usize> {
    // Ordinary chunks reserve exactly, so `fill` can read the whole window; a
    // wire length above that window grows progressively instead of trusting the
    // declared size up front.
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
  /// the first segment into a grown buffer. Once the second segment exists it is
  /// the only append target and grows in place by moving its own bytes.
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
}

impl<C: FrameCodec> FramedStream<IoStream, C> {
  /// Dehydrates an idle channel into its transport, TLS state and tuning.
  ///
  /// # Errors
  ///
  /// Returns [`Error::IdleWouldBlock`] when receive or send bytes are still
  /// buffered or a cancelled transfer poisoned the channel, and
  /// [`Error::NotTcp`] for a local socket.
  pub fn into_idle(self) -> Result<IdleFramed> {
    if self.buffered_in() != 0 || self.pending_out() != 0 || self.is_poisoned() {
      return Err(Error::IdleWouldBlock);
    }
    let Self { io, pool, cfg, .. } = self;
    let transport = NetConn::new(None, io, pool).into_idle_transport()?;
    Ok(IdleFramed {
      io: transport.io,
      tls: transport.tls,
      pool: transport.pool,
      cfg,
    })
  }

  /// Rebuilds an active channel from a dehydrated one.
  pub fn from_idle(idle: IdleFramed) -> Self {
    Self::from_idle_prefixed(idle, &[])
  }

  /// Rebuilds an active channel and treats `prefix` as already received, so a
  /// resumed session decodes the request an inline attempt already drained.
  pub fn from_idle_prefixed(idle: IdleFramed, prefix: &[u8]) -> Self {
    let conn = NetConn::from_idle_transport(
      None,
      IdleTransport {
        io: idle.io,
        tls: idle.tls,
        pool: idle.pool,
      },
    );
    Self::with_recv(conn.io, idle.cfg, conn.pool, prefix)
  }
}

/// Decodes a big-endian `u32` field from an optional receive block.
///
/// # Errors
///
/// Returns [`Error::State`] when no block is allocated or the field does not
/// fit, instead of reporting a zero that would desynchronize every later field.
pub fn decode_be_u32(rbuf: Option<&[u8]>, pos: usize) -> Result<u32> {
  let buf = rbuf.ok_or(Error::State("frame buffer is not allocated"))?;
  let field = buf.get(pos..pos + LEN_FIELD_LEN).ok_or(Error::State(
    "frame buffer is shorter than its length field",
  ))?;
  let bytes: [u8; LEN_FIELD_LEN] = field
    .try_into()
    .map_err(|_| Error::State("frame buffer is shorter than its length field"))?;
  Ok(u32::from_be_bytes(bytes))
}

impl<S: AsyncReadRent + AsyncWriteRentVec, C: FrameCodec> fmt::Debug for FramedStream<S, C> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("FramedStream")
      .field("buffered_in", &self.buffered_in())
      .field("pending_out", &self.pending_out())
      .field("cfg", &self.cfg)
      .finish_non_exhaustive()
  }
}
