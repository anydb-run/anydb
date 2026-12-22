//! Generic zero-buffer framed transport adapter backed by [`hio_conn::FramedStream`].

use core::{fmt, marker::PhantomData, time::Duration};
use std::rc::Rc;

use anydb_engine_spi::IdleTls;
use hio::{PlatDriver, current_net_core, net::AsyncReadable, tcp::TcpStream};
use hio_buf::BufPool;
use hio_conn::{
  FRAME_HEAD_MAX, Frame, FrameCfg, FrameCodec as HioFrameCodec, FrameHead,
  FramedStream as HioFramedStream, IdleFramed as HioIdleFramed, IoStream, LenPacket,
  ManagedFrameRead, RecvBuf, Result as HioResult,
};
use hio_trait::{AsyncReadRent, AsyncWriteRentVec};

use crate::{
  error::Result,
  stream::{from_hio_idle_tls, to_hio_idle_tls},
};

/// Protocol-provided frame header decoder and encoder.
pub trait FrameCodec: 'static {
  /// Fixed header width in bytes (`<= FRAME_HEAD_MAX`).
  const HEAD_LEN: usize;

  /// Parses the leading `HEAD_LEN` bytes of a frame and validates `max_frame`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::FrameLength`](crate::Error::FrameLength) or
  /// [`Error::FrameTooLarge`](crate::Error::FrameTooLarge).
  fn parse(head: &[u8], max_frame: usize) -> Result<FrameHead>;

  /// Encodes a fixed frame header for `(tag, body_len)` into `head[..HEAD_LEN]`.
  fn encode(tag: u8, body_len: usize, head: &mut [u8; FRAME_HEAD_MAX]);
}

/// Zero-sized bridge adapting an AnyDB [`FrameCodec`] to [`hio_conn::FrameCodec`].
struct CodecBridge<C: FrameCodec>(PhantomData<C>);

impl<C: FrameCodec> HioFrameCodec for CodecBridge<C> {
  const HEAD_LEN: usize = C::HEAD_LEN;

  #[inline]
  fn parse(head: &[u8], max_frame: usize) -> HioResult<FrameHead> {
    C::parse(head, max_frame).map_err(Into::into)
  }

  #[inline]
  fn encode(tag: u8, body_len: usize, head: &mut [u8; FRAME_HEAD_MAX]) {
    C::encode(tag, body_len, head);
  }
}

/// Dehydrated framed transport preserved across idle parking.
pub struct IdleFramed {
  /// Raw connected TCP socket.
  pub io: TcpStream,
  /// Record-protection state parked beside the socket.
  pub tls: IdleTls,
  /// Per-core buffer pool restored on wake.
  pub pool: Rc<BufPool>,
  /// Channel tuning preserved across idle sleep.
  pub cfg: FrameCfg,
}

/// Buffered frame reader and batched frame writer over one transport.
pub struct FramedStream<S, C: FrameCodec> {
  /// Underlying protocol-agnostic framed stream.
  inner: HioFramedStream<S, CodecBridge<C>>,
}

impl<S: AsyncReadRent + AsyncWriteRentVec + ManagedFrameRead, C: FrameCodec> FramedStream<S, C> {
  /// Builds a channel over the current core's shared buffer pool.
  #[inline]
  pub fn new(io: S, cfg: FrameCfg) -> Self {
    Self::with_pool(io, cfg, current_net_core().shared_pool())
  }

  /// Builds a channel over an explicit per-core buffer pool.
  #[inline]
  pub fn with_pool(io: S, cfg: FrameCfg, pool: Rc<BufPool>) -> Self {
    Self {
      inner: HioFramedStream::with_pool(io, cfg, pool),
    }
  }

  /// Builds a channel that treats `prelude` as already received.
  #[inline]
  pub fn with_prelude(io: S, cfg: FrameCfg, pool: Rc<BufPool>, prelude: &[u8]) -> Self {
    Self {
      inner: HioFramedStream::with_prelude(io, cfg, pool, prelude),
    }
  }

  /// Borrows the underlying transport.
  #[inline]
  #[must_use]
  pub const fn io(&self) -> &S {
    self.inner.io()
  }

  /// Mutably borrows the underlying transport.
  #[inline]
  pub fn io_mut(&mut self) -> &mut S {
    self.inner.io_mut()
  }

  /// Unwraps the underlying transport after releasing pooled buffers.
  #[inline]
  pub fn into_inner(self) -> S {
    self.inner.into_inner()
  }

  /// Per-core buffer pool used by this channel.
  #[inline]
  #[must_use]
  pub fn pool(&self) -> &Rc<BufPool> {
    self.inner.pool()
  }

  /// Active frame channel tuning.
  #[inline]
  #[must_use]
  pub const fn cfg(&self) -> FrameCfg {
    self.inner.cfg()
  }

  /// Updates the maximum accepted incoming frame size.
  #[inline]
  pub fn set_max_frame(&mut self, max_frame: usize) {
    self.inner.set_max_frame(max_frame);
  }

  /// Queued outbound bytes not yet flushed.
  #[inline]
  #[must_use]
  pub fn pending_out(&self) -> usize {
    self.inner.pending_out()
  }

  /// Number of queued outbound segments awaiting vectored flush.
  #[inline]
  #[must_use]
  pub fn write_segment_cnt(&self) -> usize {
    self.inner.write_segment_cnt()
  }

  /// Buffered unread input bytes retained inside the channel.
  #[inline]
  #[must_use]
  pub fn buffered_in(&self) -> usize {
    self.inner.buffered_in()
  }

  /// Whether any unread input bytes remain buffered in channel or transport.
  #[inline]
  #[must_use]
  pub fn has_buffered_input(&self) -> bool
  where
    S: AsyncReadable,
  {
    self.inner.has_buffered_input()
  }

  /// Whether a cancelled transfer left either direction desynchronized.
  #[inline]
  #[must_use]
  pub fn is_poisoned(&self) -> bool {
    self.inner.is_poisoned()
  }

  /// Updates the per-frame receive idle timeout.
  #[inline]
  pub fn set_idle_timeout(&mut self, idle_timeout: Option<Duration>) {
    self.inner.set_idle_timeout(idle_timeout);
  }

  /// Reads the next complete frame from the transport.
  ///
  /// # Errors
  ///
  /// Returns protocol framing, timeout, cancellation or transport errors.
  #[inline]
  pub async fn read_frame(&mut self) -> Result<Option<Frame<'_>>>
  where
    S: AsyncReadable,
  {
    Ok(self.inner.read_frame().await?)
  }

  /// Reads the next complete frame, draining already-buffered bytes first.
  ///
  /// # Errors
  ///
  /// Returns protocol framing, timeout, cancellation or transport errors.
  #[inline]
  pub async fn read_frame_ready(&mut self) -> Result<Option<Frame<'_>>> {
    Ok(self.inner.read_frame_ready().await?)
  }

  /// Reads one untagged 4-byte length-prefixed startup or negotiation packet.
  ///
  /// # Errors
  ///
  /// Returns frame size, unexpected EOF or transport errors.
  #[inline]
  pub async fn read_len_packet(
    &mut self,
    min_total: usize,
    max_total: usize,
  ) -> Result<LenPacket<'_>> {
    Ok(self.inner.read_len_packet(min_total, max_total).await?)
  }

  /// Reads exactly `cnt` bytes and borrows them until the next read.
  ///
  /// # Errors
  ///
  /// Returns unexpected EOF, timeout, cancellation or transport errors.
  #[inline]
  pub async fn read_slice(&mut self, cnt: usize) -> Result<&[u8]> {
    Ok(self.inner.read_slice(cnt).await?)
  }

  /// Waits until a read would make progress without consuming a byte.
  ///
  /// # Errors
  ///
  /// Returns cancellation, idle timeout or transport readiness errors.
  #[inline]
  pub async fn wait_readable(&mut self) -> Result<()>
  where
    S: AsyncReadable,
  {
    Ok(self.inner.wait_readable().await?)
  }

  /// Appends one outbound frame to the write staging buffer without flushing.
  ///
  /// # Errors
  ///
  /// Returns [`Error::FrameTooLarge`](crate::Error::FrameTooLarge) or
  /// [`Error::Cancelled`](crate::Error::Cancelled).
  #[inline]
  pub fn push_frame(&mut self, tag: u8, body: &[u8]) -> Result<()> {
    Ok(self.inner.push_frame(tag, body)?)
  }

  /// Appends one outbound frame and flushes if `flush_threshold` is reached.
  ///
  /// # Errors
  ///
  /// Returns framing or write errors.
  #[inline]
  pub async fn write_frame(&mut self, tag: u8, body: &[u8]) -> Result<()> {
    Ok(self.inner.write_frame(tag, body).await?)
  }

  /// Writes raw bytes through the outbound staging path.
  ///
  /// # Errors
  ///
  /// Returns cancellation or transport write errors.
  #[inline]
  pub async fn write_raw(&mut self, raw: &[u8]) -> Result<()> {
    Ok(self.inner.write_raw(raw).await?)
  }

  /// Flushes every queued outbound frame segment.
  ///
  /// # Errors
  ///
  /// Returns cancellation or transport write errors.
  #[inline]
  pub async fn flush(&mut self) -> Result<()> {
    Ok(self.inner.flush().await?)
  }

  /// Grants direct write access to at least `need` bytes at the outbound tail.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Cancelled`](crate::Error::Cancelled) if poisoned.
  #[inline]
  pub fn with_tail<R>(&mut self, need: usize, encode: impl FnOnce(&mut RecvBuf) -> R) -> Result<R> {
    Ok(self.inner.with_tail(need, encode)?)
  }

  /// Flushes pending outbound data and shuts down the underlying write half.
  ///
  /// # Errors
  ///
  /// Forwards flush or shutdown errors.
  #[inline]
  pub async fn shutdown(&mut self) -> Result<()> {
    Ok(self.inner.shutdown().await?)
  }

  /// Whether the underlying transport exposes a zero-copy managed read window.
  #[inline]
  #[must_use]
  pub fn supports_managed_read(&self) -> bool {
    self.inner.supports_managed_read()
  }

  /// Waits until a complete frame is available in the managed or pooled window.
  ///
  /// # Errors
  ///
  /// Returns framing, timeout, cancellation or transport errors.
  #[inline]
  pub async fn wait_buffered_frame(&mut self) -> Result<bool> {
    Ok(self.inner.wait_buffered_frame().await?)
  }

  /// Peeks the tag byte of the next complete buffered frame without consuming it.
  #[inline]
  #[must_use]
  pub fn peek_buffered_tag(&self) -> Option<u8> {
    self.inner.peek_buffered_tag()
  }

  /// Whether at least one complete frame is already buffered without waiting.
  ///
  /// # Errors
  ///
  /// Returns framing errors if the buffered header is invalid.
  #[inline]
  pub fn has_complete_buffered_frame(&self) -> Result<bool> {
    Ok(self.inner.has_complete_buffered_frame()?)
  }

  /// Tries to decode the next buffered frame without triggering socket I/O.
  ///
  /// # Errors
  ///
  /// Returns framing errors if the buffered header is invalid.
  #[inline]
  pub fn try_read_buffered_frame(&mut self) -> Result<Option<Frame<'_>>> {
    Ok(self.inner.try_read_buffered_frame()?)
  }
}

impl<C: FrameCodec> FramedStream<IoStream<PlatDriver>, C> {
  /// Dehydrates an idle channel into its TCP handle, parked TLS state and config.
  ///
  /// # Errors
  ///
  /// Returns [`Error::IdleWouldBlock`](crate::Error::IdleWouldBlock) when
  /// bytes remain buffered or poisoned, and [`Error::NotTcp`](crate::Error::NotTcp)
  /// for local sockets.
  #[inline]
  pub fn into_idle(self) -> Result<IdleFramed> {
    let idle = self.inner.into_idle()?;
    Ok(IdleFramed {
      io: idle.io,
      tls: from_hio_idle_tls(idle.tls),
      pool: idle.pool,
      cfg: idle.cfg,
    })
  }

  /// Rebuilds an active channel from a dehydrated one.
  #[inline]
  #[must_use]
  pub fn from_idle(idle: IdleFramed) -> Self {
    Self::from_idle_prefixed(idle, &[])
  }

  /// Rebuilds an active channel and treats `prefix` as already received.
  #[inline]
  #[must_use]
  pub fn from_idle_prefixed(idle: IdleFramed, prefix: &[u8]) -> Self {
    let hio_idle = HioIdleFramed {
      io: idle.io,
      tls: to_hio_idle_tls(idle.tls),
      pool: idle.pool,
      cfg: idle.cfg,
    };
    Self {
      inner: HioFramedStream::from_idle_prefixed(hio_idle, prefix),
    }
  }
}

impl<S: AsyncReadRent + AsyncWriteRentVec + ManagedFrameRead, C: FrameCodec> fmt::Debug
  for FramedStream<S, C>
{
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("FramedStream")
      .field("buffered_in", &self.buffered_in())
      .field("pending_out", &self.pending_out())
      .finish_non_exhaustive()
  }
}
