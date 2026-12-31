//! Generic zero-buffer framed transport adapter backed by [`hio_conn::FramedStream`].

use core::{
  fmt,
  ops::{Deref, DerefMut},
};
use std::rc::Rc;

use hio_buf::BufPool;
pub use hio_conn::FrameCodec;
use hio_conn::{
  FrameCfg, FramedStream as HioFramedStream, IdleFramed as HioIdleFramed, IoStream,
  ManagedFrameRead,
};
use hio_tcp::TcpStream;
use hio_trait::{AsyncReadRent, AsyncWriteRentVec};

use crate::{
  error::Result,
  rt::{PlatDriver, try_current_net_core},
  stream::{IdleTls, from_hio_idle_tls, to_hio_idle_tls},
};

/// Dehydrated framed transport preserved across idle parking.
pub struct IdleFramed {
  /// Raw connected TCP socket.
  pub io: TcpStream<PlatDriver>,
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
  inner: HioFramedStream<S, C>,
}

impl<S: AsyncReadRent + AsyncWriteRentVec + ManagedFrameRead, C: FrameCodec> FramedStream<S, C> {
  /// Builds a channel over the current core's shared buffer pool.
  #[inline]
  pub fn new(io: S, cfg: FrameCfg) -> Self {
    let pool = try_current_net_core()
      .map_or_else(|_| Rc::new(BufPool::default()), |core| core.shared_pool());
    Self::with_pool(io, cfg, pool)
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

  /// Unwraps the underlying transport after releasing pooled buffers.
  #[inline]
  pub fn into_inner(self) -> S {
    self.inner.into_inner()
  }
}

impl<S, C: FrameCodec> Deref for FramedStream<S, C> {
  type Target = HioFramedStream<S, C>;

  #[inline]
  fn deref(&self) -> &Self::Target {
    &self.inner
  }
}

impl<S, C: FrameCodec> DerefMut for FramedStream<S, C> {
  #[inline]
  fn deref_mut(&mut self) -> &mut Self::Target {
    &mut self.inner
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

impl<S, C: FrameCodec> fmt::Debug for FramedStream<S, C>
where
  HioFramedStream<S, C>: fmt::Debug,
{
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Debug::fmt(&self.inner, f)
  }
}
