//! Byte-stream contract: TCP operations, socket bridging and kernel TLS.
//!
//! This module owns every stream operation a runtime has to expose: binding,
//! listening, accepting into an unbound handle, connecting with an optional
//! first payload, reading and writing through a handle, and a half-close.
//! Opening a handle stays in [`NetDriver`], so one contract serves a plain TCP
//! stack, a TLS stack and an in-process mock.
//!
//! The two helper traits keep protocol packages independent of one another.
//! [`AsDriverSock`] reaches a driver from a socket wrapper without naming the
//! wrapper type, and [`AsKtlsFd`] offers the optional kernel TLS offload without
//! a platform gate: a backend that cannot offload keeps the default, which
//! reports the feature as unsupported.

use alloc::rc::Rc;
use core::{
  fmt::{Debug, Formatter, Result as FmtResult},
  future::Future,
  net::SocketAddr,
  ptr,
  sync::atomic::{Ordering, compiler_fence},
};

use crate::{
  BufResult, ErrorKind, IoBuf, IoBufMut, IoError, IoResult, IoVecBuf, IoVecBufMut, NetDriver,
  Shutdown,
};

/// Stream operations layered on top of [`NetDriver`].
///
/// Every asynchronous method returns a bare future: the contract deliberately
/// adds no `Send` bound, so a driver that belongs to one core thread can own the
/// completion state. A path that needs a multi-thread executor composes with
/// `spawn_local` style scheduling instead of a stricter trait bound.
pub trait TcpDriver: NetDriver {
  /// Binds `sock` to `addr`.
  fn tcp_bind(&self, sock: &Self::Sock, addr: SocketAddr) -> IoResult<()>;

  /// Starts listening on a bound `sock` with the given connection backlog.
  fn tcp_listen(&self, sock: &Self::Sock, backlog: i32) -> IoResult<()>;

  /// Local address of `sock`.
  fn tcp_local_addr(&self, sock: &Self::Sock) -> IoResult<SocketAddr>;

  /// Peer address of a connected `sock`.
  fn tcp_peer_addr(&self, sock: &Self::Sock) -> IoResult<SocketAddr>;

  /// Selects whether Nagle's algorithm is disabled on `sock`.
  fn tcp_set_nodelay(&self, sock: &Self::Sock, nodelay: bool) -> IoResult<()>;

  /// Waits for one incoming connection on `listener`.
  ///
  /// The accepted handle is still unregistered, so the caller adopts it on the
  /// owning core through [`NetDriver::sock_adopt`]. The peer address comes back
  /// beside it because the handle may be adopted on another thread, where the
  /// kernel address lookup would no longer be cheap.
  fn tcp_accept_unbound<'a>(
    &'a self,
    listener: &'a Self::Sock,
  ) -> impl Future<Output = IoResult<(Self::UnboundSock, SocketAddr)>> + use<'a, Self>;

  /// Connects a previously bound or freshly opened `sock` to `addr`.
  fn tcp_connect<'a>(
    &'a self,
    sock: &'a Self::Sock,
    addr: SocketAddr,
  ) -> impl Future<Output = IoResult<()>> + use<'a, Self>;

  /// Connects `sock` and sends `buf` as the first payload.
  ///
  /// A stack that can carry the payload inside the handshake avoids one wake-up
  /// per connection; a stack that cannot sends it right after the connect
  /// completes. Either way the whole buffer is submitted and handed back.
  fn tcp_connect_with<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    addr: SocketAddr,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, Self, B>;

  /// Receives into `buf`, returning how many bytes arrived.
  fn tcp_recv<'a, B: IoBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, Self, B>;

  /// Receives into a buffer taken from the driver pool.
  ///
  /// The pooled buffer is returned directly instead of a byte count, which
  /// keeps a receive path allocation free when the pool already owns storage.
  fn tcp_recv_managed<'a>(
    &'a self,
    sock: &'a Self::Sock,
    pool: &'a Self::BufPool,
  ) -> impl Future<Output = IoResult<Self::ManagedBuf>> + use<'a, Self>;

  /// Receives a scatter/gather vector of buffers.
  fn tcp_recv_vec<'a, B: IoVecBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, Self, B>;

  /// Sends `buf`.
  fn tcp_send<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, Self, B>;

  /// Sends `buf` with kernel zero-copy transmission where available.
  ///
  /// A backend without zero-copy may fall back to the regular send path; the
  /// completion therefore reports the bytes handed to the kernel rather than
  /// promising that the buffer was never copied.
  fn tcp_send_zc<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, Self, B>;

  /// Sends a scatter/gather vector of buffers.
  fn tcp_send_vec<'a, B: IoVecBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, Self, B>;

  /// Half-closes or fully closes `sock`.
  fn tcp_shutdown<'a>(
    &'a self,
    sock: &'a Self::Sock,
    how: Shutdown,
  ) -> impl Future<Output = IoResult<()>> + use<'a, Self>;

  /// Waits until `sock` is readable or reached end of stream.
  ///
  /// The wait never consumes a byte, so a caller may keep buffered payload and
  /// only ask when its own buffer runs dry. A backend that cannot observe
  /// readiness reports [`ErrorKind::Unsupported`].
  #[inline]
  fn tcp_readable<'a>(
    &'a self,
    sock: &'a Self::Sock,
  ) -> impl Future<Output = IoResult<()>> + use<'a, Self> {
    let _ = sock;
    async move { Err(IoError::new(ErrorKind::Unsupported)) }
  }
}

/// Bridge from a socket wrapper to the driver that owns it.
///
/// A protocol layer stores a handle beside its driver, but a generic helper only
/// sees the wrapper. This trait hands out both halves, so a helper such as a
/// zero-copy file sender can be written against `D`, `F` and `S` with no
/// knowledge of the concrete wrapper.
pub trait AsDriverSock<D: NetDriver> {
  /// Driver that owns the wrapped handle.
  fn driver(&self) -> &Rc<D>;

  /// Wrapped socket handle.
  fn driver_sock(&self) -> &D::Sock;
}

/// TLS version a kernel offload key was derived for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum KtlsVersion {
  /// TLS 1.2.
  Tls12,
  /// TLS 1.3.
  Tls13,
}

/// Record cipher a kernel offload key was derived for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum KtlsCipher {
  /// AES-128 in Galois/counter mode.
  Aes128Gcm,
  /// AES-256 in Galois/counter mode.
  Aes256Gcm,
  /// ChaCha20 with Poly1305.
  Chacha20Poly1305,
}

impl KtlsCipher {
  /// Record key length the cipher requires.
  #[inline]
  pub const fn key_len(self) -> usize {
    match self {
      Self::Aes128Gcm => 16,
      Self::Aes256Gcm | Self::Chacha20Poly1305 => 32,
    }
  }

  /// Initialization-vector length the cipher requires.
  #[inline]
  pub const fn iv_len(self) -> usize {
    match self {
      Self::Aes128Gcm | Self::Aes256Gcm => 8,
      Self::Chacha20Poly1305 => 12,
    }
  }
}

/// Text printed in place of every secret byte during formatting.
const REDACTED: &str = "[redacted]";

/// Traffic key material handed to a kernel TLS offload.
///
/// The struct owns its secret bytes so a caller can wipe them on drop. It is
/// cloned only when a backend genuinely needs a second copy, because every
/// clone duplicates key material.
#[derive(Clone)]
pub struct KtlsKey {
  /// TLS version the key belongs to.
  pub version: KtlsVersion,
  /// Record cipher the key belongs to.
  pub cipher: KtlsCipher,
  /// Secret key bytes; only the first [`KtlsCipher::key_len`] bytes are live.
  pub key: [u8; 32],
  /// Initialization vector; only the first [`KtlsCipher::iv_len`] bytes are live.
  pub iv: [u8; 12],
  /// Salt mixed into the per-record nonce.
  pub salt: [u8; 4],
  /// Initial record sequence number.
  pub seq: u64,
}

impl PartialEq for KtlsKey {
  /// Compares the live secret prefix without an early exit.
  ///
  /// `key` and `iv` are fixed arrays whose tail is padding, so only the bytes
  /// [`KtlsCipher::key_len`] and [`KtlsCipher::iv_len`] name are compared. The
  /// comparison accumulates every difference instead of returning on the first
  /// mismatch, which keeps the timing independent of where two keys diverge.
  fn eq(&self, other: &Self) -> bool {
    if self.version != other.version || self.cipher != other.cipher || self.seq != other.seq {
      return false;
    }
    let mut diff = 0u8;
    for (left, right) in self.key_slice().iter().zip(other.key_slice()) {
      diff |= left ^ right;
    }
    for (left, right) in self.iv_slice().iter().zip(other.iv_slice()) {
      diff |= left ^ right;
    }
    for (left, right) in self.salt.iter().zip(&other.salt) {
      diff |= left ^ right;
    }
    diff == 0
  }
}

impl Eq for KtlsKey {}

impl KtlsKey {
  /// Live key bytes for the cipher.
  #[inline]
  pub fn key_slice(&self) -> &[u8] {
    &self.key[..self.cipher.key_len()]
  }

  /// Live initialization-vector bytes for the cipher.
  #[inline]
  pub fn iv_slice(&self) -> &[u8] {
    &self.iv[..self.cipher.iv_len()]
  }
}

/// Debug view that names the key shape while hiding the secret bytes.
impl Debug for KtlsKey {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("KtlsKey")
      .field("version", &self.version)
      .field("cipher", &self.cipher)
      .field("seq", &self.seq)
      .field("key", &REDACTED)
      .field("iv", &REDACTED)
      .field("salt", &REDACTED)
      .finish()
  }
}

/// Wipes every byte of a secret buffer with a volatile store.
///
/// A plain assignment may be elided once the storage is about to be released,
/// which would leave the key readable in freed memory; a volatile store is
/// never removed by the optimizer.
#[inline]
fn wipe(buf: &mut [u8]) {
  for slot in buf {
    // SAFETY: `slot` points into a live buffer that outlives this call, and a
    // volatile store of a `u8` is valid for every bit pattern.
    unsafe { ptr::write_volatile(slot, 0) };
  }
}

/// Clears key material before the storage is released.
impl Drop for KtlsKey {
  fn drop(&mut self) {
    wipe(&mut self.key);
    wipe(&mut self.iv);
    wipe(&mut self.salt);
    // Keep the wipe ordered before the allocation returns to the allocator.
    compiler_fence(Ordering::SeqCst);
  }
}

/// Optional kernel TLS offload for a connected stream.
///
/// The default reports the feature as absent, so a backend without offload writes
/// no gate code at all. A backend that can offload overrides these methods and
/// returns the raw descriptor it wants the kernel to install the keys on.
pub trait AsKtlsFd {
  /// Whether this stream can offload TLS records to the kernel.
  ///
  /// A backend that never offloads keeps the default `false`, so a caller can
  /// gate key installation without naming a platform crate.
  #[inline]
  fn ktls_supported(&self) -> bool {
    false
  }

  /// Raw descriptor the kernel would install the keys on, if offload exists.
  #[inline]
  fn ktls_raw_fd(&self) -> Option<i32> {
    None
  }

  /// Installs `tx` and `rx` key material on the underlying descriptor.
  #[inline]
  fn install_ktls(&self, _tx: &KtlsKey, _rx: &KtlsKey) -> IoResult<()> {
    Err(IoError::new(ErrorKind::Unsupported))
  }

  /// Inspects and consumes a kTLS `close_notify` alert after `EIO` on `recv`.
  ///
  /// Backends without kernel TLS always return `false`.
  #[inline]
  fn ktls_consume_close_notify(&self) -> bool {
    false
  }
}

/// Forwards the offload view through a shared reference.
impl<T: AsKtlsFd + ?Sized> AsKtlsFd for &T {
  #[inline]
  fn ktls_supported(&self) -> bool {
    (**self).ktls_supported()
  }

  #[inline]
  fn ktls_raw_fd(&self) -> Option<i32> {
    (**self).ktls_raw_fd()
  }

  #[inline]
  fn install_ktls(&self, tx: &KtlsKey, rx: &KtlsKey) -> IoResult<()> {
    (**self).install_ktls(tx, rx)
  }

  #[inline]
  fn ktls_consume_close_notify(&self) -> bool {
    (**self).ktls_consume_close_notify()
  }
}

/// Forwards the offload view through an exclusive reference.
impl<T: AsKtlsFd + ?Sized> AsKtlsFd for &mut T {
  #[inline]
  fn ktls_supported(&self) -> bool {
    (**self).ktls_supported()
  }

  #[inline]
  fn ktls_raw_fd(&self) -> Option<i32> {
    (**self).ktls_raw_fd()
  }

  #[inline]
  fn install_ktls(&self, tx: &KtlsKey, rx: &KtlsKey) -> IoResult<()> {
    (**self).install_ktls(tx, rx)
  }

  #[inline]
  fn ktls_consume_close_notify(&self) -> bool {
    (**self).ktls_consume_close_notify()
  }
}
