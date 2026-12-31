#![cfg(target_os = "linux")]

//! Linux kernel TLS offload for a connected stream.
//!
//! After the handshake has produced traffic keys, a caller can hand them to the
//! kernel and drop every userspace crypto structure: `TLS_TX` and `TLS_RX` move
//! record protection into the socket, so the stream keeps reading and writing
//! plaintext while the kernel owns the AEAD state.
//!
//! The kernel ABI is mirrored byte for byte from `linux/tls.h` and pinned with
//! compile-time size, alignment and offset checks. Every key-bearing value owns
//! its secret bytes and wipes them on drop, because a traffic key that stays
//! readable on the stack after the call defeats the point of the offload.

use std::{
  ffi::c_void,
  fmt::{Debug, Formatter, Result as FmtResult},
  mem::{MaybeUninit, offset_of, size_of, zeroed},
  os::fd::RawFd,
  ptr::{from_ref, read_unaligned, write_volatile},
  sync::{
    OnceLock,
    atomic::{Ordering, compiler_fence},
  },
};

use hio_posix::{
  cmsg::CtrlLen,
  err::{last_os_err, retry_eintr_size},
};
use hio_trait::{
  ErrorKind, IoError, IoResult, KtlsCipher, KtlsKey, KtlsVersion, assert_align, assert_size,
};
use libc::{
  AF_INET, CMSG_DATA, CMSG_FIRSTHDR, CMSG_NXTHDR, ENOTCONN, MSG_CTRUNC, MSG_DONTWAIT, MSG_PEEK,
  SOCK_CLOEXEC, SOCK_STREAM, SOL_TCP, c_int, close, cmsghdr, iovec, msghdr, recvmsg, setsockopt,
  socket, socklen_t,
};

/// Socket option level that carries the TLS record crypto information.
pub const SOL_TLS: c_int = libc::SOL_TLS;
/// TCP socket option that attaches a protocol upper layer.
pub const TCP_ULP: c_int = libc::TCP_ULP;
/// `setsockopt` name that installs the transmit record keys.
pub const TLS_TX: c_int = 1;
/// `setsockopt` name that installs the receive record keys.
pub const TLS_RX: c_int = 2;
/// `setsockopt` name that enables zerocopy transmit records (Linux 5.19+).
///
/// This is the kernel ABI name. The option is set-only: the kernel offers no
/// readback, and once zerocopy records are enabled the socket keeps that
/// contract, so this crate only ever writes it as a best-effort hint.
pub const TLS_TX_ZEROCOPY: c_int = 3;
/// `setsockopt` name that tells the kernel receive records are not padded
/// (Linux 6.0+).
pub const TLS_RX_EXPECT_NO_PAD: c_int = 4;
/// Protocol version code of TLS 1.2.
pub const TLS_1_2_VERSION: u16 = 0x0303;
/// Protocol version code of TLS 1.3.
pub const TLS_1_3_VERSION: u16 = 0x0304;
/// Cipher code of AES-128-GCM.
pub const TLS_CIPHER_AES_GCM_128: u16 = 51;
/// Cipher code of AES-256-GCM.
pub const TLS_CIPHER_AES_GCM_256: u16 = 52;
/// Cipher code of ChaCha20-Poly1305.
pub const TLS_CIPHER_CHACHA20_POLY1305: u16 = 54;
/// Control message type attached by kTLS to non-data records (`<linux/tls.h>`).
pub const TLS_GET_RECORD_TYPE: c_int = 2;
/// TLS alert record content type.
const TLS_RECORD_ALERT: u8 = 21;
/// TLS `close_notify` alert description code.
const ALERT_CLOSE_NOTIFY: u8 = 0;

// The numeric values above must match `linux/tls.h`; `libc` exports only the
// two socket-option names, which are pinned here against their kernel values.
const _: () = assert!(SOL_TLS == 282 && TCP_ULP == 31);

/// Upper-layer protocol name that owns the TLS record format.
const ULP_NAME: &[u8; 4] = b"tls\0";

/// Cached answer of one kernel probe, so a process pays for it at most once.
static KERNEL_TLS: OnceLock<bool> = OnceLock::new();

/// Reports whether the kernel can protect records for this process.
///
/// The first call opens a throwaway TCP socket, attaches the `tls` upper layer
/// to it and closes it again. Attaching the layer loads the module and then
/// fails `tls_init()` with `ENOTCONN` because the socket is not connected; that
/// error still proves the module is available. A kernel without the module
/// reports `ENOENT` or another rejection. The answer is cached per process,
/// because whether the kernel loaded the `tls` module is not thread-local.
pub fn probe_kernel_tls() -> bool {
  *KERNEL_TLS.get_or_init(probe_once)
}

/// Attaches the `tls` upper layer to a socket that is closed immediately.
///
/// The socket is not connected, so a kernel that has the module loads it and
/// then fails `tls_init()` with `ENOTCONN`; that failure still counts as
/// support. Every other error, including the `ENOENT` of a missing module,
/// reports the offload as unavailable.
fn probe_once() -> bool {
  // SAFETY: the call only reads its argument list and returns a fresh
  // descriptor or -1; a failed call leaves no resource behind.
  let fd = unsafe { socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0) };
  if fd < 0 {
    return false;
  }
  // SAFETY: `fd` is a live stream socket owned by this call, `ULP_NAME` points
  // to four initialized bytes that outlive the call, and the kernel only
  // reads them.
  let rc = unsafe {
    setsockopt(
      fd,
      SOL_TCP,
      TCP_ULP,
      ULP_NAME.as_ptr().cast::<c_void>(),
      ULP_NAME.len() as socklen_t,
    )
  };
  let supported = rc == 0 || last_os_err().raw_os_error() == Some(ENOTCONN);
  // SAFETY: `fd` was returned by `socket` above and is closed exactly once.
  unsafe { close(fd) };
  supported
}

/// AES-128-GCM record key length.
const AES_128_KEY_LEN: usize = 16;
/// AES-256-GCM record key length.
const AES_256_KEY_LEN: usize = 32;
/// AES-GCM initialization vector length.
const AES_GCM_IV_LEN: usize = 8;
/// AES-GCM salt length.
const AES_SALT_LEN: usize = 4;
/// ChaCha20-Poly1305 record key length.
const CHACHA_KEY_LEN: usize = 32;
/// ChaCha20-Poly1305 nonce length.
const CHACHA_IV_LEN: usize = 12;
/// Text printed in place of every secret byte during formatting.
const REDACTED: &str = "[redacted]";

/// Version and cipher selector every crypto-info structure starts with.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TlsCryptoInfo {
  /// Protocol version code, one of `TLS_1_2_VERSION` or `TLS_1_3_VERSION`.
  pub version: u16,
  /// Cipher code, one of the `TLS_CIPHER_*` values.
  pub cipher_type: u16,
}

assert_size!(TlsCryptoInfo, 4);
assert_align!(TlsCryptoInfo, 2);
const _: () = assert!(offset_of!(TlsCryptoInfo, cipher_type) == 2);

/// AES-128-GCM record keys for TLS 1.2 and TLS 1.3.
#[repr(C)]
pub struct Tls12CryptoInfoAesGcm128 {
  /// Version and cipher selector.
  pub info: TlsCryptoInfo,
  /// Initialization vector the initial sequence number is mixed into.
  pub iv: [u8; 8],
  /// Secret record key.
  pub key: [u8; 16],
  /// Per-direction salt prefixed to the nonce.
  pub salt: [u8; 4],
  /// Initial record sequence number, big-endian.
  pub rec_seq: [u8; 8],
}

assert_size!(Tls12CryptoInfoAesGcm128, 40);
assert_align!(Tls12CryptoInfoAesGcm128, 2);
const _: () = assert!(offset_of!(Tls12CryptoInfoAesGcm128, iv) == 4);
const _: () = assert!(offset_of!(Tls12CryptoInfoAesGcm128, key) == 12);
const _: () = assert!(offset_of!(Tls12CryptoInfoAesGcm128, salt) == 28);
const _: () = assert!(offset_of!(Tls12CryptoInfoAesGcm128, rec_seq) == 32);

/// AES-256-GCM record keys for TLS 1.2 and TLS 1.3.
#[repr(C)]
pub struct Tls12CryptoInfoAesGcm256 {
  /// Version and cipher selector.
  pub info: TlsCryptoInfo,
  /// Initialization vector the initial sequence number is mixed into.
  pub iv: [u8; 8],
  /// Secret record key.
  pub key: [u8; 32],
  /// Per-direction salt prefixed to the nonce.
  pub salt: [u8; 4],
  /// Initial record sequence number, big-endian.
  pub rec_seq: [u8; 8],
}

assert_size!(Tls12CryptoInfoAesGcm256, 56);
assert_align!(Tls12CryptoInfoAesGcm256, 2);
const _: () = assert!(offset_of!(Tls12CryptoInfoAesGcm256, iv) == 4);
const _: () = assert!(offset_of!(Tls12CryptoInfoAesGcm256, key) == 12);
const _: () = assert!(offset_of!(Tls12CryptoInfoAesGcm256, salt) == 44);
const _: () = assert!(offset_of!(Tls12CryptoInfoAesGcm256, rec_seq) == 48);

/// ChaCha20-Poly1305 record keys for TLS 1.2 and TLS 1.3.
#[repr(C)]
pub struct Tls12CryptoInfoChacha20Poly1305 {
  /// Version and cipher selector.
  pub info: TlsCryptoInfo,
  /// Full 12-byte nonce the sequence number is mixed into.
  pub iv: [u8; 12],
  /// Secret record key.
  pub key: [u8; 32],
  /// Salt the suite does not use; present so the layout matches the kernel.
  pub salt: [u8; 0],
  /// Initial record sequence number, big-endian.
  pub rec_seq: [u8; 8],
}

assert_size!(Tls12CryptoInfoChacha20Poly1305, 56);
assert_align!(Tls12CryptoInfoChacha20Poly1305, 2);
const _: () = assert!(offset_of!(Tls12CryptoInfoChacha20Poly1305, iv) == 4);
const _: () = assert!(offset_of!(Tls12CryptoInfoChacha20Poly1305, key) == 16);
const _: () = assert!(offset_of!(Tls12CryptoInfoChacha20Poly1305, salt) == 48);
const _: () = assert!(offset_of!(Tls12CryptoInfoChacha20Poly1305, rec_seq) == 48);

/// Wipes every byte of a secret buffer with a volatile store.
///
/// A plain assignment may be elided once the storage is about to be released,
/// which would leave the key readable on the stack; a volatile store is never
/// removed by the optimizer.
#[inline]
fn wipe(buf: &mut [u8]) {
  for slot in buf {
    // SAFETY: `slot` points into a live buffer that outlives this call, and a
    // volatile store of a `u8` is valid for every bit pattern.
    unsafe { write_volatile(slot, 0) };
  }
}

/// Generates the redacting `Debug` view and the wiping `Drop` of one
/// record-crypto structure.
macro_rules! impl_crypto_info {
  ($ty:ident) => {
    /// Debug view that names the key shape while hiding the secret bytes.
    impl Debug for $ty {
      fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        f.debug_struct(stringify!($ty))
          .field("info", &self.info)
          .field("iv", &REDACTED)
          .field("key", &REDACTED)
          .field("salt", &REDACTED)
          .field("rec_seq", &REDACTED)
          .finish()
      }
    }

    /// Clears key material before the storage is released.
    impl Drop for $ty {
      fn drop(&mut self) {
        wipe(&mut self.iv);
        wipe(&mut self.key);
        wipe(&mut self.salt);
        wipe(&mut self.rec_seq);
        compiler_fence(Ordering::SeqCst);
      }
    }
  };
}

impl_crypto_info!(Tls12CryptoInfoAesGcm128);
impl_crypto_info!(Tls12CryptoInfoAesGcm256);
impl_crypto_info!(Tls12CryptoInfoChacha20Poly1305);

/// Marker for a record-crypto layout the kernel may read as one whole value.
///
/// # Safety
///
/// An implementor must be `#[repr(C)]` and contain no uninitialized padding
/// bytes, so that handing a reference to `setsockopt` exposes only initialized
/// memory.
unsafe trait CryptoInfoOpt {}

// SAFETY: each structure is `#[repr(C)]` with fields laid out back to back and
// no interior padding, as pinned by the size and offset assertions above.
unsafe impl CryptoInfoOpt for Tls12CryptoInfoAesGcm128 {}
// SAFETY: same invariant as above.
unsafe impl CryptoInfoOpt for Tls12CryptoInfoAesGcm256 {}
// SAFETY: same invariant as above.
unsafe impl CryptoInfoOpt for Tls12CryptoInfoChacha20Poly1305 {}

/// Builds an `InvalidInput` error.
#[inline]
fn invalid() -> IoError {
  IoError::new(ErrorKind::InvalidInput)
}

/// Kernel protocol version code of `version`.
#[inline]
const fn version_code(version: KtlsVersion) -> u16 {
  match version {
    KtlsVersion::Tls12 => TLS_1_2_VERSION,
    KtlsVersion::Tls13 => TLS_1_3_VERSION,
  }
}

/// Kernel cipher code of `cipher`.
#[inline]
const fn cipher_code(cipher: KtlsCipher) -> u16 {
  match cipher {
    KtlsCipher::Aes128Gcm => TLS_CIPHER_AES_GCM_128,
    KtlsCipher::Aes256Gcm => TLS_CIPHER_AES_GCM_256,
    KtlsCipher::Chacha20Poly1305 => TLS_CIPHER_CHACHA20_POLY1305,
  }
}

/// Wraps one `setsockopt` call whose payload is a byte slice.
fn set_sock_opt_buf(fd: RawFd, level: c_int, opt: c_int, val: &[u8]) -> IoResult<()> {
  // SAFETY: `val` points to initialized read-only bytes that stay alive for the
  // duration of the call and are only read by the kernel; Linux validates `fd`
  // inside the kernel (`EBADF`/`ENOTSOCK`) without touching memory, so a stale
  // descriptor cannot cause undefined behavior.
  let rc = unsafe {
    setsockopt(
      fd,
      level,
      opt,
      val.as_ptr().cast::<c_void>(),
      val.len() as socklen_t,
    )
  };
  if rc == 0 { Ok(()) } else { Err(last_os_err()) }
}

/// Enables one advisory TLS socket option, ignoring kernels that lack it.
///
/// Both offload hints are optional: a kernel older than the option rejects it
/// with `ENOPROTOOPT`, `EINVAL` or `EOPNOTSUPP`, which must never fail an
/// install whose record keys are already in place.
fn tune_dir(fd: RawFd, opt: c_int) {
  let one: c_int = 1;
  // SAFETY: `one` is a live initialized `c_int` read only by the kernel for
  // the duration of the call, and Linux validates `fd` inside the kernel
  // without touching memory, so a stale descriptor cannot cause undefined
  // behavior.
  // A kernel older than the option rejects it; the record keys are already in
  // place, so every rejection is equally non-fatal for this hint.
  let _ = unsafe {
    setsockopt(
      fd,
      SOL_TLS,
      opt,
      from_ref(&one).cast::<c_void>(),
      size_of::<c_int>() as socklen_t,
    )
  };
}

/// Wraps one `setsockopt` call whose payload is a whole record-crypto value.
fn set_sock_opt_info<T: CryptoInfoOpt>(fd: RawFd, dir: c_int, info: &T) -> IoResult<()> {
  // SAFETY: `CryptoInfoOpt` guarantees a `#[repr(C)]` value without padding, so
  // the reference points to `size_of::<T>()` initialized read-only bytes for the
  // whole call and the kernel only reads them; Linux validates `fd` inside the
  // kernel (`EBADF`/`ENOTSOCK`) without touching memory.
  let rc = unsafe {
    setsockopt(
      fd,
      SOL_TLS,
      dir,
      from_ref(info).cast::<c_void>(),
      size_of::<T>() as socklen_t,
    )
  };
  if rc == 0 { Ok(()) } else { Err(last_os_err()) }
}

/// Installs one direction of `key` on `fd`.
///
/// The payload is built directly in a single stack slot and handed to the
/// kernel before its `Drop` wipes that slot, so the secret bytes never touch an
/// intermediate copy that outlives the call un-wiped.
fn apply_dir(fd: RawFd, dir: c_int, key: &KtlsKey) -> IoResult<()> {
  let info = TlsCryptoInfo {
    version: version_code(key.version),
    cipher_type: cipher_code(key.cipher),
  };
  let rec_seq = key.seq.to_be_bytes();
  match key.cipher {
    KtlsCipher::Aes128Gcm => {
      let mut cfg = Tls12CryptoInfoAesGcm128 {
        info,
        iv: [0; AES_GCM_IV_LEN],
        key: [0; AES_128_KEY_LEN],
        salt: [0; AES_SALT_LEN],
        rec_seq,
      };
      cfg.iv.copy_from_slice(key.iv_slice());
      cfg.key.copy_from_slice(key.key_slice());
      cfg.salt.copy_from_slice(&key.salt);
      set_sock_opt_info(fd, dir, &cfg)
    }
    KtlsCipher::Aes256Gcm => {
      let mut cfg = Tls12CryptoInfoAesGcm256 {
        info,
        iv: [0; AES_GCM_IV_LEN],
        key: [0; AES_256_KEY_LEN],
        salt: [0; AES_SALT_LEN],
        rec_seq,
      };
      cfg.iv.copy_from_slice(key.iv_slice());
      cfg.key.copy_from_slice(key.key_slice());
      cfg.salt.copy_from_slice(&key.salt);
      set_sock_opt_info(fd, dir, &cfg)
    }
    KtlsCipher::Chacha20Poly1305 => {
      let mut cfg = Tls12CryptoInfoChacha20Poly1305 {
        info,
        iv: [0; CHACHA_IV_LEN],
        key: [0; CHACHA_KEY_LEN],
        salt: [],
        rec_seq,
      };
      cfg.iv.copy_from_slice(key.iv_slice());
      cfg.key.copy_from_slice(key.key_slice());
      set_sock_opt_info(fd, dir, &cfg)
    }
  }
}

/// Installs `tx` and `rx` record keys on a connected stream handle.
///
/// The datagram guard lives here so every backend reports the same
/// `Unsupported` kind for a handle that cannot carry TLS records; the
/// stale-descriptor guard stays inside [`install_ktls_key`], which both this
/// entry point and direct callers reach.
pub fn install_ktls_stream(fd: RawFd, is_stream: bool, tx: &KtlsKey, rx: &KtlsKey) -> IoResult<()> {
  if !is_stream {
    return Err(IoError::new(ErrorKind::Unsupported));
  }
  install_ktls_key(fd, tx, rx)
}

/// Installs `tx` and `rx` record keys on `fd` with the kernel TLS offload.
///
/// A kernel without the offload reports its own error unchanged, which lets a
/// caller stay on the userspace crypto path.
pub fn install_ktls_key(fd: RawFd, tx: &KtlsKey, rx: &KtlsKey) -> IoResult<()> {
  if fd < 0 {
    return Err(invalid());
  }
  set_sock_opt_buf(fd, SOL_TCP, TCP_ULP, ULP_NAME)?;
  apply_dir(fd, TLS_TX, tx)?;
  apply_dir(fd, TLS_RX, rx)?;
  // Both hints are best-effort and run only after every record key landed.
  tune_dir(fd, TLS_TX_ZEROCOPY);
  tune_dir(fd, TLS_RX_EXPECT_NO_PAD);
  Ok(())
}

/// Checks whether a kTLS socket's next pending non-data record is a 2-byte TLS
/// `close_notify` alert, and drains it when so.
///
/// Stage 1 uses `MSG_DONTWAIT | MSG_PEEK` so handshake records such as
/// `NewSessionTicket` (`22`) or fatal alerts remain untouched (`false`). Only
/// after verifying `SOL_TLS` / `TLS_GET_RECORD_TYPE == 21` and a 2-byte
/// `close_notify` payload does Stage 2 consume the alert with `MSG_DONTWAIT` so
/// level-triggered pollers do not spin on the socket.
pub fn consume_ktls_close_notify(fd: RawFd) -> bool {
  #[repr(C)]
  union CmsgAlign {
    _hdr: cmsghdr,
    buf: [u8; 64],
  }

  if fd < 0 {
    return false;
  }

  let mut cmsg_buf = MaybeUninit::<CmsgAlign>::uninit();
  let cmsg_ptr = cmsg_buf.as_mut_ptr().cast::<c_void>();
  let cmsg_len = size_of::<CmsgAlign>();

  // Stage 1: PEEK with a dedicated stack buffer/iovec so later inspection of
  // `payload` cannot invalidate any `iov_base` provenance used in Stage 2.
  let is_close_notify = {
    let mut payload = [0u8; 4];
    let mut iov = iovec {
      iov_base: payload.as_mut_ptr().cast::<c_void>(),
      iov_len: payload.len(),
    };
    // SAFETY: `msghdr` is an all-fields-valid FFI POD struct zero-initialized to
    // cover private platform padding fields before populating iov/cmsg spans.
    let mut msg: msghdr = unsafe { zeroed() };
    msg.msg_iov = &raw mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = cmsg_ptr;
    msg.msg_controllen = CtrlLen::from_usize(cmsg_len);
    let Ok(n) = retry_eintr_size(|| {
      // SAFETY: `fd` is a connected socket descriptor and `msg` points to valid stack buffers.
      unsafe { recvmsg(fd, &raw mut msg, MSG_DONTWAIT | MSG_PEEK) }
    }) else {
      return false;
    };
    if (msg.msg_flags & MSG_CTRUNC) != 0 {
      return false;
    }
    let mut rec_type = None;
    // SAFETY: `recvmsg` initialized control headers up to `msg_controllen` inside aligned `cmsg_buf`.
    let mut hdr = unsafe { CMSG_FIRSTHDR(&raw const msg) };
    while !hdr.is_null() {
      // SAFETY: `hdr` lies inside `msg_control` and is aligned for `cmsghdr`.
      let h = unsafe { &*hdr };
      if h.cmsg_level == SOL_TLS && h.cmsg_type == TLS_GET_RECORD_TYPE {
        // SAFETY: `CMSG_DATA(hdr)` points inside `msg_control` when `cmsg_len` covers at least one byte past header.
        let data = unsafe { CMSG_DATA(hdr) };
        let hdr_len = CtrlLen::to_usize(h.cmsg_len);
        // SAFETY: `data` and `hdr` lie within the same `cmsg_buf` object.
        let data_off = unsafe { data.offset_from(hdr.cast::<u8>()) };
        if data_off >= 0 && (data_off as usize) < hdr_len {
          // SAFETY: `hdr_len > data_off`, so at least one payload byte is initialized at `data`.
          rec_type = Some(unsafe { read_unaligned(data) });
        }
        break;
      }
      // SAFETY: `hdr` and `msg` remain valid across `CMSG_NXTHDR`.
      hdr = unsafe { CMSG_NXTHDR(&raw const msg, hdr) };
    }
    n == 2
      && rec_type == Some(TLS_RECORD_ALERT)
      && payload[1] == ALERT_CLOSE_NOTIFY
      && (payload[0] == 1 || payload[0] == 2)
  };

  if !is_close_notify {
    return false;
  }

  // Stage 2: Drain the confirmed 2-byte `close_notify` with a fresh stack
  // buffer/iovec so pointer provenance stays isolated from Stage 1.
  let mut drain_payload = [0u8; 4];
  let mut drain_iov = iovec {
    iov_base: drain_payload.as_mut_ptr().cast::<c_void>(),
    iov_len: drain_payload.len(),
  };
  // SAFETY: `msghdr` is an all-fields-valid FFI POD struct zero-initialized
  // before populating the drain iovec and control buffer spans.
  let mut drain_msg: msghdr = unsafe { zeroed() };
  drain_msg.msg_iov = &raw mut drain_iov;
  drain_msg.msg_iovlen = 1;
  drain_msg.msg_control = cmsg_ptr;
  drain_msg.msg_controllen = CtrlLen::from_usize(cmsg_len);
  let _ = retry_eintr_size(|| {
    // SAFETY: `fd` and `drain_msg` remain valid for draining the peeked control alert.
    unsafe { recvmsg(fd, &raw mut drain_msg, MSG_DONTWAIT) }
  });
  true
}
