//! Shared POSIX socket address, option and readiness helpers.
//!
//! Linux and Darwin encode a socket address differently: Linux writes the
//! family word and takes the length from the caller, while Darwin prefixes every
//! address with its own length. [`SockAddrBuf`] hides that difference behind one
//! encoder, and the option helpers apply the same portable integer options.

#[cfg(any(feature = "tcp", feature = "udp"))]
use std::mem::align_of;
use std::{
  io::{Error, ErrorKind},
  mem::{MaybeUninit, size_of},
  net::SocketAddr,
  os::fd::RawFd,
  ptr::from_ref,
};

use hio_trait::{Domain, IoError, IoResult, SockCfg, SockType, TXT_FAMILY, TXT_OPT_RANGE};
#[cfg(not(target_os = "linux"))]
use libc::getsockname;
use libc::{
  AF_INET, AF_INET6, FIONBIO, IPPROTO_IP, IPPROTO_IPV6, IPPROTO_TCP, IPV6_V6ONLY, SO_RCVBUF,
  SO_REUSEADDR, SO_REUSEPORT, SO_SNDBUF, TCP_NODELAY, c_int, c_void, getsockopt, ioctl, setsockopt,
  sockaddr, sockaddr_in, sockaddr_in6, sockaddr_storage, socklen_t,
};
#[cfg(any(feature = "tcp", feature = "uds"))]
use libc::{EALREADY, EINPROGRESS, EWOULDBLOCK, SO_ERROR};
#[cfg(target_os = "macos")]
use libc::{IP_DONTFRAG, IPV6_DONTFRAG};
#[cfg(target_os = "linux")]
use libc::{
  IP_MTU_DISCOVER, IP_PMTUDISC_PROBE, IPV6_DONTFRAG, IPV6_MTU_DISCOVER, IPV6_PMTUDISC_PROBE,
};
#[cfg(all(feature = "udp", target_os = "linux"))]
use libc::{IP_PMTUDISC_DO, IPV6_PMTUDISC_DO};
#[cfg(feature = "udp")]
use libc::{IP_RECVTOS, IPV6_RECVTCLASS};
#[cfg(feature = "udp")]
use libc::{IP_TOS, IPV6_TCLASS};

use crate::{
  err::{invalid_input, last_os_err},
  guard::set_cloexec,
};

#[cfg(any(feature = "tcp", feature = "udp"))]
const _: () = assert!(size_of::<sockaddr_storage>() >= size_of::<sockaddr_in>());
#[cfg(any(feature = "tcp", feature = "udp"))]
const _: () = assert!(size_of::<sockaddr_storage>() >= size_of::<sockaddr_in6>());
#[cfg(any(feature = "tcp", feature = "udp"))]
const _: () = assert!(align_of::<sockaddr_storage>() >= align_of::<sockaddr_in>());
#[cfg(any(feature = "tcp", feature = "udp"))]
const _: () = assert!(align_of::<sockaddr_storage>() >= align_of::<sockaddr_in6>());

mod addr;
pub use addr::SockAddrBuf;

/// Looks up one local or peer name of `fd`.
#[cfg(any(feature = "tcp", feature = "udp"))]
pub fn sock_name(
  fd: RawFd,
  lookup: unsafe extern "C" fn(c_int, *mut sockaddr, *mut socklen_t) -> c_int,
) -> IoResult<SocketAddr> {
  let mut sa = SockAddrBuf::uninit();
  // SAFETY: `sa` owns one `sockaddr_storage` and reports that capacity, so the
  // kernel writes at most one address into it and updates the length in place.
  let res = unsafe { lookup(fd, sa.as_mut_ptr(), sa.len_mut()) };
  if res < 0 {
    return Err(last_os_err());
  }
  sa.to_addr()
}

/// Writes one socket option value of type `T`.
///
/// Every fixed-layout option (`c_int`, `linger`, `ip_mreq`, ...) forwards its
/// address and exact length here, so the syscall template lives once.
pub fn set_sock_opt<T>(fd: RawFd, level: c_int, opt: c_int, value: &T) -> IoResult<()> {
  // SAFETY: `value` is a live `T`, and the kernel reads exactly
  // `size_of::<T>()` bytes for the option's ABI.
  let res = unsafe {
    setsockopt(
      fd,
      level,
      opt,
      from_ref(value).cast::<c_void>(),
      size_of::<T>() as socklen_t,
    )
  };
  if res < 0 { Err(last_os_err()) } else { Ok(()) }
}

/// One socket option value the kernel may overwrite byte by byte.
///
/// `get_sock_opt` starts the storage as [`Self::ZERO`], lets the kernel write
/// up to `size_of::<Self>()` bytes, then reads the result back as `Self`.
///
/// # Safety
///
/// Every bit pattern of `size_of::<Self>()` bytes must be a valid `Self`. The
/// kernel may write any bytes, and a short write leaves the untouched tail of
/// [`Self::ZERO`] in place, so the value observed by `get_sock_opt` is an
/// arbitrary mixture of kernel bytes and zero bytes.
pub unsafe trait SockOptValue: Copy {
  /// Valid value written before the kernel fills the option.
  const ZERO: Self;
}

// SAFETY: every bit pattern of `c_int` is a valid `c_int`.
unsafe impl SockOptValue for c_int {
  const ZERO: Self = 0;
}

// SAFETY: both fields are `c_int`, so every bit pattern is a valid `linger`.
unsafe impl SockOptValue for libc::linger {
  const ZERO: Self = Self {
    l_onoff: 0,
    l_linger: 0,
  };
}

/// Reads one socket option value of type `T`.
///
/// # Examples
///
/// A type without a named initial value cannot be read, so safe code cannot ask
/// for a bit pattern that is not a valid `T`:
///
/// ```compile_fail
/// use hio_posix::net::get_sock_opt;
///
/// let value: &'static u8 = get_sock_opt(0, 0, 0).unwrap();
/// ```
///
/// Implementing the trait requires an `unsafe impl`, so safe code cannot
/// vouch for a type whose bit patterns are not all valid:
///
/// ```compile_fail
/// use hio_posix::net::SockOptValue;
///
/// #[derive(Clone, Copy)]
/// #[repr(u8)]
/// enum Mode {
///   Off = 0,
///   On = 1,
/// }
///
/// impl SockOptValue for Mode {
///   const ZERO: Self = Mode::Off;
/// }
/// ```
pub fn get_sock_opt<T: SockOptValue>(fd: RawFd, level: c_int, opt: c_int) -> IoResult<T> {
  let mut value = MaybeUninit::new(T::ZERO);
  let mut len = size_of::<T>() as socklen_t;
  // SAFETY: `value` and `len` are live locals, and the kernel writes at most
  // `size_of::<T>()` bytes through the pointer.
  let res = unsafe {
    getsockopt(
      fd,
      level,
      opt,
      value.as_mut_ptr().cast::<c_void>(),
      &raw mut len,
    )
  };
  if res < 0 {
    return Err(last_os_err());
  }
  // SAFETY: the destination started as `T::ZERO` and the kernel wrote at most
  // its whole size, so every byte is initialized.
  Ok(unsafe { value.assume_init() })
}

/// Applies one integer socket option.
pub fn set_sock_opt_int(fd: RawFd, level: c_int, opt: c_int, val: c_int) -> IoResult<()> {
  set_sock_opt(fd, level, opt, &val)
}

/// Reads one integer socket option.
pub fn get_sock_opt_int(fd: RawFd, level: c_int, opt: c_int) -> IoResult<c_int> {
  get_sock_opt::<c_int>(fd, level, opt)
}

/// Converts one optional buffer size to the kernel's integer type.
pub fn opt_int(size: Option<usize>) -> IoResult<Option<c_int>> {
  size
    .map(|size| c_int::try_from(size).map_err(|_| invalid_input(TXT_OPT_RANGE)))
    .transpose()
}

/// Makes a fresh socket non-blocking and close-on-exec.
#[cfg(target_os = "macos")]
pub fn configure_fd(fd: RawFd) -> IoResult<()> {
  set_cloexec_nonblock(fd)?;
  // `SO_NOSIGPIPE` is Darwin's replacement for the `MSG_NOSIGNAL` flag: without
  // it a write to a reset peer raises `SIGPIPE`, which the readiness loop cannot
  // mask per call.
  set_sock_opt_int(fd, libc::SOL_SOCKET, libc::SO_NOSIGPIPE, 1)
}

/// Makes a fresh socket non-blocking and close-on-exec.
///
/// Linux has no `SO_NOSIGPIPE`; every send call passes `MSG_NOSIGNAL` instead.
#[cfg(not(target_os = "macos"))]
pub fn configure_fd(fd: RawFd) -> IoResult<()> {
  set_cloexec_nonblock(fd)
}

/// Accepts one connection, creating the descriptor non-blocking and close-on-exec.
///
/// Linux folds both flags into one `accept4` call; Darwin accepts and leaves
/// the descriptor flags to [`configure_fd`].
///
/// # Safety
///
/// `addr` and `len` must satisfy the `accept4`/`accept` contract: either both
/// describe one writable address buffer, or both are null.
#[cfg(any(feature = "tcp", feature = "uds"))]
pub unsafe fn accept_fd(fd: RawFd, addr: *mut sockaddr, len: *mut socklen_t) -> c_int {
  #[cfg(target_os = "linux")]
  // SAFETY: forwarded from this function's contract; the flag word is constant.
  let res = unsafe { libc::accept4(fd, addr, len, libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC) };
  #[cfg(not(target_os = "linux"))]
  // SAFETY: forwarded from this function's contract.
  let res = unsafe { libc::accept(fd, addr, len) };
  res
}

/// Applies close-on-exec and non-blocking mode to a live descriptor.
pub fn set_cloexec_nonblock(fd: RawFd) -> IoResult<()> {
  set_cloexec(fd)?;
  let mut nonblock: c_int = 1;
  // SAFETY: `fd` is a live descriptor and `nonblock` is a writable `c_int` that
  // `FIONBIO` reads in place, setting `O_NONBLOCK` in a single syscall without
  // the `F_GETFL` round trip.
  let res = unsafe { ioctl(fd, FIONBIO as _, &raw mut nonblock) };
  if res < 0 {
    return Err(last_os_err());
  }
  Ok(())
}

/// Best-effort traffic-class reception for a datagram socket.
///
/// A kernel that refuses one option simply attaches no traffic class, which the
/// receive path reads as "no ECN code point", so every failure is ignored.
#[cfg(feature = "udp")]
pub fn enable_dgram_ecn(fd: RawFd, domain: Domain) {
  match domain {
    Domain::V4 => {
      let _ = set_sock_opt_int(fd, IPPROTO_IP, IP_RECVTOS, 1);
    }
    Domain::V6 => {
      let _ = set_sock_opt_int(fd, IPPROTO_IPV6, IPV6_RECVTCLASS, 1);
      // A dual-stack v6 socket can also deliver v4 datagrams, whose traffic
      // class only `IP_RECVTOS` exposes.
      let _ = set_sock_opt_int(fd, IPPROTO_IP, IP_RECVTOS, 1);
    }
  }
}

/// Best-effort path-MTU discovery hint for a datagram socket.
///
/// A kernel that rejects the option keeps plain fragmentation, which is why the
/// failure is ignored: the socket stays usable with its default behaviour. Linux
/// asks the stack to probe the path MTU, while Darwin disables fragmentation.
/// A dual-stack v6 socket also sends v4 datagrams, whose path-MTU probing only
/// the v4 option selects, so `dual_stack` asks for both.
#[cfg(target_os = "linux")]
fn apply_dont_frag(fd: RawFd, domain: Domain, dual_stack: bool) {
  let _ = match domain {
    Domain::V4 => set_sock_opt_int(fd, IPPROTO_IP, IP_MTU_DISCOVER, IP_PMTUDISC_PROBE),
    Domain::V6 => {
      if dual_stack {
        let _ = set_sock_opt_int(fd, IPPROTO_IP, IP_MTU_DISCOVER, IP_PMTUDISC_PROBE);
      }
      // Linux ipv6 output (`ip6_output.c`) still fragments locally unless `IPV6_DONTFRAG`
      // is enabled alongside `IPV6_PMTUDISC_PROBE`.
      let _ = set_sock_opt_int(fd, IPPROTO_IPV6, IPV6_DONTFRAG, 1);
      set_sock_opt_int(fd, IPPROTO_IPV6, IPV6_MTU_DISCOVER, IPV6_PMTUDISC_PROBE)
    }
  };
}

/// Reports whether the kernel has Don't Fragment enabled on datagram socket `fd`.
#[cfg(all(feature = "udp", target_os = "linux"))]
#[must_use]
pub fn is_dont_frag(fd: RawFd, domain: Domain) -> bool {
  let v4_ok = || {
    get_sock_opt_int(fd, IPPROTO_IP, IP_MTU_DISCOVER)
      .is_ok_and(|val| val == IP_PMTUDISC_PROBE || val == IP_PMTUDISC_DO)
  };
  match domain {
    Domain::V4 => v4_ok(),
    Domain::V6 => {
      let dual_stack = get_sock_opt_int(fd, IPPROTO_IPV6, IPV6_V6ONLY).is_ok_and(|val| val == 0);
      let v6_ok = get_sock_opt_int(fd, IPPROTO_IPV6, IPV6_MTU_DISCOVER)
        .is_ok_and(|val| val == IPV6_PMTUDISC_PROBE || val == IPV6_PMTUDISC_DO)
        && get_sock_opt_int(fd, IPPROTO_IPV6, IPV6_DONTFRAG).is_ok_and(|val| val != 0);
      v6_ok && (!dual_stack || v4_ok())
    }
  }
}

/// Reports whether the kernel has Don't Fragment enabled on datagram socket `fd`.
#[cfg(all(feature = "udp", target_os = "macos"))]
#[must_use]
pub fn is_dont_frag(fd: RawFd, domain: Domain) -> bool {
  match domain {
    Domain::V4 => get_sock_opt_int(fd, IPPROTO_IP, IP_DONTFRAG).is_ok_and(|val| val != 0),
    Domain::V6 => get_sock_opt_int(fd, IPPROTO_IPV6, IPV6_DONTFRAG).is_ok_and(|val| val != 0),
  }
}

/// Fallback Don't Fragment query on unsupported POSIX targets.
#[cfg(all(feature = "udp", not(any(target_os = "linux", target_os = "macos"))))]
#[must_use]
#[inline]
pub fn is_dont_frag(_fd: RawFd, _domain: Domain) -> bool {
  false
}

/// Best-effort no-fragmentation hint for a datagram socket.
///
/// A kernel that rejects the option keeps plain fragmentation, which is why the
/// failure is ignored: the socket stays usable with its default behaviour. XNU
/// rejects `IP_DONTFRAG` on `AF_INET6` sockets even when dual-stack, so `V6`
/// only requests `IPV6_DONTFRAG`.
#[cfg(target_os = "macos")]
fn apply_dont_frag(fd: RawFd, domain: Domain, _dual_stack: bool) {
  let _ = match domain {
    Domain::V4 => set_sock_opt_int(fd, IPPROTO_IP, IP_DONTFRAG, 1),
    Domain::V6 => set_sock_opt_int(fd, IPPROTO_IPV6, IPV6_DONTFRAG, 1),
  };
}

/// Applies one socket option, treating a rejection as best effort when asked.
#[inline]
fn opt_step(res: IoResult<()>, best_effort: bool) -> IoResult<()> {
  match res {
    Err(_) if best_effort => Ok(()),
    other => other,
  }
}

/// Converts one optional buffer size, treating an out-of-range value as absent
/// when asked.
#[inline]
fn opt_size(size: Option<usize>, best_effort: bool) -> IoResult<Option<c_int>> {
  match opt_int(size) {
    Err(_) if best_effort => Ok(None),
    other => other,
  }
}

/// Applies every option of `cfg`, stopping at the first rejection unless the
/// caller asked for best effort.
fn apply_sock_cfg_with(
  fd: RawFd,
  domain: Domain,
  ty: SockType,
  cfg: &SockCfg,
  best_effort: bool,
) -> IoResult<()> {
  if cfg.reuse_addr {
    opt_step(
      set_sock_opt_int(fd, libc::SOL_SOCKET, SO_REUSEADDR, 1),
      best_effort,
    )?;
  }
  if cfg.reuse_port {
    opt_step(
      set_sock_opt_int(fd, libc::SOL_SOCKET, SO_REUSEPORT, 1),
      best_effort,
    )?;
  }
  if cfg.nodelay && ty == SockType::Stream {
    opt_step(
      set_sock_opt_int(fd, IPPROTO_TCP, TCP_NODELAY, 1),
      best_effort,
    )?;
  }
  // `TCP_DEFER_ACCEPT` only exists on Linux and Android; a listener there
  // waits for the first payload before it reports the connection, so an idle
  // connection does not wake the loop on its own SYN.
  #[cfg(any(target_os = "linux", target_os = "android"))]
  if let Some(sec) = cfg.tcp_defer_accept
    && ty == SockType::Stream
  {
    // The kernel option is a signed integer; a larger request clamps instead of
    // being reported as an option-range error on the best-effort path.
    let sec = sec.min(c_int::MAX as u32) as c_int;
    opt_step(
      set_sock_opt_int(fd, IPPROTO_TCP, libc::TCP_DEFER_ACCEPT, sec),
      best_effort,
    )?;
  }
  #[cfg(any(target_os = "linux", target_os = "android"))]
  if cfg.freebind {
    let res = match domain {
      Domain::V4 => set_sock_opt_int(fd, IPPROTO_IP, libc::IP_FREEBIND, 1),
      Domain::V6 => {
        let res = set_sock_opt_int(fd, IPPROTO_IPV6, libc::IPV6_FREEBIND, 1);
        if res.is_ok() && cfg.v6_only != Some(true) {
          // Best-effort mirror for dual-stack IPv4-mapped binds on older kernels.
          let _ = set_sock_opt_int(fd, IPPROTO_IP, libc::IP_FREEBIND, 1);
        }
        res
      }
    };
    opt_step(res, best_effort)?;
  }
  #[cfg(any(target_os = "linux", target_os = "android"))]
  if cfg.bind_address_no_port && ty == SockType::Stream {
    opt_step(
      set_sock_opt_int(fd, IPPROTO_IP, libc::IP_BIND_ADDRESS_NO_PORT, 1),
      best_effort,
    )?;
  }
  if let Some(size) = opt_size(cfg.snd_buf, best_effort)? {
    opt_step(
      set_sock_opt_int(fd, libc::SOL_SOCKET, SO_SNDBUF, size),
      best_effort,
    )?;
  }
  if let Some(size) = opt_size(cfg.rcv_buf, best_effort)? {
    opt_step(
      set_sock_opt_int(fd, libc::SOL_SOCKET, SO_RCVBUF, size),
      best_effort,
    )?;
  }
  if domain == Domain::V6
    && let Some(only) = cfg.v6_only
  {
    opt_step(
      set_sock_opt_int(fd, IPPROTO_IPV6, IPV6_V6ONLY, c_int::from(only)),
      best_effort,
    )?;
  }
  #[cfg(any(target_os = "linux", target_os = "macos"))]
  if cfg.dont_frag && ty == SockType::Dgram {
    // A v6 socket stays dual-stack unless `v6_only` is explicitly requested, so
    // it also needs the v4 option for the datagrams it sends over IPv4.
    let dual_stack = sock_cfg_dual_stack_v6(fd, domain, cfg);
    apply_dont_frag(fd, domain, dual_stack);
  }
  Ok(())
}

/// Reports whether `fd` is an IPv6 socket operating in dual-stack mode (`IPV6_V6ONLY == 0`).
#[inline]
pub fn is_dual_stack_v6(fd: RawFd, domain: Domain) -> bool {
  domain == Domain::V6 && get_sock_opt_int(fd, IPPROTO_IPV6, IPV6_V6ONLY).is_ok_and(|val| val == 0)
}

/// Resolves whether `fd` is dual-stack IPv6 after applying `cfg`.
#[inline]
pub fn sock_cfg_dual_stack_v6(fd: RawFd, domain: Domain, cfg: &SockCfg) -> bool {
  if domain != Domain::V6 {
    return false;
  }
  match cfg.v6_only {
    Some(only) => !only,
    None => is_dual_stack_v6(fd, domain),
  }
}

/// Applies every option of `cfg` to a freshly opened descriptor.
///
/// Datagram traffic-class reception is not enabled here; a datagram caller
/// enables it separately for the socket it creates.
pub fn apply_sock_cfg(fd: RawFd, domain: Domain, ty: SockType, cfg: &SockCfg) -> IoResult<()> {
  apply_sock_cfg_with(fd, domain, ty, cfg, false)
}

/// Applies options from `cfg` on a best-effort basis to an already-bound adopted descriptor,
/// ignoring options the kernel rejects after binding while enabling ECN metadata reception on UDP.
pub fn apply_sock_cfg_best_effort(fd: RawFd, domain: Domain, ty: SockType, cfg: &SockCfg) {
  let _ = apply_sock_cfg_with(fd, domain, ty, cfg, true);
  #[cfg(feature = "udp")]
  if ty == SockType::Dgram {
    enable_dgram_ecn(fd, domain);
  }
}

/// Sets IPv4 `IP_TTL` or IPv6 `IPV6_UNICAST_HOPS` on `fd` (valid hop range `1..=255`).
#[cfg(feature = "udp")]
pub fn set_sock_ttl(fd: RawFd, domain: Domain, ttl: u32) -> IoResult<()> {
  if !(1..=255).contains(&ttl) {
    return Err(invalid_input(TXT_OPT_RANGE));
  }
  let val = ttl as c_int;
  match domain {
    Domain::V4 => set_sock_opt_int(fd, IPPROTO_IP, libc::IP_TTL, val),
    Domain::V6 => set_sock_opt_int(fd, IPPROTO_IPV6, libc::IPV6_UNICAST_HOPS, val),
  }
}

/// Sets the IPv4 type-of-service or IPv6 traffic-class byte on `fd`.
///
/// An IPv6 dual-stack socket also carries the byte through the IPv4 option for
/// its v4-mapped peers, while a v6-only socket rejects that spelling, so the
/// second write stays best effort.
#[cfg(feature = "udp")]
pub fn set_sock_tos(fd: RawFd, domain: Domain, tos: u8) -> IoResult<()> {
  match domain {
    Domain::V4 => set_sock_opt_int(fd, IPPROTO_IP, IP_TOS, c_int::from(tos)),
    Domain::V6 => {
      set_sock_opt_int(fd, IPPROTO_IPV6, IPV6_TCLASS, c_int::from(tos))?;
      let _ = set_sock_opt_int(fd, IPPROTO_IP, IP_TOS, c_int::from(tos));
      Ok(())
    }
  }
}

/// Address family of an open descriptor.
pub fn sock_domain(fd: RawFd) -> IoResult<Domain> {
  #[cfg(target_os = "linux")]
  let family = get_sock_opt_int(fd, libc::SOL_SOCKET, libc::SO_DOMAIN)?;
  #[cfg(not(target_os = "linux"))]
  let family = {
    let mut sa = SockAddrBuf::uninit();
    // SAFETY: `sa` holds one address-sized buffer and reports that capacity, so
    // the kernel writes at most one address into it; `fd` is a live socket.
    let res = unsafe { getsockname(fd, sa.as_mut_ptr(), sa.len_mut()) };
    if res < 0 {
      return Err(last_os_err());
    }
    // SAFETY: the successful `getsockname` wrote the address family.
    i32::from(unsafe { (*sa.as_ptr()).sa_family })
  };
  match family {
    AF_INET => Ok(Domain::V4),
    AF_INET6 => Ok(Domain::V6),
    _ => Err(IoError::from(Error::new(
      ErrorKind::Unsupported,
      TXT_FAMILY,
    ))),
  }
}

/// Whether a `connect`-family failure means the handshake is still running.
///
/// `EALREADY` is not a standard `WouldBlock` kind on every release, so the raw
/// numbers are compared directly.
#[cfg(any(feature = "tcp", feature = "uds"))]
#[inline]
pub fn connect_in_progress(err: &IoError) -> bool {
  err
    .raw_os_error()
    .is_some_and(|code| code == EINPROGRESS || code == EALREADY || code == EWOULDBLOCK)
}

/// Reads and clears the pending socket error.
///
/// The kernel reports a failed asynchronous connect through `SO_ERROR`; a zero
/// value proves the handshake finished.
#[cfg(any(feature = "tcp", feature = "uds"))]
pub fn take_sock_error(fd: RawFd) -> IoResult<Option<c_int>> {
  let err = get_sock_opt_int(fd, libc::SOL_SOCKET, SO_ERROR)?;
  Ok((err != 0).then_some(err))
}
