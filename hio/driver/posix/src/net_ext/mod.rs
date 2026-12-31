//! Portable socket tuning, `FIONREAD` inspection and scatter/gather limits.
//!
//! Every helper takes a raw descriptor so the Linux and Darwin backends share
//! one implementation of the option round-trips, and the layout assertions pin
//! the scatter/gather view to the kernel `iovec` so a caller may hand a slice
//! table to `recvmsg`/`sendmsg` without a copy.

mod batch;

use std::{
  mem::{align_of, size_of},
  net::{Ipv4Addr, SocketAddr},
  os::fd::RawFd,
  time::Duration,
};

pub use batch::*;
#[cfg(not(any(target_os = "linux", target_os = "android")))]
use hio_trait::ErrorKind;
use hio_trait::{
  IoError, IoResult, IoSliceMutRaw, IoSliceRaw, SockKeepAlive, TXT_OPT_RANGE, assert_align,
  assert_size,
};
#[cfg(not(target_vendor = "apple"))]
use libc::SO_LINGER as LINGER_OPT;
// Apple kernels measure `SO_LINGER` in clock ticks; `SO_LINGER_SEC` keeps the
// public interface in seconds on every target.
#[cfg(target_vendor = "apple")]
use libc::SO_LINGER_SEC as LINGER_OPT;
#[cfg(target_os = "macos")]
use libc::TCP_KEEPALIVE as TCP_IDLE_OPT;
#[cfg(not(target_os = "macos"))]
use libc::TCP_KEEPIDLE as TCP_IDLE_OPT;
use libc::{
  ENOPROTOOPT, ENOTCONN, ENOTSUP, EOPNOTSUPP, FIONREAD, IP_ADD_MEMBERSHIP, IP_DROP_MEMBERSHIP,
  IP_TTL, IPPROTO_IP, IPPROTO_TCP, SO_BROADCAST, SO_KEEPALIVE, SOL_SOCKET, TCP_KEEPINTVL, c_int,
  getpeername, in_addr, ioctl, iovec, ip_mreq, linger,
};

use crate::{
  err::{invalid_input, last_os_err},
  net::{SockAddrBuf, get_sock_opt, get_sock_opt_int, set_sock_opt, set_sock_opt_int},
};

assert_size!(IoSliceRaw, size_of::<iovec>());
assert_align!(IoSliceRaw, align_of::<iovec>());
assert_size!(IoSliceMutRaw, size_of::<iovec>());
assert_align!(IoSliceMutRaw, align_of::<iovec>());

/// Largest number of entries one scatter/gather call may carry.
pub use crate::MAX_IOV_CNT;

/// Whether `err` reports that the socket does not implement an option.
fn opt_unsupported(err: &IoError) -> bool {
  matches!(
    err.raw_os_error(),
    Some(code) if code == ENOPROTOOPT || code == ENOTSUP || code == EOPNOTSUPP
  )
}

/// Builds one overflow error for a socket option value.
fn opt_overflow() -> IoError {
  invalid_input(TXT_OPT_RANGE)
}

/// `TCP_KEEPCNT` socket option helpers converged behind one platform switch.
mod keepcnt {
  use std::os::fd::RawFd;

  use hio_trait::IoResult;
  use libc::c_int;

  #[cfg(any(
    target_os = "linux",
    target_os = "android",
    target_os = "freebsd",
    target_os = "macos",
    target_os = "ios",
    target_os = "netbsd"
  ))]
  mod imp {
    use libc::{IPPROTO_TCP, TCP_KEEPCNT};

    use super::*;
    use crate::net_ext::{get_sock_opt_int, opt_unsupported, set_sock_opt_int};

    /// Reads `TCP_KEEPCNT` on targets that define it.
    pub(in crate::net_ext) fn get(fd: RawFd) -> IoResult<Option<u32>> {
      match get_sock_opt_int(fd, IPPROTO_TCP, TCP_KEEPCNT) {
        Ok(v) if v > 0 => Ok(Some(v as u32)),
        Ok(_) => Ok(None),
        Err(err) if opt_unsupported(&err) => Ok(None),
        Err(err) => Err(err),
      }
    }

    /// Validates and applies `TCP_KEEPCNT` when requested on supported targets.
    pub(in crate::net_ext) fn set(fd: RawFd, cnt: c_int) -> IoResult<()> {
      set_sock_opt_int(fd, IPPROTO_TCP, TCP_KEEPCNT, cnt)
    }
  }

  #[cfg(not(any(
    target_os = "linux",
    target_os = "android",
    target_os = "freebsd",
    target_os = "macos",
    target_os = "ios",
    target_os = "netbsd"
  )))]
  mod imp {
    use super::*;

    /// Returns `None` on targets without `TCP_KEEPCNT`.
    pub(in crate::net_ext) fn get(_fd: RawFd) -> IoResult<Option<u32>> {
      Ok(None)
    }

    /// Ignores `TCP_KEEPCNT` on targets whose kernel does not define it.
    pub(in crate::net_ext) fn set(_fd: RawFd, _cnt: c_int) -> IoResult<()> {
      Ok(())
    }
  }

  pub(super) use imp::{get, set};
}

/// Reads the keep-alive schedule of `fd`.
///
/// A non-TCP socket rejects the idle and interval options; both then report
/// zero instead of failing, because the enable flag is still meaningful.
pub fn sock_keepalive(fd: RawFd) -> IoResult<SockKeepAlive> {
  let enabled = get_sock_opt_int(fd, SOL_SOCKET, SO_KEEPALIVE)? != 0;
  let idle_sec = match get_sock_opt_int(fd, IPPROTO_TCP, TCP_IDLE_OPT) {
    Ok(v) => v as u32,
    Err(err) if opt_unsupported(&err) => 0,
    Err(err) => return Err(err),
  };
  let interval_sec = match get_sock_opt_int(fd, IPPROTO_TCP, TCP_KEEPINTVL) {
    Ok(v) => v as u32,
    Err(err) if opt_unsupported(&err) => 0,
    Err(err) => return Err(err),
  };
  let probe_cnt = keepcnt::get(fd)?;
  Ok(SockKeepAlive {
    enabled,
    idle_sec,
    interval_sec,
    probe_cnt,
  })
}

/// Applies the keep-alive schedule in `cfg` to `fd`.
pub fn set_keepalive(fd: RawFd, cfg: SockKeepAlive) -> IoResult<()> {
  // Every value must fit the kernel integer before any option changes, so a
  // rejected schedule leaves the socket untouched.
  let idle = c_int::try_from(cfg.idle_sec).map_err(|_| opt_overflow())?;
  let interval = c_int::try_from(cfg.interval_sec).map_err(|_| opt_overflow())?;
  let probe_cnt = cfg
    .probe_cnt
    .map(|cnt| c_int::try_from(cnt).map_err(|_| opt_overflow()))
    .transpose()?;
  set_sock_opt_int(fd, SOL_SOCKET, SO_KEEPALIVE, c_int::from(cfg.enabled))?;
  if cfg.idle_sec > 0 {
    set_sock_opt_int(fd, IPPROTO_TCP, TCP_IDLE_OPT, idle)?;
  }
  if cfg.interval_sec > 0 {
    set_sock_opt_int(fd, IPPROTO_TCP, TCP_KEEPINTVL, interval)?;
  }
  if let Some(cnt) = probe_cnt {
    keepcnt::set(fd, cnt)?;
  }
  Ok(())
}

/// Sets `TCP_USER_TIMEOUT`, the oldest unacknowledged data the kernel tolerates.
///
/// Linux and Android express the timeout in milliseconds; a non-zero
/// sub-millisecond duration rounds up to `1` ms instead of disabling the timer,
/// and other targets report [`hio_trait::ErrorKind::Unsupported`].
#[cfg(any(target_os = "linux", target_os = "android"))]
pub fn set_tcp_user_timeout(fd: RawFd, dur: Duration) -> IoResult<()> {
  // The kernel field is a signed millisecond count, so a longer duration clamps
  // instead of overflowing.
  let ms = if dur.is_zero() {
    0
  } else {
    dur.as_millis().max(1).min(c_int::MAX as u128) as c_int
  };
  set_sock_opt_int(fd, IPPROTO_TCP, libc::TCP_USER_TIMEOUT, ms)
}

/// Sets `TCP_USER_TIMEOUT` on a target whose kernel does not define it.
#[cfg(not(any(target_os = "linux", target_os = "android")))]
pub fn set_tcp_user_timeout(_fd: RawFd, _dur: Duration) -> IoResult<()> {
  Err(IoError::new(ErrorKind::Unsupported))
}

/// Reads the `SO_LINGER` timeout of `fd`.
pub fn sock_linger(fd: RawFd) -> IoResult<Option<Duration>> {
  // SAFETY: `linger` is a plain C structure that is valid when zeroed, and the
  // kernel writes exactly one value of that layout through the pointer.
  let value: linger = get_sock_opt(fd, SOL_SOCKET, LINGER_OPT)?;
  if value.l_onoff == 0 {
    Ok(None)
  } else {
    Ok(Some(Duration::from_secs(value.l_linger as u64)))
  }
}

/// Applies the `SO_LINGER` timeout `dur` to `fd`.
pub fn set_linger(fd: RawFd, dur: Option<Duration>) -> IoResult<()> {
  let value = match dur {
    None => linger {
      l_onoff: 0,
      l_linger: 0,
    },
    // A non-zero sub-second duration rounds up to 1 s: the kernel reads
    // `l_linger == 0` with `l_onoff != 0` as an abortive close, so zero must
    // stay reserved for `Duration::ZERO`.
    Some(dur) => linger {
      l_onoff: 1,
      l_linger: if dur.is_zero() {
        0
      } else {
        c_int::try_from(dur.as_secs().max(1)).map_err(|_| opt_overflow())?
      },
    },
  };
  set_sock_opt(fd, SOL_SOCKET, LINGER_OPT, &value)
}

/// Reads whether `SO_BROADCAST` is enabled on `fd`.
pub fn sock_broadcast(fd: RawFd) -> IoResult<bool> {
  Ok(get_sock_opt_int(fd, SOL_SOCKET, SO_BROADCAST)? != 0)
}

/// Sets `SO_BROADCAST` on `fd`.
pub fn set_broadcast(fd: RawFd, enabled: bool) -> IoResult<()> {
  set_sock_opt_int(fd, SOL_SOCKET, SO_BROADCAST, c_int::from(enabled))
}

/// Reads the `IP_TTL` hop limit of `fd`.
pub fn sock_ip_ttl(fd: RawFd) -> IoResult<u32> {
  Ok(get_sock_opt_int(fd, IPPROTO_IP, IP_TTL)? as u32)
}

/// Sets the `IP_TTL` hop limit of `fd`.
pub fn set_ip_ttl(fd: RawFd, ttl: u32) -> IoResult<()> {
  let value = c_int::try_from(ttl).map_err(|_| opt_overflow())?;
  set_sock_opt_int(fd, IPPROTO_IP, IP_TTL, value)
}

/// Joins IPv4 multicast `group` through local interface `iface`.
pub fn sock_join_multicast_v4(fd: RawFd, group: Ipv4Addr, iface: Ipv4Addr) -> IoResult<()> {
  multicast_membership(fd, IP_ADD_MEMBERSHIP, group, iface)
}

/// Leaves IPv4 multicast `group` on local interface `iface`.
pub fn sock_leave_multicast_v4(fd: RawFd, group: Ipv4Addr, iface: Ipv4Addr) -> IoResult<()> {
  multicast_membership(fd, IP_DROP_MEMBERSHIP, group, iface)
}

/// Applies one IPv4 multicast membership change.
fn multicast_membership(fd: RawFd, opt: c_int, group: Ipv4Addr, iface: Ipv4Addr) -> IoResult<()> {
  let req = ip_mreq {
    imr_multiaddr: in_addr {
      s_addr: u32::from_ne_bytes(group.octets()),
    },
    imr_interface: in_addr {
      s_addr: u32::from_ne_bytes(iface.octets()),
    },
  };
  set_sock_opt(fd, IPPROTO_IP, opt, &req)
}

/// Readable byte count queued on `fd` (`FIONREAD`).
pub fn sock_fionread(fd: RawFd) -> IoResult<usize> {
  let mut avail: c_int = 0;
  // SAFETY: `FIONREAD` writes exactly one readable byte count through `avail`.
  let res = unsafe { ioctl(fd, FIONREAD as _, &raw mut avail) };
  if res < 0 {
    Err(last_os_err())
  } else {
    Ok(avail as usize)
  }
}

/// Peer `fd` is connected to, or `None` when it has no fixed peer.
pub fn sock_peer(fd: RawFd) -> IoResult<Option<SocketAddr>> {
  let mut sa = SockAddrBuf::uninit();
  // SAFETY: `sa` owns one address-sized buffer and reports that capacity, so
  // the kernel writes at most one address into it.
  let res = unsafe { getpeername(fd, sa.as_mut_ptr(), sa.len_mut()) };
  if res < 0 {
    let err = last_os_err();
    return if err.raw_os_error() == Some(ENOTCONN) {
      Ok(None)
    } else {
      Err(err)
    };
  }
  sa.to_addr().map(Some)
}

/// Whether `lhs` and `rhs` name the same endpoint.
///
/// A dual-stack socket reports an IPv4 peer in its IPv4-mapped IPv6 form, so
/// that spelling and the plain IPv4 one name the same peer.
pub fn same_sock_addr(lhs: SocketAddr, rhs: SocketAddr) -> bool {
  if lhs == rhs {
    return true;
  }
  match (lhs, rhs) {
    (SocketAddr::V6(left), SocketAddr::V6(right)) => {
      // Only a mapped pair may be compared through its IPv4 form; two plain
      // IPv6 addresses both map to `None`, so the full address must decide.
      let left_v4 = left.ip().to_ipv4_mapped();
      let right_v4 = right.ip().to_ipv4_mapped();
      left.port() == right.port()
        && left.scope_id() == right.scope_id()
        && match (left_v4, right_v4) {
          (Some(left), Some(right)) => left == right,
          _ => left.ip() == right.ip(),
        }
    }
    (SocketAddr::V6(v6), SocketAddr::V4(v4)) | (SocketAddr::V4(v4), SocketAddr::V6(v6)) => {
      v6.port() == v4.port() && v6.ip().to_ipv4_mapped() == Some(*v4.ip())
    }
    _ => false,
  }
}
