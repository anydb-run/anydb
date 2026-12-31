#![cfg(all(target_os = "windows", feature = "net"))]

//! Extended Windows socket tuning, peek/available inspection and scatter-gather
//! UDP transfers implementing [`NetExtDriver`].
//!
//! The synchronous options go straight through `getsockopt` / `setsockopt` /
//! `ioctlsocket`. The asynchronous operations submit one overlapped `WSARecv`,
//! `WSARecvFrom` or `WSASendTo` and keep every pointer the kernel may touch
//! inside a boxed state, so an early drop cancels the call and releases the
//! payload only after the completion reports back.

use std::{
  cell::RefCell,
  future::Future,
  mem::size_of,
  net::{Ipv4Addr, SocketAddr},
  ptr,
  rc::Rc,
  time::Duration,
};

use hio_trait::{
  BufResult, IoBufMut, IoError, IoResult, IoSliceMutRaw, IoSliceRaw, IoVecBuf, IoVecBufMut,
  NetExtDriver, SockKeepAlive, udp_empty_cap_err,
};
use windows_sys::Win32::Networking::WinSock::{
  FIONREAD, IN_ADDR, IN_ADDR_0, IP_ADD_MEMBERSHIP, IP_DROP_MEMBERSHIP, IP_MREQ, IP_TTL, IPPROTO_IP,
  IPPROTO_TCP, LINGER, MSG_PEEK, SO_BROADCAST, SO_KEEPALIVE, SO_LINGER, SOCKADDR_STORAGE, SOCKET,
  SOL_SOCKET, TCP_KEEPCNT, TCP_KEEPIDLE, TCP_KEEPINTVL, WSABUF, WSAEINVAL, WSAENOPROTOOPT,
  WSAEOPNOTSUPP, WSARecv, WSARecvFrom, WSASendTo, getsockopt, ioctlsocket, setsockopt,
};

use crate::{
  iocp::WinDriver,
  net::{
    SockAddrBuf, await_sock_call, recv_flag_ptr, set_sock_opt_int, sock_outcome, sock_target,
    trunc_err, trunc_len, wsa_last_error,
  },
  op_pool::OpPool,
  raw_guard::{IoBufOwner, IoVecBufMutOwner, IoVecBufOwner, guard_new, guard_restore},
  slice_table::{INLINE_IOV_CNT, SegTable, iov_dst, recv_seg, send_seg},
};

/// Message returned when a value cannot be represented in a kernel field.
const TXT_RANGE: &str = "value exceeds the kernel field width";

/// Error reported when a value does not fit the kernel field it is written to.
#[inline]
fn opt_range_error() -> IoError {
  IoError::invalid_input(TXT_RANGE)
}

/// Whether `err` reports that the option does not apply to this socket type.
#[inline]
fn is_opt_unsupported(err: &IoError) -> bool {
  matches!(
    err.raw_os_error(),
    Some(code) if code == WSAENOPROTOOPT || code == WSAEOPNOTSUPP || code == WSAEINVAL
  )
}

/// Reads one integer socket option.
fn get_sock_opt_int(sock: SOCKET, level: i32, opt: i32) -> IoResult<i32> {
  let mut val: i32 = 0;
  let mut len = size_of::<i32>() as i32;
  // SAFETY: `val` is one writable `i32` of the stated length, and these integer
  // options write at most one `i32` into it.
  let res = unsafe { getsockopt(sock, level, opt, (&raw mut val).cast::<u8>(), &raw mut len) };
  if res != 0 {
    Err(wsa_last_error())
  } else {
    Ok(val)
  }
}

/// Applies one IPv4 multicast membership change.
fn multicast_membership(sock: SOCKET, opt: i32, group: Ipv4Addr, iface: Ipv4Addr) -> IoResult<()> {
  let req = IP_MREQ {
    imr_multiaddr: IN_ADDR {
      // The kernel reads the address as the bytes of the four-octet network
      // order value, so native-endian assembly of `octets` lays them out.
      S_un: IN_ADDR_0 {
        S_addr: u32::from_ne_bytes(group.octets()),
      },
    },
    imr_interface: IN_ADDR {
      S_un: IN_ADDR_0 {
        S_addr: u32::from_ne_bytes(iface.octets()),
      },
    },
  };
  // SAFETY: `req` is one initialized `IP_MREQ` and the option reads exactly its
  // size from the address handed over.
  let res = unsafe {
    setsockopt(
      sock,
      IPPROTO_IP,
      opt,
      (&raw const req).cast::<u8>(),
      size_of::<IP_MREQ>() as i32,
    )
  };
  if res != 0 {
    Err(wsa_last_error())
  } else {
    Ok(())
  }
}

thread_local! {
  /// Reusable cells for a pending `MSG_PEEK` receive.
  ///
  /// `WSARecv` keeps the entry and the flag word at one address until the
  /// completion, so a pooled cell provides them without a per-call allocation.
  static PEEK_POOL: Rc<RefCell<OpPool<PeekKernel>>> = Rc::new(RefCell::new(OpPool::new()));
}

/// Kernel state of one pending peek.
///
/// The owner of the storage stays in the payload beside the cell so the pool
/// serves every buffer type without being generic.
struct PeekKernel {
  /// Writable entry the call reads.
  wsabuf: WSABUF,
  /// Byte count the call writes on completion.
  got: u32,
  /// Flags the call reads and updates asynchronously.
  flag: u32,
}

/// Kernel state of one pending scatter-gather datagram receive.
///
/// The entry table, source address and byte count live in one pooled cell whose
/// address never moves, so the kernel keeps reading them until the completion.
struct VecUdpRecvKernel {
  /// Writable entries the call reads.
  seg_li: SegTable,
  /// Source address the call fills.
  from_addr: SockAddrBuf,
  /// Source address length the call updates.
  from_len: i32,
  /// Byte count the call writes on completion.
  got: u32,
}

/// Kernel state of one pending scatter-gather datagram send.
struct VecUdpSendKernel {
  /// Readable entries the call reads.
  seg_li: SegTable,
  /// Destination address the call reads.
  to_addr: SockAddrBuf,
  /// Byte count the call writes on completion.
  got: u32,
}

thread_local! {
  /// Reusable cells for a pending scatter-gather datagram receive.
  static VEC_RECV_POOL: Rc<RefCell<OpPool<VecUdpRecvKernel>>> =
    Rc::new(RefCell::new(OpPool::new()));
  /// Reusable cells for a pending scatter-gather datagram send.
  static VEC_SEND_POOL: Rc<RefCell<OpPool<VecUdpSendKernel>>> =
    Rc::new(RefCell::new(OpPool::new()));
}

impl NetExtDriver for WinDriver {
  fn sock_keepalive(&self, sock: &Self::Sock) -> IoResult<SockKeepAlive> {
    let raw = sock_target(self, sock)?;
    let enabled = get_sock_opt_int(raw, SOL_SOCKET, SO_KEEPALIVE)? != 0;
    let idle_sec = match get_sock_opt_int(raw, IPPROTO_TCP, TCP_KEEPIDLE) {
      Ok(sec) => sec.max(0) as u32,
      Err(err) if is_opt_unsupported(&err) => 0,
      Err(err) => return Err(err),
    };
    let interval_sec = match get_sock_opt_int(raw, IPPROTO_TCP, TCP_KEEPINTVL) {
      Ok(sec) => sec.max(0) as u32,
      Err(err) if is_opt_unsupported(&err) => 0,
      Err(err) => return Err(err),
    };
    let probe_cnt = match get_sock_opt_int(raw, IPPROTO_TCP, TCP_KEEPCNT) {
      Ok(cnt) if cnt > 0 => Some(cnt as u32),
      Ok(_) => None,
      Err(err) if is_opt_unsupported(&err) => None,
      Err(err) => return Err(err),
    };
    Ok(SockKeepAlive {
      enabled,
      idle_sec,
      interval_sec,
      probe_cnt,
    })
  }

  fn set_keepalive(&self, sock: &Self::Sock, cfg: SockKeepAlive) -> IoResult<()> {
    let raw = sock_target(self, sock)?;
    let idle = (cfg.idle_sec > 0)
      .then(|| i32::try_from(cfg.idle_sec).map_err(|_| opt_range_error()))
      .transpose()?;
    let interval = (cfg.interval_sec > 0)
      .then(|| i32::try_from(cfg.interval_sec).map_err(|_| opt_range_error()))
      .transpose()?;
    let probe_cnt = cfg
      .probe_cnt
      .map(|cnt| i32::try_from(cnt).map_err(|_| opt_range_error()))
      .transpose()?;
    set_sock_opt_int(raw, SOL_SOCKET, SO_KEEPALIVE, i32::from(cfg.enabled))?;
    if let Some(idle) = idle {
      set_sock_opt_int(raw, IPPROTO_TCP, TCP_KEEPIDLE, idle)?;
    }
    if let Some(interval) = interval {
      set_sock_opt_int(raw, IPPROTO_TCP, TCP_KEEPINTVL, interval)?;
    }
    if let Some(cnt) = probe_cnt {
      set_sock_opt_int(raw, IPPROTO_TCP, TCP_KEEPCNT, cnt)?;
    }
    Ok(())
  }

  fn sock_linger(&self, sock: &Self::Sock) -> IoResult<Option<Duration>> {
    let raw = sock_target(self, sock)?;
    let mut l = LINGER {
      l_onoff: 0,
      l_linger: 0,
    };
    let mut len = size_of::<LINGER>() as i32;
    // SAFETY: `l` is one writable `LINGER` of the stated length, which the
    // option fills completely on success.
    let res = unsafe {
      getsockopt(
        raw,
        SOL_SOCKET,
        SO_LINGER,
        (&raw mut l).cast::<u8>(),
        &raw mut len,
      )
    };
    if res != 0 {
      return Err(wsa_last_error());
    }
    if l.l_onoff == 0 {
      Ok(None)
    } else {
      Ok(Some(Duration::from_secs(u64::from(l.l_linger))))
    }
  }

  fn set_linger(&self, sock: &Self::Sock, dur: Option<Duration>) -> IoResult<()> {
    let raw = sock_target(self, sock)?;
    let l = match dur {
      None => LINGER {
        l_onoff: 0,
        l_linger: 0,
      },
      Some(wait) => LINGER {
        l_onoff: 1,
        l_linger: u16::try_from(wait.as_secs()).map_err(|_| opt_range_error())?,
      },
    };
    // SAFETY: `l` is one initialized `LINGER` and the option reads exactly its
    // size.
    let res = unsafe {
      setsockopt(
        raw,
        SOL_SOCKET,
        SO_LINGER,
        (&raw const l).cast::<u8>(),
        size_of::<LINGER>() as i32,
      )
    };
    if res != 0 {
      Err(wsa_last_error())
    } else {
      Ok(())
    }
  }

  fn sock_broadcast(&self, sock: &Self::Sock) -> IoResult<bool> {
    let raw = sock_target(self, sock)?;
    Ok(get_sock_opt_int(raw, SOL_SOCKET, SO_BROADCAST)? != 0)
  }

  fn set_broadcast(&self, sock: &Self::Sock, enabled: bool) -> IoResult<()> {
    let raw = sock_target(self, sock)?;
    set_sock_opt_int(raw, SOL_SOCKET, SO_BROADCAST, i32::from(enabled))
  }

  fn sock_ip_ttl(&self, sock: &Self::Sock) -> IoResult<u32> {
    let raw = sock_target(self, sock)?;
    Ok(get_sock_opt_int(raw, IPPROTO_IP, IP_TTL)?.max(0) as u32)
  }

  fn set_ip_ttl(&self, sock: &Self::Sock, ttl: u32) -> IoResult<()> {
    let raw = sock_target(self, sock)?;
    let ttl = i32::try_from(ttl).map_err(|_| opt_range_error())?;
    set_sock_opt_int(raw, IPPROTO_IP, IP_TTL, ttl)
  }

  fn sock_join_multicast_v4(
    &self,
    sock: &Self::Sock,
    group: Ipv4Addr,
    iface: Ipv4Addr,
  ) -> IoResult<()> {
    let raw = sock_target(self, sock)?;
    multicast_membership(raw, IP_ADD_MEMBERSHIP, group, iface)
  }

  fn sock_leave_multicast_v4(
    &self,
    sock: &Self::Sock,
    group: Ipv4Addr,
    iface: Ipv4Addr,
  ) -> IoResult<()> {
    let raw = sock_target(self, sock)?;
    multicast_membership(raw, IP_DROP_MEMBERSHIP, group, iface)
  }

  fn sock_fionread(&self, sock: &Self::Sock) -> IoResult<usize> {
    let raw = sock_target(self, sock)?;
    let mut avail: u32 = 0;
    // SAFETY: `FIONREAD` writes one readable byte count into `avail`.
    let res = unsafe { ioctlsocket(raw, FIONREAD, &raw mut avail) };
    if res != 0 {
      Err(wsa_last_error())
    } else {
      Ok(avail as usize)
    }
  }

  fn sock_recv_peek<'a, B: IoBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let target = sock_target(self, sock);
    async move {
      let raw = match target {
        Ok(raw) => raw,
        Err(err) => return (Err(err), buf),
      };
      if buf.buf_cap() == 0 {
        return (Ok(0), buf);
      }
      let (raw_buf, ptr, cap) = buf.into_raw_mut();
      let guard = guard_new::<IoBufOwner<B>>(raw_buf);
      let cell = OpPool::lend(
        &PEEK_POOL,
        PeekKernel {
          wsabuf: WSABUF {
            len: cap.min(u32::MAX as usize) as u32,
            buf: ptr,
          },
          got: 0,
          flag: MSG_PEEK as u32,
        },
      );
      let base = cell.ptr();
      let (key, ov) = self.alloc_slot();
      // SAFETY: `base` addresses the pooled cell, whose address never moves
      // while the operation owns it, so every pointer the call reads or writes
      // stays valid after the payload travels to the completion; `ov` is the
      // inline overlay of the slot just allocated.
      let res = unsafe {
        WSARecv(
          raw,
          &raw const (*base).wsabuf,
          1,
          &raw mut (*base).got,
          &raw mut (*base).flag,
          ov,
          None,
        )
      };
      // SAFETY: `base` still addresses the live pooled cell the call filled.
      let outcome = sock_outcome(res, unsafe { (*base).got });
      let (res, (cell, guard)) = await_sock_call(self, sock, key, outcome, (cell, guard)).await;
      let res = match res {
        Ok(n) => Ok(n),
        // A datagram longer than the buffer arrives as `WSAEMSGSIZE` inline or
        // `ERROR_MORE_DATA` on completion; the prefix was copied, so it is a
        // short read.
        Err(err) if trunc_err(&err) => Ok(trunc_len(cell.get().got, cap)),
        Err(err) => Err(err),
      };
      drop(cell);
      let mut out_buf = guard_restore::<IoBufOwner<B>>(guard);
      match res {
        Ok(n) => {
          // SAFETY: the kernel initialized `n` bytes of the storage it was
          // offered, and `trunc_len` never exceeds the capacity.
          unsafe { out_buf.set_len(n) };
          (Ok(n), out_buf)
        }
        Err(err) => (Err(err), out_buf),
      }
    }
  }

  fn udp_recv_vec_from<'a, B: IoVecBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<(usize, SocketAddr), B>> + use<'a, B> {
    let target = sock_target(self, sock);
    async move {
      let raw = match target {
        Ok(raw) => raw,
        Err(err) => return (Err(err), buf),
      };
      let vec_len = buf.vec_len();
      let total_cap = buf.total_cap();
      if vec_len == 0 || total_cap == 0 {
        // A zero-capacity receive would consume a datagram the caller never
        // reads, and a synthetic empty datagram would make a readiness driven
        // caller spin, so the impossible request is rejected instead.
        return (Err(udp_empty_cap_err()), buf);
      }
      let mut stack = [IoSliceMutRaw::EMPTY; INLINE_IOV_CNT];
      let mut heap_li = None;
      let dst = iov_dst(vec_len, &mut stack, &mut heap_li);
      let (raw_buf, wrote) = buf.into_raw_mut_vec(&mut *dst);
      let guard = guard_new::<IoVecBufMutOwner<B>>(raw_buf);
      let slots = &dst[..wrote];
      if slots.iter().any(|slot| u32::try_from(slot.len).is_err()) || u32::try_from(wrote).is_err()
      {
        return (
          Err(opt_range_error()),
          guard_restore::<IoVecBufMutOwner<B>>(guard),
        );
      }
      let cell = OpPool::lend(
        &VEC_RECV_POOL,
        VecUdpRecvKernel {
          seg_li: SegTable::build(slots, recv_seg),
          from_addr: SockAddrBuf::empty(),
          from_len: size_of::<SOCKADDR_STORAGE>() as i32,
          got: 0,
        },
      );
      let base = cell.ptr();
      let (key, ov) = self.alloc_slot();
      // SAFETY: `base` addresses the pooled cell, whose address never moves, so
      // the entry table, the source address and every out-parameter stay valid
      // after the cell is handed to the completion; `ov` is the inline overlay
      // of the slot just allocated.
      let res = unsafe {
        WSARecvFrom(
          raw,
          (*base).seg_li.as_ptr(),
          wrote as u32,
          &raw mut (*base).got,
          recv_flag_ptr(ov),
          (*base).from_addr.as_mut_ptr(),
          &raw mut (*base).from_len,
          ov,
          None,
        )
      };
      // SAFETY: `base` still addresses the live pooled state the call filled.
      let (res, (cell, guard)) = await_sock_call(
        self,
        sock,
        key,
        sock_outcome(res, unsafe { (*base).got }),
        (cell, guard),
      )
      .await;
      let mut out_buf = guard_restore::<IoVecBufMutOwner<B>>(guard);
      let len = match res {
        Ok(n) => Ok(n),
        // A datagram longer than the vector arrives as `WSAEMSGSIZE` inline or
        // `ERROR_MORE_DATA` on completion; the prefix was copied, so it is a
        // short read.
        Err(err) if trunc_err(&err) => Ok(trunc_len(cell.get().got, total_cap)),
        Err(err) => Err(err),
      };
      let res = match len {
        Ok(n) => {
          // SAFETY: the kernel initialized `n` bytes across the slices, and
          // `trunc_len` never exceeds the summed capacity.
          unsafe { out_buf.set_vec_len(n) };
          let kernel = cell.get();
          SockAddrBuf::decode_raw(kernel.from_addr.as_ptr(), kernel.from_len).map(|addr| (n, addr))
        }
        Err(err) => Err(err),
      };
      (res, out_buf)
    }
  }

  fn udp_send_vec_to<'a, B: IoVecBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
    addr: SocketAddr,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let target = sock_target(self, sock);
    async move {
      let raw = match target {
        Ok(raw) => raw,
        Err(err) => return (Err(err), buf),
      };
      let vec_len = buf.vec_len();
      if vec_len == 0 || buf.total_len() == 0 {
        // One empty datagram is what a POSIX scatter send does for a vector with
        // no readable byte, and Winsock only accepts it with a non-zero entry
        // count, so one zero-length entry stands in for the empty vector.
        let empty = [IoSliceRaw {
          // A zero-length entry still carries a valid dangling base; some
          // providers reject a null pointer even when no byte is read.
          ptr: ptr::NonNull::<u8>::dangling().as_ptr(),
          len: 0,
        }];
        let cell = OpPool::lend(
          &VEC_SEND_POOL,
          VecUdpSendKernel {
            seg_li: SegTable::build(&empty, send_seg),
            to_addr: SockAddrBuf::from_addr(addr),
            got: 0,
          },
        );
        let base = cell.ptr();
        let (key, ov) = self.alloc_slot();
        // SAFETY: `base` addresses the pooled cell, whose address never moves,
        // so the entry, the destination and the byte count stay valid after the
        // cell is handed to the completion; `ov` is the inline overlay of the
        // slot just allocated.
        let res = unsafe {
          WSASendTo(
            raw,
            (*base).seg_li.as_ptr(),
            1,
            &raw mut (*base).got,
            0,
            (*base).to_addr.as_ptr(),
            (*base).to_addr.len(),
            ov,
            None,
          )
        };
        let outcome = sock_outcome(res, 0);
        let (res, (cell, buf)) = await_sock_call(self, sock, key, outcome, (cell, buf)).await;
        drop(cell);
        return (res.map(|_| 0), buf);
      }
      let mut stack = [IoSliceRaw::EMPTY; INLINE_IOV_CNT];
      let mut heap_li = None;
      let dst = iov_dst(vec_len, &mut stack, &mut heap_li);
      let (raw_buf, wrote) = buf.into_raw_vec(&mut *dst);
      let guard = guard_new::<IoVecBufOwner<B>>(raw_buf);
      let slots = &dst[..wrote];
      if slots.iter().any(|slot| u32::try_from(slot.len).is_err()) || u32::try_from(wrote).is_err()
      {
        return (
          Err(opt_range_error()),
          guard_restore::<IoVecBufOwner<B>>(guard),
        );
      }
      let cell = OpPool::lend(
        &VEC_SEND_POOL,
        VecUdpSendKernel {
          seg_li: SegTable::build(slots, send_seg),
          to_addr: SockAddrBuf::from_addr(addr),
          got: 0,
        },
      );
      let base = cell.ptr();
      let (key, ov) = self.alloc_slot();
      // SAFETY: `base` addresses the pooled cell, whose address never moves, so
      // the entry table, the destination and the byte-count out-parameter stay
      // valid after the cell is handed to the completion; `ov` is the inline
      // overlay of the slot just allocated.
      let res = unsafe {
        WSASendTo(
          raw,
          (*base).seg_li.as_ptr(),
          wrote as u32,
          &raw mut (*base).got,
          0,
          (*base).to_addr.as_ptr(),
          (*base).to_addr.len(),
          ov,
          None,
        )
      };
      // SAFETY: `base` still addresses the live pooled state the call filled.
      let (res, (cell, guard)) = await_sock_call(
        self,
        sock,
        key,
        sock_outcome(res, unsafe { (*base).got }),
        (cell, guard),
      )
      .await;
      drop(cell);
      (res, guard_restore::<IoVecBufOwner<B>>(guard))
    }
  }
}
