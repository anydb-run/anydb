//! Public datagram entry points and the driver forwarding macro.

use std::{future::Future, io, net::SocketAddr};

#[cfg(target_os = "linux")]
use hio_posix::udp::set_gro as posix_set_gro;
use hio_posix::{
  err::last_os_err,
  net::{SockAddrBuf, is_dont_frag, set_sock_tos, set_sock_ttl, sock_name},
  net_ext::{BATCH_MAX, sock_peer},
};
use hio_trait::{
  BatchMutRawGuard, BatchRawGuard, BufResult, IoBuf, IoBufMut, IoError, IoResult, IoSliceMutRaw,
  IoSliceRaw, TXT_SEG_ZERO, UdpBatch, UdpBatchMut, UdpPktMeta, batch_recv_cnt, batch_send_cnt,
  check_gso_seg_cnt, check_udp_batch_cap, check_udp_cap, udp_empty_cap_err,
};
#[cfg(target_os = "linux")]
use hio_trait::{gso_seg_cnt, max_gso_payload};
use libc::{bind, connect, getsockname};

#[cfg(target_os = "linux")]
use super::raw::send_gso_seg_raw;
use super::{
  META_ZERO, TXT_ZERO_PROGRESS,
  batch::{UdpBatchHost, recv_batch_raw, send_batch_raw},
  raw::{
    recv_connected_raw, recv_from_raw, recv_meta_from_raw, send_connected_raw, send_gso_raw,
    send_to_raw,
  },
};
use crate::{
  host::ReactorHost,
  net::{Sock, sock_target},
  op::{Attempt, Side, ready_op},
};

/// Binds `sock` to `addr`.
pub fn udp_bind<H: ReactorHost>(driver: &H, sock: &Sock<H>, addr: SocketAddr) -> IoResult<()> {
  let fd = sock_target(driver, sock)?;
  let sa = SockAddrBuf::from_addr_for(addr, sock.is_dual_stack_v6());
  // SAFETY: `sa` owns the address bytes and reports their exact length, and
  // `fd` is a live socket descriptor this loop owns.
  let res = unsafe { bind(fd, sa.as_ptr(), sa.addr_len()) };
  if res < 0 { Err(last_os_err()) } else { Ok(()) }
}

/// Fixes the default destination of `sock` to `addr`.
///
/// The peer cache of the handle is refreshed here, so a batched send validates
/// its destinations without a `getpeername` per call. A failed connect leaves
/// the socket in a state the kernel decides, so the cache is re-read instead of
/// being trusted from the previous call.
pub fn udp_connect<H: ReactorHost>(driver: &H, sock: &Sock<H>, addr: SocketAddr) -> IoResult<()> {
  let fd = sock_target(driver, sock)?;
  let sa = SockAddrBuf::from_addr_for(addr, sock.is_dual_stack_v6());
  // SAFETY: `sa` owns the remote address and reports its exact length, and `fd`
  // is a live socket descriptor this loop owns.
  let res = unsafe { connect(fd, sa.as_ptr(), sa.addr_len()) };
  if res < 0 {
    let err = last_os_err();
    sock.set_cached_peer(sock_peer(fd).ok().flatten());
    Err(err)
  } else {
    sock.set_cached_peer(Some(addr));
    Ok(())
  }
}

/// Local address of `sock`.
pub fn udp_local_addr<H: ReactorHost>(driver: &H, sock: &Sock<H>) -> IoResult<SocketAddr> {
  let fd = sock_target(driver, sock)?;
  sock_name(fd, getsockname)
}

/// Enables or disables receive-side datagram coalescing.
#[cfg(target_os = "linux")]
pub fn set_gro<H: ReactorHost>(driver: &H, sock: &Sock<H>, enabled: bool) -> IoResult<()> {
  let fd = sock_target(driver, sock)?;
  posix_set_gro(fd, enabled)
}

/// Enables or disables receive-side datagram coalescing.
#[cfg(not(target_os = "linux"))]
pub fn set_gro<H: ReactorHost>(driver: &H, sock: &Sock<H>, _enabled: bool) -> IoResult<()> {
  sock_target(driver, sock)?;
  Ok(())
}

/// Largest segment size one coalesced send may use.
#[cfg(target_os = "linux")]
pub fn gso_max_seg<H: ReactorHost>(driver: &H, sock: &Sock<H>) -> u16 {
  let Ok(fd) = sock_target(driver, sock) else {
    return 1;
  };
  sock.ready().gso_aux.gso_max_seg(fd, sock.domain())
}

/// Largest segment size one coalesced send may use.
///
/// Darwin has no segmentation offload, so every datagram leaves as one packet
/// and the reported maximum is always one.
#[cfg(not(target_os = "linux"))]
pub fn gso_max_seg<H: ReactorHost>(_driver: &H, _sock: &Sock<H>) -> u16 {
  1
}

/// Sets the type-of-service or traffic-class byte carrying ECN bits.
pub fn set_tos_ecn<H: ReactorHost>(driver: &H, sock: &Sock<H>, tos: u8) -> IoResult<()> {
  let fd = sock_target(driver, sock)?;
  set_sock_tos(fd, sock.domain(), tos)
}

/// Sets the IPv4 TTL or IPv6 unicast hop limit for outbound datagrams on `sock`.
pub fn set_ttl<H: ReactorHost>(driver: &H, sock: &Sock<H>, ttl: u32) -> IoResult<()> {
  let fd = sock_target(driver, sock)?;
  set_sock_ttl(fd, sock.domain(), ttl)
}

/// Reports whether the kernel has Don't Fragment enabled on `sock`.
#[must_use]
#[inline]
pub fn dont_frag_ok<H: ReactorHost>(driver: &H, sock: &Sock<H>) -> bool {
  sock_target(driver, sock).is_ok_and(|fd| is_dont_frag(fd, sock.domain()))
}

/// Receives one datagram together with its source address and ancillary metadata.
pub fn udp_recv_meta_from<'a, H: ReactorHost, B: IoBufMut>(
  driver: &'a H,
  sock: &'a Sock<H>,
  mut buf: B,
) -> impl Future<Output = BufResult<UdpPktMeta, B>> + use<'a, H, B> {
  let target = sock_target(driver, sock);
  async move {
    let fd = match target {
      Ok(fd) => fd,
      Err(err) => return (Err(err), buf),
    };
    // A zero-length receive would consume a datagram the caller never reads.
    if buf.buf_cap() == 0 {
      return (Err(udp_empty_cap_err()), buf);
    }
    let res = ready_op(sock, Side::Read, || {
      Attempt::opt(recv_meta_from_raw(fd, buf.buf_mut_ptr(), buf.buf_cap()))
    })
    .await;
    match res {
      Ok(meta) => {
        // SAFETY: the kernel initialized `meta.len` bytes within `buf` capacity.
        unsafe { buf.set_len(meta.len) };
        (Ok(meta), buf)
      }
      Err(err) => (Err(err), buf),
    }
  }
}

/// Receives one datagram together with its source address.
pub fn udp_recv_from<'a, H: ReactorHost, B: IoBufMut>(
  driver: &'a H,
  sock: &'a Sock<H>,
  mut buf: B,
) -> impl Future<Output = BufResult<(usize, SocketAddr), B>> + use<'a, H, B> {
  let target = sock_target(driver, sock);
  async move {
    let fd = match target {
      Ok(fd) => fd,
      Err(err) => return (Err(err), buf),
    };
    // A zero-length receive would consume a datagram the caller never reads.
    if buf.buf_cap() == 0 {
      return (Err(udp_empty_cap_err()), buf);
    }
    // The optimistic adoption bit lets the first receive skip a wait only
    // while the kernel has not spoken; a `WouldBlock` clears it and parks.
    let res = ready_op(sock, Side::Read, || {
      Attempt::opt(recv_from_raw(fd, buf.buf_mut_ptr(), buf.buf_cap()))
    })
    .await;
    match res {
      Ok((n, addr)) => {
        // SAFETY: the kernel initialized exactly `n` bytes of the offered
        // capacity, and `n` cannot exceed it.
        unsafe { buf.set_len(n) };
        (Ok((n, addr)), buf)
      }
      Err(err) => (Err(err), buf),
    }
  }
}

/// Receives one datagram on a socket already fixed to its peer.
///
/// The address is not requested, which is both cheaper and the only form a
/// connected socket can trust: the kernel has already filtered every datagram
/// that does not come from the peer.
pub fn udp_recv_connected<'a, H: ReactorHost, B: IoBufMut>(
  driver: &'a H,
  sock: &'a Sock<H>,
  mut buf: B,
) -> impl Future<Output = BufResult<usize, B>> + use<'a, H, B> {
  let target = sock_target(driver, sock);
  async move {
    let fd = match target {
      Ok(fd) => fd,
      Err(err) => return (Err(err), buf),
    };
    // A zero-length receive would consume a datagram the caller never reads.
    if buf.buf_cap() == 0 {
      return (Err(udp_empty_cap_err()), buf);
    }
    // A fresh socket assumes read readiness, so the first datagram is read
    // directly; only a `WouldBlock` clears the bit and parks.
    let res = ready_op(sock, Side::Read, || {
      Attempt::opt(recv_connected_raw(fd, buf.buf_mut_ptr(), buf.buf_cap()))
    })
    .await;
    match res {
      Ok(n) => {
        // SAFETY: the kernel initialized exactly `n` bytes of the offered
        // capacity, and `n` cannot exceed it.
        unsafe { buf.set_len(n) };
        (Ok(n), buf)
      }
      Err(err) => (Err(err), buf),
    }
  }
}

/// Sends one datagram on a socket already fixed to its peer.
///
/// The call omits the destination, which is both cheaper and the only form a
/// connected socket accepts on every platform.
pub fn udp_send_connected<'a, H: ReactorHost, B: IoBuf>(
  driver: &'a H,
  sock: &'a Sock<H>,
  buf: B,
) -> impl Future<Output = BufResult<usize, B>> + use<'a, H, B> {
  let target = sock_target(driver, sock);
  async move {
    let fd = match target {
      Ok(fd) => fd,
      Err(err) => return (Err(err), buf),
    };
    // A fresh socket assumes write readiness, so the first datagram reaches
    // the kernel directly; only a `WouldBlock` clears the bit and parks.
    let res = ready_op(sock, Side::Write, || {
      Attempt::opt(send_connected_raw::<H>(fd, buf.buf_ptr(), buf.buf_len()))
    })
    .await;
    (res, buf)
  }
}

/// Tries one connected send without waiting.
///
/// `None` is returned strictly when the kernel reports `WouldBlock`.
pub fn try_send_connected<H: ReactorHost>(
  driver: &H,
  sock: &Sock<H>,
  buf: &[u8],
) -> Option<IoResult<usize>> {
  let fd = match sock_target(driver, sock) {
    Ok(fd) => fd,
    Err(err) => return Some(Err(err)),
  };
  send_connected_raw::<H>(fd, buf.as_ptr(), buf.len())
}

/// Sends one datagram to `addr`.
pub fn udp_send_to<'a, H: ReactorHost, B: IoBuf>(
  driver: &'a H,
  sock: &'a Sock<H>,
  buf: B,
  addr: SocketAddr,
) -> impl Future<Output = BufResult<usize, B>> + use<'a, H, B> {
  let target = sock_target(driver, sock);
  async move {
    let fd = match target {
      Ok(fd) => fd,
      Err(err) => return (Err(err), buf),
    };
    // A fresh socket assumes write readiness, so the first datagram reaches
    // the kernel directly; only a `WouldBlock` clears the bit and parks.
    let res = ready_op(sock, Side::Write, || {
      // Read after the park so a `udp_connect` on this core is reflected.
      let peer = sock.cached_peer();
      Attempt::opt(send_to_raw::<H>(
        fd,
        peer,
        buf.buf_ptr(),
        buf.buf_len(),
        addr,
        sock.is_dual_stack_v6(),
      ))
    })
    .await;
    (res, buf)
  }
}

/// Receives a batch of datagrams with one system call.
pub fn udp_recv_batch<'a, H: ReactorHost + UdpBatchHost, B: UdpBatchMut>(
  driver: &'a H,
  sock: &'a Sock<H>,
  batch: B,
) -> impl Future<Output = BufResult<usize, B>> + use<'a, H, B> {
  let target = sock_target(driver, sock);
  async move {
    let fd = match target {
      Ok(fd) => fd,
      Err(err) => return (Err(err), batch),
    };
    let want = batch.batch_len().min(BATCH_MAX);
    if want == 0 {
      return (Ok(0), batch);
    }
    let mut slice_li = [IoSliceMutRaw::EMPTY; BATCH_MAX];
    let mut meta_li = [META_ZERO; BATCH_MAX];
    let (raw, cnt) = batch.into_raw_mut_batch(&mut slice_li[..want]);
    // SAFETY: `raw` is the token of the matching `into_raw_mut_batch` call and is un-restored.
    let guard = unsafe { BatchMutRawGuard::<B>::new(raw) };
    if cnt == 0 {
      // SAFETY: `guard` owns the only token produced by the decomposition above.
      return (Ok(0), unsafe { guard.into_batch() });
    }
    // One empty slot would consume a datagram without delivering it, so the
    // whole batch is refused before the system call.
    if let Err(err) = check_udp_batch_cap(slice_li[..cnt].iter().map(|slot| slot.len)) {
      // SAFETY: `guard` owns the only token produced by the decomposition above.
      return (Err(err), unsafe { guard.into_batch() });
    }
    // The optimistic adoption bit lets the first receive skip a wait; a
    // `WouldBlock` clears it and parks.
    let res = ready_op(sock, Side::Read, || {
      Attempt::opt(recv_batch_raw::<H>(
        fd,
        &mut slice_li[..cnt],
        &mut meta_li[..cnt],
      ))
    })
    .await;
    match res {
      Ok(n) => {
        // SAFETY: `guard` owns the only token produced by the decomposition above.
        let mut batch = unsafe { guard.into_batch() };
        // SAFETY: `n` datagrams were written into the first `n` slots, and
        // their reported lengths cannot exceed the capacities offered.
        unsafe { batch.set_batch_len(&meta_li[..n]) };
        (Ok(n), batch)
      }
      // SAFETY: `guard` owns the only token produced by the decomposition above.
      Err(err) => (Err(err), unsafe { guard.into_batch() }),
    }
  }
}

/// Sends a batch of datagrams with one system call.
pub fn udp_send_batch<'a, H: ReactorHost + UdpBatchHost, B: UdpBatch>(
  driver: &'a H,
  sock: &'a Sock<H>,
  batch: B,
) -> impl Future<Output = BufResult<usize, B>> + use<'a, H, B> {
  let target = sock_target(driver, sock);
  async move {
    let fd = match target {
      Ok(fd) => fd,
      Err(err) => return (Err(err), batch),
    };
    let want = batch.batch_len().min(BATCH_MAX);
    if want == 0 {
      return (Ok(0), batch);
    }
    let mut slice_li = [IoSliceRaw::EMPTY; BATCH_MAX];
    let mut addr_li = [META_ZERO.addr; BATCH_MAX];
    let (raw, cnt) = batch.into_raw_batch(&mut slice_li[..want], &mut addr_li[..want]);
    // SAFETY: `raw` is the token of the matching `into_raw_batch` call and is un-restored.
    let guard = unsafe { BatchRawGuard::<B>::new(raw) };
    if cnt == 0 {
      // SAFETY: `guard` owns the only token produced by the decomposition above.
      return (Ok(0), unsafe { guard.into_batch() });
    }
    // A fresh socket assumes write readiness, so the first batch reaches the
    // kernel directly; only a `WouldBlock` clears the bit and parks.
    let res = ready_op(sock, Side::Write, || {
      // The cache is read after the park, so a `udp_connect` that ran on this
      // core while the task waited is already reflected here.
      let peer = sock.cached_peer();
      Attempt::opt(send_batch_raw::<H>(
        fd,
        peer,
        &slice_li[..cnt],
        &addr_li[..cnt],
        sock.is_dual_stack_v6(),
      ))
    })
    .await;
    // SAFETY: `guard` owns the only token produced by the decomposition above.
    (res, unsafe { guard.into_batch() })
  }
}

/// Sends coalesced segments of `seg_size` bytes each with one system call.
pub fn udp_send_gso<'a, H: ReactorHost + UdpBatchHost, B: IoBuf>(
  driver: &'a H,
  sock: &'a Sock<H>,
  buf: B,
  addr: SocketAddr,
  seg_size: u16,
) -> impl Future<Output = BufResult<usize, B>> + use<'a, H, B> {
  let target = sock_target(driver, sock);
  async move {
    let fd = match target {
      Ok(fd) => fd,
      Err(err) => return (Err(err), buf),
    };
    if seg_size == 0 {
      return (Err(IoError::invalid_input(TXT_SEG_ZERO)), buf);
    }
    let total = buf.buf_len();
    if total == 0 {
      return (Ok(0), buf);
    }
    let seg = usize::from(seg_size);
    #[cfg(target_os = "linux")]
    let max_payload = max_gso_payload(addr);
    let mut off = 0usize;
    #[cfg(target_os = "linux")]
    let ready = sock.ready();
    while off < total {
      #[cfg(target_os = "linux")]
      let gso_on = !ready.gso_disabled();
      #[cfg(target_os = "linux")]
      let seg_cap = if gso_on {
        gso_seg_cnt(seg, max_payload, BATCH_MAX)
      } else {
        BATCH_MAX
      };
      #[cfg(not(target_os = "linux"))]
      let seg_cap = BATCH_MAX;
      let mut seg_li: [&[u8]; BATCH_MAX] = [&[]; BATCH_MAX];
      let mut cnt = 0;
      for part in buf.as_init()[off..].chunks(seg).take(seg_cap) {
        seg_li[cnt] = part;
        cnt += 1;
      }
      // A fresh socket assumes write readiness, so the first batch reaches the
      // kernel directly; only a `WouldBlock` clears the bit and parks.
      let res = ready_op(sock, Side::Write, || {
        // Read after the park so a `udp_connect` on this core is reflected.
        let peer = sock.cached_peer();
        // The state is re-read every attempt: a rejected segment call turns
        // coalescing off, and a retry must not repeat that doomed call.
        #[cfg(target_os = "linux")]
        let out = if cnt > 1 && !sock.ready().gso_disabled() {
          send_gso_seg_raw::<H>(fd, sock, &seg_li[..cnt], addr, seg_size)
        } else {
          send_gso_raw::<H>(
            fd,
            peer,
            &seg_li[..cnt],
            addr,
            seg_size,
            sock.is_dual_stack_v6(),
          )
        };
        #[cfg(not(target_os = "linux"))]
        let out = send_gso_raw::<H>(
          fd,
          peer,
          &seg_li[..cnt],
          addr,
          seg_size,
          sock.is_dual_stack_v6(),
        );
        Attempt::opt(out)
      })
      .await;
      match res {
        Ok(0) => {
          return (
            Err(IoError::from(io::Error::new(
              io::ErrorKind::WriteZero,
              TXT_ZERO_PROGRESS,
            ))),
            buf,
          );
        }
        Ok(n) => off += n,
        Err(err) => return (Err(err), buf),
      }
    }
    (Ok(off), buf)
  }
}

/// Tries one receive without waiting.
pub fn try_recv_from<H: ReactorHost>(
  driver: &H,
  sock: &Sock<H>,
  buf: &mut [u8],
) -> Option<IoResult<(usize, SocketAddr)>> {
  let fd = match sock_target(driver, sock) {
    Ok(fd) => fd,
    Err(err) => return Some(Err(err)),
  };
  // A zero-length receive would consume a datagram the caller never reads.
  if let Err(err) = check_udp_cap(buf.len()) {
    return Some(Err(err));
  }
  recv_from_raw(fd, buf.as_mut_ptr(), buf.len())
}

/// Tries one connected receive without waiting.
///
/// `None` is returned strictly when the kernel reports `WouldBlock`; the source
/// address is omitted because only the peer can deliver to this socket.
pub fn try_recv_connected<H: ReactorHost>(
  driver: &H,
  sock: &Sock<H>,
  buf: &mut [u8],
) -> Option<IoResult<usize>> {
  let fd = match sock_target(driver, sock) {
    Ok(fd) => fd,
    Err(err) => return Some(Err(err)),
  };
  // A zero-length receive would consume a datagram the caller never reads.
  if let Err(err) = check_udp_cap(buf.len()) {
    return Some(Err(err));
  }
  recv_connected_raw(fd, buf.as_mut_ptr(), buf.len())
}

/// Tries one send without waiting.
pub fn try_send_to<H: ReactorHost>(
  driver: &H,
  sock: &Sock<H>,
  buf: &[u8],
  addr: SocketAddr,
) -> Option<IoResult<usize>> {
  let fd = match sock_target(driver, sock) {
    Ok(fd) => fd,
    Err(err) => return Some(Err(err)),
  };
  send_to_raw::<H>(
    fd,
    sock.cached_peer(),
    buf.as_ptr(),
    buf.len(),
    addr,
    sock.is_dual_stack_v6(),
  )
}

/// Tries one batched receive without waiting.
pub fn try_recv_batch<H: ReactorHost + UdpBatchHost>(
  driver: &H,
  sock: &Sock<H>,
  buf_li: &mut [&mut [u8]],
  meta_li: &mut [UdpPktMeta],
) -> Option<IoResult<usize>> {
  let fd = match sock_target(driver, sock) {
    Ok(fd) => fd,
    Err(err) => return Some(Err(err)),
  };
  let cnt = batch_recv_cnt(buf_li.len(), meta_li.len(), BATCH_MAX);
  if cnt == 0 {
    return Some(Ok(0));
  }
  // One empty slot would consume a datagram without delivering it, so the
  // whole batch is refused before the system call.
  if let Err(err) = check_udp_batch_cap(buf_li.iter().take(cnt).map(|buf| buf.len())) {
    return Some(Err(err));
  }
  let mut slice_li = [IoSliceMutRaw::EMPTY; BATCH_MAX];
  for (slot, buf) in slice_li.iter_mut().zip(buf_li.iter_mut()).take(cnt) {
    *slot = IoSliceMutRaw {
      ptr: buf.as_mut_ptr(),
      len: buf.len(),
    };
  }
  recv_batch_raw::<H>(fd, &mut slice_li[..cnt], &mut meta_li[..cnt])
}

/// Tries one batched send without waiting.
pub fn try_send_batch<H: ReactorHost + UdpBatchHost>(
  driver: &H,
  sock: &Sock<H>,
  pkt_li: &[&[u8]],
  addr_li: &[SocketAddr],
) -> Option<IoResult<usize>> {
  let fd = match sock_target(driver, sock) {
    Ok(fd) => fd,
    Err(err) => return Some(Err(err)),
  };
  // Packets without any destination would silently disappear, so the queue
  // shape is rejected instead of reporting a bogus zero-send.
  let cnt = match batch_send_cnt(pkt_li.len(), addr_li.len(), BATCH_MAX) {
    Ok(cnt) => cnt,
    Err(err) => return Some(Err(err)),
  };
  if cnt == 0 {
    return Some(Ok(0));
  }
  let mut slice_li = [IoSliceRaw::EMPTY; BATCH_MAX];
  for (slot, pkt) in slice_li.iter_mut().zip(pkt_li).take(cnt) {
    *slot = IoSliceRaw {
      ptr: pkt.as_ptr(),
      len: pkt.len(),
    };
  }
  send_batch_raw::<H>(
    fd,
    sock.cached_peer(),
    &slice_li[..cnt],
    addr_li,
    sock.is_dual_stack_v6(),
  )
}

/// Tries one coalesced send without waiting.
pub fn try_send_gso<H: ReactorHost + UdpBatchHost>(
  driver: &H,
  sock: &Sock<H>,
  seg_li: &[&[u8]],
  addr: SocketAddr,
  seg_size: u16,
) -> Option<IoResult<usize>> {
  let fd = match sock_target(driver, sock) {
    Ok(fd) => fd,
    Err(err) => return Some(Err(err)),
  };
  if seg_size == 0 {
    return Some(Err(IoError::invalid_input(TXT_SEG_ZERO)));
  }
  if seg_li.is_empty() {
    return Some(Ok(0));
  }
  // A table wider than one syscall cannot be split transparently: the caller
  // would never learn that the tail stayed behind, so the shape is rejected.
  if let Err(err) = check_gso_seg_cnt(seg_li.len()) {
    return Some(Err(err));
  }
  #[cfg(target_os = "linux")]
  if !sock.ready().gso_disabled() && seg_li.len() > 1 {
    return send_gso_seg_raw::<H>(fd, sock, seg_li, addr, seg_size);
  }
  send_gso_raw::<H>(
    fd,
    sock.cached_peer(),
    seg_li,
    addr,
    seg_size,
    sock.is_dual_stack_v6(),
  )
}
