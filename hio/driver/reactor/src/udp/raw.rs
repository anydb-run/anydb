//! Single-datagram system calls and the coalesced send fallback.

use std::{
  io, mem::MaybeUninit, net::SocketAddr, os::fd::RawFd, ptr::from_mut, slice::from_raw_parts_mut,
};

#[cfg(target_os = "linux")]
use hio_posix::net_ext::{hdr_ptr, is_gso_err, put_seg_cmsg};
use hio_posix::{
  err::{retry_eintr_size, would_block},
  net::SockAddrBuf,
  net_ext::{
    BATCH_MAX, CTRL_BYTE_CNT, CTRL_WORD_CNT, MsghdrX, check_dest, empty_msg, fill_send_msg_x,
    hdr_mut, same_sock_addr, set_datalen, take_recv_meta,
  },
};
use hio_trait::{IoError, IoResult, IoSliceRaw, TXT_SEG_ZERO, UdpPktMeta, batch_byte_cnt};
#[cfg(target_os = "linux")]
use hio_trait::{gso_fit_cnt, max_gso_payload};
#[cfg(target_os = "linux")]
use libc::sendmsg;
use libc::{EISCONN, MSG_DONTWAIT, iovec, recv, recvfrom, recvmsg, send, sendto};

use super::batch::UdpBatchHost;
use crate::host::ReactorHost;
#[cfg(target_os = "linux")]
use crate::net::Sock;

/// Receives one datagram without waiting.
///
/// `dst` must name `cap` writable bytes owned by the caller. `None` is returned
/// strictly when the kernel reports `WouldBlock`.
pub(super) fn recv_from_raw(
  fd: RawFd,
  dst: *mut u8,
  cap: usize,
) -> Option<IoResult<(usize, SocketAddr)>> {
  let mut sa = SockAddrBuf::uninit();
  match retry_eintr_size(|| {
    // SAFETY: `dst` names `cap` writable bytes owned by the caller, `sa` owns one
    // address buffer and reports its capacity, and `fd` is a live socket.
    unsafe {
      recvfrom(
        fd,
        dst.cast(),
        cap,
        MSG_DONTWAIT,
        sa.as_mut_ptr(),
        sa.len_mut(),
      )
    }
  }) {
    Ok(n) => {
      // An empty buffer still receives a zero-byte datagram, which is why the
      // length is not rejected up front.
      Some(sa.to_addr().map(|addr| (n, addr)))
    }
    Err(err) if would_block(&err) => None,
    Err(err) => Some(Err(err)),
  }
}

/// Receives one datagram on a connected socket without waiting.
///
/// The kernel has already filtered every datagram that does not come from the
/// peer, so the call omits the address buffer and skips its copy. `dst` must
/// name `cap` writable bytes owned by the caller. `None` is returned strictly
/// when the kernel reports `WouldBlock`.
pub(super) fn recv_connected_raw(fd: RawFd, dst: *mut u8, cap: usize) -> Option<IoResult<usize>> {
  match retry_eintr_size(|| {
    // SAFETY: `dst` names `cap` writable bytes owned by the caller, and `fd` is
    // a live connected socket this loop owns.
    unsafe { recv(fd, dst.cast(), cap, MSG_DONTWAIT) }
  }) {
    Ok(n) => Some(Ok(n)),
    Err(err) if would_block(&err) => None,
    Err(err) => Some(Err(err)),
  }
}

/// Sends one datagram without waiting.
///
/// `src` must name `len` readable bytes owned by the caller. `None` is returned
/// strictly when the kernel reports `WouldBlock`. A cached `peer` fixes the
/// socket to that destination, so a matching address uses the cheaper connected
/// call and any other address fails without a system call.
pub(super) fn send_to_raw<H: ReactorHost>(
  fd: RawFd,
  peer: Option<SocketAddr>,
  src: *const u8,
  len: usize,
  addr: SocketAddr,
  dual_stack_v6: bool,
) -> Option<IoResult<usize>> {
  if let Some(peer) = peer {
    return if same_sock_addr(peer, addr) {
      send_connected_raw::<H>(fd, src, len)
    } else {
      Some(Err(IoError::from(io::Error::from_raw_os_error(EISCONN))))
    };
  }
  let sa = SockAddrBuf::from_addr_for(addr, dual_stack_v6);
  match retry_eintr_size(|| {
    // SAFETY: `src` names `len` readable bytes owned by the caller, `sa` owns the
    // destination bytes with their exact length, and `fd` is a live socket.
    unsafe {
      sendto(
        fd,
        src.cast(),
        len,
        MSG_DONTWAIT | H::SEND_FLAG,
        sa.as_ptr(),
        sa.addr_len(),
      )
    }
  }) {
    Ok(n) => Some(Ok(n)),
    Err(err) if would_block(&err) => None,
    Err(err) => Some(Err(err)),
  }
}

/// Sends one datagram on a socket already fixed to its peer.
pub(super) fn send_connected_raw<H: ReactorHost>(
  fd: RawFd,
  src: *const u8,
  len: usize,
) -> Option<IoResult<usize>> {
  match retry_eintr_size(|| {
    // SAFETY: `src` names `len` readable bytes owned by the caller, and `fd` is a
    // live connected socket this loop owns.
    unsafe { send(fd, src.cast(), len, MSG_DONTWAIT | H::SEND_FLAG) }
  }) {
    Ok(n) => Some(Ok(n)),
    Err(err) if would_block(&err) => None,
    Err(err) => Some(Err(err)),
  }
}

/// Receives one datagram and its ancillary metadata without waiting.
pub(super) fn recv_meta_from_raw(
  fd: RawFd,
  dst: *mut u8,
  cap: usize,
) -> Option<IoResult<UdpPktMeta>> {
  let mut iov = iovec {
    iov_base: dst.cast(),
    iov_len: cap,
  };
  let mut sa = SockAddrBuf::uninit();
  let mut ctrl = MaybeUninit::<[u64; CTRL_WORD_CNT]>::uninit();
  let mut msg = empty_msg();
  {
    let hdr = hdr_mut(&mut msg);
    hdr.msg_name = sa.as_mut_ptr().cast();
    hdr.msg_iov = from_mut(&mut iov);
    hdr.msg_iovlen = 1;
    hdr.msg_control = ctrl.as_mut_ptr().cast();
  }
  match retry_eintr_size(|| {
    let hdr = hdr_mut(&mut msg);
    hdr.msg_namelen = sa.addr_len() as _;
    hdr.msg_controllen = CTRL_BYTE_CNT as _;
    hdr.msg_flags = 0;
    // SAFETY: `hdr` points at live `iov`, `sa`, and stack `ctrl` buffers, and `fd` is open.
    unsafe { recvmsg(fd, from_mut(hdr), MSG_DONTWAIT) }
  }) {
    Ok(n) => {
      set_datalen(&mut msg, n);
      Some(take_recv_meta(&msg, &mut sa, cap))
    }
    Err(err) if would_block(&err) => None,
    Err(err) => Some(Err(err)),
  }
}

/// Sends up to [`BATCH_MAX`] coalesced segments in one `sendmsg(UDP_SEGMENT)`.
#[cfg(target_os = "linux")]
pub(super) fn send_gso_seg_raw<H: ReactorHost + UdpBatchHost>(
  fd: RawFd,
  sock: &Sock<H>,
  seg_li: &[&[u8]],
  addr: SocketAddr,
  seg_size: u16,
) -> Option<IoResult<usize>> {
  let peer = sock.cached_peer();
  let dual_stack_v6 = sock.is_dual_stack_v6();
  let max_payload = max_gso_payload(addr);
  let max_cnt = seg_li.len().min(BATCH_MAX);
  let cnt = gso_fit_cnt(&seg_li[..max_cnt], max_payload);
  if cnt <= 1 {
    return if cnt == 0 {
      Some(Ok(0))
    } else {
      send_to_raw::<H>(
        fd,
        peer,
        seg_li[0].as_ptr(),
        seg_li[0].len(),
        addr,
        dual_stack_v6,
      )
    };
  }
  if let Err(err) = check_dest(peer, &[addr]) {
    return Some(Err(err));
  }
  let sa = SockAddrBuf::from_addr_for(addr, dual_stack_v6);
  let mut iov_li = [const { MaybeUninit::<iovec>::uninit() }; BATCH_MAX];
  for (slot, seg) in iov_li.iter_mut().zip(seg_li).take(cnt) {
    slot.write(iovec {
      iov_base: seg.as_ptr().cast_mut().cast(),
      iov_len: seg.len(),
    });
  }
  let mut ctrl = [0u64; CTRL_WORD_CNT];
  let control = put_seg_cmsg(&mut ctrl, seg_size);
  let mut msg = empty_msg();
  // `check_dest` above passed, so a cached peer equals `addr` here; sending the
  // coalesced run without an address skips the per-call `EISCONN` rejection.
  {
    let hdr = hdr_mut(&mut msg);
    if peer.is_none() {
      hdr.msg_name = sa.as_ptr().cast_mut().cast();
      hdr.msg_namelen = sa.addr_len() as _;
    }
    hdr.msg_iov = iov_li.as_mut_ptr().cast();
    hdr.msg_iovlen = cnt as _;
    hdr.msg_control = ctrl.as_mut_ptr().cast();
    hdr.msg_controllen = control as _;
  }
  match retry_eintr_size(|| {
    // SAFETY: `msg` points at `cnt` live `iovec` entries, `sa`, and `ctrl`.
    unsafe { sendmsg(fd, hdr_ptr(&msg), MSG_DONTWAIT | H::SEND_FLAG) }
  }) {
    Ok(n) => Some(Ok(n)),
    Err(err) if would_block(&err) => None,
    Err(err) if is_gso_err(&err) => {
      sock.ready().gso_aux.disable_gso();
      send_gso_raw::<H>(fd, peer, seg_li, addr, seg_size, dual_stack_v6)
    }
    Err(err) => Some(Err(err)),
  }
}

/// Sends up to [`BATCH_MAX`] segments of one coalesced request as individual datagrams.
pub(super) fn send_gso_raw<H: ReactorHost + UdpBatchHost>(
  fd: RawFd,
  peer: Option<SocketAddr>,
  seg_li: &[&[u8]],
  addr: SocketAddr,
  seg_size: u16,
  dual_stack_v6: bool,
) -> Option<IoResult<usize>> {
  if seg_size == 0 {
    return Some(Err(IoError::invalid_input(TXT_SEG_ZERO)));
  }
  if seg_li.is_empty() {
    return Some(Ok(0));
  }
  if let Err(err) = check_dest(peer, &[addr]) {
    return Some(Err(err));
  }
  let cnt = seg_li.len().min(BATCH_MAX);
  let mut hdr_li = [const { MaybeUninit::<MsghdrX>::uninit() }; BATCH_MAX];
  let mut iov_li = [const { MaybeUninit::<iovec>::uninit() }; BATCH_MAX];
  // `check_dest` above passed, so a cached peer equals `addr` here and the
  // headers go out without an address.
  let sa = peer
    .is_none()
    .then(|| SockAddrBuf::from_addr_for(addr, dual_stack_v6));
  for ((hdr, iov), seg) in hdr_li
    .iter_mut()
    .zip(iov_li.iter_mut())
    .zip(seg_li.iter())
    .take(cnt)
  {
    let pkt = IoSliceRaw {
      ptr: seg.as_ptr(),
      len: seg.len(),
    };
    fill_send_msg_x(hdr, iov, pkt, sa.as_ref());
  }
  // SAFETY: `hdr_li[..cnt]` was initialized above, and the exclusive slice lets
  // the kernel write each message's trailing length back without aliasing.
  let hdr_slice = unsafe { from_raw_parts_mut(hdr_li.as_mut_ptr().cast::<MsghdrX>(), cnt) };
  match H::send_batch(fd, hdr_slice) {
    Some(Ok(n)) => Some(Ok(batch_byte_cnt(seg_li, n))),
    other => other,
  }
}
