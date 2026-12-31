//! Batched datagram message headers, ancillary metadata and shared batch loops.

use std::{
  io,
  mem::{MaybeUninit, size_of, zeroed},
  net::SocketAddr,
  slice::from_raw_parts_mut,
};
#[cfg(not(target_os = "linux"))]
use std::{
  mem::offset_of,
  ops::{Deref, DerefMut},
};
#[cfg(target_os = "linux")]
use std::{os::fd::RawFd, ptr::null_mut};

use hio_trait::{
  IoError, IoResult, IoSliceMutRaw, IoSliceRaw, UdpPktMeta, batch_recv_cnt, batch_send_cnt,
};
use libc::{
  CMSG_DATA, CMSG_FIRSTHDR, CMSG_LEN, CMSG_NXTHDR, EISCONN, IP_RECVTOS, IP_TOS, IPPROTO_IP,
  IPPROTO_IPV6, IPV6_RECVTCLASS, IPV6_TCLASS, MSG_TRUNC, c_int, cmsghdr, iovec, msghdr,
};
#[cfg(target_os = "linux")]
use libc::{
  CMSG_SPACE, EINVAL, EIO, ENOPROTOOPT, EOPNOTSUPP, EPERM, MSG_DONTWAIT, SOL_UDP, c_uint, mmsghdr,
  recvmmsg, sendmmsg,
};

#[cfg(target_os = "linux")]
use crate::err::{retry_eintr, would_block};
use crate::{net::SockAddrBuf, net_ext::same_sock_addr};

/// Datagrams one batched UDP call may carry.
pub const BATCH_MAX: usize = 64;

/// 64-bit words reserved for the ancillary data of one message.
pub const CTRL_WORD_CNT: usize = 8;

/// Bytes reserved for the ancillary data of one message.
pub const CTRL_BYTE_CNT: usize = CTRL_WORD_CNT * size_of::<u64>();

/// Bits of the traffic-class byte that carry the ECN code point.
pub const ECN_MASK: u8 = 0x03;

/// `SOL_UDP` send segmentation offload option.
#[cfg(target_os = "linux")]
pub const UDP_SEGMENT: c_int = 103;

/// `SOL_UDP` receive coalescing option.
#[cfg(target_os = "linux")]
pub const UDP_GRO: c_int = 104;

/// Segment size used to probe `UDP_SEGMENT` support.
#[cfg(target_os = "linux")]
pub const GSO_PROBE_SEG: c_int = 1400;

/// Cached state before the `UDP_SEGMENT` probe ran.
#[cfg(target_os = "linux")]
pub const GSO_UNKNOWN: u8 = 0;

/// Cached state when the `UDP_SEGMENT` probe succeeded.
#[cfg(target_os = "linux")]
pub const GSO_OK: u8 = 1;

/// Cached state when `UDP_SEGMENT` was rejected or disabled.
#[cfg(target_os = "linux")]
pub const GSO_OFF: u8 = 2;

/// Cached state when the probe succeeded but the neutral reset failed.
///
/// The kernel keeps segmenting at [`GSO_PROBE_SEG`] and the option can no
/// longer be reverted, so every later send reports exactly that size as its
/// largest segment and offload counts as disabled.
#[cfg(target_os = "linux")]
pub const GSO_STUCK: u8 = 3;

const _: () = assert!(CTRL_BYTE_CNT >= size_of::<cmsghdr>() + size_of::<c_int>());

/// One message header plus the payload length the kernel reported.
///
/// On Linux `recvmmsg`/`sendmmsg` take `libc::mmsghdr` directly, so the
/// platform struct is the header; on non-Linux (Darwin `recvmsg_x`) the header
/// matches `msghdr_x` and appends the length.
#[cfg(target_os = "linux")]
pub type MsghdrX = mmsghdr;

/// One message header plus the payload length the kernel reported.
///
/// XNU's private `recvmsg_x` appends that count as `msg_datalen`.
#[cfg(not(target_os = "linux"))]
#[repr(C)]
#[derive(Clone, Copy)]
pub struct MsghdrX {
  /// Header the kernel reads and writes.
  pub hdr: msghdr,
  /// Byte length of the data in `msg_iov`.
  pub datalen: usize,
}

#[cfg(not(target_os = "linux"))]
impl MsghdrX {
  /// Header with a null address, no vectors and no ancillary data.
  pub const EMPTY: Self = Self {
    // SAFETY: an all-zero `msghdr` is a valid value; helpers assign every field
    // the kernel reads before submission.
    hdr: unsafe { zeroed() },
    datalen: 0,
  };
}

#[cfg(not(target_os = "linux"))]
const _: () = assert!(size_of::<MsghdrX>() == size_of::<msghdr>() + size_of::<usize>());
#[cfg(not(target_os = "linux"))]
const _: () = assert!(offset_of!(MsghdrX, datalen) == size_of::<msghdr>());

#[cfg(not(target_os = "linux"))]
impl Deref for MsghdrX {
  type Target = msghdr;

  #[inline]
  fn deref(&self) -> &msghdr {
    &self.hdr
  }
}

#[cfg(not(target_os = "linux"))]
impl DerefMut for MsghdrX {
  #[inline]
  fn deref_mut(&mut self) -> &mut msghdr {
    &mut self.hdr
  }
}

/// Header with a null address, no vectors and no ancillary data.
#[cfg(target_os = "linux")]
#[inline]
pub fn empty_msg() -> MsghdrX {
  // SAFETY: an all-zero `mmsghdr` is a valid C struct layout; helpers assign
  // every field the kernel reads before submission.
  unsafe { zeroed() }
}

/// Header with a null address, no vectors and no ancillary data.
#[cfg(not(target_os = "linux"))]
#[inline]
pub const fn empty_msg() -> MsghdrX {
  MsghdrX::EMPTY
}

/// Borrows the standard message-header prefix of `msg`.
#[cfg(target_os = "linux")]
#[inline]
pub fn hdr(msg: &MsghdrX) -> &msghdr {
  &msg.msg_hdr
}

/// Borrows the standard message-header prefix of `msg`.
#[cfg(not(target_os = "linux"))]
#[inline]
pub fn hdr(msg: &MsghdrX) -> &msghdr {
  &msg.hdr
}

/// Mutably borrows the standard message-header prefix of `msg`.
#[cfg(target_os = "linux")]
#[inline]
pub fn hdr_mut(msg: &mut MsghdrX) -> &mut msghdr {
  &mut msg.msg_hdr
}

/// Mutably borrows the standard message-header prefix of `msg`.
#[cfg(not(target_os = "linux"))]
#[inline]
pub fn hdr_mut(msg: &mut MsghdrX) -> &mut msghdr {
  &mut msg.hdr
}

/// Pointer to the standard message-header prefix of `msg`.
#[inline]
pub fn hdr_ptr(msg: &MsghdrX) -> *const msghdr {
  hdr(msg)
}

/// Stores the received byte count reported by a single `recvmsg` call.
#[cfg(target_os = "linux")]
#[inline]
pub fn set_datalen(msg: &mut MsghdrX, len: usize) {
  msg.msg_len = len as _;
}

/// Stores the received byte count reported by a single `recvmsg` call.
#[cfg(not(target_os = "linux"))]
#[inline]
pub fn set_datalen(msg: &mut MsghdrX, len: usize) {
  msg.datalen = len;
}

/// Converts `MSG_*` flags to the type `recvmmsg`/`sendmmsg` take.
///
/// glibc declares the flag argument as `c_int` while musl declares it as
/// `c_uint`, so the conversion disappears at compile time.
#[cfg(all(target_os = "linux", target_env = "musl"))]
#[inline]
const fn mmsg_flag(flag: c_int) -> c_uint {
  flag as c_uint
}

#[cfg(all(target_os = "linux", not(target_env = "musl")))]
#[inline]
const fn mmsg_flag(flag: c_int) -> c_int {
  flag
}

/// Fills one receive `mmsghdr`, its vector entry and its address buffer.
#[cfg(target_os = "linux")]
#[inline]
pub fn fill_recv_mmsg(
  hdr_slot: &mut MaybeUninit<mmsghdr>,
  iov_slot: &mut MaybeUninit<iovec>,
  sa_slot: &mut MaybeUninit<SockAddrBuf>,
  ctrl: *mut [u64; CTRL_WORD_CNT],
  slot: IoSliceMutRaw,
) {
  let iov_ptr = iov_slot.write(iovec {
    iov_base: slot.ptr.cast(),
    iov_len: slot.len,
  });
  let sa = sa_slot.write(SockAddrBuf::uninit());
  // SAFETY: `mmsghdr` is a plain C struct valid when zeroed; every field the
  // kernel reads is assigned below.
  let mut msg: mmsghdr = unsafe { zeroed() };
  msg.msg_hdr.msg_name = sa.as_mut_ptr().cast();
  msg.msg_hdr.msg_namelen = sa.addr_len();
  msg.msg_hdr.msg_iov = iov_ptr;
  msg.msg_hdr.msg_iovlen = 1 as _;
  msg.msg_hdr.msg_control = ctrl.cast();
  msg.msg_hdr.msg_controllen = CTRL_BYTE_CNT as _;
  hdr_slot.write(msg);
}

/// Fills one send `mmsghdr` and its vector entry from raw parts.
///
/// `sa` is `None` on a connected socket whose destination is the fixed peer: a
/// named destination makes the kernel answer `EISCONN` once per call before a
/// retry drops it, so the cheaper address-less header sends the same datagram.
#[cfg(target_os = "linux")]
#[inline]
pub fn fill_send_mmsg(
  hdr_slot: &mut MaybeUninit<mmsghdr>,
  iov_slot: &mut MaybeUninit<iovec>,
  pkt: IoSliceRaw,
  sa: Option<&SockAddrBuf>,
) {
  let iov_ptr = iov_slot.write(iovec {
    iov_base: pkt.ptr.cast_mut().cast(),
    iov_len: pkt.len,
  });
  // SAFETY: `mmsghdr` is a plain C struct valid when zeroed; every field the
  // kernel reads is assigned below.
  let mut msg: mmsghdr = unsafe { zeroed() };
  if let Some(sa) = sa {
    msg.msg_hdr.msg_name = sa.as_ptr().cast_mut().cast();
    msg.msg_hdr.msg_namelen = sa.addr_len();
  }
  msg.msg_hdr.msg_iov = iov_ptr;
  msg.msg_hdr.msg_iovlen = 1 as _;
  hdr_slot.write(msg);
}

/// Fills one receive header, its vector entry, its address and its control
/// buffer from raw parts.
#[cfg(target_os = "linux")]
#[inline]
pub fn fill_recv_msg_x(
  hdr_slot: &mut MaybeUninit<MsghdrX>,
  iov_slot: &mut MaybeUninit<iovec>,
  sa_slot: &mut MaybeUninit<SockAddrBuf>,
  ctrl: *mut [u64; CTRL_WORD_CNT],
  slot: IoSliceMutRaw,
) {
  fill_recv_mmsg(hdr_slot, iov_slot, sa_slot, ctrl, slot);
}

/// Fills one receive header, its vector entry, its address and its control
/// buffer from raw parts.
#[cfg(not(target_os = "linux"))]
pub fn fill_recv_msg_x(
  hdr_slot: &mut MaybeUninit<MsghdrX>,
  iov_slot: &mut MaybeUninit<iovec>,
  sa_slot: &mut MaybeUninit<SockAddrBuf>,
  ctrl: *mut [u64; CTRL_WORD_CNT],
  slot: IoSliceMutRaw,
) {
  let iov_ptr = iov_slot.write(iovec {
    iov_base: slot.ptr.cast(),
    iov_len: slot.len,
  });
  let sa = sa_slot.write(SockAddrBuf::uninit());
  let mut msg = MsghdrX::EMPTY;
  msg.msg_name = sa.as_mut_ptr().cast();
  msg.msg_namelen = sa.addr_len() as _;
  msg.msg_iov = iov_ptr;
  msg.msg_iovlen = 1;
  msg.msg_control = ctrl.cast();
  msg.msg_controllen = CTRL_BYTE_CNT as _;
  hdr_slot.write(msg);
}

/// Fills one send header, its vector entry and its destination from raw parts.
#[cfg(target_os = "linux")]
#[inline]
pub fn fill_send_msg_x(
  hdr_slot: &mut MaybeUninit<MsghdrX>,
  iov_slot: &mut MaybeUninit<iovec>,
  pkt: IoSliceRaw,
  sa: Option<&SockAddrBuf>,
) {
  fill_send_mmsg(hdr_slot, iov_slot, pkt, sa);
}

/// Fills one send header, its vector entry and its destination from raw parts.
#[cfg(not(target_os = "linux"))]
pub fn fill_send_msg_x(
  hdr_slot: &mut MaybeUninit<MsghdrX>,
  iov_slot: &mut MaybeUninit<iovec>,
  pkt: IoSliceRaw,
  sa: Option<&SockAddrBuf>,
) {
  let iov_ptr = iov_slot.write(iovec {
    iov_base: pkt.ptr.cast_mut().cast(),
    iov_len: pkt.len,
  });
  let mut msg = MsghdrX::EMPTY;
  if let Some(sa) = sa {
    msg.msg_name = sa.as_ptr().cast_mut().cast();
    msg.msg_namelen = sa.addr_len() as _;
  }
  msg.msg_iov = iov_ptr;
  msg.msg_iovlen = 1;
  hdr_slot.write(msg);
}

/// Receives up to `hdr_li.len()` datagrams with one non-blocking `recvmmsg`.
///
/// `None` is returned strictly when the kernel reports `WouldBlock`; every
/// other outcome, including a real error, comes back as `Some`.
#[cfg(target_os = "linux")]
pub fn recv_mmsg_batch(fd: RawFd, hdr_li: &mut [mmsghdr]) -> Option<IoResult<usize>> {
  match retry_eintr(|| {
    // SAFETY: `hdr_li` holds one initialized header per message, each naming
    // live vectors, address storage and control buffers in the caller's frame.
    unsafe {
      recvmmsg(
        fd,
        hdr_li.as_mut_ptr(),
        hdr_li.len() as c_uint,
        mmsg_flag(MSG_DONTWAIT),
        null_mut(),
      )
    }
  }) {
    Ok(n) => Some(Ok(n as usize)),
    Err(err) if would_block(&err) => None,
    Err(err) => Some(Err(err)),
  }
}

/// Sends `hdr_li.len()` datagrams with one non-blocking `sendmmsg`.
///
/// `None` is returned strictly when the kernel reports `WouldBlock`; every
/// other outcome, including a real error, comes back as `Some`.
#[cfg(target_os = "linux")]
pub fn send_mmsg_batch(fd: RawFd, hdr_li: &mut [mmsghdr], flags: c_int) -> Option<IoResult<usize>> {
  match retry_eintr(|| {
    // SAFETY: `hdr_li` holds one initialized header per message, and the
    // exclusive slice lets `sendmmsg` write each `msg_len` back.
    unsafe {
      sendmmsg(
        fd,
        hdr_li.as_mut_ptr(),
        hdr_li.len() as c_uint,
        mmsg_flag(flags),
      )
    }
  }) {
    Ok(n) => Some(Ok(n as usize)),
    Err(err) if would_block(&err) => None,
    Err(err) => Some(Err(err)),
  }
}

/// Decodes the address, length and ancillary metadata of one received slot.
#[cfg(target_os = "linux")]
#[inline]
pub fn decode_mmsg_meta(hdr: &mmsghdr, sa: &mut SockAddrBuf, cap: usize) -> IoResult<UdpPktMeta> {
  // The kernel wrote the source address through `msg_name`, which points at
  // `sa`'s storage, and reported its length in `msg_namelen`.
  sa.set_len(hdr.msg_hdr.msg_namelen);
  let (gso_seg, ecn) = decode_cmsg(&hdr.msg_hdr);
  Ok(UdpPktMeta {
    addr: sa.to_addr()?,
    len: (hdr.msg_len as usize).min(cap),
    gso_seg,
    ecn,
    truncated: hdr.msg_hdr.msg_flags & MSG_TRUNC != 0,
  })
}

/// Reads the metadata of one received slot.
#[cfg(target_os = "linux")]
#[inline]
pub fn take_recv_meta(msg: &MsghdrX, sa: &mut SockAddrBuf, cap: usize) -> IoResult<UdpPktMeta> {
  decode_mmsg_meta(msg, sa, cap)
}

/// Reads the metadata of one received slot.
#[cfg(not(target_os = "linux"))]
pub fn take_recv_meta(msg: &MsghdrX, sa: &mut SockAddrBuf, cap: usize) -> IoResult<UdpPktMeta> {
  // `msg.msg_name` points at `sa`'s own storage, which the kernel filled, and
  // `msg_namelen` carries the length it wrote.
  sa.set_len(msg.msg_namelen);
  let (gso_seg, ecn) = decode_cmsg(&msg.hdr);
  Ok(UdpPktMeta {
    addr: sa.to_addr()?,
    len: msg.datalen.min(cap),
    gso_seg,
    ecn,
    truncated: msg.msg_flags & MSG_TRUNC != 0,
  })
}

/// Fills metadata for the first `n` received slots, preserving any valid prefix.
///
/// The kernel has already drained `n` datagrams from the socket queue. If slot
/// `0` fails to decode its source address, the failure is returned; if a later
/// slot `k > 0` fails after `k` valid datagrams were already decoded into
/// `meta_li[..k]`, `Ok(k)` is returned so the valid prefix is not lost.
pub fn decode_recv_meta(
  meta_li: &mut [UdpPktMeta],
  hdr_li: &[MsghdrX],
  sa_li: &mut [MaybeUninit<SockAddrBuf>],
  slice_li: &[IoSliceMutRaw],
  n: usize,
) -> IoResult<usize> {
  let mut decoded = 0usize;
  for ((meta, msg), (sa, slot)) in meta_li
    .iter_mut()
    .zip(hdr_li.iter())
    .zip(sa_li.iter_mut().zip(slice_li.iter()))
    .take(n)
  {
    // SAFETY: `sa_li[..cnt]` was initialized before the batch receive call.
    let sa = unsafe { sa.assume_init_mut() };
    match take_recv_meta(msg, sa, slot.len) {
      Ok(item) => {
        *meta = item;
        decoded += 1;
      }
      Err(err) => {
        return if decoded == 0 { Err(err) } else { Ok(decoded) };
      }
    }
  }
  Ok(decoded)
}

/// Receives up to [`BATCH_MAX`] datagrams through `recv_fn`.
///
/// `None` is returned strictly when `recv_fn` reports `WouldBlock`; every other
/// outcome comes back as `Some`.
pub fn recv_batch_with<F>(
  slice_li: &mut [IoSliceMutRaw],
  meta_li: &mut [UdpPktMeta],
  recv_fn: F,
) -> Option<IoResult<usize>>
where
  F: FnOnce(&mut [MsghdrX]) -> Option<IoResult<usize>>,
{
  let cnt = batch_recv_cnt(slice_li.len(), meta_li.len(), BATCH_MAX);
  if cnt == 0 {
    return Some(Ok(0));
  }
  let mut hdr_li = [const { MaybeUninit::<MsghdrX>::uninit() }; BATCH_MAX];
  let mut iov_li = [const { MaybeUninit::<iovec>::uninit() }; BATCH_MAX];
  let mut sa_li = [const { MaybeUninit::<SockAddrBuf>::uninit() }; BATCH_MAX];
  let mut ctrl_li = [const { MaybeUninit::<[u64; CTRL_WORD_CNT]>::uninit() }; BATCH_MAX];
  for (((msg, iov), (sa, ctrl)), slot) in hdr_li
    .iter_mut()
    .zip(iov_li.iter_mut())
    .zip(sa_li.iter_mut().zip(ctrl_li.iter_mut()))
    .zip(slice_li.iter().copied())
    .take(cnt)
  {
    fill_recv_msg_x(msg, iov, sa, ctrl.as_mut_ptr(), slot);
  }
  // SAFETY: `hdr_li[..cnt]` was just initialized above.
  let hdr_slice = unsafe { from_raw_parts_mut(hdr_li.as_mut_ptr().cast::<MsghdrX>(), cnt) };
  let n = match recv_fn(hdr_slice) {
    Some(Ok(n)) => n,
    other => return other,
  };
  Some(decode_recv_meta(
    meta_li, hdr_slice, &mut sa_li, slice_li, n,
  ))
}

/// Rejects destinations other than the peer of a connected socket.
pub fn check_dest(peer: Option<SocketAddr>, addr_li: &[SocketAddr]) -> IoResult<()> {
  let Some(peer) = peer else {
    return Ok(());
  };
  if addr_li.iter().all(|addr| same_sock_addr(peer, *addr)) {
    Ok(())
  } else {
    Err(IoError::from(io::Error::from_raw_os_error(EISCONN)))
  }
}

/// Sends up to [`BATCH_MAX`] datagrams through `send_fn`.
///
/// A single destination address broadcasts every packet to it; otherwise the
/// addresses pair one to one with the packets. An empty queue reports zero,
/// while queued packets without any destination are rejected with
/// `InvalidInput` instead of silently disappearing. `None` is returned strictly
/// when `send_fn` reports `WouldBlock`.
pub fn send_batch_with<F>(
  peer: Option<SocketAddr>,
  pkt_li: &[IoSliceRaw],
  addr_li: &[SocketAddr],
  dual_stack_v6: bool,
  send_fn: F,
) -> Option<IoResult<usize>>
where
  F: FnOnce(&mut [MsghdrX]) -> Option<IoResult<usize>>,
{
  let cnt = match batch_send_cnt(pkt_li.len(), addr_li.len(), BATCH_MAX) {
    Ok(cnt) => cnt,
    Err(err) => return Some(Err(err)),
  };
  if cnt == 0 {
    return Some(Ok(0));
  }
  let broadcast = addr_li.len() == 1;
  let dest_li = if broadcast {
    &addr_li[..1]
  } else {
    &addr_li[..cnt]
  };
  if let Err(err) = check_dest(peer, dest_li) {
    return Some(Err(err));
  }
  let mut hdr_li = [const { MaybeUninit::<MsghdrX>::uninit() }; BATCH_MAX];
  let mut iov_li = [const { MaybeUninit::<iovec>::uninit() }; BATCH_MAX];
  let mut sa_li = [const { MaybeUninit::<SockAddrBuf>::uninit() }; BATCH_MAX];
  // `check_dest` above passed, so a cached peer equals every destination here
  // and the headers can go out without an address at all.
  let connected = peer.is_some();
  if broadcast {
    let sa = if connected {
      None
    } else {
      let sa = sa_li[0].write(SockAddrBuf::from_addr_for(addr_li[0], dual_stack_v6));
      Some(&*sa)
    };
    for ((msg, iov), pkt) in hdr_li
      .iter_mut()
      .zip(iov_li.iter_mut())
      .zip(pkt_li.iter().copied())
      .take(cnt)
    {
      fill_send_msg_x(msg, iov, pkt, sa);
    }
  } else {
    for (((msg, iov), (sa_slot, pkt)), addr) in hdr_li
      .iter_mut()
      .zip(iov_li.iter_mut())
      .zip(sa_li.iter_mut().zip(pkt_li.iter().copied()))
      .zip(addr_li.iter().copied())
      .take(cnt)
    {
      let sa = if connected {
        None
      } else {
        let sa = sa_slot.write(SockAddrBuf::from_addr_for(addr, dual_stack_v6));
        Some(&*sa)
      };
      fill_send_msg_x(msg, iov, pkt, sa);
    }
  }
  // SAFETY: `hdr_li[..cnt]` was initialized above, and the exclusive slice lets
  // the kernel write each message's trailing length back without aliasing.
  let hdr_slice = unsafe { from_raw_parts_mut(hdr_li.as_mut_ptr().cast::<MsghdrX>(), cnt) };
  send_fn(hdr_slice)
}

/// Whether `err` reports that the kernel rejected segmentation offload.
#[cfg(target_os = "linux")]
#[inline]
pub fn is_gso_err(err: &IoError) -> bool {
  matches!(
    err.raw_os_error(),
    Some(EINVAL | EIO | ENOPROTOOPT | EPERM | EOPNOTSUPP)
  )
}

/// Reads `UDP_GRO` segment size and ECN code point from ancillary data.
///
/// Absent ancillary messages report zero, and a malformed payload is ignored
/// instead of reading outside the control buffer the kernel filled.
pub fn decode_cmsg(msg: &msghdr) -> (u16, u8) {
  #[cfg(target_os = "linux")]
  let mut gso_seg = 0u16;
  #[cfg(not(target_os = "linux"))]
  let gso_seg = 0u16;
  let mut ecn = 0u8;
  // SAFETY: `CMSG_LEN(0)` only computes the aligned header length and reads no
  // memory.
  let head_len = unsafe { CMSG_LEN(0) } as usize;
  let base = msg.msg_control.cast::<u8>();
  let total: usize = msg.msg_controllen as _;
  // SAFETY: `msg` describes a control buffer the kernel filled, so the first
  // message pointer is either null or inside that buffer.
  let mut cmsg = unsafe { CMSG_FIRSTHDR(msg) };
  while !cmsg.is_null() {
    // SAFETY: `cmsg` names one ancillary header inside the control buffer, so
    // its declared length is readable.
    let cmsg_len = unsafe { (*cmsg).cmsg_len } as usize;
    let off = cmsg.cast::<u8>().addr().wrapping_sub(base.addr());
    // A truncated or malformed message must never hand out a payload range that
    // reaches past the buffer the kernel filled.
    if cmsg_len < head_len || off.saturating_add(cmsg_len) > total {
      break;
    }
    // SAFETY: the bound above proves the whole message, header included, lies
    // inside the control buffer, so its fields and payload are readable.
    let (level, kind, data) = unsafe {
      (
        (*cmsg).cmsg_level,
        (*cmsg).cmsg_type,
        CMSG_DATA(cmsg).cast_const(),
      )
    };
    let payload = cmsg_len - head_len;
    match (level, kind) {
      #[cfg(target_os = "linux")]
      (SOL_UDP, UDP_GRO) => {
        if payload >= size_of::<c_int>() {
          // SAFETY: payload has at least one `c_int`, read unaligned.
          let val = unsafe { data.cast::<c_int>().read_unaligned() };
          gso_seg = val.clamp(0, c_int::from(u16::MAX)) as u16;
        } else if payload >= size_of::<u16>() {
          // SAFETY: payload has at least one `u16`, read unaligned.
          gso_seg = unsafe { data.cast::<u16>().read_unaligned() };
        }
      }
      (IPPROTO_IP, IP_TOS | IP_RECVTOS) | (IPPROTO_IPV6, IPV6_TCLASS | IPV6_RECVTCLASS) => {
        if payload >= size_of::<c_int>() {
          // SAFETY: payload has at least one `c_int`, read unaligned.
          let tos = unsafe { data.cast::<c_int>().read_unaligned() } as u8;
          ecn = tos & ECN_MASK;
        } else if payload >= 1 {
          // SAFETY: the payload holds at least one byte.
          ecn = unsafe { *data } & ECN_MASK;
        }
      }
      _ => {}
    }
    // SAFETY: `msg` and `cmsg` still describe the same control buffer.
    cmsg = unsafe { CMSG_NXTHDR(msg, cmsg) };
  }
  (gso_seg, ecn)
}

/// Writes one `SOL_UDP`/`UDP_SEGMENT` ancillary message into `ctrl`.
///
/// Returns the number of control bytes the kernel must be told about.
#[cfg(target_os = "linux")]
pub fn put_seg_cmsg(ctrl: &mut [u64; CTRL_WORD_CNT], seg_size: u16) -> usize {
  let cmsg = ctrl.as_mut_ptr().cast::<cmsghdr>();
  // SAFETY: `ctrl` is `u64`-aligned with `CTRL_BYTE_CNT >= 64` bytes, so this
  // message and its payload fit inside it.
  unsafe {
    (*cmsg).cmsg_len = CMSG_LEN(size_of::<u16>() as c_uint) as _;
    (*cmsg).cmsg_level = SOL_UDP;
    (*cmsg).cmsg_type = UDP_SEGMENT;
    CMSG_DATA(cmsg).cast::<u16>().write_unaligned(seg_size);
    CMSG_SPACE(size_of::<u16>() as c_uint) as usize
  }
}
