//! Kernel block parsing for multishot `recvmsg`.

use std::{
  mem::{size_of, zeroed},
  ptr::copy_nonoverlapping,
};

use hio_posix::{net::SockAddrBuf, net_ext::decode_cmsg};
use hio_trait::UdpPktMeta;

use super::{META_ZERO, RECVMSG_CTRL_RESERVE, RECVMSG_NAME_RESERVE};
use crate::uring::abi::IoUringRecvmsgOut;

/// Decoded kernel header of one block a multishot `recvmsg` selected.
pub(super) struct RecvmsgHead<'a> {
  /// Peer address length the kernel reported before truncation.
  pub(super) namelen: usize,
  /// Ancillary length the kernel reported before truncation.
  pub(super) controllen: usize,
  /// `MSG_*` bits the receive reported.
  pub(super) flag: u32,
  /// Bytes behind the header and the two reservations.
  pub(super) payload: &'a [u8],
}

/// Parses the kernel header of one block a multishot `recvmsg` selected.
///
/// The block holds [`IoUringRecvmsgOut`], the address and ancillary regions the
/// submission reserved and the payload, and the completion result covers
/// exactly that stride, so the payload is the tail behind the reservation. A
/// block shorter than the header or the reservation parses as `None` instead of
/// handing out bytes the kernel never wrote.
#[inline]
pub(super) fn parse_recvmsg_out(
  block: &[u8],
  name_reserve: usize,
  ctrl_reserve: usize,
) -> Option<RecvmsgHead<'_>> {
  let hdr_len = size_of::<IoUringRecvmsgOut>();
  if block.len() < hdr_len {
    return None;
  }
  let word = |off: usize| -> u32 {
    // SAFETY: `off + 4` stays inside the header the length check above proves,
    // so the four bytes are always present.
    u32::from_ne_bytes(unsafe { block[off..off + 4].try_into().unwrap_unchecked() })
  };
  let namelen = word(0) as usize;
  let controllen = word(4) as usize;
  let flag = word(12);
  let head = hdr_len
    .checked_add(name_reserve)?
    .checked_add(ctrl_reserve)?;
  if block.len() < head {
    return None;
  }
  Some(RecvmsgHead {
    namelen,
    controllen,
    flag,
    payload: &block[head..],
  })
}

/// Decodes the source address, ancillary metadata and payload of one selected
/// block.
///
/// The address region holds the kernel encoding of the peer, which is decoded
/// through the same [`SockAddrBuf`] path the single-shot receive uses. The
/// ancillary region is walked with [`decode_cmsg`] over a header that names
/// only the control buffer, so the coalescing segment size and the ECN bits are
/// read without a second parser. A block whose address is present but cannot be
/// decoded reports `None`, which retires the entry instead of handing out a
/// datagram without its source.
pub(super) fn decode_recvmsg_meta(block: &[u8]) -> Option<(UdpPktMeta, &[u8])> {
  let RecvmsgHead {
    namelen,
    controllen,
    flag,
    payload,
  } = parse_recvmsg_out(block, RECVMSG_NAME_RESERVE, RECVMSG_CTRL_RESERVE)?;
  let hdr_len = size_of::<IoUringRecvmsgOut>();
  // The kernel reports the untruncated length, so only the prefix it could
  // write fits the reservation; a zero length means no name was filled.
  let name_len = namelen.min(RECVMSG_NAME_RESERVE);
  let addr = if name_len == 0 {
    META_ZERO.addr
  } else {
    let mut sa = SockAddrBuf::uninit();
    // SAFETY: `name_len` cannot exceed the reservation the parse proved lies
    // inside `block`, and `sa` is a full `sockaddr_storage` destination.
    unsafe {
      copy_nonoverlapping(
        block.as_ptr().add(hdr_len),
        sa.as_mut_ptr().cast::<u8>(),
        name_len,
      )
    };
    sa.set_len(name_len as libc::socklen_t);
    sa.to_addr().ok()?
  };
  let (gso_seg, ecn) = decode_ctrl(block, controllen);
  Some((
    UdpPktMeta {
      addr,
      len: payload.len(),
      gso_seg,
      ecn,
      // A block selected from the buffer group carries the datagram prefix that
      // fit; a larger datagram sets `MSG_TRUNC` in the reported flags.
      truncated: flag & libc::MSG_TRUNC as u32 != 0,
    },
    payload,
  ))
}

/// Decodes the ancillary region of one selected block.
///
/// Only the control bytes the kernel reported are exposed, so a stale tail of
/// the reservation can never be read as an ancillary message. The segment size
/// and ECN bits are the values the single-shot path reports for the same
/// datagram.
fn decode_ctrl(block: &[u8], controllen: usize) -> (u16, u8) {
  let len = controllen.min(RECVMSG_CTRL_RESERVE);
  if len < size_of::<libc::cmsghdr>() {
    return (0, 0);
  }
  // SAFETY: `msghdr` is a plain C structure that is valid when zeroed, and the
  // two fields below point at a live control region inside `block` whose length
  // the parse proved.
  let mut hdr: libc::msghdr = unsafe { zeroed() };
  // SAFETY: the parse proved the whole reservation, control region included,
  // lies inside `block`, so this offset names live bytes of it.
  let ctrl = unsafe {
    block
      .as_ptr()
      .add(size_of::<IoUringRecvmsgOut>() + RECVMSG_NAME_RESERVE)
      .cast_mut()
      .cast()
  };
  hdr.msg_control = ctrl;
  hdr.msg_controllen = len as _;
  decode_cmsg(&hdr)
}
