#![cfg(all(target_os = "linux", feature = "udp"))]
#![cfg(not(miri))]

//! The batched sender must hand the kernel an exclusive header slice.

use std::{
  mem::MaybeUninit,
  os::fd::{AsRawFd, FromRawFd, OwnedFd},
  slice,
};

use hio_epoll::EpollDriver;
use hio_reactor::udp::{MsghdrX, UdpBatchHost};
use libc::{AF_UNIX, SOCK_DGRAM, c_int, socketpair};

/// `sendmmsg` writes each message's trailing length back through the header, so
/// the batch contract takes `&mut [MsghdrX]`; the write must land in the
/// caller's header.
#[test]
fn send_batch_writes_msg_len_back_through_exclusive_headers() {
  let mut fds = [0 as c_int; 2];
  // SAFETY: `fds` points at two writable integers and the domain/type pair is
  // valid for `socketpair`.
  let rc = unsafe { socketpair(AF_UNIX, SOCK_DGRAM, 0, fds.as_mut_ptr()) };
  assert_eq!(rc, 0, "socketpair failed");
  // SAFETY: `socketpair` just filled both descriptors, so each is owned here.
  let (snd, rcv) = unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) };

  let payload = [7u8; 4];
  let mut iov = libc::iovec {
    iov_base: payload.as_ptr().cast_mut().cast(),
    iov_len: payload.len(),
  };
  // SAFETY: an all-zero `mmsghdr` is a valid value, and the fields the kernel
  // reads are overwritten below.
  let mut hdr: MsghdrX = unsafe { MaybeUninit::zeroed().assume_init() };
  hdr.msg_hdr.msg_iov = &raw mut iov;
  hdr.msg_hdr.msg_iovlen = 1;

  let res = <EpollDriver as UdpBatchHost>::send_batch(snd.as_raw_fd(), slice::from_mut(&mut hdr));
  assert_eq!(
    res,
    Some(Ok(1)),
    "the batched send did not accept one message"
  );

  let wrote = hdr.msg_len;
  assert_eq!(
    wrote as usize,
    payload.len(),
    "the kernel did not write the message length back"
  );

  // Drain the datagram so the send is proven to have reached the peer.
  let mut got = [0u8; 8];
  // SAFETY: `got` is a writable buffer and `rcv` is a live datagram socket.
  let n = unsafe { libc::recv(rcv.as_raw_fd(), got.as_mut_ptr().cast(), got.len(), 0) };
  assert_eq!(n as usize, payload.len());
}
