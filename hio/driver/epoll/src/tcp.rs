#![cfg(all(target_os = "linux", feature = "tcp"))]

//! Linux TCP primitives on top of the shared readiness engine.
//!
//! The shared engine owns the retry policy, the managed receive and every
//! forwarded operation. This module supplies only the Linux scatter/gather
//! send, which folds `MSG_NOSIGNAL` into a `sendmsg` instead of relying on a
//! per-descriptor signal policy, and binds the driver to the shared contract.

use std::{mem::zeroed, os::fd::RawFd};

use hio_reactor::tcp::{StreamVecHost, tcp_connect_with};
use hio_trait::IoSliceRaw;
use libc::{MSG_NOSIGNAL, iovec, msghdr, sendmsg};

use crate::{
  epoll::EpollDriver,
  net::{EpollSock, UnboundSock},
};

// Linux has no `connectx`: the handshake goes through `connect` and the first
// payload follows on the established connection through the ordinary send path.
hio_reactor::tcp_driver_impl!(EpollDriver, EpollSock, UnboundSock, tcp_connect_with);

impl StreamVecHost for EpollDriver {
  fn send_vec(fd: RawFd, iov: &[IoSliceRaw]) -> isize {
    // SAFETY: `msghdr` is plain integer and pointer data with no invalid bit
    // patterns, so an all-zero value is a valid empty message. The zeroing also
    // covers the private padding fields of musl targets.
    let mut msg: msghdr = unsafe { zeroed() };
    msg.msg_iov = iov.as_ptr().cast_mut().cast::<iovec>();
    msg.msg_iovlen = iov.len() as _;
    // SAFETY: `iov` names as many entries as `msg_iovlen`, each pointing at
    // readable storage the caller keeps alive for the whole call, and `fd` is a
    // live connected socket.
    unsafe { sendmsg(fd, &raw const msg, MSG_NOSIGNAL) as isize }
  }
}
