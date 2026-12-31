#![cfg(all(target_os = "linux", feature = "udp"))]

//! Linux datagram primitives on top of the shared readiness engine.
//!
//! Batched transfers use the `recvmmsg`/`sendmmsg` helpers shared through
//! `hio_posix` and fall back to per-message calls only when the kernel answers
//! `ENOSYS`. Ancillary data decodes `UDP_GRO` and ECN bits while sends negotiate
//! `UDP_SEGMENT` per socket. The shared engine owns everything else, so this
//! module only binds the driver to the shared contract.

use std::os::fd::RawFd;

use hio_posix::net_ext::{recv_mmsg_batch, send_mmsg_batch};
use hio_reactor::udp::{MsghdrX, UdpBatchHost, recv_msg_loop, send_msg_loop};
use hio_trait::IoResult;
use libc::{ENOSYS, MSG_DONTWAIT, MSG_NOSIGNAL};

use crate::{epoll::EpollDriver, net::EpollSock};

impl UdpBatchHost for EpollDriver {
  fn recv_batch(fd: RawFd, hdr_li: &mut [MsghdrX]) -> Option<IoResult<usize>> {
    match recv_mmsg_batch(fd, hdr_li) {
      Some(Err(err)) if err.raw_os_error() == Some(ENOSYS) => recv_msg_loop(fd, hdr_li),
      other => other,
    }
  }

  fn send_batch(fd: RawFd, hdr_li: &mut [MsghdrX]) -> Option<IoResult<usize>> {
    match send_mmsg_batch(fd, hdr_li, MSG_DONTWAIT | MSG_NOSIGNAL) {
      Some(Err(err)) if err.raw_os_error() == Some(ENOSYS) => send_msg_loop::<Self>(fd, hdr_li),
      other => other,
    }
  }
}

hio_reactor::udp_driver_impl!(EpollDriver, EpollSock);
