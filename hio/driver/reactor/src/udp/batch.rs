//! One-call datagram batches.

use std::{net::SocketAddr, os::fd::RawFd};

use hio_posix::net_ext::{MsghdrX, recv_batch_with, send_batch_with};
use hio_trait::{IoResult, IoSliceMutRaw, IoSliceRaw, UdpPktMeta};

use crate::host::ReactorHost;

/// Loop hook that moves one datagram batch in one system call.
///
/// A loop without a batched call keeps the per-message fallback, so both
/// implementations expose the same exact per-slot metadata.
pub trait UdpBatchHost: ReactorHost {
  /// Receives up to `hdr_li.len()` prepared datagrams.
  fn recv_batch(fd: RawFd, hdr_li: &mut [MsghdrX]) -> Option<IoResult<usize>>;

  /// Sends `hdr_li.len()` prepared datagrams.
  ///
  /// The headers are exclusive because `sendmmsg(2)` writes each message's
  /// `msg_len` back through the header.
  fn send_batch(fd: RawFd, hdr_li: &mut [MsghdrX]) -> Option<IoResult<usize>>;
}

/// Receives up to [`hio_posix::net_ext::BATCH_MAX`] datagrams with one non-blocking operation.
///
/// `None` is returned strictly when the kernel reports `WouldBlock`; every other
/// outcome, including a real error, comes back as `Some`.
#[inline]
pub(super) fn recv_batch_raw<H: ReactorHost + UdpBatchHost>(
  fd: RawFd,
  slice_li: &mut [IoSliceMutRaw],
  meta_li: &mut [UdpPktMeta],
) -> Option<IoResult<usize>> {
  recv_batch_with(slice_li, meta_li, |hdr_li| H::recv_batch(fd, hdr_li))
}

/// Sends up to [`hio_posix::net_ext::BATCH_MAX`] datagrams with one non-blocking operation.
///
/// A single destination address broadcasts every packet to it; otherwise the
/// addresses pair one to one with the packets. An empty queue reports zero,
/// while queued packets without any destination are rejected with
/// `InvalidInput` instead of silently disappearing. `None` is returned strictly
/// when the kernel reports `WouldBlock`.
#[inline]
pub(super) fn send_batch_raw<H: ReactorHost + UdpBatchHost>(
  fd: RawFd,
  peer: Option<SocketAddr>,
  pkt_li: &[IoSliceRaw],
  addr_li: &[SocketAddr],
  dual_stack_v6: bool,
) -> Option<IoResult<usize>> {
  send_batch_with(peer, pkt_li, addr_li, dual_stack_v6, |hdr_li| {
    H::send_batch(fd, hdr_li)
  })
}
