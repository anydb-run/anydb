//! Batched UDP send and receive on the `io_uring` loop.
//!
//! The first datagram of a batch runs as a cancel-safe ring entry that parks the
//! shared owner token, while the remaining datagrams ride one non-blocking
//! `recvmmsg` or `sendmmsg` call so a burst does not pay one ring entry per
//! packet.

use std::{cell::RefCell, mem::MaybeUninit, net::SocketAddr, os::fd::RawFd, ptr::null_mut, rc::Rc};

use hio_posix::{
  net::SockAddrBuf,
  net_ext::{recv_batch_with, recv_mmsg_batch, send_batch_with, send_mmsg_batch},
};
use hio_slab::SlotKey;
use hio_trait::{
  BatchMutRawGuard, BatchRawGuard, IoError, IoResult, IoSliceMutRaw, IoSliceRaw, UdpBatch,
  UdpBatchMut, UdpPktMeta,
};

use super::op::{finish_recv_slot, prep_recv_slot};
use crate::{
  cancel::{CTX_BYTE_CNT, UringOp, res_len},
  net::{SharedFd, msg::MsgSlotGuard},
  uring::{
    DriverInner,
    abi::{
      Sqe,
      op_code::{OP_RECVMSG, OP_SENDMSG},
    },
  },
};

pub(super) struct RecvBatchFirstOp<B: UdpBatchMut> {
  /// Datagram descriptor, shared with the handle.
  pub(super) fd: SharedFd,
  /// Fixed-table index of the socket, when it owns one.
  pub(super) fixed_idx: Option<u32>,
  /// Owner token of every slot in the batch.
  pub(super) guard: BatchMutRawGuard<B>,
  /// Writable address of the first slot.
  pub(super) ptr: *mut u8,
  /// Writable capacity of the first slot.
  pub(super) len: usize,
}

impl<B: UdpBatchMut> UringOp for RecvBatchFirstOp<B> {
  type Raw = (BatchMutRawGuard<B>, MsgSlotGuard, SharedFd);
  type Output = (IoResult<(usize, UdpPktMeta)>, BatchMutRawGuard<B>);

  #[inline]
  fn kind(&self) -> u8 {
    OP_RECVMSG
  }

  fn submit_in(
    self,
    _driver: &Rc<RefCell<DriverInner>>,
    _inner: &mut DriverInner,
    key: SlotKey,
    _slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, Self::Raw) {
    let Self {
      fd,
      fixed_idx,
      guard,
      ptr,
      len,
    } = self;
    let (sqe, (slot, guard, fd)) = prep_recv_slot((fd, fixed_idx), (ptr, len), true, key, || guard);
    (sqe, (guard, slot, fd))
  }

  unsafe fn complete(raw: Self::Raw, res: i32, _cqe_flag: u32) -> Self::Output {
    let (guard, slot, fd) = raw;
    // SAFETY: `slot` completed on `fd` with `res`.
    let out = unsafe { finish_recv_slot(slot, fd, res, true) }.map(|meta| (meta.len, meta));
    (out, guard)
  }

  #[inline]
  fn fail(self, err: IoError) -> Self::Output {
    (Err(err), self.guard)
  }
}

/// Send of the first datagram of a batch, cancel-safe through its guard.
pub(super) struct SendBatchFirstOp<B: UdpBatch> {
  /// Datagram descriptor, shared with the handle.
  pub(super) fd: SharedFd,
  /// Fixed-table index of the socket, when it owns one.
  pub(super) fixed_idx: Option<u32>,
  /// Owner token of every packet in the batch.
  pub(super) guard: BatchRawGuard<B>,
  /// Payload of the first packet.
  pub(super) pkt: IoSliceRaw,
  /// Destination of the first packet.
  pub(super) addr: SocketAddr,
}

impl<B: UdpBatch> UringOp for SendBatchFirstOp<B> {
  type Raw = (BatchRawGuard<B>, MsgSlotGuard, SharedFd);
  type Output = (IoResult<usize>, BatchRawGuard<B>);

  #[inline]
  fn kind(&self) -> u8 {
    OP_SENDMSG
  }

  fn submit_in(
    self,
    _driver: &Rc<RefCell<DriverInner>>,
    _inner: &mut DriverInner,
    key: SlotKey,
    _slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, Self::Raw) {
    let Self {
      fd,
      fixed_idx,
      guard,
      pkt,
      addr,
    } = self;
    let mut slot = MsgSlotGuard::new();
    let base = slot.as_mut_ptr();
    // SAFETY: `base` addresses the pooled slot, whose allocation never moves,
    // so every pointer stored in the header stays valid until the completion.
    // The slot and the batch payloads are disjoint.
    unsafe {
      (*base).addr = SockAddrBuf::from_addr(addr);
      (*base).slice_li[0].iov_base = pkt.ptr.cast_mut().cast();
      (*base).slice_li[0].iov_len = pkt.len;
      let msg = &raw mut (*base).msg;
      (*msg).msg_name = (*base).addr.as_ptr().cast_mut().cast();
      (*msg).msg_namelen = (*base).addr.addr_len();
      (*msg).msg_iov = &raw mut (*base).slice_li[0];
      (*msg).msg_iovlen = 1 as _;
      (*msg).msg_control = null_mut();
      (*msg).msg_controllen = 0;
    }
    // SAFETY: the pointer still addresses the live pooled slot.
    let msg_ptr = unsafe { &raw const (*base).msg };
    let sqe = Sqe::prep_sendmsg(fd.as_raw_fd(), msg_ptr, libc::MSG_NOSIGNAL, key.encode())
      .with_maybe_fixed(fixed_idx);
    (sqe, (guard, slot, fd))
  }

  unsafe fn complete(raw: Self::Raw, res: i32, _cqe_flag: u32) -> Self::Output {
    let (guard, slot, fd) = raw;
    // The completion proves the kernel finished with the descriptor.
    drop(fd);
    // The completion proves the kernel no longer reads the header or the
    // payload, so the slot can be released before the batch is rebuilt.
    drop(slot);
    (res_len(res), guard)
  }

  #[inline]
  fn fail(self, err: IoError) -> Self::Output {
    (Err(err), self.guard)
  }
}

/// Receives up to [`hio_posix::net_ext::BATCH_MAX`] datagrams with one non-blocking `recvmmsg`.
///
/// `None` is returned strictly when the kernel reports `WouldBlock`; every other
/// outcome, including a real error, comes back as `Some`.
#[inline]
pub(super) fn recv_batch_raw(
  fd: RawFd,
  slice_li: &mut [IoSliceMutRaw],
  meta_li: &mut [UdpPktMeta],
) -> Option<IoResult<usize>> {
  recv_batch_with(slice_li, meta_li, |hdr_li| recv_mmsg_batch(fd, hdr_li))
}

/// Sends up to [`hio_posix::net_ext::BATCH_MAX`] datagrams with one non-blocking `sendmmsg`.
///
/// A single destination address broadcasts every packet to it; otherwise the
/// addresses pair one to one with the packets. An empty queue reports zero,
/// while queued packets without any destination are rejected with
/// `InvalidInput` instead of silently disappearing. `None` is returned strictly
/// when the kernel reports `WouldBlock`.
#[inline]
pub(super) fn send_batch_raw(
  fd: RawFd,
  pkt_li: &[IoSliceRaw],
  addr_li: &[SocketAddr],
  dual_stack_v6: bool,
) -> Option<IoResult<usize>> {
  send_batch_with(None, pkt_li, addr_li, dual_stack_v6, |hdr_li| {
    send_mmsg_batch(fd, hdr_li, libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL)
  })
}
