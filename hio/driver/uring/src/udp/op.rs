//! Datagram `recvmsg` and `sendmsg` operations.
//!
//! A receive stages its `msghdr` in a pooled message slot so the kernel-owned
//! address and ancillary regions never move, and a send selects a window of its
//! owned buffer for coalescing. The completion returns the slot to the core's
//! pool and projects the kernel metadata into the caller's outcome.

use std::{
  cell::RefCell,
  marker::PhantomData,
  mem::MaybeUninit,
  net::SocketAddr,
  os::fd::{OwnedFd, RawFd},
  ptr::null_mut,
  rc::Rc,
};

use hio_posix::{
  MAX_RW_LEN,
  net_ext::{CTRL_BYTE_CNT, decode_cmsg, put_seg_cmsg},
};
use hio_slab::SlotKey;
use hio_trait::{BufResult, IoBuf, IoBufMut, IoError, IoResult, UdpPktMeta};

use crate::{
  cancel::{BufRawGuard, CTX_BYTE_CNT, UringOp, res_len},
  net::{SharedFd, msg::MsgSlotGuard},
  uring::{
    DriverInner,
    abi::{
      Sqe,
      op_code::{OP_RECVMSG, OP_SENDMSG},
    },
  },
};

/// Completed slot raw state for pooled-slot `recvmsg` operations.
type RecvSlotRaw<B> = (MsgSlotGuard, B, SharedFd);

/// Submits one pooled-slot `recvmsg` operation, optionally arming control data.
pub(super) fn prep_recv_slot<B, F>(
  target: (SharedFd, Option<u32>),
  dst: (*mut u8, usize),
  with_ctrl: bool,
  key: SlotKey,
  wrap: F,
) -> (Sqe, RecvSlotRaw<B>)
where
  F: FnOnce() -> B,
{
  let (fd, fixed_idx) = target;
  let (ptr, cap) = dst;
  let mut slot = MsgSlotGuard::new();
  let base = slot.as_mut_ptr();
  // SAFETY: `base` addresses the pooled slot, whose allocation never moves
  // while the guard is alive, so every pointer stored in the header stays
  // valid until the completion. The slot and the payload buffer are disjoint.
  unsafe {
    (*base).slice_li[0].iov_base = ptr.cast();
    (*base).slice_li[0].iov_len = cap.min(MAX_RW_LEN);
    let msg = &raw mut (*base).msg;
    (*msg).msg_name = (*base).addr.as_mut_ptr().cast();
    (*msg).msg_namelen = *(*base).addr.len_mut();
    (*msg).msg_iov = &raw mut (*base).slice_li[0];
    (*msg).msg_iovlen = 1 as _;
    if with_ctrl {
      (*msg).msg_control = (&raw mut (*base).ctrl).cast();
      (*msg).msg_controllen = CTRL_BYTE_CNT as _;
    } else {
      (*msg).msg_control = null_mut();
      (*msg).msg_controllen = 0;
    }
  }
  // SAFETY: `base` still addresses the live pooled slot.
  let msg_ptr = unsafe { &raw mut (*base).msg };
  // `MSG_TRUNC` makes the completion report the whole datagram length even when
  // the buffer is smaller, which is the only truncation signal io_uring exposes
  // for a single-shot `recvmsg`.
  let sqe = Sqe::prep_recvmsg(fd.as_raw_fd(), msg_ptr, libc::MSG_TRUNC, key.encode())
    .with_maybe_fixed(fixed_idx);
  (sqe, (slot, wrap(), fd))
}

/// Decodes one completed `recvmsg` slot and returns the slot back to the pool.
///
/// # Safety
///
/// `slot` must come from an unmatched `prep_recv_slot` completion and `res`
/// must be the kernel result of that operation.
pub(super) unsafe fn finish_recv_slot(
  mut slot: MsgSlotGuard,
  fd: SharedFd,
  res: i32,
  with_ctrl: bool,
) -> IoResult<UdpPktMeta> {
  // The completion proves the kernel finished with the descriptor.
  drop(fd);
  let base = slot.as_mut_ptr();
  let out = match res_len(res) {
    // A zero-length result is a valid empty datagram, so the address is still
    // decoded instead of being treated as end of stream.
    Ok(len) => {
      // SAFETY: the completion proves the kernel finished filling the address,
      // header and optional control buffer before releasing the slot.
      unsafe {
        (*base).addr.set_len((*base).msg.msg_namelen);
        let addr = (*base).addr.to_addr()?;
        let (gso_seg, ecn) = if with_ctrl {
          decode_cmsg(&(*base).msg)
        } else {
          (0, 0)
        };
        // The reported length is the whole datagram, so anything above the
        // offered buffer means the kernel trimmed it there.
        let cap = (*base).slice_li[0].iov_len;
        Ok(UdpPktMeta {
          addr,
          len: len.min(cap),
          gso_seg,
          ecn,
          truncated: len > cap,
        })
      }
    }
    Err(err) => Err(err),
  };
  drop(slot);
  out
}

/// How a `recvmsg` operation projects the completed datagram.
pub(super) trait RecvMsgMode<B: IoBufMut>: 'static {
  /// Value the caller observes.
  type Output;

  /// Whether the completion arms the ancillary region.
  const CTRL: bool;

  /// Projects the kernel metadata into the caller's output.
  fn finish(buf: &mut B, meta: UdpPktMeta) -> Self::Output;
}

/// A datagram reported as its length and source address.
pub(super) struct Plain;

impl<B: IoBufMut> RecvMsgMode<B> for Plain {
  type Output = (usize, SocketAddr);
  const CTRL: bool = false;

  #[inline]
  fn finish(_buf: &mut B, meta: UdpPktMeta) -> Self::Output {
    (meta.len, meta.addr)
  }
}

/// A datagram reported with its full metadata.
pub(super) struct Meta;

impl<B: IoBufMut> RecvMsgMode<B> for Meta {
  type Output = UdpPktMeta;
  const CTRL: bool = true;

  #[inline]
  fn finish(_buf: &mut B, meta: UdpPktMeta) -> Self::Output {
    meta
  }
}

/// Receive of one datagram, projected by `M`.
pub(super) struct RecvMsgOp<B: IoBufMut, M: RecvMsgMode<B>> {
  /// Datagram descriptor slot, retained inside `submit_in`.
  pub(super) fd_slot: u32,
  /// Raw descriptor cached for `Sqe`.
  pub(super) raw_fd: RawFd,
  /// Fixed-table index of the socket, when it owns one.
  pub(super) fixed_idx: Option<u32>,
  /// Destination buffer.
  pub(super) buf: B,
  /// Projection marker; zero-sized and never stored itself.
  pub(super) mode: PhantomData<M>,
}

impl<B: IoBufMut, M: RecvMsgMode<B>> UringOp for RecvMsgOp<B, M> {
  type Raw = (MsgSlotGuard, BufRawGuard<B>, SharedFd);
  type Output = BufResult<M::Output, B>;

  #[inline]
  fn kind(&self) -> u8 {
    OP_RECVMSG
  }

  fn submit_in(
    self,
    driver: &Rc<RefCell<DriverInner>>,
    inner: &mut DriverInner,
    key: SlotKey,
    _slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, Self::Raw) {
    let Self {
      fd_slot,
      raw_fd,
      fixed_idx,
      buf,
      ..
    } = self;
    let fd = SharedFd::retain(driver, inner, fd_slot, raw_fd);
    let (raw, ptr, cap) = buf.into_raw_mut();
    prep_recv_slot((fd, fixed_idx), (ptr, cap), M::CTRL, key, || {
      // SAFETY: `raw` is the token of the matching split call and is un-restored.
      unsafe { BufRawGuard::new(raw) }
    })
  }

  #[inline]
  fn release_in(raw: &mut Self::Raw, inner: &mut DriverInner) -> Option<OwnedFd> {
    raw.2.take_release_in(inner)
  }

  unsafe fn complete(raw: Self::Raw, res: i32, _cqe_flag: u32) -> Self::Output {
    let (slot, buf_guard, fd) = raw;
    // SAFETY: `buf_guard` owns the token from one un-restored `into_raw_mut`
    // call on this buffer, and this is its only restore.
    let mut buf = unsafe { buf_guard.into_buf() };
    // SAFETY: `slot` completed on `fd` with `res`.
    let out = unsafe { finish_recv_slot(slot, fd, res, M::CTRL) };
    let out = match out {
      Ok(meta) => {
        // SAFETY: the kernel initialized `meta.len` bytes within `buf` capacity.
        unsafe { buf.set_len(meta.len) };
        Ok(M::finish(&mut buf, meta))
      }
      Err(err) => Err(err),
    };
    (out, buf)
  }

  #[inline]
  fn fail(self, err: IoError) -> Self::Output {
    (Err(err), self.buf)
  }
}

/// Send of one datagram, or of one coalesced window of datagrams.
///
/// `off` and `len` select a window of the owned buffer, so the coalescing loop
/// reuses one allocation without copying its payload.
pub(super) struct SendMsgOp<B: IoBuf> {
  /// Datagram descriptor slot, retained inside `submit_in`.
  pub(super) fd_slot: u32,
  /// Raw descriptor cached for `Sqe`.
  pub(super) raw_fd: RawFd,
  /// Fixed-table index of the socket, when it owns one.
  pub(super) fixed_idx: Option<u32>,
  /// Source buffer.
  pub(super) buf: B,
  /// Destination address, or `None` on a socket already fixed to its peer.
  pub(super) addr: Option<SocketAddr>,
  /// Offset of the window inside the buffer.
  pub(super) off: usize,
  /// Length of the window.
  pub(super) len: usize,
  /// Segment size of the window, or `None` when it travels as one datagram.
  pub(super) seg: Option<u16>,
}

impl<B: IoBuf> UringOp for SendMsgOp<B> {
  type Raw = (MsgSlotGuard, BufRawGuard<B>, SharedFd);
  type Output = BufResult<usize, B>;

  #[inline]
  fn kind(&self) -> u8 {
    OP_SENDMSG
  }

  fn submit_in(
    self,
    driver: &Rc<RefCell<DriverInner>>,
    inner: &mut DriverInner,
    key: SlotKey,
    _slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, Self::Raw) {
    let Self {
      fd_slot,
      raw_fd,
      fixed_idx,
      buf,
      addr,
      off,
      len,
      seg,
    } = self;
    let fd = SharedFd::retain(driver, inner, fd_slot, raw_fd);
    let (raw, ptr, _cap) = buf.into_raw();
    // SAFETY: `off + len` never exceeds the initialized prefix, which the
    // single-datagram clamp and the coalescing windows both guarantee.
    let data = unsafe { ptr.add(off) };
    let mut slot = MsgSlotGuard::new();
    let base = slot.as_mut_ptr();
    // SAFETY: `base` addresses the pooled slot, whose allocation never moves
    // while the guard is alive, so every pointer stored in the header stays
    // valid until the completion. The slot and the payload buffer are disjoint.
    unsafe {
      // A connected socket omits the destination: the kernel already knows the
      // peer, and an explicit address would be rejected by some stacks.
      let (name, name_len) = match addr {
        Some(addr) => {
          (*base).addr.write_addr(addr);
          (
            (*base).addr.as_ptr().cast_mut().cast(),
            (*base).addr.addr_len(),
          )
        }
        None => (null_mut(), 0),
      };
      (*base).slice_li[0].iov_base = data.cast_mut().cast();
      (*base).slice_li[0].iov_len = len;
      let msg = &raw mut (*base).msg;
      (*msg).msg_name = name;
      (*msg).msg_namelen = name_len;
    }
    let control = match seg {
      Some(seg_size) => {
        // SAFETY: `base` addresses the pooled slot and no other reference to
        // its control buffer exists yet.
        let ctrl = unsafe { &mut (*base).ctrl };
        put_seg_cmsg(ctrl, seg_size)
      }
      None => 0,
    };
    // SAFETY: `base` addresses the pooled slot, whose allocation never moves
    // while the guard is alive, so every pointer stored in the header stays
    // valid until the completion.
    unsafe {
      let msg = &raw mut (*base).msg;
      (*msg).msg_iov = &raw mut (*base).slice_li[0];
      (*msg).msg_iovlen = 1 as _;
      if control > 0 {
        (*msg).msg_control = (&raw mut (*base).ctrl).cast();
        (*msg).msg_controllen = control as _;
      } else {
        (*msg).msg_control = null_mut();
        (*msg).msg_controllen = 0;
      }
    }
    // SAFETY: the pointer still addresses the live pooled slot.
    let msg_ptr = unsafe { &raw const (*slot.as_ptr()).msg };
    // `MSG_NOSIGNAL` keeps a closed peer from raising `SIGPIPE` in the loop.
    let sqe = Sqe::prep_sendmsg(fd.as_raw_fd(), msg_ptr, libc::MSG_NOSIGNAL, key.encode())
      .with_maybe_fixed(fixed_idx);
    // SAFETY: `raw` is the token of the matching split call and is un-restored.
    (sqe, (slot, unsafe { BufRawGuard::new(raw) }, fd))
  }

  #[inline]
  fn release_in(raw: &mut Self::Raw, inner: &mut DriverInner) -> Option<OwnedFd> {
    raw.2.take_release_in(inner)
  }

  unsafe fn complete(raw: Self::Raw, res: i32, _cqe_flag: u32) -> Self::Output {
    let (slot, buf_guard, fd) = raw;
    // The completion proves the kernel finished with the descriptor.
    drop(fd);
    // The completion proves the kernel no longer reads the header or payload.
    drop(slot);
    // SAFETY: `buf_guard` owns the token from one un-restored `into_raw` call on
    // this buffer, and this is its only restore.
    let buf = unsafe { buf_guard.into_buf() };
    (res_len(res), buf)
  }

  #[inline]
  fn fail(self, err: IoError) -> Self::Output {
    (Err(err), self.buf)
  }
}
