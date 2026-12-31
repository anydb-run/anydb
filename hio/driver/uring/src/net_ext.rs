#![cfg(all(target_os = "linux", feature = "net"))]

//! Extended socket options, non-consuming peek and scatter-gather UDP on
//! `io_uring`.
//!
//! The tuning calls delegate to the portable POSIX helpers. The data paths
//! submit one ring entry whose message header and slice table live inside a
//! boxed state, so their addresses stay fixed while the kernel owns the request
//! and an orphaned completion releases the buffer through the same token.

use std::{
  cell::RefCell,
  future::Future,
  io,
  mem::{MaybeUninit, align_of, offset_of, size_of},
  net::{Ipv4Addr, SocketAddr},
  os::fd::{OwnedFd, RawFd},
  ptr::null_mut,
  rc::Rc,
  slice::from_raw_parts_mut,
  time::Duration,
};

use hio_posix::{
  MAX_RW_LEN,
  err::iov_limit_err,
  net::SockAddrBuf,
  net_ext::{
    MAX_IOV_CNT, same_sock_addr, set_broadcast, set_ip_ttl, set_keepalive, set_linger,
    set_tcp_user_timeout, sock_broadcast, sock_fionread, sock_ip_ttl, sock_join_multicast_v4,
    sock_keepalive, sock_leave_multicast_v4, sock_linger, sock_peer,
  },
};
use hio_slab::SlotKey;
use hio_trait::{
  BufResult, IoBufMut, IoError, IoResult, IoSliceMutRaw, IoSliceRaw, IoVecBuf, IoVecBufMut,
  NetExtDriver, SockKeepAlive, udp_empty_cap_err,
};
use libc::{MSG_NOSIGNAL, MSG_PEEK, iovec};

use crate::{
  cancel::{
    BufRawGuard, CTX_BYTE_CNT, OpFuture, UringOp, VecMutRawGuard, VecRawGuard, complete_recv,
    res_len,
  },
  net::{
    SharedFd,
    msg::{IOV_BUF_LEN, MsgSlotGuard},
  },
  uring::{
    DriverInner, UringDriver,
    abi::{
      Sqe,
      op_code::{OP_RECV, OP_RECVMSG, OP_SENDMSG},
    },
  },
};

/// Whether `addr` names the peer `fd` is already connected to.
///
/// A connected datagram socket rejects an explicit destination, so the send
/// path omits it only when the caller named the fixed peer.
fn connected_to(fd: RawFd, addr: SocketAddr) -> IoResult<bool> {
  match sock_peer(fd)? {
    Some(peer) if same_sock_addr(peer, addr) => Ok(true),
    Some(_) => Err(IoError::from(io::Error::from_raw_os_error(libc::EISCONN))),
    None => Ok(false),
  }
}

/// Receive of a peeked contiguous buffer.
struct RecvPeekOp<B: IoBufMut> {
  /// Descriptor slot of the handle.
  fd_slot: u32,
  /// Raw descriptor number of that slot.
  raw_fd: RawFd,
  /// Fixed-table index of the socket, when it owns one.
  fixed_idx: Option<u32>,
  /// Destination buffer.
  buf: B,
}

impl<B: IoBufMut> UringOp for RecvPeekOp<B> {
  type Raw = (BufRawGuard<B>, SharedFd);
  type Output = BufResult<usize, B>;

  #[inline]
  fn kind(&self) -> u8 {
    OP_RECV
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
    } = self;
    let fd = SharedFd::retain(driver, inner, fd_slot, raw_fd);
    let (raw, ptr, cap) = buf.into_raw_mut();
    // The kernel field is 32 bits wide, so a larger buffer is offered its
    // representable prefix.
    let len = cap.min(MAX_RW_LEN) as u32;
    let sqe = Sqe::prep_recv(raw_fd, ptr, len, MSG_PEEK, key.encode()).with_maybe_fixed(fixed_idx);
    // SAFETY: `raw` is the token of the matching split call and is un-restored.
    (sqe, (unsafe { BufRawGuard::new(raw) }, fd))
  }

  #[inline]
  fn release_in(raw: &mut Self::Raw, inner: &mut DriverInner) -> Option<OwnedFd> {
    raw.1.take_release_in(inner)
  }

  /// # Safety
  ///
  /// Inherits the contract of the corresponding trait method.
  unsafe fn complete(raw: Self::Raw, res: i32, _cqe_flag: u32) -> Self::Output {
    // SAFETY: inherited from the trait method contract.
    unsafe { complete_recv(raw, res) }
  }

  #[inline]
  fn fail(self, err: IoError) -> Self::Output {
    (Err(err), self.buf)
  }
}

/// The raw slice table shares the `iovec` layout, so one allocation serves both.
const _: () = assert!(size_of::<IoSliceMutRaw>() == size_of::<iovec>());
const _: () = assert!(align_of::<IoSliceMutRaw>() == align_of::<iovec>());
const _: () = assert!(
  offset_of!(IoSliceMutRaw, ptr) == offset_of!(iovec, iov_base)
    && offset_of!(IoSliceMutRaw, len) == offset_of!(iovec, iov_len)
);
const _: () = assert!(size_of::<IoSliceRaw>() == size_of::<iovec>());
const _: () = assert!(align_of::<IoSliceRaw>() == align_of::<iovec>());
const _: () = assert!(
  offset_of!(IoSliceRaw, ptr) == offset_of!(iovec, iov_base)
    && offset_of!(IoSliceRaw, len) == offset_of!(iovec, iov_len)
);

/// Scatter-gather receive of one datagram together with its source address.
struct UdpRecvVecOp<B: IoVecBufMut> {
  /// Descriptor slot of the handle.
  fd_slot: u32,
  /// Raw descriptor number of that slot.
  raw_fd: RawFd,
  /// Fixed-table index of the socket, when it owns one.
  fixed_idx: Option<u32>,
  /// Destination vector.
  buf: B,
}

impl<B: IoVecBufMut> UringOp for UdpRecvVecOp<B> {
  /// Pooled header, optional heap table, and the descriptor reference.
  type Raw = (
    VecMutRawGuard<B>,
    MsgSlotGuard,
    Option<Box<[IoSliceMutRaw]>>,
    SharedFd,
  );
  type Output = BufResult<(usize, SocketAddr), B>;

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
    } = self;
    let fd = SharedFd::retain(driver, inner, fd_slot, raw_fd);
    let vec_len = buf.vec_len();
    let mut slot = MsgSlotGuard::new();
    let base = slot.as_mut_ptr();
    // A vector within the inline table writes straight into the pooled slot;
    // only a longer one pays one boxed table for this request.
    let (raw, written, mut heap) = if vec_len <= IOV_BUF_LEN {
      // SAFETY: `base` addresses the live pooled slot, and the slice table
      // shares the `iovec` layout.
      let table = unsafe {
        from_raw_parts_mut(
          (*base).slice_li.as_mut_ptr().cast::<IoSliceMutRaw>(),
          IOV_BUF_LEN,
        )
      };
      let (raw, written) = buf.into_raw_mut_vec(&mut table[..vec_len]);
      (raw, written, None)
    } else {
      let mut li = vec![IoSliceMutRaw::EMPTY; vec_len];
      let (raw, written) = buf.into_raw_mut_vec(&mut li);
      li.truncate(written);
      (raw, written, Some(li.into_boxed_slice()))
    };
    // SAFETY: `base` addresses the live pooled slot for the whole request.
    unsafe {
      let msg = &raw mut (*base).msg;
      let (iov, iovlen) = match &mut heap {
        Some(heap) => (heap.as_mut_ptr().cast::<iovec>(), written),
        None => ((*base).slice_li.as_mut_ptr(), written),
      };
      (*msg).msg_name = (*base).addr.as_mut_ptr().cast();
      (*msg).msg_namelen = *(*base).addr.len_mut();
      (*msg).msg_iov = iov;
      (*msg).msg_iovlen = iovlen as _;
      (*msg).msg_control = null_mut();
      (*msg).msg_controllen = 0;
    }
    // SAFETY: `base` still addresses the live pooled slot.
    let msg_ptr = unsafe { &raw mut (*base).msg };
    // SAFETY: `raw` is the token of the matching `into_raw_mut_vec` call and is
    // un-restored.
    let guard = unsafe { VecMutRawGuard::new(raw) };
    let sqe = Sqe::prep_recvmsg(raw_fd, msg_ptr, 0, key.encode()).with_maybe_fixed(fixed_idx);
    (sqe, (guard, slot, heap, fd))
  }

  #[inline]
  fn release_in(raw: &mut Self::Raw, inner: &mut DriverInner) -> Option<OwnedFd> {
    raw.3.take_release_in(inner)
  }

  /// # Safety
  ///
  /// Inherits the contract of the corresponding trait method.
  unsafe fn complete(raw: Self::Raw, res: i32, _cqe_flag: u32) -> Self::Output {
    let (guard, mut slot, heap, fd) = raw;
    // The completion proves the kernel finished with the descriptor.
    drop(fd);
    drop(heap);
    let base = slot.as_mut_ptr();
    // SAFETY: `guard` owns the token from one un-restored `into_raw_mut_vec`
    // call, and this is its only restore.
    let mut buf = unsafe { guard.into_vec() };
    let out = match res_len(res) {
      Ok(len) => {
        // SAFETY: the kernel initialized `len` bytes distributed across slices.
        unsafe { buf.set_vec_len(len) };
        // SAFETY: the kernel wrote the address it reports in `msg_namelen`.
        unsafe {
          (*base).addr.set_len((*base).msg.msg_namelen);
          (*base).addr.to_addr()
        }
        .map(|peer| (len, peer))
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

/// Scatter-gather send of one datagram.
struct UdpSendVecOp<B: IoVecBuf> {
  /// Descriptor slot of the handle.
  fd_slot: u32,
  /// Raw descriptor number of that slot.
  raw_fd: RawFd,
  /// Fixed-table index of the socket, when it owns one.
  fixed_idx: Option<u32>,
  /// Source vector.
  buf: B,
  /// Destination address.
  addr: SocketAddr,
  /// Whether the socket is dual-stack IPv6.
  dual_stack_v6: bool,
  /// Whether the destination must travel in the header.
  use_name: bool,
}

impl<B: IoVecBuf> UringOp for UdpSendVecOp<B> {
  /// Pooled header, optional heap table, and the descriptor reference.
  type Raw = (
    VecRawGuard<B>,
    MsgSlotGuard,
    Option<Box<[IoSliceRaw]>>,
    SharedFd,
  );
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
      dual_stack_v6,
      use_name,
    } = self;
    let fd = SharedFd::retain(driver, inner, fd_slot, raw_fd);
    let vec_len = buf.vec_len();
    let mut slot = MsgSlotGuard::new();
    let base = slot.as_mut_ptr();
    let (raw, written, mut heap) = if vec_len <= IOV_BUF_LEN {
      // SAFETY: `base` addresses the live pooled slot, and the slice table
      // shares the `iovec` layout.
      let table = unsafe {
        from_raw_parts_mut(
          (*base).slice_li.as_mut_ptr().cast::<IoSliceRaw>(),
          IOV_BUF_LEN,
        )
      };
      let (raw, written) = buf.into_raw_vec(&mut table[..vec_len]);
      (raw, written, None)
    } else {
      let mut li = vec![IoSliceRaw::EMPTY; vec_len];
      let (raw, written) = buf.into_raw_vec(&mut li);
      li.truncate(written);
      (raw, written, Some(li.into_boxed_slice()))
    };
    // SAFETY: `base` addresses the live pooled slot for the whole request.
    unsafe {
      (*base).addr = SockAddrBuf::from_addr_for(addr, dual_stack_v6);
      let msg = &raw mut (*base).msg;
      if use_name {
        (*msg).msg_name = (*base).addr.as_ptr().cast_mut().cast();
        (*msg).msg_namelen = (*base).addr.addr_len();
      } else {
        (*msg).msg_name = null_mut();
        (*msg).msg_namelen = 0;
      }
      let (iov, iovlen) = match &mut heap {
        Some(heap) => (heap.as_mut_ptr().cast::<iovec>(), written),
        None => ((*base).slice_li.as_mut_ptr(), written),
      };
      (*msg).msg_iov = iov;
      (*msg).msg_iovlen = iovlen as _;
      (*msg).msg_control = null_mut();
      (*msg).msg_controllen = 0;
    }
    // SAFETY: `base` still addresses the live pooled slot.
    let msg_ptr = unsafe { &raw const (*base).msg };
    // SAFETY: `raw` is the token of the matching `into_raw_vec` call and is
    // un-restored.
    let guard = unsafe { VecRawGuard::new(raw) };
    // `MSG_NOSIGNAL` keeps a closed peer from raising `SIGPIPE` in the loop.
    let sqe =
      Sqe::prep_sendmsg(raw_fd, msg_ptr, MSG_NOSIGNAL, key.encode()).with_maybe_fixed(fixed_idx);
    (sqe, (guard, slot, heap, fd))
  }

  #[inline]
  fn release_in(raw: &mut Self::Raw, inner: &mut DriverInner) -> Option<OwnedFd> {
    raw.3.take_release_in(inner)
  }

  /// # Safety
  ///
  /// Inherits the contract of the corresponding trait method.
  unsafe fn complete(raw: Self::Raw, res: i32, _cqe_flag: u32) -> Self::Output {
    let (guard, slot, heap, fd) = raw;
    // The completion proves the kernel finished with the descriptor.
    drop(fd);
    drop(slot);
    drop(heap);
    // SAFETY: `guard` owns the token from one un-restored `into_raw_vec` call,
    // and this is its only restore.
    let buf = unsafe { guard.into_vec() };
    (res_len(res), buf)
  }

  #[inline]
  fn fail(self, err: IoError) -> Self::Output {
    (Err(err), self.buf)
  }
}

impl NetExtDriver for UringDriver {
  fn sock_keepalive(&self, sock: &Self::Sock) -> IoResult<SockKeepAlive> {
    let (fd, _) = self.sock_target(sock)?;
    sock_keepalive(fd)
  }

  fn set_keepalive(&self, sock: &Self::Sock, cfg: SockKeepAlive) -> IoResult<()> {
    let (fd, _) = self.sock_target(sock)?;
    set_keepalive(fd, cfg)
  }

  fn sock_linger(&self, sock: &Self::Sock) -> IoResult<Option<Duration>> {
    let (fd, _) = self.sock_target(sock)?;
    sock_linger(fd)
  }

  fn set_linger(&self, sock: &Self::Sock, dur: Option<Duration>) -> IoResult<()> {
    let (fd, _) = self.sock_target(sock)?;
    set_linger(fd, dur)
  }

  fn sock_broadcast(&self, sock: &Self::Sock) -> IoResult<bool> {
    let (fd, _) = self.sock_target(sock)?;
    sock_broadcast(fd)
  }

  fn set_broadcast(&self, sock: &Self::Sock, enabled: bool) -> IoResult<()> {
    let (fd, _) = self.sock_target(sock)?;
    set_broadcast(fd, enabled)
  }

  fn sock_ip_ttl(&self, sock: &Self::Sock) -> IoResult<u32> {
    let (fd, _) = self.sock_target(sock)?;
    sock_ip_ttl(fd)
  }

  fn set_ip_ttl(&self, sock: &Self::Sock, ttl: u32) -> IoResult<()> {
    let (fd, _) = self.sock_target(sock)?;
    set_ip_ttl(fd, ttl)
  }

  fn sock_join_multicast_v4(
    &self,
    sock: &Self::Sock,
    group: Ipv4Addr,
    iface: Ipv4Addr,
  ) -> IoResult<()> {
    let (fd, _) = self.sock_target(sock)?;
    sock_join_multicast_v4(fd, group, iface)
  }

  fn sock_leave_multicast_v4(
    &self,
    sock: &Self::Sock,
    group: Ipv4Addr,
    iface: Ipv4Addr,
  ) -> IoResult<()> {
    let (fd, _) = self.sock_target(sock)?;
    sock_leave_multicast_v4(fd, group, iface)
  }

  fn sock_fionread(&self, sock: &Self::Sock) -> IoResult<usize> {
    let (fd, _) = self.sock_target(sock)?;
    sock_fionread(fd)
  }

  fn set_tcp_user_timeout(&self, sock: &Self::Sock, dur: Duration) -> IoResult<()> {
    let (fd, _) = self.sock_target(sock)?;
    set_tcp_user_timeout(fd, dur)
  }

  fn sock_recv_peek<'a, B: IoBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let target = self.sock_target_slot(sock);
    async move {
      let (fd_slot, raw_fd, fixed_idx) = match target {
        Ok(target) => target,
        Err(err) => return (Err(err), buf),
      };
      if buf.buf_cap() == 0 {
        return (Ok(0), buf);
      }
      OpFuture::new(
        &self.inner,
        RecvPeekOp {
          fd_slot,
          raw_fd,
          fixed_idx,
          buf,
        },
      )
      .await
    }
  }

  fn udp_recv_vec_from<'a, B: IoVecBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<(usize, SocketAddr), B>> + use<'a, B> {
    let target = self.sock_target_slot(sock);
    async move {
      let (fd_slot, raw_fd, fixed_idx) = match target {
        Ok(target) => target,
        Err(err) => return (Err(err), buf),
      };
      let vec_len = buf.vec_len();
      // A table without writable bytes still consumes one datagram, so the
      // impossible request is refused before it reaches the ring.
      if vec_len == 0 || buf.total_cap() == 0 {
        return (Err(udp_empty_cap_err()), buf);
      }
      if vec_len > MAX_IOV_CNT {
        return (Err(iov_limit_err()), buf);
      }
      OpFuture::new(
        &self.inner,
        UdpRecvVecOp {
          fd_slot,
          raw_fd,
          fixed_idx,
          buf,
        },
      )
      .await
    }
  }

  fn udp_send_vec_to<'a, B: IoVecBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
    addr: SocketAddr,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let target = self.sock_target_slot(sock);
    let dual_stack_v6 = sock.is_dual_stack_v6();
    async move {
      let (fd_slot, raw_fd, fixed_idx) = match target {
        Ok(target) => target,
        Err(err) => return (Err(err), buf),
      };
      if buf.vec_len() > MAX_IOV_CNT {
        return (Err(iov_limit_err()), buf);
      }
      if buf.vec_len() == 0 || buf.total_len() == 0 {
        return (Ok(0), buf);
      }
      let use_name = match connected_to(raw_fd, addr) {
        Ok(connected) => !connected,
        Err(err) => return (Err(err), buf),
      };
      OpFuture::new(
        &self.inner,
        UdpSendVecOp {
          fd_slot,
          raw_fd,
          fixed_idx,
          buf,
          addr,
          dual_stack_v6,
          use_name,
        },
      )
      .await
    }
  }
}
