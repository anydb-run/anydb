use std::{
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  net::{TcpListener as StdTcpListener, TcpStream, UdpSocket},
  os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
  rc::Rc,
  task::Poll,
};

use hio_buf::BufPool;
#[cfg(feature = "udp")]
use hio_posix::net::enable_dgram_ecn;
#[cfg(feature = "udp")]
use hio_posix::udp::UdpAux;
use hio_posix::{
  err::last_os_err,
  net::{
    apply_sock_cfg, apply_sock_cfg_best_effort, is_dual_stack_v6, opt_int, sock_cfg_dual_stack_v6,
    sock_domain,
  },
};
#[cfg(feature = "net")]
use hio_trait::{
  Domain, ErrorKind, IoError, IoResult, NetDriver, NetStdDriver, ReclaimHook, SockCfg, SockType,
  TXT_FOREIGN_SOCK, TXT_POOL_CFG,
};
use libc::{AF_INET, AF_INET6, SOCK_CLOEXEC, SOCK_DGRAM, SOCK_NONBLOCK, SOCK_STREAM, socket};

use super::{
  pool::UringBufPoolInner,
  sock::{DUAL_STACK_V6_BIT, FIXED_SLOT_PROMOTE, FIXED_SLOT_READY},
  *,
};
use crate::{
  cancel::{CloseOp, OpFuture},
  fixedfd::NO_FIXED_IDX,
  uring::{DriverInner, UringDriver, abi::op_code},
};

/// Result of detaching a socket's descriptor from [`UringDriver`].
pub type DetachResult = Result<(OwnedFd, Domain), (UringSock, IoError)>;

impl UringDriver {
  /// Resolves the descriptor a direct system call addresses.
  ///
  /// The handle must belong to this loop and still own a descriptor; an
  /// operation submitted after an asynchronous close took the descriptor away
  /// is rejected instead of touching a stale descriptor number. Direct calls
  /// never promote the reserved fixed slot, so the index is reported only once
  /// the kernel table names it.
  #[cfg(any(feature = "tcp", feature = "udp", feature = "uds", feature = "net"))]
  pub(crate) fn sock_target(&self, sock: &UringSock) -> IoResult<(RawFd, Option<u32>)> {
    if !sock.belongs_to(&self.inner) {
      return Err(IoError::invalid_input(TXT_FOREIGN_SOCK));
    }
    let fd = sock.raw_fd();
    if fd < 0 {
      return Err(IoError::closed());
    }
    Ok((fd, sock.ready_fixed_idx()))
  }

  /// Resolves the shared descriptor and fixed index an asynchronous operation
  /// addresses.
  ///
  /// The clone travels inside the operation token, so a close that follows a
  /// cancelled request cannot release the descriptor under the kernel. The
  /// reserved fixed slot is registered once the handle reaches
  /// [`FIXED_SLOT_PROMOTE`] operations, and a refused registration keeps this
  /// operation on the raw descriptor while the next one retries.
  #[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
  pub(crate) fn sock_target_rc(&self, sock: &UringSock) -> IoResult<SockTarget> {
    if !sock.belongs_to(&self.inner) {
      return Err(IoError::invalid_input(TXT_FOREIGN_SOCK));
    }
    let fd = sock.cloned_fd()?;
    Ok((fd, self.promote_fixed(sock)))
  }

  /// Resolves descriptor slot, raw fd, and fixed slot without borrowing `DriverInner`.
  ///
  /// The caller must hold `&UringSock` until submission so `slot` remains live until
  /// [`DriverInner::retain_fd`] runs inside the submission borrow.
  #[cfg(feature = "net")]
  #[inline]
  pub(crate) fn sock_target_slot(&self, sock: &UringSock) -> IoResult<SockSlotTarget> {
    if !sock.belongs_to(&self.inner) {
      return Err(IoError::invalid_input(TXT_FOREIGN_SOCK));
    }
    let slot = sock.fd_slot();
    if slot == NO_FD_SLOT {
      return Err(IoError::closed());
    }
    Ok((slot, sock.fd_raw_unchecked(), self.promote_fixed(sock)))
  }

  /// Advances the promotion counter of `sock` and registers its reserved slot
  /// once the handle proved long-lived.
  ///
  /// Returns the index only when the kernel table names it, so an operation
  /// above the threshold during a failed registration falls back to the raw
  /// descriptor instead of naming an index the kernel does not know. A caller
  /// that resolves a target and then submits nothing still advances the
  /// counter, which only promotes a handle slightly early; the threshold is a
  /// heuristic, not an exact operation count.
  #[cfg(any(feature = "tcp", feature = "udp", feature = "uds", feature = "net"))]
  pub(crate) fn promote_fixed(&self, sock: &UringSock) -> Option<u32> {
    let idx = sock.fixed_idx()?;
    let state = sock.fixed_progress();
    if state == FIXED_SLOT_READY {
      return Some(idx);
    }
    if state < FIXED_SLOT_PROMOTE {
      sock.set_fixed_state(state + 1);
      if state + 1 < FIXED_SLOT_PROMOTE {
        return None;
      }
    }
    // The registration is a system call, so it runs under the driver borrow.
    // Should the borrow be unavailable, the slot stays reserved and this
    // operation uses the raw descriptor while a later one retries.
    let mut inner = self.inner.try_borrow_mut().ok()?;
    let DriverInner { fixed_fd, ring, .. } = &mut *inner;
    if !fixed_fd.commit(ring, idx) {
      return None;
    }
    sock.set_fixed_state(FIXED_SLOT_READY);
    Some(idx)
  }

  /// Registers `fd` in this loop's fixed table and slot table, then wraps it as
  /// a handle, querying its dual-stack IPv6 mode when `domain == Domain::V6`.
  pub(crate) fn adopt_owned(&self, fd: OwnedFd, domain: Domain, ty: SockType) -> UringSock {
    let dual_stack_v6 = is_dual_stack_v6(fd.as_raw_fd(), domain);
    self.adopt_owned_with(fd, domain, ty, dual_stack_v6)
  }

  /// Registers `fd` in this loop's fixed table and slot table, then wraps it as
  /// a handle.
  ///
  /// The descriptor number is captured before the value moves into the slot
  /// table, and both tables are updated under one driver borrow, so adoption
  /// allocates nothing per socket.
  pub(crate) fn adopt_owned_with(
    &self,
    fd: OwnedFd,
    domain: Domain,
    ty: SockType,
    dual_stack_v6: bool,
  ) -> UringSock {
    let raw = fd.as_raw_fd();
    let (fixed_idx, fd_slot) = {
      let mut inner = self.inner.borrow_mut();
      inner.drain_release_fd_li();
      let fixed_idx = {
        let DriverInner { fixed_fd, ring, .. } = &mut *inner;
        // The index is only reserved here; the kernel learns it when the
        // handle reaches its submission threshold, so a socket that lives for
        // one connection pays no table update at all.
        fixed_fd
          .reserve(ring, raw, &self.fixed_fd_on)
          .unwrap_or(NO_FIXED_IDX)
      };
      (fixed_idx, inner.alloc_fd(fd))
    };
    UringSock {
      driver: Rc::downgrade(&self.inner),
      #[cfg(any(feature = "tcp", feature = "uds"))]
      multi_slot: Cell::new(0),
      fd_raw: raw,
      fd_slot,
      fixed_idx,
      domain,
      ty,
      #[cfg(feature = "udp")]
      gso_aux: UdpAux::new(),
      fixed_state: Cell::new(if dual_stack_v6 { DUAL_STACK_V6_BIT } else { 0 }),
    }
  }

  /// Releases `sock`'s loop registration when no in-flight request shares the
  /// descriptor, yielding the descriptor and address family without closing it.
  #[inline]
  pub fn try_detach_sock(&self, mut sock: UringSock) -> DetachResult {
    if !sock.belongs_to(&self.inner) {
      return Err((sock, IoError::invalid_input(TXT_FOREIGN_SOCK)));
    }
    let domain = sock.domain();
    match sock.try_detach_fd() {
      Ok(fd) => Ok((fd, domain)),
      Err(err) => Err((sock, err)),
    }
  }

  /// Drops any quiet multishot receiver, flushes deferred cancel completions,
  /// and awaits remaining in-flight references before detaching `sock`.
  ///
  /// Returns `Err((sock, WouldBlock))` without touching the socket if `MultiRecv`
  /// already holds unread payloads, EOF, or a terminal error. An armed
  /// `MultiRecv` is paused and cancelled instead of closed, so payload the
  /// kernel already read inside the cancel window stays with the handle.
  pub async fn sock_settle_detach(&self, mut sock: UringSock) -> DetachResult {
    if !sock.belongs_to(&self.inner) {
      return Err((sock, IoError::invalid_input(TXT_FOREIGN_SOCK)));
    }
    let slot = sock.fd_slot();
    if slot == NO_FD_SLOT {
      return Err((sock, IoError::closed()));
    }
    let domain = sock.domain();

    // An armed receive is paused, not dropped: its cancel still has to report
    // whether the kernel already selected a block, and closing it here would
    // discard that payload or EOF.
    let wakers = {
      let mut inner = self.inner.borrow_mut();
      #[cfg(feature = "tcp")]
      {
        if inner.multi_recv_has_unread(slot) {
          drop(inner);
          return Err((sock, IoError::new(ErrorKind::WouldBlock)));
        }
        if inner.pause_multi_recv_for_detach(slot) {
          Vec::new()
        } else {
          inner.drop_multi_slabs(slot)
        }
      }
      #[cfg(not(feature = "tcp"))]
      {
        inner.drop_multi_slabs(slot)
      }
    };
    for waker in wakers {
      waker.wake();
    }

    /// Resumes a paused receive whenever the detach ends without taking the fd.
    struct DetachWaitGuard<'a>(&'a Rc<RefCell<DriverInner>>, u32);
    impl Drop for DetachWaitGuard<'_> {
      fn drop(&mut self) {
        let old = self.0.try_borrow_mut().ok().map(|mut inner| {
          #[cfg(feature = "tcp")]
          inner.resume_multi_recv_after_detach(self.1);
          inner.remove_detach_wait(self.1)
        });
        drop(old);
      }
    }
    let _guard = DetachWaitGuard(&self.inner, slot);

    // Fast path: detach immediately if no other reference remains.
    match sock.try_detach_fd() {
      Ok(fd) => return Ok((fd, domain)),
      Err(err) if err.kind() != ErrorKind::WouldBlock => return Err((sock, err)),
      Err(_) => {}
    }

    // Flush queued cancel SQEs and DEFER_TASKRUN completions synchronously in one enter call.
    if let Err(err) = self.flush_cqe_and_settle() {
      return Err((sock, err));
    }
    match sock.try_detach_fd() {
      Ok(fd) => return Ok((fd, domain)),
      Err(err) if err.kind() != ErrorKind::WouldBlock => return Err((sock, err)),
      Err(_) => {}
    }

    // Event-driven wait until in-flight operations drop `ref_cnt` back to 1.
    let mut sock_opt = Some(sock);
    poll_fn(|cx| {
      let Some(mut sock) = sock_opt.take() else {
        // Contract: Rust futures must not be polled after completion.
        panic!("poll after completion");
      };
      // Settle the receive before the descriptor can be taken: preserved
      // payload returns `WouldBlock`, an armed entry keeps waiting, and only a
      // quiet disarmed entry is dropped.
      #[cfg(feature = "tcp")]
      {
        let wakers = {
          let mut inner = self.inner.borrow_mut();
          if inner.multi_recv_has_unread(slot) {
            inner.resume_multi_recv_after_detach(slot);
            drop(inner);
            return Poll::Ready(Err((sock, IoError::new(ErrorKind::WouldBlock))));
          }
          if inner.multi_recv_armed(slot) {
            let old = inner.register_detach_wait(slot, cx.waker());
            drop(inner);
            drop(old);
            sock_opt = Some(sock);
            return Poll::Pending;
          }
          inner.drop_multi_slabs(slot)
        };
        for waker in wakers {
          waker.wake();
        }
      }
      match sock.try_detach_fd() {
        Ok(fd) => Poll::Ready(Ok((fd, domain))),
        Err(err) if err.kind() != ErrorKind::WouldBlock => Poll::Ready(Err((sock, err))),
        Err(_) => {
          let mut inner = self.inner.borrow_mut();
          let ref_cnt = inner.fd_ref_cnt(slot);
          if ref_cnt == 0 {
            Poll::Ready(Err((sock, IoError::closed())))
          } else if ref_cnt == 1 {
            drop(inner);
            match sock.try_detach_fd() {
              Ok(fd) => Poll::Ready(Ok((fd, domain))),
              Err(e) => Poll::Ready(Err((sock, e))),
            }
          } else {
            let old = inner.register_detach_wait(slot, cx.waker());
            drop(inner);
            drop(old);
            sock_opt = Some(sock);
            Poll::Pending
          }
        }
      }
    })
    .await
  }
}

impl NetDriver for UringDriver {
  type UnboundSock = UringUnboundSock;
  type Sock = UringSock;
  type BufPool = UringBufPool;
  type ManagedBuf = UringManagedBuf;

  fn sock_open(&self, domain: Domain, ty: SockType, cfg: &SockCfg) -> IoResult<Self::UnboundSock> {
    let family = match domain {
      Domain::V4 => AF_INET,
      Domain::V6 => AF_INET6,
    };
    let kind = match ty {
      SockType::Stream => SOCK_STREAM,
      SockType::Dgram => SOCK_DGRAM,
    };
    // Reject an out-of-range buffer option before the kernel allocates a
    // descriptor, so the failure costs nothing to undo.
    let _ = opt_int(cfg.snd_buf)?;
    let _ = opt_int(cfg.rcv_buf)?;
    // SAFETY: the three arguments are plain integers, and a successful call
    // returns a fresh descriptor that no other owner holds.
    let raw = unsafe { socket(family, kind | SOCK_NONBLOCK | SOCK_CLOEXEC, 0) };
    if raw < 0 {
      return Err(last_os_err());
    }
    // SAFETY: `raw` is fresh and this value is its only owner.
    let fd = unsafe { OwnedFd::from_raw_fd(raw) };
    // A rejected option closes the descriptor through `fd` on return.
    apply_sock_cfg(fd.as_raw_fd(), domain, ty, cfg)?;
    #[cfg(feature = "udp")]
    if ty == SockType::Dgram {
      enable_dgram_ecn(fd.as_raw_fd(), domain);
    }
    let dual_stack_v6 = sock_cfg_dual_stack_v6(fd.as_raw_fd(), domain, cfg);
    Ok(UringUnboundSock::from_fd(fd, domain, ty, dual_stack_v6))
  }

  fn sock_adopt(&self, unbound: Self::UnboundSock) -> IoResult<Self::Sock> {
    let UringUnboundSock {
      fd,
      domain,
      ty,
      dual_stack_v6,
    } = unbound;
    Ok(self.adopt_owned_with(fd, domain, ty, dual_stack_v6))
  }

  fn buf_pool_new(&self, buf_cap: u16, buf_len: u32) -> IoResult<Self::BufPool> {
    if buf_cap == 0 || buf_len == 0 {
      return Err(IoError::invalid_input(TXT_POOL_CFG));
    }
    let inner = Rc::new(UringBufPoolInner {
      pool: BufPool::new(),
      buf_cap,
      buf_len,
      live_cnt: Cell::new(0),
      // The table starts at the direct-rental capacity, so the steady state
      // never grows it; a provided-ring burst may extend it once and reuse the
      // extended table afterwards.
      rent_li: RefCell::new(Vec::with_capacity(usize::from(buf_cap))),
      free_li: RefCell::new(Vec::with_capacity(usize::from(buf_cap))),
      #[cfg(feature = "tcp")]
      driver: Rc::downgrade(&self.inner),
      #[cfg(feature = "tcp")]
      pbuf: RefCell::new(None),
      #[cfg(feature = "tcp")]
      pbuf_tried: Cell::new(false),
    });
    // Unsize one clone so the registry sees the hook trait instead of the pool
    // type, then keep only a weak reference to it.
    let hook_rc: Rc<dyn ReclaimHook> = inner.clone();
    self
      .inner
      .borrow_mut()
      .reclaim_li
      .register(Rc::downgrade(&hook_rc));
    Ok(UringBufPool { inner })
  }

  #[inline]
  fn buf_acquire(&self, pool: &UringBufPool) -> IoResult<UringManagedBuf> {
    pool.acquire()
  }

  fn sock_close<'a>(
    &'a self,
    mut sock: Self::Sock,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    // The slot must be cleared before the close is submitted, so the index is
    // free for the next adopt even while the kernel still finishes this close.
    let fd_shared = sock.detach_fd_shared();
    let async_close = self.supports_op(op_code::OP_CLOSE);
    async move {
      let Some(fd_shared) = fd_shared else {
        return Err(IoError::closed());
      };
      // A cancelled request may still hold a reference; its completion then
      // closes the descriptor, so no close entry is submitted here.
      let Some(fd) = fd_shared.into_inner() else {
        return Ok(());
      };
      if !async_close {
        // Older kernels without `OP_CLOSE` (or probe support) close
        // synchronously and report success.
        drop(fd);
        return Ok(());
      }
      OpFuture::new(&self.inner, CloseOp { fd }).await
    }
  }
}

impl NetStdDriver for UringDriver {
  fn sock_from_std_tcp(&self, sock: TcpStream) -> IoResult<Self::Sock> {
    sock.set_nonblocking(true)?;
    let fd: OwnedFd = sock.into();
    let domain = sock_domain(fd.as_raw_fd())?;
    Ok(self.adopt_owned(fd, domain, SockType::Stream))
  }

  fn sock_from_std_tcp_listener(&self, sock: StdTcpListener) -> IoResult<Self::Sock> {
    sock.set_nonblocking(true)?;
    let fd: OwnedFd = sock.into();
    let domain = sock_domain(fd.as_raw_fd())?;
    Ok(self.adopt_owned(fd, domain, SockType::Stream))
  }

  fn sock_from_std_udp(&self, sock: UdpSocket) -> IoResult<Self::Sock> {
    sock.set_nonblocking(true)?;
    let fd: OwnedFd = sock.into();
    let domain = sock_domain(fd.as_raw_fd())?;
    #[cfg(feature = "udp")]
    enable_dgram_ecn(fd.as_raw_fd(), domain);
    Ok(self.adopt_owned(fd, domain, SockType::Dgram))
  }

  fn sock_from_std_udp_with_cfg(&self, sock: UdpSocket, cfg: &SockCfg) -> IoResult<Self::Sock> {
    sock.set_nonblocking(true)?;
    let fd: OwnedFd = sock.into();
    let raw_fd = fd.as_raw_fd();
    let domain = sock_domain(raw_fd)?;
    apply_sock_cfg_best_effort(raw_fd, domain, SockType::Dgram, cfg);
    Ok(self.adopt_owned(fd, domain, SockType::Dgram))
  }
}
