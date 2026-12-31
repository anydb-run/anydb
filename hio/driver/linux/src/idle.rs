//! Linux `epoll` poller for the idle batch watch.
//!
//! Parked connections leave the main loop and register one-shot readability on
//! a private `epoll` descriptor, so the batch watch never touches the loop's
//! edge-triggered interests or its readiness table.

use std::{
  mem::MaybeUninit,
  os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
  ptr,
};

#[cfg(feature = "ktls")]
use hio_linux_sys::ktls::consume_ktls_close_notify;
use hio_linux_sys::topo::mono_now_ns;
use hio_posix::{
  err::{last_os_err, retry_eintr},
  idle::{try_recv, try_send},
};
use hio_trait::{Domain, IDLE_DRAIN_CAP, IdlePoll, IoError, IoResult};
#[cfg(feature = "ktls")]
use libc::EIO;
use libc::{
  EPOLL_CLOEXEC, EPOLL_CTL_ADD, EPOLL_CTL_DEL, EPOLL_CTL_MOD, EPOLLERR, EPOLLHUP, EPOLLIN,
  EPOLLONESHOT, EPOLLRDHUP, c_int, epoll_create1, epoll_ctl, epoll_event, epoll_wait,
};

use crate::{LinuxDriver, LinuxParked};

/// Flags indicating peer close or socket error on an epoll readiness event.
const EP_HUP_MASK: u32 = (EPOLLRDHUP | EPOLLHUP | EPOLLERR) as u32;

/// Flags armed on each parked socket for one-shot readability and half-close.
const EP_PARK_EVENTS: u32 = (EPOLLIN | EPOLLRDHUP | EPOLLONESHOT) as u32;

/// Zero-sized per-set `epoll` state.
pub struct LinuxPoll;

impl LinuxPoll {
  /// Issues `epoll_ctl(op, fd)` with one-shot readiness keyed by `key`.
  #[inline]
  fn ctl(set_fd: RawFd, op: c_int, fd: RawFd, key: u64) -> IoResult<()> {
    let mut ev = epoll_event {
      events: EP_PARK_EVENTS,
      u64: key,
    };
    // SAFETY: `set_fd` is our open epoll descriptor and `fd` stays open across
    // the call.
    let res = unsafe { epoll_ctl(set_fd, op, fd, &raw mut ev) };
    if res < 0 { Err(last_os_err()) } else { Ok(()) }
  }

  /// Removes `fd` from `set_fd`; a double removal is harmless.
  #[inline]
  fn del(set_fd: RawFd, fd: RawFd) {
    // SAFETY: `set_fd` and `fd` are live descriptors and a null event is
    // accepted by `EPOLL_CTL_DEL`.
    unsafe { epoll_ctl(set_fd, EPOLL_CTL_DEL, fd, ptr::null_mut()) };
  }
}

impl IdlePoll for LinuxDriver {
  #[inline]
  fn idle_now_ns(&self) -> u64 {
    mono_now_ns()
  }

  type PollState = LinuxPoll;
  type Parked = LinuxParked;

  const AUTO_DEL_ON_FIRE: bool = false;

  fn idle_poll_new(&self) -> IoResult<(Self::Sock, Self::PollState)> {
    // SAFETY: `EPOLL_CLOEXEC` is the sole flag accepted by `epoll_create1`.
    let raw = unsafe { epoll_create1(EPOLL_CLOEXEC) };
    if raw < 0 {
      return Err(last_os_err());
    }
    // SAFETY: `raw` is a newly created descriptor owned exclusively here.
    let fd = unsafe { OwnedFd::from_raw_fd(raw) };
    let sock = self.adopt_raw_fd(fd, Domain::V4)?;
    Ok((sock, LinuxPoll))
  }

  #[inline]
  fn idle_sock_domain(&self, sock: &Self::Sock) -> Domain {
    sock.domain()
  }

  fn idle_detach(&self, sock: Self::Sock) -> Result<Self::Parked, (Self::Sock, IoError)> {
    self.park_sock(sock)
  }

  async fn idle_settle_detach(
    &self,
    sock: Self::Sock,
  ) -> Result<Self::Parked, (Self::Sock, IoError)> {
    self.park_sock_settled(sock).await
  }

  fn idle_attach(&self, parked: Self::Parked, _domain: Domain) -> IoResult<Self::Sock> {
    self.unpark_sock(parked)
  }

  #[inline]
  fn idle_watch(
    &self,
    poll: &Self::Sock,
    _state: &mut Self::PollState,
    sock: &Self::Sock,
    key: u64,
  ) -> IoResult<()> {
    LinuxPoll::ctl(poll.as_raw_fd(), EPOLL_CTL_ADD, sock.as_raw_fd(), key)
  }

  #[inline]
  fn idle_unwatch_sock(&self, poll: &Self::Sock, _state: &mut Self::PollState, sock: &Self::Sock) {
    LinuxPoll::del(poll.as_raw_fd(), sock.as_raw_fd());
  }

  #[inline]
  fn idle_rewatch(
    &self,
    poll: &Self::Sock,
    _state: &mut Self::PollState,
    parked: &Self::Parked,
    key: u64,
  ) -> IoResult<bool> {
    LinuxPoll::ctl(poll.as_raw_fd(), EPOLL_CTL_MOD, parked.as_raw_fd(), key)?;
    Ok(false)
  }

  #[inline]
  fn idle_cancel_queued(&self, _state: &mut Self::PollState, _parked: &Self::Parked) -> bool {
    false
  }

  #[inline]
  fn idle_unwatch(&self, poll: &Self::Sock, _state: &mut Self::PollState, parked: &Self::Parked) {
    LinuxPoll::del(poll.as_raw_fd(), parked.as_raw_fd());
  }

  fn idle_drain(
    &self,
    poll: &Self::Sock,
    _state: &mut Self::PollState,
    max_cnt: usize,
    mut on_event: impl FnMut(u64, bool),
  ) -> IoResult<usize> {
    let want = max_cnt.min(IDLE_DRAIN_CAP);
    if want == 0 {
      return Ok(0);
    }
    let set_fd = poll.as_raw_fd();
    let mut buf = [const { MaybeUninit::<epoll_event>::uninit() }; IDLE_DRAIN_CAP];
    let res = retry_eintr(|| {
      // SAFETY: `buf` has at least `want` slots and `timeout = 0` guarantees a
      // non-blocking drain.
      unsafe {
        epoll_wait(
          set_fd,
          buf.as_mut_ptr().cast::<epoll_event>(),
          want as c_int,
          0,
        )
      }
    })?;
    let cnt = res as usize;
    for slot in &buf[..cnt] {
      // SAFETY: `epoll_wait` initialized every event it reported.
      let ev = unsafe { slot.assume_init() };
      on_event(ev.u64, (ev.events & EP_HUP_MASK) != 0);
    }
    Ok(cnt)
  }

  #[inline]
  fn idle_release(&self, _state: &mut Self::PollState) {}

  #[inline]
  fn idle_clear_read_ready(&self, poll: &Self::Sock) -> bool {
    poll.clear_read_ready()
  }

  #[inline]
  fn idle_recv(&self, parked: &mut Self::Parked, buf: &mut [u8]) -> IoResult<usize> {
    let fd = parked.as_raw_fd();
    match try_recv(fd, buf) {
      #[cfg(feature = "ktls")]
      Err(err) if err.raw_os_error() == Some(EIO) && consume_ktls_close_notify(fd) => Ok(0),
      res => res,
    }
  }

  #[inline]
  fn idle_send(&self, parked: &Self::Parked, buf: &[u8]) -> IoResult<usize> {
    try_send(parked.as_raw_fd(), buf)
  }
}

hio_slab::impl_idle_poll_driver!(LinuxDriver);
