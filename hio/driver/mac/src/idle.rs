//! macOS `kqueue` poller for the idle batch watch.
//!
//! Parked connections leave the main loop and use `EV_ONESHOT`, so a fired
//! knote deletes itself inside the kernel without a follow-up `EV_DELETE`.
//! Re-arms are piggybacked onto the next `kevent64` drain syscall.

use std::{
  os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
  ptr,
};

use hio_posix::{
  err::{last_os_err, retry_eintr},
  idle::{try_recv, try_send},
};
use hio_trait::{Domain, IDLE_DRAIN_CAP, IdlePoll, IoError, IoResult, NetDriver, SockType};
use libc::{
  EV_ADD, EV_DELETE, EV_ENABLE, EV_EOF, EV_ERROR, EV_ONESHOT, EV_RECEIPT, EVFILT_READ, F_SETFD,
  FD_CLOEXEC, KEVENT_FLAG_IMMEDIATE, c_int, fcntl, kevent64, kevent64_s, kqueue, timespec,
};

use crate::{
  MacDriver, MacSock, UnboundSock,
  kqueue::{EMPTY_EVENT, submit_change_sync_fd},
};

/// Filter flags indicating EOF or asynchronous error on a kqueue event.
const KQ_HUP_FLAGS: u16 = EV_EOF | EV_ERROR;

/// Builds a one-shot readable `kevent64_s` entry.
#[inline]
const fn one_shot_kev(fd: RawFd, key: u64, extra_flags: u16) -> kevent64_s {
  kevent64_s {
    ident: fd as u64,
    filter: EVFILT_READ,
    flags: EV_ADD | EV_ENABLE | EV_ONESHOT | extra_flags,
    fflags: 0,
    data: 0,
    udata: key,
    ext: [0; 2],
  }
}

/// Per-set `kqueue` state holding the deferred re-arm batch.
pub struct MacPoll {
  /// Pending re-arm registrations flushed on the next drain or at the cap.
  rearm_li: Vec<kevent64_s>,
}

impl MacPoll {
  /// Flushes `self.rearm_li` without pulling pending events off the kqueue.
  fn flush_rearm(&mut self, set_fd: RawFd) -> IoResult<()> {
    if self.rearm_li.is_empty() {
      return Ok(());
    }
    let res = submit_change_sync_fd(set_fd, &self.rearm_li);
    self.rearm_li.clear();
    res
  }

  /// Removes a queued re-arm for `fd`; returns whether one was dropped.
  fn drop_queued(&mut self, fd: RawFd) -> bool {
    let before = self.rearm_li.len();
    let ident = fd as u64;
    self.rearm_li.retain(|kev| kev.ident != ident);
    self.rearm_li.len() != before
  }
}

impl IdlePoll for MacDriver {
  #[inline]
  fn idle_now_ns(&self) -> u64 {
    crate::mono_now_ns()
  }

  type PollState = MacPoll;
  type Parked = MacSock;

  const AUTO_DEL_ON_FIRE: bool = true;

  fn idle_poll_new(&self) -> IoResult<(Self::Sock, Self::PollState)> {
    // SAFETY: `kqueue()` takes no pointers and returns a fresh descriptor or `-1`.
    let raw = unsafe { kqueue() };
    if raw < 0 {
      return Err(last_os_err());
    }
    // SAFETY: `raw` is a fresh kqueue descriptor owned exclusively here.
    let fd = unsafe { OwnedFd::from_raw_fd(raw) };
    // SAFETY: setting `FD_CLOEXEC` on a valid open descriptor has no memory
    // side effects.
    if unsafe { fcntl(fd.as_raw_fd(), F_SETFD, FD_CLOEXEC) } < 0 {
      return Err(last_os_err());
    }
    let sock = self.sock_adopt(UnboundSock::from_raw(fd, Domain::V4, SockType::Stream))?;
    Ok((
      sock,
      MacPoll {
        rearm_li: Vec::new(),
      },
    ))
  }

  #[inline]
  fn idle_sock_domain(&self, sock: &Self::Sock) -> Domain {
    sock.domain()
  }

  fn idle_detach(&self, sock: Self::Sock) -> Result<Self::Parked, (Self::Sock, IoError)> {
    self.suspend_sock(sock)
  }

  fn idle_attach(&self, parked: Self::Parked, _domain: Domain) -> IoResult<Self::Sock> {
    self.resume_sock(parked)
  }

  fn idle_watch(
    &self,
    poll: &Self::Sock,
    _state: &mut Self::PollState,
    sock: &Self::Sock,
    key: u64,
  ) -> IoResult<()> {
    submit_change_sync_fd(
      poll.as_raw_fd(),
      &[one_shot_kev(sock.as_raw_fd(), key, EV_RECEIPT)],
    )
  }

  fn idle_unwatch_sock(&self, poll: &Self::Sock, state: &mut Self::PollState, sock: &Self::Sock) {
    state.drop_queued(sock.as_raw_fd());
    delete_filter(poll.as_raw_fd(), sock.as_raw_fd());
  }

  #[inline]
  fn idle_rewatch(
    &self,
    poll: &Self::Sock,
    state: &mut Self::PollState,
    parked: &Self::Parked,
    key: u64,
  ) -> IoResult<bool> {
    if state.rearm_li.len() >= IDLE_DRAIN_CAP {
      state.flush_rearm(poll.as_raw_fd())?;
    }
    state
      .rearm_li
      .push(one_shot_kev(parked.as_raw_fd(), key, 0));
    Ok(true)
  }

  fn idle_rewatch_batch(
    &self,
    poll: &Self::Sock,
    state: &mut Self::PollState,
    item_li: &[(&Self::Parked, u64)],
    out_queued: &mut [bool],
  ) -> IoResult<()> {
    let set_fd = poll.as_raw_fd();
    if state.rearm_li.len() + item_li.len() > IDLE_DRAIN_CAP {
      state.flush_rearm(set_fd)?;
    }
    for ((parked, key), queued) in item_li.iter().zip(out_queued.iter_mut()) {
      state
        .rearm_li
        .push(one_shot_kev(parked.as_raw_fd(), *key, 0));
      *queued = true;
    }
    Ok(())
  }

  #[inline]
  fn idle_cancel_queued(&self, state: &mut Self::PollState, parked: &Self::Parked) -> bool {
    state.drop_queued(parked.as_raw_fd())
  }

  fn idle_cancel_queued_batch(&self, state: &mut Self::PollState, parked_li: &[&Self::Parked]) {
    if state.rearm_li.is_empty() || parked_li.is_empty() {
      return;
    }
    if parked_li.len() <= 8 {
      state
        .rearm_li
        .retain(|kev| !parked_li.iter().any(|p| p.as_raw_fd() as u64 == kev.ident));
      return;
    }
    for chunk in parked_li.chunks(IDLE_DRAIN_CAP) {
      let mut ident_li = [0u64; IDLE_DRAIN_CAP];
      let n = chunk.len();
      for (dst, parked) in ident_li[..n].iter_mut().zip(chunk.iter()) {
        *dst = parked.as_raw_fd() as u64;
      }
      let sorted = &mut ident_li[..n];
      sorted.sort_unstable();
      state
        .rearm_li
        .retain(|kev| sorted.binary_search(&kev.ident).is_err());
    }
  }

  fn idle_unwatch(&self, poll: &Self::Sock, state: &mut Self::PollState, parked: &Self::Parked) {
    state.drop_queued(parked.as_raw_fd());
    delete_filter(poll.as_raw_fd(), parked.as_raw_fd());
  }

  fn idle_drain(
    &self,
    poll: &Self::Sock,
    state: &mut Self::PollState,
    max_cnt: usize,
    mut on_event: impl FnMut(u64, bool),
  ) -> IoResult<usize> {
    let set_fd = poll.as_raw_fd();
    let want = max_cnt.min(IDLE_DRAIN_CAP);
    if want == 0 && state.rearm_li.is_empty() {
      return Ok(0);
    }
    let mut buf = [EMPTY_EVENT; IDLE_DRAIN_CAP];
    let zero = timespec {
      tv_sec: 0,
      tv_nsec: 0,
    };
    let change_cnt = state.rearm_li.len();
    let res = match retry_eintr(|| {
      // SAFETY: `state.rearm_li` (if non-empty) supplies `change_cnt`
      // initialized changes, `buf` holds at least `want` slots, and
      // `KEVENT_FLAG_IMMEDIATE` guarantees no block.
      unsafe {
        kevent64(
          set_fd,
          if change_cnt == 0 {
            ptr::null()
          } else {
            state.rearm_li.as_ptr()
          },
          change_cnt as c_int,
          buf.as_mut_ptr(),
          want as c_int,
          KEVENT_FLAG_IMMEDIATE,
          &raw const zero,
        )
      }
    }) {
      Ok(res) => res,
      Err(err) => {
        state.rearm_li.clear();
        return Err(err);
      }
    };
    state.rearm_li.clear();
    let cnt = res as usize;
    for ev in &buf[..cnt] {
      // A receipt ack with `EV_ERROR` and `data == 0` carries no readiness.
      if (ev.flags & EV_ERROR) != 0 && ev.data == 0 {
        continue;
      }
      on_event(ev.udata, (ev.flags & KQ_HUP_FLAGS) != 0);
    }
    Ok(cnt)
  }

  #[inline]
  fn idle_release(&self, state: &mut Self::PollState) {
    if state.rearm_li.is_empty() && state.rearm_li.capacity() > IDLE_DRAIN_CAP {
      state.rearm_li.shrink_to_fit();
    }
  }

  #[inline]
  fn idle_clear_read_ready(&self, poll: &Self::Sock) -> bool {
    poll.clear_read_ready()
  }

  #[inline]
  fn idle_recv(&self, parked: &mut Self::Parked, buf: &mut [u8]) -> IoResult<usize> {
    try_recv(parked.as_raw_fd(), buf)
  }

  #[inline]
  fn idle_send(&self, parked: &Self::Parked, buf: &[u8]) -> IoResult<usize> {
    try_send(parked.as_raw_fd(), buf)
  }
}

hio_slab::impl_idle_poll_driver!(MacDriver);

/// Removes the read filter of `fd`; an already fired one-shot reports `ENOENT`,
/// which is harmless.
fn delete_filter(set_fd: RawFd, fd: RawFd) {
  let kev = kevent64_s {
    ident: fd as u64,
    filter: EVFILT_READ,
    flags: EV_DELETE | EV_RECEIPT,
    fflags: 0,
    data: 0,
    udata: 0,
    ext: [0; 2],
  };
  // A fired one-shot entry reports `ENOENT`, which the shared submission
  // returns as an error the caller intentionally ignores.
  let _ = submit_change_sync_fd(set_fd, &[kev]);
}
