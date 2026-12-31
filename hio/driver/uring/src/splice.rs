#![cfg(all(target_os = "linux", feature = "fs", feature = "tcp"))]

//! Linux `io_uring` splice between a file and a socket.
//!
//! One send-file call moves the requested range through a cached pipe pair
//! sized to 1 MiB using two kernel entries per chunk chained with
//! `IOSQE_IO_LINK`: file to pipe, then pipe to socket. When the source file
//! holds a registered descriptor slot, Step A carries `SPLICE_F_FD_IN_FIXED`
//! while Step B addresses a registered socket via `IOSQE_FIXED_FILE`. No byte
//! of the payload reaches user space. A socket whose send buffer fills turns
//! the pipe-to-socket step into a writability wait followed by a retry, so a
//! slow receiver slows the transfer down instead of failing it.
//!
//! The pipe pair travels inside the owner tokens of whichever splice entries
//! are in flight (`Rc<(OwnedFd, OwnedFd)>` shared across the two linked slots).
//! A dropped future therefore never returns a pipe the kernel still reads from
//! or writes to: the pair stays with the requests until both completions land
//! and is then closed, and only a clean, fully drained pair goes back to the
//! pool for the next transfer.

use std::{
  cell::RefCell,
  future::Future,
  io::{Error as StdError, ErrorKind as StdErrorKind},
  mem::{MaybeUninit, replace},
  os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
  pin::Pin,
  rc::Rc,
  task::{Context, Poll, Waker},
  time::Duration,
};

use hio_posix::{
  MAX_RW_LEN,
  err::{interrupted, last_os_err},
  fs::{TXT_STREAM_ONLY, clamp_send_range},
};
use hio_slab::{InFlightSlot, SlotKey, SlotState};
use hio_trait::{IoError, IoResult, SendFileDriver, SockType};

use crate::{
  cancel::{CTX_BYTE_CNT, OpFuture, UringOp, cancel_flush_threshold, res_len, res_ok},
  net::SharedFd,
  uring::{
    DriverInner, TXT_RING_FULL, UringDriver,
    abi::{IOSQE_IO_LINK, SpliceSpec, Sqe, op_code},
    flush_cancel_li, queue_cancel_li,
  },
};

/// Pipe pairs kept for reuse after a completed transfer.
const PIPE_POOL_MAX: usize = 2;

/// Largest range moved by one splice step (1 MiB, matching epoll sendfile).
const SPLICE_CHUNK: u64 = 1 << 20;

/// Linux `io_uring` splice flag indicating `splice_fd_in` is a fixed-table index.
const SPLICE_F_FD_IN_FIXED: u32 = 1 << 31;

/// Message returned when the socket accepts no byte of a drained pipe.
const TXT_WRITE_ZERO: &str = "splice wrote no byte of the piped range";

/// Message returned if linked pipe ownership could not be reclaimed.
const TXT_PIPE_LOST: &str = "linked splice lost pipe ownership";

/// Message returned when a completed linked splice future is polled again.
const TXT_POLL_DONE: &str = "linked splice future polled after completion";

/// Non-pipe descriptor kept alive while an in-flight splice runs.
enum SpliceGuard {
  /// File side shared with the file handle.
  File { _fd: Rc<OwnedFd> },
  /// Socket side shared through the driver slot table.
  Sock { _fd: SharedFd },
}

/// One splice entry with the pipe pair that keeps both endpoints alive.
struct SpliceOp {
  spec: SpliceSpec,
  fixed_idx: Option<u32>,
  pipe: PipePair,
  guard: SpliceGuard,
}

impl UringOp for SpliceOp {
  type Raw = (PipePair, SpliceGuard);
  type Output = (IoResult<usize>, PipePair);

  #[inline]
  fn kind(&self) -> u8 {
    op_code::OP_SPLICE
  }

  fn submit_in(
    self,
    _driver: &Rc<RefCell<DriverInner>>,
    _inner: &mut DriverInner,
    key: SlotKey,
    _slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, Self::Raw) {
    let sqe = Sqe::prep_splice(self.spec, key.encode()).with_maybe_fixed(self.fixed_idx);
    (sqe, (self.pipe, self.guard))
  }

  unsafe fn complete(raw: Self::Raw, res: i32, _cqe_flag: u32) -> Self::Output {
    let (pipe, guard) = raw;
    // The completion proves the kernel finished with the non-pipe descriptor.
    drop(guard);
    (res_len(res), pipe)
  }

  #[inline]
  fn fail(self, err: IoError) -> Self::Output {
    (Err(err), self.pipe)
  }
}

/// Wait for a socket to accept more bytes after a splice step found its send
/// buffer full.
///
/// Both endpoints of the transfer are non-blocking, so a pipe-to-socket step
/// reports `EAGAIN` while the receiver applies backpressure. The pair holding
/// the unread bytes rides inside the owner token of this wait: a cancelled wait
/// still closes that dirty pair when its completion lands instead of pooling it.
struct PollOutOp {
  /// Socket descriptor, or its registered index when `fixed_idx` is set.
  fd: RawFd,
  /// Fixed-table index of the socket, when it owns one.
  fixed_idx: Option<u32>,
  /// Pipe pair whose bytes wait for room in the send buffer.
  pipe: (OwnedFd, OwnedFd),
  /// Shared socket descriptor, kept open until the poll completes.
  guard: SharedFd,
}

impl UringOp for PollOutOp {
  type Raw = ((OwnedFd, OwnedFd), SharedFd);
  type Output = (IoResult<()>, (OwnedFd, OwnedFd));

  #[inline]
  fn kind(&self) -> u8 {
    op_code::OP_POLL_ADD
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
      pipe,
      guard,
    } = self;
    // A level poll completes once the send buffer has room, which is exactly
    // the condition the retried splice step needs.
    let sqe =
      Sqe::prep_poll_add(fd, libc::POLLOUT as u32, key.encode()).with_maybe_fixed(fixed_idx);
    (sqe, (pipe, guard))
  }

  unsafe fn complete(raw: Self::Raw, res: i32, _cqe_flag: u32) -> Self::Output {
    let (pipe, guard) = raw;
    // The completion proves the kernel finished with the socket descriptor.
    drop(guard);
    // A poll reports the readiness mask on success; any non-negative value
    // means the socket may accept bytes again.
    (res_ok(res), pipe)
  }

  #[inline]
  fn fail(self, err: IoError) -> Self::Output {
    (Err(err), self.pipe)
  }
}

/// Cached pipe descriptor pair `(read_end, write_end)`.
type PipePair = (OwnedFd, OwnedFd);

/// Linked two-hop splice completion pair returned by [`LinkedSpliceFuture`].
type LinkedRes = IoResult<(IoResult<usize>, IoResult<usize>)>;

/// Guard keeping the shared pipe pair and one endpoint descriptor alive
/// until the kernel completes its slot.
struct LinkedGuard {
  pipe: Rc<PipePair>,
  end: SpliceGuard,
}

/// Abandons one in-flight splice slot when the linked future is dropped early.
fn abandon_linked_slot(
  inner: &mut DriverInner,
  key: SlotKey,
  guard: LinkedGuard,
) -> (Option<Waker>, Option<LinkedGuard>) {
  match inner.slab.get_checked(key).map(InFlightSlot::state) {
    None | Some(SlotState::Orphan | SlotState::OrphanNotif) => (None, Some(guard)),
    Some(SlotState::Completed | SlotState::Free) => {
      inner.slab.free(key);
      (None, Some(guard))
    }
    Some(SlotState::Submitted | SlotState::Waiting | SlotState::PendingNotif) => {
      let mut guard_slot = Some(guard);
      let mut can_free = true;
      let mut displaced = None;
      if let Some(slot) = inner.slab.get_checked_mut(key)
        && let Some(g) = guard_slot.take()
      {
        (can_free, displaced) = slot.abandon(g);
      }
      if can_free {
        inner.slab.free(key);
      } else {
        inner.cancel_li.push(key.encode());
      }
      (displaced, guard_slot)
    }
  }
}

/// Polls one linked slot, returning its guard on completion or arming `waker`.
fn poll_linked_slot(
  inner: &mut DriverInner,
  key: SlotKey,
  res: &mut Option<IoResult<usize>>,
  guard: &mut Option<LinkedGuard>,
  waker: &Waker,
) -> (Option<LinkedGuard>, Option<Waker>) {
  if res.is_some() {
    return (None, None);
  }
  if let Some((raw_res, _)) = inner.slab.take_result_and_free(key) {
    *res = Some(res_len(raw_res));
    (guard.take(), None)
  } else {
    let disp = inner
      .slab
      .get_checked_mut(key)
      .and_then(|slot| slot.register_waker(waker));
    (None, disp)
  }
}

/// Releases one harvested linked guard outside the driver borrow, keeping one
/// shared pipe reference until both slots finish.
fn release_linked_guard(guard: Option<LinkedGuard>, pipe_keep: &mut Option<Rc<PipePair>>) {
  if let Some(g) = guard {
    if pipe_keep.is_none() {
      *pipe_keep = Some(g.pipe);
    } else {
      drop(g.pipe);
    }
    drop(g.end);
  }
}

/// Progress of [`LinkedSpliceFuture`].
enum LinkedState {
  /// Ready to submit both linked SQEs into the ring.
  Init {
    spec_a: SpliceSpec,
    spec_b: SpliceSpec,
    sock_fixed_idx: Option<u32>,
    pipe: (OwnedFd, OwnedFd),
    file_fd: Rc<OwnedFd>,
    sock_fd: SharedFd,
  },
  /// Both linked SQEs submitted; awaiting completions of both slots.
  InFlight {
    key_a: SlotKey,
    key_b: SlotKey,
    guard_a: Option<LinkedGuard>,
    guard_b: Option<LinkedGuard>,
    res_a: Option<IoResult<usize>>,
    res_b: Option<IoResult<usize>>,
    pipe_keep: Option<Rc<PipePair>>,
  },
  /// Completed or dropped.
  Done,
}

/// Submits Step A (`file -> pipe_w` with `IOSQE_IO_LINK`) and Step B
/// (`pipe_r -> sock`) in a single ring submission and collects both results.
struct LinkedSpliceFuture<'a> {
  driver: &'a Rc<RefCell<DriverInner>>,
  state: LinkedState,
}

impl Future for LinkedSpliceFuture<'_> {
  type Output = (LinkedRes, Option<PipePair>);

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // SAFETY: none of `LinkedState`'s fields are structurally pinned.
    let this = unsafe { self.get_unchecked_mut() };
    match replace(&mut this.state, LinkedState::Done) {
      LinkedState::Init {
        spec_a,
        spec_b,
        sock_fixed_idx,
        pipe,
        file_fd,
        sock_fd,
      } => {
        let mut inner = this.driver.borrow_mut();
        if !inner.cancel_li.is_empty() {
          queue_cancel_li(&mut inner);
        }
        if inner.ring.sq_free() < 2 {
          let flush_res = loop {
            match inner.ring.submit_and_wait(0, Some(Duration::ZERO)) {
              Ok(_) => break Ok(()),
              Err(err) if interrupted(&err) => continue,
              Err(err) if err.raw_os_error() == Some(libc::EAGAIN) => break Ok(()),
              Err(err) => break Err(err),
            }
          };
          if let Err(err) = flush_res {
            drop(inner);
            drop(file_fd);
            drop(sock_fd);
            return Poll::Ready((Err(err), Some(pipe)));
          }
          inner.reclaim_msg_targets();
        }
        if inner.ring.sq_free() < 2 {
          drop(inner);
          drop(file_fd);
          drop(sock_fd);
          return Poll::Ready((
            Err(IoError::from(StdError::new(
              StdErrorKind::WouldBlock,
              TXT_RING_FULL,
            ))),
            Some(pipe),
          ));
        }
        let (key_a, slot_a_nn) = inner.slab.alloc_with_ptr(op_code::OP_SPLICE, 0);
        let (key_b, slot_b_nn) = inner.slab.alloc_with_ptr(op_code::OP_SPLICE, 0);
        let mut sqe_a = Sqe::prep_splice(spec_a, key_a.encode());
        sqe_a.flag |= IOSQE_IO_LINK;
        let sqe_b = Sqe::prep_splice(spec_b, key_b.encode()).with_maybe_fixed(sock_fixed_idx);
        inner.ring.push_sqe_known(sqe_a);
        inner.ring.push_sqe_known(sqe_b);

        let pipe_rc = Rc::new(pipe);
        let guard_a = LinkedGuard {
          pipe: Rc::clone(&pipe_rc),
          end: SpliceGuard::File { _fd: file_fd },
        };
        let guard_b = LinkedGuard {
          pipe: pipe_rc,
          end: SpliceGuard::Sock { _fd: sock_fd },
        };
        this.state = LinkedState::InFlight {
          key_a,
          key_b,
          guard_a: Some(guard_a),
          guard_b: Some(guard_b),
          res_a: None,
          res_b: None,
          pipe_keep: None,
        };
        // SAFETY: both `slot_a_nn` and `slot_b_nn` came from live distinct slab
        // allocations above while `inner` uniquely borrows the slab.
        unsafe { &mut *slot_a_nn.as_ptr() }.arm_waker(cx.waker());
        // SAFETY: `key_b != key_a`, so `slot_b_nn` aliases neither `slot_a_nn` nor any other slot.
        unsafe { &mut *slot_b_nn.as_ptr() }.arm_waker(cx.waker());
        Poll::Pending
      }
      LinkedState::InFlight {
        key_a,
        key_b,
        mut guard_a,
        mut guard_b,
        mut res_a,
        mut res_b,
        mut pipe_keep,
      } => {
        let (rel_a, rel_b, disp_a, disp_b) = {
          let mut inner = this.driver.borrow_mut();
          let (rel_a, disp_a) =
            poll_linked_slot(&mut inner, key_a, &mut res_a, &mut guard_a, cx.waker());
          let (rel_b, disp_b) =
            poll_linked_slot(&mut inner, key_b, &mut res_b, &mut guard_b, cx.waker());
          (rel_a, rel_b, disp_a, disp_b)
        };
        drop(disp_a);
        drop(disp_b);
        release_linked_guard(rel_a, &mut pipe_keep);
        release_linked_guard(rel_b, &mut pipe_keep);
        match (res_a, res_b) {
          (Some(ra), Some(rb)) => {
            if let Some(pipe) = pipe_keep.take().and_then(Rc::into_inner) {
              return Poll::Ready((Ok((ra, rb)), Some(pipe)));
            }
            Poll::Ready((Err(IoError::from(StdError::other(TXT_PIPE_LOST))), None))
          }
          (ra, rb) => {
            this.state = LinkedState::InFlight {
              key_a,
              key_b,
              guard_a,
              guard_b,
              res_a: ra,
              res_b: rb,
              pipe_keep,
            };
            Poll::Pending
          }
        }
      }
      LinkedState::Done => Poll::Ready((Err(IoError::from(StdError::other(TXT_POLL_DONE))), None)),
    }
  }
}

impl Drop for LinkedSpliceFuture<'_> {
  fn drop(&mut self) {
    let LinkedState::InFlight {
      key_a,
      key_b,
      mut guard_a,
      mut guard_b,
      res_a,
      res_b,
      pipe_keep,
    } = replace(&mut self.state, LinkedState::Done)
    else {
      return;
    };
    let (mut disp_a, mut disp_b) = (None, None);
    let (mut drop_a, mut drop_b) = (None, None);
    {
      let mut inner = self.driver.borrow_mut();
      if res_a.is_none()
        && let Some(g) = guard_a.take()
      {
        (disp_a, drop_a) = abandon_linked_slot(&mut inner, key_a, g);
      }
      if res_b.is_none()
        && let Some(g) = guard_b.take()
      {
        (disp_b, drop_b) = abandon_linked_slot(&mut inner, key_b, g);
      }
      if !inner.cancel_li.is_empty()
        && inner.cancel_li.len() >= cancel_flush_threshold(inner.ring.sq_cap())
        && flush_cancel_li(&mut inner).is_ok()
      {
        inner.reclaim_msg_targets();
      }
    }
    drop(disp_a);
    drop(disp_b);
    drop(drop_a);
    drop(drop_b);
    drop(guard_a);
    drop(guard_b);
    drop(pipe_keep);
  }
}

impl UringDriver {
  /// Takes a cached pipe pair, or creates one with both ends non-blocking and
  /// close-on-exec, resized up to [`SPLICE_CHUNK`] (1 MiB) best-effort.
  fn take_pipe(&self) -> IoResult<(OwnedFd, OwnedFd)> {
    if let Some(pipe) = self.inner.borrow_mut().splice_pipe_li.pop() {
      return Ok(pipe);
    }
    let mut fd_li = [0; 2];
    // SAFETY: `fd_li` addresses two writable `c_int` slots, and a successful
    // call returns two fresh descriptors that no other owner holds.
    let res = unsafe { libc::pipe2(fd_li.as_mut_ptr(), libc::O_NONBLOCK | libc::O_CLOEXEC) };
    if res < 0 {
      return Err(last_os_err());
    }
    // Best-effort pipe expansion to match `SPLICE_CHUNK` (1 MiB); kernels or
    // sysctl limits with a smaller cap still work cleanly via `pipe_chunk_cap`.
    // SAFETY: `fd_li[1]` is a freshly opened pipe write descriptor.
    let _ = unsafe { libc::fcntl(fd_li[1], libc::F_SETPIPE_SZ, SPLICE_CHUNK as libc::c_int) };
    // SAFETY: the call above created both descriptors, and each one is owned
    // exactly once by the values below.
    let pipe = unsafe {
      (
        OwnedFd::from_raw_fd(fd_li[0]),
        OwnedFd::from_raw_fd(fd_li[1]),
      )
    };
    Ok(pipe)
  }

  /// Effective per-step splice limit bounded by the pipe's actual capacity.
  fn pipe_chunk_cap(pipe_w: &OwnedFd) -> u64 {
    // SAFETY: `pipe_w` is an open pipe write descriptor.
    let cap = unsafe { libc::fcntl(pipe_w.as_raw_fd(), libc::F_GETPIPE_SZ) };
    if cap > 0 {
      (cap as u64).min(SPLICE_CHUNK)
    } else {
      SPLICE_CHUNK
    }
  }

  /// Returns a clean pipe pair to the pool, or closes it when the pool is full.
  fn put_pipe(&self, pipe: (OwnedFd, OwnedFd)) {
    let mut pipe = Some(pipe);
    {
      let mut inner = self.inner.borrow_mut();
      if inner.splice_pipe_li.len() < PIPE_POOL_MAX
        && let Some(pipe) = pipe.take()
      {
        inner.splice_pipe_li.push(pipe);
      }
    }
    // A pair the pool did not take closes after the borrow ends, so the release
    // never runs inside a borrowed driver.
    drop(pipe);
  }

  /// Waits for stream writability after `EAGAIN`, keeping `pipe` pinned.
  async fn wait_sock_writable(
    &self,
    pipe: PipePair,
    sock_fd: &SharedFd,
    sock_fixed_idx: Option<u32>,
  ) -> IoResult<PipePair> {
    let (poll_res, back) = OpFuture::new(
      &self.inner,
      PollOutOp {
        fd: sock_fd.as_raw_fd(),
        fixed_idx: sock_fixed_idx,
        pipe,
        guard: sock_fd.clone(),
      },
    )
    .await;
    match poll_res {
      Ok(()) => Ok(back),
      Err(err) => {
        drop(back);
        Err(err)
      }
    }
  }

  /// Drains any remaining `in_pipe` bytes from `pipe` into `sock`, waiting for
  /// `POLLOUT` on backpressure.
  async fn drain_pipe_to_sock(
    &self,
    mut pipe: PipePair,
    sock_fd: &SharedFd,
    sock_fixed_idx: Option<u32>,
    mut in_pipe: usize,
  ) -> IoResult<(usize, PipePair)> {
    let mut drained = 0usize;
    while in_pipe > 0 {
      let (pipe_r, pipe_w) = pipe;
      let (res, back) = OpFuture::new(
        &self.inner,
        SpliceOp {
          spec: SpliceSpec {
            fd_in: pipe_r.as_raw_fd(),
            off_in: -1,
            fd_out: sock_fd.as_raw_fd(),
            off_out: -1,
            len: in_pipe.min(MAX_RW_LEN) as u32,
            splice_flag: libc::SPLICE_F_MOVE,
          },
          fixed_idx: sock_fixed_idx,
          pipe: (pipe_r, pipe_w),
          guard: SpliceGuard::Sock {
            _fd: sock_fd.clone(),
          },
        },
      )
      .await;
      pipe = back;
      let wrote = match res {
        Ok(0) => {
          return Err(IoError::from(StdError::new(
            StdErrorKind::WriteZero,
            TXT_WRITE_ZERO,
          )));
        }
        Ok(wrote) => wrote,
        Err(err) if err.kind() == StdErrorKind::WouldBlock => {
          pipe = self
            .wait_sock_writable(pipe, sock_fd, sock_fixed_idx)
            .await?;
          continue;
        }
        Err(err) => return Err(err),
      };
      in_pipe -= wrote;
      drained += wrote;
    }
    Ok((drained, pipe))
  }
}

impl SendFileDriver for UringDriver {
  fn send_file_raw<'a>(
    &'a self,
    file: &'a Self::File,
    sock: &'a Self::Sock,
    off: u64,
    len: u64,
  ) -> impl Future<Output = IoResult<u64>> + use<'a> {
    let file_fd = self.file_target(file);
    let sock_target = self.sock_target_rc(sock);
    async move {
      let (file_fd, file_fixed_idx) = file_fd?;
      let (sock_fd, sock_fixed_idx) = sock_target?;
      // A datagram destination has no stream position to advance, so the
      // transfer is rejected before any entry reaches the ring.
      if sock.sock_type() != SockType::Stream {
        return Err(IoError::invalid_input(TXT_STREAM_ONLY));
      }
      // An offset beyond the signed kernel field cannot name a byte, so the
      // range stops there instead of wrapping into a negative position.
      let len = clamp_send_range(off, len)?;
      if len == 0 {
        return Ok(0);
      }
      let use_link = self.inner.borrow().ring.sq_cap() >= 2;
      let mut use_fixed_in = file_fixed_idx.is_some();
      let mut pipe = self.take_pipe()?;
      let mut chunk_cap = Self::pipe_chunk_cap(&pipe.1);
      let mut total = 0u64;
      let mut cur_off = off;
      let mut rem = len;
      while rem > 0 {
        let want = rem.min(chunk_cap) as u32;
        let (step_a_in, step_a_flag) = match file_fixed_idx {
          Some(idx) if use_fixed_in => (idx as RawFd, libc::SPLICE_F_MOVE | SPLICE_F_FD_IN_FIXED),
          _ => (file_fd.as_raw_fd(), libc::SPLICE_F_MOVE),
        };
        if use_link {
          let (pipe_r, pipe_w) = pipe;
          let spec_a = SpliceSpec {
            fd_in: step_a_in,
            off_in: cur_off as i64,
            fd_out: pipe_w.as_raw_fd(),
            off_out: -1,
            len: want,
            splice_flag: step_a_flag,
          };
          let spec_b = SpliceSpec {
            fd_in: pipe_r.as_raw_fd(),
            off_in: -1,
            fd_out: sock_fd.as_raw_fd(),
            off_out: -1,
            len: want,
            splice_flag: libc::SPLICE_F_MOVE,
          };
          let (linked_res, back) = LinkedSpliceFuture {
            driver: &self.inner,
            state: LinkedState::Init {
              spec_a,
              spec_b,
              sock_fixed_idx,
              pipe: (pipe_r, pipe_w),
              file_fd: Rc::clone(&file_fd),
              sock_fd: sock_fd.clone(),
            },
          }
          .await;
          let (res_a, res_b) = match linked_res {
            Ok(pair) => {
              let Some(restored) = back else {
                return Err(IoError::from(StdError::other(TXT_PIPE_LOST)));
              };
              pipe = restored;
              pair
            }
            Err(err) => {
              drop(back);
              return Err(err);
            }
          };
          let moved = match res_a {
            Ok(moved) => moved,
            Err(err) if err.raw_os_error() == Some(libc::EINVAL) && use_fixed_in => {
              use_fixed_in = false;
              self.put_pipe(pipe);
              pipe = self.take_pipe()?;
              chunk_cap = Self::pipe_chunk_cap(&pipe.1);
              continue;
            }
            Err(err) => return Err(err),
          };
          if moved == 0 {
            self.put_pipe(pipe);
            return Ok(total);
          }
          let in_pipe = match res_b {
            Ok(0) => {
              return Err(IoError::from(StdError::new(
                StdErrorKind::WriteZero,
                TXT_WRITE_ZERO,
              )));
            }
            Ok(wrote) => {
              total += wrote as u64;
              cur_off += wrote as u64;
              rem -= wrote as u64;
              moved.saturating_sub(wrote)
            }
            Err(err) if err.kind() == StdErrorKind::WouldBlock => {
              pipe = self
                .wait_sock_writable(pipe, &sock_fd, sock_fixed_idx)
                .await?;
              moved
            }
            Err(err) if err.raw_os_error() == Some(libc::ECANCELED) && moved < want as usize => {
              // A short Step A (e.g. reaching EOF) breaks `IOSQE_IO_LINK` and
              // cancels Step B with `-ECANCELED` while `moved` bytes remain in
              // the pipe; drain them directly into the socket.
              moved
            }
            Err(err) => return Err(err),
          };
          if in_pipe > 0 {
            let (drained, back) = self
              .drain_pipe_to_sock(pipe, &sock_fd, sock_fixed_idx, in_pipe)
              .await?;
            pipe = back;
            total += drained as u64;
            cur_off += drained as u64;
            rem -= drained as u64;
          }
          continue;
        }
        let (pipe_r, pipe_w) = pipe;
        // Fallback two-step path when the ring capacity is 1 entry.
        let (res, back) = OpFuture::new(
          &self.inner,
          SpliceOp {
            spec: SpliceSpec {
              fd_in: step_a_in,
              off_in: cur_off as i64,
              fd_out: pipe_w.as_raw_fd(),
              off_out: -1,
              len: want,
              splice_flag: step_a_flag,
            },
            fixed_idx: None,
            pipe: (pipe_r, pipe_w),
            guard: SpliceGuard::File {
              _fd: Rc::clone(&file_fd),
            },
          },
        )
        .await;
        pipe = back;
        let moved = match res {
          Ok(moved) => moved,
          Err(err) if err.raw_os_error() == Some(libc::EINVAL) && use_fixed_in => {
            use_fixed_in = false;
            self.put_pipe(pipe);
            pipe = self.take_pipe()?;
            chunk_cap = Self::pipe_chunk_cap(&pipe.1);
            continue;
          }
          Err(err) => return Err(err),
        };
        if moved == 0 {
          self.put_pipe(pipe);
          return Ok(total);
        }
        let (drained, back) = self
          .drain_pipe_to_sock(pipe, &sock_fd, sock_fixed_idx, moved)
          .await?;
        pipe = back;
        total += drained as u64;
        cur_off += drained as u64;
        rem -= drained as u64;
      }
      self.put_pipe(pipe);
      Ok(total)
    }
  }
}
