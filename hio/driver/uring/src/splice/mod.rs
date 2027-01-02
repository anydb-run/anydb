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
//! pool alongside its cached capacity for the next transfer.

mod linked;

use std::{
  cell::RefCell,
  future::Future,
  io::{Error as StdError, ErrorKind as StdErrorKind},
  mem::MaybeUninit,
  os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
  rc::Rc,
};

use hio_posix::{
  MAX_RW_LEN,
  err::last_os_err,
  fs::{TXT_STREAM_ONLY, clamp_send_range},
};
use hio_slab::SlotKey;
use hio_trait::{IoError, IoResult, SendFileDriver, SockType};
use linked::{LinkedSpliceFuture, LinkedState};

use crate::{
  cancel::{CTX_BYTE_CNT, OpFuture, UringOp, res_len, res_ok},
  net::SharedFd,
  uring::{
    DriverInner, UringDriver,
    abi::{SpliceSpec, Sqe, op_code},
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
pub(super) const TXT_PIPE_LOST: &str = "linked splice lost pipe ownership";

/// Cached pipe descriptor pair `(read_end, write_end)`.
pub(super) type PipePair = (OwnedFd, OwnedFd);

/// Non-pipe descriptor kept alive while an in-flight splice runs.
pub(super) enum SpliceGuard {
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
struct PollOutOp {
  /// Socket descriptor, or its registered index when `fixed_idx` is set.
  fd: RawFd,
  /// Fixed-table index of the socket, when it owns one.
  fixed_idx: Option<u32>,
  /// Pipe pair whose bytes wait for room in the send buffer.
  pipe: PipePair,
  /// Shared socket descriptor, kept open until the poll completes.
  guard: SharedFd,
}

impl UringOp for PollOutOp {
  type Raw = (PipePair, SharedFd);
  type Output = (IoResult<()>, PipePair);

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
    let sqe =
      Sqe::prep_poll_add(fd, libc::POLLOUT as u32, key.encode()).with_maybe_fixed(fixed_idx);
    (sqe, (pipe, guard))
  }

  unsafe fn complete(raw: Self::Raw, res: i32, _cqe_flag: u32) -> Self::Output {
    let (pipe, guard) = raw;
    // The completion proves the kernel finished with the socket descriptor.
    drop(guard);
    (res_ok(res), pipe)
  }

  #[inline]
  fn fail(self, err: IoError) -> Self::Output {
    (Err(err), self.pipe)
  }
}

impl UringDriver {
  /// Takes a cached `(pipe, chunk_cap)` pair, or creates one with both ends
  /// non-blocking and close-on-exec, measuring its pipe capacity once on open.
  fn take_pipe(&self) -> IoResult<(PipePair, u64)> {
    if let Some((read_fd, write_fd, chunk_cap)) = self.inner.borrow_mut().splice_pipe_li.pop() {
      return Ok(((read_fd, write_fd), chunk_cap));
    }
    let mut fd_li = [0; 2];
    // SAFETY: `fd_li` addresses two writable `c_int` slots, and a successful
    // call returns two fresh descriptors that no other owner holds.
    let res = unsafe { libc::pipe2(fd_li.as_mut_ptr(), libc::O_NONBLOCK | libc::O_CLOEXEC) };
    if res < 0 {
      return Err(last_os_err());
    }
    // Best-effort pipe expansion to match `SPLICE_CHUNK` (1 MiB); kernels or
    // sysctl limits with a smaller cap are queried once at creation time.
    // SAFETY: `fd_li[1]` is a freshly opened pipe write descriptor.
    let _ = unsafe { libc::fcntl(fd_li[1], libc::F_SETPIPE_SZ, SPLICE_CHUNK as libc::c_int) };
    // SAFETY: `fd_li[1]` is an open pipe write descriptor.
    let cap = unsafe { libc::fcntl(fd_li[1], libc::F_GETPIPE_SZ) };
    let chunk_cap = if cap > 0 {
      (cap as u64).min(SPLICE_CHUNK)
    } else {
      SPLICE_CHUNK
    };
    // SAFETY: the call above created both descriptors, and each one is owned
    // exactly once by the values below.
    let pipe = unsafe {
      (
        OwnedFd::from_raw_fd(fd_li[0]),
        OwnedFd::from_raw_fd(fd_li[1]),
      )
    };
    Ok((pipe, chunk_cap))
  }

  /// Returns a clean pipe pair and its cached capacity to the pool, or closes
  /// it when the pool is full.
  fn put_pipe(&self, pipe: PipePair, chunk_cap: u64) {
    let mut pipe = Some(pipe);
    {
      let mut inner = self.inner.borrow_mut();
      if inner.splice_pipe_li.len() < PIPE_POOL_MAX
        && let Some((read_fd, write_fd)) = pipe.take()
      {
        inner.splice_pipe_li.push((read_fd, write_fd, chunk_cap));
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
      let (mut pipe, chunk_cap) = self.take_pipe()?;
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
              continue;
            }
            Err(err) => return Err(err),
          };
          if moved == 0 {
            self.put_pipe(pipe, chunk_cap);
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
            continue;
          }
          Err(err) => return Err(err),
        };
        if moved == 0 {
          self.put_pipe(pipe, chunk_cap);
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
      self.put_pipe(pipe, chunk_cap);
      Ok(total)
    }
  }
}
