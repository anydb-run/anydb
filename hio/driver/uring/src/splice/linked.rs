//! Linked two-hop `file -> pipe -> sock` SQE future for Linux `io_uring` splice.

use std::{
  cell::RefCell,
  future::Future,
  io::{Error as StdError, ErrorKind as StdErrorKind},
  mem::replace,
  os::fd::OwnedFd,
  pin::Pin,
  rc::Rc,
  task::{Context, Poll, Waker},
  time::Duration,
};

use hio_posix::err::interrupted;
use hio_slab::{InFlightSlot, SlotKey, SlotState};
use hio_trait::{IoError, IoResult};

use super::{PipePair, SpliceGuard, TXT_PIPE_LOST};
use crate::{
  cancel::{cancel_flush_threshold, res_len},
  net::SharedFd,
  uring::{
    DriverInner, TXT_RING_FULL,
    abi::{IOSQE_IO_LINK, SpliceSpec, Sqe, op_code},
    flush_cancel_li, queue_cancel_li,
  },
};

/// Message returned when a completed linked splice future is polled again.
const TXT_POLL_DONE: &str = "linked splice future polled after completion";

/// Linked two-hop splice completion pair returned by [`LinkedSpliceFuture`].
pub(super) type LinkedRes = IoResult<(IoResult<usize>, IoResult<usize>)>;

/// Guard keeping the shared pipe pair and one endpoint descriptor alive
/// until the kernel completes its slot.
pub(super) struct LinkedGuard {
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
pub(super) enum LinkedState {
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
pub(super) struct LinkedSpliceFuture<'a> {
  pub(super) driver: &'a Rc<RefCell<DriverInner>>,
  pub(super) state: LinkedState,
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
