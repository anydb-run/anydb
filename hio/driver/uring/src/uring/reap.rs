//! Completion reaping, the blocking wait turn and the cancel/removal queues.
//!
//! Every published completion is matched against the slot table, the internal
//! wake poll and the multishot pumps; the wait helper also stages those entries
//! so one `io_uring_enter` publishes them together.

use super::*;

/// Handles CQE side effects when the slot was abandoned by a dropped future.
#[cfg(any(feature = "net", feature = "fs", feature = "tcp", feature = "uds"))]
#[cold]
#[inline(never)]
fn handle_orphan_cqe(
  slot: &InFlightSlot,
  key: SlotKey,
  cqe: &Cqe,
  #[cfg(any(feature = "net", feature = "fs"))] close_orphan_li: &mut CloseOrphan,
  #[cfg(any(feature = "net", feature = "fs"))] close_orphan_live_cnt: &mut usize,
  #[cfg(feature = "tcp")] pbuf_ring_li: &[Weak<PbufRing>],
) {
  #[cfg(any(feature = "net", feature = "fs"))]
  if slot.kind() == OP_CLOSE {
    // An abandoned close landed. A recoverable error means the kernel left
    // the descriptor open, so the loop closes it here instead of leaking it;
    // the tracking entry leaves the table in every outcome.
    reclaim_close_orphan(close_orphan_li, close_orphan_live_cnt, key, cqe.res);
  }
  #[cfg(any(feature = "tcp", feature = "uds"))]
  if slot.kind() == OP_ACCEPT && cqe.res >= 0 && cqe.flag & IORING_CQE_F_NOTIF == 0 {
    // An orphaned accept landed after its future vanished; close the fresh
    // socket descriptor instead of leaking it.
    // SAFETY: `cqe.res` was just opened by the completed accept entry and
    // has no other owner.
    unsafe { drop(OwnedFd::from_raw_fd(cqe.res)) };
  }
  #[cfg(feature = "fs")]
  if slot.kind() == OP_OPENAT && cqe.res >= 0 && cqe.flag & IORING_CQE_F_NOTIF == 0 {
    // An orphaned open landed after its future vanished; close the fresh
    // file descriptor instead of leaking it.
    // SAFETY: `cqe.res` was just opened by the completed openat entry and
    // has no other owner.
    unsafe { drop(OwnedFd::from_raw_fd(cqe.res)) };
  }
  #[cfg(feature = "tcp")]
  if slot.kind() == OP_RECV
    && cqe.res >= 0
    && cqe.flag & IORING_CQE_F_BUFFER != 0
    && cqe.flag & IORING_CQE_F_NOTIF == 0
  {
    // An orphaned provided-buffer receive selected a block the vanished
    // future can no longer hand back. A continuing completion only advances
    // the shared cursor; a terminal one retires the block, waiting for any
    // zero-copy view still reading it.
    let bgid = slot.aux();
    let flags = decode_cqe(cqe.flag);
    if let Some(bid) = flags.bid
      && let Some(pbuf) = pbuf_ring_li.get(usize::from(bgid)).and_then(Weak::upgrade)
    {
      pbuf.discard_completion(bid, cqe.res as usize, flags.buf_more);
    }
  }
}

/// Disjoint borrows one completion pass threads through each slot update.
struct CqeApplyCtx<'a> {
  slab: &'a mut PagedSlab,
  deferred_raw_li: &'a mut DeferredRaw,
  deferred_live_cnt: &'a mut usize,
  #[cfg(any(feature = "net", feature = "fs"))]
  close_orphan_li: &'a mut CloseOrphan,
  #[cfg(any(feature = "net", feature = "fs"))]
  close_orphan_live_cnt: &'a mut usize,
  #[cfg(feature = "tcp")]
  pbuf_ring_li: &'a [Weak<PbufRing>],
  #[cfg(feature = "tcp")]
  send_zc_complete_cnt: &'a mut u64,
  waker_li: &'a mut Vec<Waker>,
  release_raw_li: &'a mut Vec<Box<dyn Any>>,
}

/// Applies one user completion to its slot and records a wake-up.
///
/// Reports whether the completion named a live slot; a late entry whose slot
/// was already released is not a completion this loop delivered.
fn apply_cqe(ctx: &mut CqeApplyCtx<'_>, cqe: Cqe) -> bool {
  let key = SlotKey::decode(cqe.user_data);
  let action = match ctx.slab.get_checked_mut(key) {
    Some(slot) => {
      #[cfg(feature = "tcp")]
      let is_send_zc = slot.kind() == OP_SEND_ZC
        && !matches!(slot.state(), SlotState::Completed | SlotState::Free);
      #[cfg(any(feature = "net", feature = "fs", feature = "tcp", feature = "uds"))]
      if slot.state() == SlotState::Orphan {
        handle_orphan_cqe(
          slot,
          key,
          &cqe,
          #[cfg(any(feature = "net", feature = "fs"))]
          ctx.close_orphan_li,
          #[cfg(any(feature = "net", feature = "fs"))]
          ctx.close_orphan_live_cnt,
          #[cfg(feature = "tcp")]
          ctx.pbuf_ring_li,
        );
      }
      let action = if cqe.flag & IORING_CQE_F_NOTIF != 0 {
        slot.complete_notif()
      } else {
        let more = cqe.flag & IORING_CQE_F_MORE != 0;
        slot.complete(cqe.res, cqe.flag, more)
      };
      #[cfg(feature = "tcp")]
      if is_send_zc {
        *ctx.send_zc_complete_cnt += 1;
      }
      action
    }
    None => return false,
  };
  match action {
    CompleteAction::Wake(waker) => ctx.waker_li.push(waker),
    CompleteAction::ReleaseSlot => {
      ctx.slab.free(key);
      // A token deferred while the kernel still read the slot overlay is now
      // free to drop, but only after the caller leaves the cell borrow.
      take_deferred_raw(
        ctx.deferred_raw_li,
        ctx.deferred_live_cnt,
        key,
        ctx.release_raw_li,
      );
    }
    CompleteAction::None => {}
  }
  true
}

/// Applies the internal completion of the wake poll.
///
/// Reports whether the descriptor poll fired, so the caller can count a real
/// event-descriptor wake instead of a rejected or closing poll.
fn apply_wake_cqe(wake: &UringWake, armed: &mut bool, multi: &mut bool, cqe: Cqe) -> bool {
  if cqe.res < 0 {
    // A rejected multishot poll means this kernel only knows the single-shot
    // form, which the next turn arms instead.
    if cqe.res == -libc::EINVAL {
      *multi = false;
    }
    *armed = false;
    return false;
  }
  drain_event_fd(wake.event_fd());
  // A single-shot poll ends with its one event; the multishot form stays armed.
  if cqe.flag & IORING_CQE_F_MORE == 0 {
    *armed = false;
  }
  true
}

/// Moves every deferred token of `key` into `release_raw_li`.
///
/// The caller drops `release_raw_li` only after the driver cell borrow ends, so
/// a token destructor may re-enter the driver. The live count mirrors
/// [`DriverInner::defer_raw`], which raised it when the token entered.
fn take_deferred_raw(
  deferred_raw_li: &mut DeferredRaw,
  deferred_live_cnt: &mut usize,
  key: SlotKey,
  release_raw_li: &mut Vec<Box<dyn Any>>,
) {
  if let Some(raw) = deferred_raw_li
    .get_mut(key.idx as usize)
    .and_then(Option::take)
  {
    *deferred_live_cnt -= 1;
    release_raw_li.push(raw);
  }
}

/// Parks the descriptor of an abandoned close at its slot index.
///
/// The index is the slot number itself, so recording and later locating the
/// descriptor both touch one entry instead of scanning every abandoned close.
#[cfg(any(feature = "net", feature = "fs"))]
pub(super) fn track_close_orphan(
  close_orphan_li: &mut CloseOrphan,
  close_orphan_live_cnt: &mut usize,
  key: SlotKey,
  fd: RawFd,
) {
  let idx = key.idx as usize;
  if close_orphan_li.len() <= idx {
    close_orphan_li.resize_with(idx + 1, || None);
  }
  if close_orphan_li[idx].replace((key.r#gen, fd)).is_none() {
    *close_orphan_live_cnt += 1;
  }
}

/// Takes the descriptor recorded for `key` when its generation still matches.
///
/// A completion from an older generation leaves a newer slot's record intact,
/// and a missing or already consumed record reports `None`.
#[cfg(any(feature = "net", feature = "fs"))]
fn take_close_orphan(
  close_orphan_li: &mut CloseOrphan,
  close_orphan_live_cnt: &mut usize,
  key: SlotKey,
) -> Option<RawFd> {
  let idx = key.idx as usize;
  let (slot_gen, fd) = (*close_orphan_li.get_mut(idx)?)?;
  if slot_gen != key.r#gen {
    return None;
  }
  close_orphan_li[idx] = None;
  *close_orphan_live_cnt -= 1;
  if *close_orphan_live_cnt == 0 {
    // No record remains, so the table returns to empty while keeping its
    // allocation for the next burst of abandoned closes.
    close_orphan_li.clear();
  }
  Some(fd)
}

/// Reclaims one abandoned close completion and closes the descriptor only when
/// the kernel reported a recoverable error and therefore left it open.
#[cfg(any(feature = "net", feature = "fs"))]
fn reclaim_close_orphan(
  close_orphan_li: &mut CloseOrphan,
  close_orphan_live_cnt: &mut usize,
  key: SlotKey,
  res: i32,
) {
  let Some(fd) = take_close_orphan(close_orphan_li, close_orphan_live_cnt, key) else {
    return;
  };
  if res < 0 && close_recoverable(-res) {
    // SAFETY: the kernel reported a recoverable close error, so `fd` is still
    // open and this loop is its only owner.
    unsafe { drop(OwnedFd::from_raw_fd(fd)) };
  }
}

/// Public aliases of the orphan-close helpers for integration tests.
///
/// These wrappers accept the slot index and generation directly, so a test
/// outside the crate can exercise the direct-indexed table without exposing
/// the internal `SlotKey` type.
#[cfg(all(feature = "test-support", any(feature = "net", feature = "fs")))]
#[doc(hidden)]
pub fn __track_close_orphan(
  close_orphan_li: &mut Vec<Option<(u32, RawFd)>>,
  close_orphan_live_cnt: &mut usize,
  idx: u32,
  r#gen: u32,
  fd: RawFd,
) {
  track_close_orphan(
    close_orphan_li,
    close_orphan_live_cnt,
    SlotKey::new(idx, r#gen),
    fd,
  );
}

/// Takes one recorded descriptor through the test-support facade.
#[cfg(all(feature = "test-support", any(feature = "net", feature = "fs")))]
#[doc(hidden)]
pub fn __take_close_orphan(
  close_orphan_li: &mut Vec<Option<(u32, RawFd)>>,
  close_orphan_live_cnt: &mut usize,
  idx: u32,
  r#gen: u32,
) -> Option<RawFd> {
  take_close_orphan(
    close_orphan_li,
    close_orphan_live_cnt,
    SlotKey::new(idx, r#gen),
  )
}

/// Reclaims one abandoned close through the test-support facade.
#[cfg(all(feature = "test-support", any(feature = "net", feature = "fs")))]
#[doc(hidden)]
pub fn __reclaim_close_orphan(
  close_orphan_li: &mut Vec<Option<(u32, RawFd)>>,
  close_orphan_live_cnt: &mut usize,
  idx: u32,
  r#gen: u32,
  res: i32,
) {
  reclaim_close_orphan(
    close_orphan_li,
    close_orphan_live_cnt,
    SlotKey::new(idx, r#gen),
    res,
  );
}

/// Consumes every published completion and reports the user completions seen.
pub(super) fn reap(
  inner: &mut DriverInner,
  waker_li: &mut Vec<Waker>,
  release_raw_li: &mut Vec<Box<dyn Any>>,
) -> usize {
  #[cfg(feature = "tcp")]
  let pbuf_ring_li = &inner.pbuf_ring_li;
  let DriverInner {
    ring,
    slab,
    #[cfg(any(feature = "tcp", feature = "uds"))]
    fd_slab,
    deferred_raw_li,
    deferred_live_cnt,
    wake,
    wake_armed,
    wake_poll_multi,
    msg_wake_cnt,
    event_wake_cnt,
    #[cfg(any(feature = "tcp", feature = "uds"))]
    accept_multi_complete_cnt,
    #[cfg(feature = "tcp")]
    send_zc_complete_cnt,
    #[cfg(feature = "tcp")]
    recv_multi_complete_cnt,
    link_timeout_complete_cnt,
    #[cfg(any(feature = "tcp", feature = "uds"))]
    accept_slab,
    #[cfg(any(feature = "tcp", feature = "uds"))]
    accept_multi_off,
    #[cfg(any(feature = "tcp", feature = "uds"))]
    accept_need_arm_li,
    #[cfg(any(feature = "tcp", feature = "uds"))]
    cancel_li,
    #[cfg(feature = "tcp")]
    recv_slab,
    #[cfg(feature = "tcp")]
    recv_need_arm_li,
    #[cfg(feature = "tcp")]
    recv_multi_off,
    #[cfg(all(feature = "udp", feature = "tcp"))]
    recvmsg_slab,
    #[cfg(all(feature = "udp", feature = "tcp"))]
    recvmsg_need_arm_li,
    #[cfg(all(feature = "udp", feature = "tcp"))]
    recvmsg_multi_off,
    link_ts,
    #[cfg(any(feature = "net", feature = "fs"))]
    close_orphan_li,
    #[cfg(any(feature = "net", feature = "fs"))]
    close_orphan_live_cnt,
    ..
  } = inner;
  let mut ctx = CqeApplyCtx {
    slab,
    deferred_raw_li,
    deferred_live_cnt,
    #[cfg(any(feature = "net", feature = "fs"))]
    close_orphan_li,
    #[cfg(any(feature = "net", feature = "fs"))]
    close_orphan_live_cnt,
    #[cfg(feature = "tcp")]
    pbuf_ring_li,
    #[cfg(feature = "tcp")]
    send_zc_complete_cnt,
    waker_li,
    release_raw_li,
  };
  let mut done = 0usize;
  ring.drain_cqe(|cqe| {
    // Dispatch is ordered so a tag below the linked-deadline base always
    // resolves through the slot table first: the internal tags and the accept
    // range sit below every packed slot key, while the deadline and multishot
    // receive ranges live above it (the disjointness is pinned by the
    // assertions in `wake`).
    let udata = cqe.user_data;
    if udata < UDATA_LINK_BASE {
      match udata {
        UDATA_WAKE_POLL => {
          if apply_wake_cqe(wake, wake_armed, wake_poll_multi, cqe) {
            *event_wake_cnt += 1;
          }
        }
        UDATA_MSG_RING_DST => *msg_wake_cnt += 1,
        // Internal entries carry no slot and never count as user completions.
        UDATA_CANCEL | UDATA_MSG_RING_SRC => {}
        #[cfg(any(feature = "tcp", feature = "uds"))]
        udata if (UDATA_ACCEPT_BASE..=UDATA_ACCEPT_MAX).contains(&udata) => {
          if apply_multishot_completion::<AcceptPump>(
            accept_slab,
            fd_slab,
            MultiApply {
              need_arm_li: accept_need_arm_li,
              cancel_li,
              multi_off: Some(accept_multi_off),
              waker_li: ctx.waker_li,
            },
            cqe,
          ) {
            *accept_multi_complete_cnt += 1;
            done += 1;
          }
        }
        _ => {
          if apply_cqe(&mut ctx, cqe) {
            done += 1;
          }
        }
      }
    } else if udata <= UDATA_LINK_MAX {
      // A deadline entry reports only that the kernel finished with its
      // timespec. An expiry is recorded so the request it cancelled can report a
      // timeout instead of a bare cancellation, and the slot stays reserved
      // until that request consumes the record; every other result releases the
      // slot right away.
      if link_ts.complete(udata, deadline_expired(cqe.res)) {
        *link_timeout_complete_cnt += 1;
      }
    } else {
      // The ranges above the link range are adjacent: receive entries occupy
      // the lower half and every larger tag is a datagram entry.
      #[cfg(feature = "tcp")]
      if udata <= UDATA_RECV_MAX
        && apply_multishot_completion::<RecvPump>(
          recv_slab,
          fd_slab,
          MultiApply {
            need_arm_li: recv_need_arm_li,
            cancel_li,
            multi_off: Some(recv_multi_off),
            waker_li: ctx.waker_li,
          },
          cqe,
        )
      {
        *recv_multi_complete_cnt += 1;
        done += 1;
      }
      #[cfg(all(feature = "udp", feature = "tcp"))]
      if udata >= UDATA_RECVMSG_BASE
        && apply_multishot_completion::<RecvmsgPump>(
          recvmsg_slab,
          fd_slab,
          MultiApply {
            need_arm_li: recvmsg_need_arm_li,
            cancel_li,
            multi_off: Some(recvmsg_multi_off),
            waker_li: ctx.waker_li,
          },
          cqe,
        )
      {
        done += 1;
      }
    }
  });
  done
}

/// Wakes every task whose operation completed, emptying the scratch list.
pub(super) fn wake_task_li(waker_li: &mut Vec<Waker>) {
  for waker in waker_li.drain(..) {
    waker.wake();
  }
}

/// Latches pending signal deliveries, skipping the scan when no handle watches.
#[cfg(feature = "signal")]
pub(super) fn drain_signal(inner: &mut DriverInner, waker_li: &mut Vec<Waker>) -> usize {
  // A loop without a watch pays no state borrow on its hot turn; the cache is
  // refreshed whenever a watch is armed or released and revalidated here.
  if !inner.signal_armed {
    return 0;
  }
  let mut state = inner.signal.borrow_mut();
  let hit = if state.is_armed() {
    state.drain(waker_li)
  } else {
    0
  };
  let armed = state.is_armed();
  // The borrow must end before the cache field is assigned.
  drop(state);
  inner.signal_armed = armed;
  hit
}

mod queue;
mod wait;

pub(crate) use queue::{flush_cancel_li, queue_cancel_li};
pub(super) use queue::{push_cancel_any, queue_timeout_remove_li};
pub(super) use wait::{shrink_scratch, submit_wait_inner};
