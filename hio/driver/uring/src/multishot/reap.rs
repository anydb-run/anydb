//! Multishot submission pump and CQE completion dispatch.

use std::{
  os::fd::{FromRawFd, OwnedFd},
  time::Duration,
};

use hio_posix::err::interrupted;
use hio_slab::{GenSlab, ReadyKey, Slab};
use hio_trait::IoResult;

#[cfg(feature = "tcp")]
use super::retire_armed;
use super::{Completion, MultiShotEntry, MultiShotPump, decode_cqe, prune_entry};
pub(crate) use crate::uring::MultiApply;
use crate::uring::{MULTI_READY_MAX, abi::Cqe, inner::FdEntry, ring::RawRing};

/// Arms every entry the dirty queue still names.
///
/// Propagates non-`EINTR` flush errors when the ring is full so callers never
/// mistake a broken ring for backpressure.
pub(crate) fn pump_entry_li<E: MultiShotEntry>(
  slab: &mut GenSlab<E>,
  need_arm_li: &mut Vec<ReadyKey>,
  ring: &mut RawRing,
) -> IoResult<()> {
  if need_arm_li.is_empty() {
    return Ok(());
  }
  if ring.sq_free() == 0 {
    loop {
      match ring.submit_and_wait(0, Some(Duration::ZERO)) {
        Ok(_) => break,
        Err(err) if interrupted(&err) => continue,
        Err(err) if err.raw_os_error() == Some(libc::EAGAIN) => break,
        Err(err) => return Err(err),
      }
    }
  }
  while !need_arm_li.is_empty() {
    let key = need_arm_li[0];
    let Some(entry) = slab.get_mut(key) else {
      need_arm_li.swap_remove(0);
      continue;
    };
    if !entry.arm_wanted() {
      need_arm_li.swap_remove(0);
      continue;
    }
    if ring.sq_free() == 0 {
      // The remaining dirty entries stay queued for the next turn.
      break;
    }
    let Some(sqe) = entry.build_arm(key) else {
      need_arm_li.swap_remove(0);
      continue;
    };
    if ring.push_sqe(sqe).is_err() {
      break;
    }
    entry.set_armed();
    need_arm_li.swap_remove(0);
  }
  Ok(())
}

/// Applies one multishot completion to its entry.
///
/// Reports whether the completion named a live entry, so the loop counts it as
/// harvested work. The arm bookkeeping, the queue bound and the error
/// classification live here, while the protocol supplies only how to fold one
/// successful completion and one empty-ring completion into its entry.
pub(crate) fn apply_multishot_completion<P: MultiShotPump>(
  slab: &mut GenSlab<P::Entry>,
  fd_slab: &mut Slab<FdEntry>,
  apply: MultiApply<'_>,
  raw_cqe: Cqe,
) -> bool {
  let MultiApply {
    need_arm_li,
    cancel_li,
    mut multi_off,
    waker_li,
  } = apply;
  let key = P::completion_key(raw_cqe.user_data);
  let Some(entry) = slab.get_mut(key) else {
    if P::Entry::OWNS_LANDED_FD && raw_cqe.res >= 0 {
      // SAFETY: a protocol that owns landed descriptors opened this one and no
      // entry exists to take it, so this value is its only owner.
      unsafe { drop(OwnedFd::from_raw_fd(raw_cqe.res)) };
    }
    return false;
  };
  // A parked caller has to observe the terminal outcome before the entry can
  // leave the slab, so only a completion that reaches nobody prunes here.
  let had_parked = !entry.parked_waker().is_empty();
  let cqe = decode_cqe(raw_cqe.flag);
  // Our own backpressure cancel ends the entry without retiring it; remember
  // the pause before the terminal completion clears the flag.
  let was_cancelling = entry.cancelling();
  if !cqe.more {
    entry.clear_arm();
    // A caller may re-arm it once the kernel is done with the entry.
    need_arm_li.push(key);
  }
  #[cfg(feature = "tcp")]
  let (bid, buf_more) = (cqe.bid, cqe.buf_more);
  #[cfg(not(feature = "tcp"))]
  let (bid, buf_more) = (None, false);
  if entry.entry_closing() {
    if raw_cqe.res >= 0 {
      // The caller is gone, so the block returns to the ring instead of
      // reaching anyone.
      entry.discard_completion(bid, raw_cqe.res, buf_more);
    }
    if !entry.armed() {
      // The close path already took the descriptor reference, so the closing
      // entry retires here without releasing anything.
      slab.remove(key);
    }
    return true;
  }
  if raw_cqe.res >= 0 {
    // A terminal completion keeps the parked callers registered: each one has
    // to observe the outcome `idle` holds and the last to leave prunes the
    // entry. A queued item drains them instead, because the item itself wakes
    // whoever takes it.
    let keep_waker = match entry.take_completion(bid, raw_cqe.res, cqe.more, buf_more) {
      Completion::Item(item) => {
        entry.push_item(item);
        false
      }
      #[cfg(feature = "tcp")]
      Completion::Retire => {
        retire_armed(entry, P::cancel_key(key), cancel_li);
        true
      }
      #[cfg(all(feature = "udp", feature = "tcp"))]
      Completion::FormRejected => {
        retire_armed(entry, P::cancel_key(key), cancel_li);
        if let Some(off) = multi_off.as_mut() {
          **off = true;
        }
        true
      }
    };
    if keep_waker {
      entry.parked_waker().wake_all(waker_li);
    } else {
      entry.parked_waker().drain(waker_li);
    }
    if entry.ready_len() >= MULTI_READY_MAX && entry.armed() && !entry.cancelling() {
      // Bound the queue: stop selecting blocks until a caller drains one. The
      // entry stays armed, because the kernel may still deliver completions
      // that name the blocks it already selected; the cancel's last completion
      // clears both flags in the branch above.
      entry.mark_cancelling();
      cancel_li.push(P::cancel_key(key));
    }
    if !had_parked {
      prune_entry::<P::Entry>(slab, fd_slab, key, P::pack(key));
    }
    return true;
  }
  let code = -raw_cqe.res;
  if code == libc::ENOBUFS {
    if entry.on_enobuf() {
      // The retirement is a terminal outcome `idle` reports, so every parked
      // caller keeps its token until it observes the fallback and the last one
      // prunes the entry.
      entry.parked_waker().wake_all(waker_li);
    }
  } else if code == libc::EINVAL || code == libc::EOPNOTSUPP {
    // This kernel has no multishot form; every parked caller falls back and the
    // entry stops re-arming. The rejection lives in the entry state, which
    // `idle` reports, so nothing is queued: a synthetic item would outlive the
    // last caller and keep the descriptor pinned after the form retired.
    entry.retire();
    if let Some(off) = multi_off.as_mut() {
      **off = true;
    }
    entry.parked_waker().wake_all(waker_li);
  } else if was_cancelling && code == libc::ECANCELED {
    // Our own backpressure cancel ended the entry; a drained caller re-arms it.
  } else {
    // The kernel does not report socket errors as a rejected form, so this
    // failure belongs to one handle. Later polls repeat it through the entry's
    // idle outcome, while the form stays available for every other handle.
    entry.set_terminal(code);
    entry.parked_waker().wake_all(waker_li);
  }
  if !had_parked {
    prune_entry::<P::Entry>(slab, fd_slab, key, P::pack(key));
  }
  true
}
