//! The `kevent64` event loop and its change submission.

use std::{
  io,
  mem::{MaybeUninit, take},
  os::fd::RawFd,
  ptr,
  slice::from_raw_parts,
  time::Duration,
};

use hio_posix::err::{interrupted, last_os_err, retry_eintr};
#[cfg(feature = "net")]
use hio_reactor::ReactorHost;
#[cfg(feature = "net")]
use hio_slab::ReadyKey;
use hio_trait::{Cap, IoDriver, IoError, IoResult, ReactorKind};
#[cfg(feature = "watch")]
use libc::EVFILT_FS;
#[cfg(feature = "net")]
use libc::EVFILT_READ;
#[cfg(feature = "signal")]
use libc::EVFILT_SIGNAL;
#[cfg(feature = "net")]
use libc::{EV_EOF, EVFILT_WRITE};
use libc::{
  EV_ERROR, EVFILT_USER, KEVENT_FLAG_ERROR_EVENTS, KEVENT_FLAG_IMMEDIATE, KEVENT_FLAG_NONE, c_int,
  c_long, kevent64, kevent64_s, time_t, timespec,
};

#[cfg(feature = "watch")]
use super::WATCH_UDATA_BIT;
use super::{CAP_SIGNAL, EVENT_BATCH_CAP, IDLE_CHANGE_CAP, MAX_TIMEOUT_SEC, MacDriver};
#[cfg(feature = "net")]
use crate::net::ready_event;
#[cfg(any(feature = "net", feature = "fs", feature = "watch"))]
use crate::topo::mono_now_ns;
use crate::{
  tune::wait_timeout,
  wake::{MacWake, WAKE_IDENT},
};

/// Encodes a wait into the `timespec` the kernel accepts.
fn duration_to_timespec(dur: Duration) -> timespec {
  let sec = dur.as_secs();
  if sec >= MAX_TIMEOUT_SEC {
    timespec {
      tv_sec: MAX_TIMEOUT_SEC as time_t,
      tv_nsec: 0,
    }
  } else {
    timespec {
      tv_sec: sec as time_t,
      tv_nsec: dur.subsec_nanos() as c_long,
    }
  }
}

/// Submits `change_li` without waiting and reports what the kernel consumed.
///
/// The list is handed over in batches of at most `EVENT_BATCH_CAP`, matching
/// the event slots of the receipt buffer, because a longer batch could overflow
/// the error events of the changes that follow a rejected one. The returned
/// count names the changes the kernel consumed, including a chunk that held a
/// rejection: every change of a consumed chunk was applied or answered by a
/// receipt, so the caller may drop all of it.
///
/// Every change is answered with an `EV_ERROR` event, whose `data` holds the
/// error number or zero for success. A syscall failure or a non-zero receipt
/// stops the walk and is reported through `on_err`, which lets the caller
/// choose between failing and marking the affected slot.
pub(crate) fn submit_change_li(
  kq_fd: RawFd,
  change_li: &[kevent64_s],
  mut on_err: impl FnMut(&kevent64_s) -> IoResult<()>,
) -> (usize, IoResult<()>) {
  // One receipt buffer serves every batch, so a list longer than the event
  // capacity never needs a larger allocation.
  let mut err_buf = [MaybeUninit::<kevent64_s>::uninit(); EVENT_BATCH_CAP];
  let mut submitted = 0;
  for chunk in change_li.chunks(EVENT_BATCH_CAP) {
    let err_cap = chunk.len();
    let err_cnt = match retry_eintr(|| {
      // SAFETY: `kq_fd` is the live descriptor of its driver, `chunk` holds
      // `chunk.len()` readable changes and `err_buf` holds `err_cap` writable
      // event slots for the duration of the call.
      unsafe {
        kevent64(
          kq_fd,
          chunk.as_ptr(),
          chunk.len() as c_int,
          err_buf.as_mut_ptr().cast(),
          err_cap as c_int,
          KEVENT_FLAG_IMMEDIATE | KEVENT_FLAG_ERROR_EVENTS,
          ptr::null(),
        )
      }
    }) {
      Ok(res) => {
        // Only change errors were requested, and the kernel never reports more
        // of them than the event slots it was given.
        (res as usize).min(err_cap)
      }
      Err(err) => {
        // A failed syscall consumed nothing of this chunk.
        return (submitted, Err(err));
      }
    };
    // The kernel consumed the whole chunk, so the caller may drop it even when
    // one of its changes was rejected.
    submitted += chunk.len();
    // SAFETY: the kernel initialized the first `err_cnt` entries of `err_buf`,
    // which lives for the whole loop and is only read up to that count.
    for ev in unsafe { from_raw_parts(err_buf.as_ptr().cast::<kevent64_s>(), err_cnt) } {
      if ev.flags & EV_ERROR != 0
        && ev.data != 0
        && let Err(err) = on_err(ev)
      {
        return (submitted, Err(err));
      }
    }
  }
  (submitted, Ok(()))
}

/// Submits `change_li` synchronously and fails on the first rejected change.
#[cfg(any(feature = "signal", feature = "watch", feature = "idle"))]
pub(crate) fn submit_change_sync_fd(kq_fd: RawFd, change_li: &[kevent64_s]) -> IoResult<()> {
  submit_change_li(kq_fd, change_li, |ev| {
    Err(IoError::from(io::Error::from_raw_os_error(
      ev.data as c_int,
    )))
  })
  .1
}

impl IoDriver for MacDriver {
  type Wake = MacWake;

  /// Capabilities promised by this build.
  ///
  /// Each flag mirrors exactly the trait implementation the matching Cargo
  /// feature compiles in, so the loop never claims a call it cannot serve.
  /// Registration of fixed descriptors and buffers, zero-copy and kernel TLS
  /// have no `kqueue` equivalent and stay off; every remaining optional field
  /// keeps the disabled default of [`Cap::new`].
  ///
  /// No runtime probe narrows these flags: both the file layer and the signal
  /// layer answer with constants, so [`IoDriver::cap`] keeps the inherited
  /// default.
  const CAP: Cap = Cap::new(ReactorKind::Kqueue)
    .with_direct_io(cfg!(feature = "fs"))
    .with_send_file(cfg!(all(feature = "tcp", feature = "fs")))
    .with_uds_pass(cfg!(feature = "uds"))
    .with_shm(cfg!(feature = "shm"))
    .with_watch(cfg!(feature = "watch"))
    .with_mount_watch(cfg!(feature = "watch"))
    .with_proc_spawn(cfg!(feature = "proc"))
    .with_tty(cfg!(feature = "tty"))
    .with_signal(CAP_SIGNAL);

  fn flush_submit(&self) -> IoResult<usize> {
    // The staged prefix leaves the cell before the syscall, mirroring
    // `submit_wait`: the layered error callback re-enters the driver, so no
    // borrow may be held across the submission.
    let (submit_cnt, kq_fd, change_li, head) = {
      let mut inner = self.inner.borrow_mut();
      #[cfg(feature = "net")]
      inner.compact_dead_change();
      let live_cnt = inner.staged_len();
      if live_cnt == 0 {
        inner.clear_staged();
        drop(inner);
        let _ = self.drain_aux();
        return Ok(0);
      }
      // A batching loop hands the kernel one submission-queue worth per turn and
      // leaves the rest staged, so the buffer is reused instead of rebuilt.
      let submit_cnt = if inner.cfg.submit_all {
        live_cnt
      } else {
        (inner.cfg.sq_cap as usize).min(live_cnt)
      };
      let head = inner.change_head;
      let kq_fd = inner.kq_fd;
      let change_li = take(&mut inner.change_li);
      // The buffer is out of the cell, so the cursor would index an empty list.
      inner.change_head = 0;
      (submit_cnt, kq_fd, change_li, head)
    };
    // The same per-layer dispatch the wait flush uses: a rejected change is
    // latched on its owning waiter first and only then reported through the
    // flush result, so a registration the kernel refused never leaves its
    // socket parked on stale readiness bits the runtime would trust. The walk
    // must reach every receipt of a consumed chunk: the kernel dropped the
    // change, so aborting on the first rejection would leave the remaining
    // waiters of the same chunk without a latch or a wakeup.
    #[cfg(any(feature = "net", feature = "watch", feature = "signal"))]
    let mut waker_li = take(&mut self.inner.borrow_mut().waker_buf);
    #[cfg(any(feature = "net", feature = "watch", feature = "signal"))]
    let mut first_err = None;
    #[cfg(any(feature = "net", feature = "watch", feature = "signal"))]
    let (submitted, res) = submit_change_li(kq_fd, &change_li[head..head + submit_cnt], |ev| {
      if first_err.is_none() {
        first_err = Some(IoError::from(io::Error::from_raw_os_error(
          ev.data as c_int,
        )));
      }
      self.dispatch_rejected_change(ev, &mut waker_li)
    });
    // Without readiness layers the first rejected change is the turn's error.
    #[cfg(not(any(feature = "net", feature = "watch", feature = "signal")))]
    let (submitted, res) = submit_change_li(kq_fd, &change_li[head..head + submit_cnt], |ev| {
      Err(IoError::from(io::Error::from_raw_os_error(
        ev.data as c_int,
      )))
    });
    // Every socket whose change the kernel consumed owns a live registration,
    // so an early close must no longer look for it in the staged list. Only the
    // consumed prefix is marked; the tail the kernel never saw is restored for
    // the next turn ahead of anything staged afterwards.
    #[cfg(feature = "net")]
    if submitted > 0 {
      self.inner.borrow_mut().mark_pending_prefix(submitted);
    }
    self.restore_change_li(change_li, head + submitted);
    // Wakers collected by a latched rejection must run even though the flush
    // fails: the runtime ignores this error and relies on the latch alone.
    #[cfg(any(feature = "net", feature = "watch", feature = "signal"))]
    self.wake_and_recycle(waker_li);
    res?;
    // A dispatch that found no owner aborted the walk on its own; otherwise the
    // chunk was fully walked and only the first rejection is reported.
    #[cfg(any(feature = "net", feature = "watch", feature = "signal"))]
    if let Some(err) = first_err {
      return Err(err);
    }
    let _ = self.drain_aux();
    Ok(submit_cnt)
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    // Handles dropped, armed or released while a previous turn held the cell
    // settle their slots, kernel filters and process-wide arms here.
    #[cfg(any(feature = "net", feature = "watch", feature = "signal"))]
    self.drain_deferred();
    let mut done = self.drain_aux();
    // The timeout rounding, the change list, the descriptor and the scratch
    // waker list are read or taken under one cell borrow before the syscall, so
    // no borrow is held across it. Call callbacks run during the submission and
    // re-enter the driver, so the list must leave the cell first. Its consumed
    // prefix stays at the front; only the tail from `head` is staged.
    let mut inner = self.inner.borrow_mut();
    if done > 0 && inner.change_li.len() == inner.change_head && !inner.has_kernel_source() {
      inner.clear_staged();
      return Ok(done);
    }
    // With a profile tick installed, a shorter request would only wake before
    // its wheel advanced and pay another syscall; a zero tick keeps the exact
    // duration the caller asked for.
    let timeout = timeout.map(|dur| wait_timeout(dur, inner.timer_tick_ns));
    let zero_timeout = timeout.is_some_and(|dur| dur.is_zero());
    #[cfg(feature = "net")]
    inner.compact_dead_change();
    let change_li = take(&mut inner.change_li);
    let mut head = inner.change_head;
    // The buffer is out of the cell, so the cursor would index an empty list.
    inner.change_head = 0;
    let kq_fd = inner.kq_fd;
    #[cfg(any(feature = "net", feature = "watch", feature = "signal"))]
    let mut waker_li = take(&mut inner.waker_buf);
    drop(inner);
    // A batch larger than the event slots would overflow the receipt buffer, so
    // it is submitted on its own before the harvest call, which then only waits
    // and scans.
    let staged = &change_li[head..];
    let needs_flush = staged.len() > EVENT_BATCH_CAP;
    if needs_flush {
      // Dispatch any failed change under `net`/`watch`/`signal` to the owning waiter
      // while keeping the cell borrow brief; wakers run only after dropping `inner`.
      #[cfg(any(feature = "net", feature = "watch", feature = "signal"))]
      let (submitted, flush_res) = submit_change_li(kq_fd, &change_li[head..], |ev| {
        self
          .dispatch_rejected_change(ev, &mut waker_li)
          .map(|()| done += 1)
      });
      // Without readiness layers the first rejected change is the turn's error;
      // the consumed prefix is still dropped and the rest restored.
      #[cfg(not(any(feature = "net", feature = "watch", feature = "signal")))]
      let (submitted, flush_res) = submit_change_li(kq_fd, &change_li[head..], |ev| {
        Err(IoError::from(io::Error::from_raw_os_error(
          ev.data as c_int,
        )))
      });
      // The consumed prefix reached the kernel even when a later change of the
      // flush was rejected, so those sockets keep their registration. Only the
      // cursor moves; the tail the kernel never saw stays in the buffer.
      #[cfg(feature = "net")]
      if submitted > 0 {
        self.inner.borrow_mut().mark_pending_prefix(submitted);
      }
      head += submitted;
      if let Err(err) = flush_res {
        self.restore_change_li(change_li, head);
        // The awake flag was never reset in this turn, so a sender's pending
        // `NOTIFIED` mark must stay visible to the next wait instead of being
        // cleared here.
        #[cfg(any(feature = "net", feature = "watch", feature = "signal"))]
        self.wake_and_recycle(waker_li);
        return Err(err);
      }
    }
    // A flushed list already reached the kernel, so the harvest call scans from
    // an empty change pointer; a short list rides the same syscall as before.
    let live = &change_li[head..];
    let (change_ptr, change_cnt) = if needs_flush {
      (ptr::null(), 0)
    } else {
      (live.as_ptr(), live.len() as c_int)
    };
    // A notification that raced with this reset already covers the turn, and a
    // turn that drained auxiliary work or marked an error must not sleep either.
    // Only a turn that may sleep touches the awake flag at all, so a polling
    // turn costs no atomic swap or store.
    let may_block = done == 0 && !zero_timeout;
    let notified = may_block && self.wake.reset_to_idle();
    let block = may_block && !notified;
    let ts = if block {
      timeout.map(duration_to_timespec)
    } else {
      None
    };
    let ts_ptr = ts.as_ref().map_or(ptr::null(), ptr::from_ref);
    // The flag stays free of `KEVENT_FLAG_ERROR_EVENTS`: that option suppresses
    // every normal event ("output events only include change errors"), so a
    // harvest that used it would never deliver wake or socket events again.
    // XNU still reports a rejected change as an `EV_ERROR` event without the
    // flag and keeps processing the rest of the list; the flush path, which
    // only wants receipts, carries the flag instead.
    let flag = if block {
      KEVENT_FLAG_NONE
    } else {
      KEVENT_FLAG_IMMEDIATE
    };
    let mut event_buf = [MaybeUninit::<kevent64_s>::uninit(); EVENT_BATCH_CAP];
    // SAFETY: `kq_fd` is the live descriptor of its driver, `change_ptr` is only
    // dereferenced when `change_cnt > 0` and then names that many readable
    // changes, `event_buf` holds `EVENT_BATCH_CAP` writable event slots, and
    // `ts_ptr` is either null or names the live `ts` for the duration of the
    // call.
    let res = unsafe {
      kevent64(
        kq_fd,
        change_ptr,
        change_cnt,
        event_buf.as_mut_ptr().cast(),
        EVENT_BATCH_CAP as c_int,
        flag,
        ts_ptr,
      )
    };
    // The loop is running again the moment the syscall returns, so a turn that
    // may have slept restores the awake state even on an error path.
    if may_block {
      self.wake.set_awake();
    }
    if res < 0 {
      let err = last_os_err();
      if interrupted(&err) {
        // A signal ended the turn. The kernel may have applied the staged
        // changes before it returned, but an `EV_ADD` of a filter that already
        // exists only updates it, so the batch goes back instead of being
        // dropped: a change the kernel never saw would otherwise leave its
        // socket unregistered, and a wait on such a socket would never wake.
        // Only the changes the kernel did not consume stay staged, so the
        // cursor keeps the prefix that the flush already reached.
        self.restore_change_li(change_li, head);
        // A waker collected by the flush has already seen its readiness marked,
        // so it must run even when the harvest call was interrupted.
        #[cfg(any(feature = "net", feature = "watch", feature = "signal"))]
        self.wake_and_recycle(waker_li);
        return Ok(done + self.drain_aux());
      }
      // Like the interrupted turn above, the batch goes back with the tail the
      // kernel never consumed: an `EV_ADD` of a filter that already exists only
      // updates it, so re-submission is idempotent and no change is lost. The
      // cursor keeps the prefix a flush already reached, and the pending
      // registrations stay in step with it.
      self.restore_change_li(change_li, head);
      // A waker collected by the flush has already seen its readiness marked, so
      // it must run even when the harvest call fails.
      #[cfg(any(feature = "net", feature = "watch", feature = "signal"))]
      self.wake_and_recycle(waker_li);
      return Err(err);
    }
    // The harvest call accepted the whole staged tail, so every socket it named
    // is registered with the kernel now. If a flush already submitted part of
    // the buffer, `head` starts the tail that the harvest call carried.
    #[cfg(feature = "net")]
    {
      let accepted = change_li.len() - head;
      if accepted > 0 {
        self.inner.borrow_mut().mark_pending_prefix(accepted);
      }
    }
    self.recycle_change_li(change_li);
    let event_cnt = (res as usize).min(EVENT_BATCH_CAP);
    {
      let mut inner = self.inner.borrow_mut();
      // SAFETY: the kernel initialized the first `event_cnt` entries of the
      // buffer, reported no more than the slots it was given, and the buffer
      // lives until every event has been inspected.
      let event_li = unsafe { from_raw_parts(event_buf.as_ptr().cast::<kevent64_s>(), event_cnt) };
      for ev in event_li {
        if ev.filter == EVFILT_USER && ev.ident == WAKE_IDENT {
          inner.wake_event_cnt += 1;
          continue;
        }
        #[cfg(feature = "signal")]
        if ev.filter == EVFILT_SIGNAL {
          if ev.flags & EV_ERROR != 0 && ev.data == 0 {
            continue;
          }
          inner.signal.on_event(ev, &mut waker_li);
          done += 1;
          continue;
        }
        #[cfg(feature = "watch")]
        if ev.filter == EVFILT_FS {
          if ev.flags & EV_ERROR != 0 && ev.data == 0 {
            continue;
          }
          inner.mount.on_event(ev, &mut waker_li);
          done += 1;
          continue;
        }
        #[cfg(feature = "watch")]
        if (ev.udata & WATCH_UDATA_BIT) != 0 {
          if ev.flags & EV_ERROR != 0 && ev.data == 0 {
            continue;
          }
          inner.watch.on_event(ev, &mut waker_li);
          done += 1;
          continue;
        }
        #[cfg(feature = "net")]
        {
          // XNU answers a change with an `EV_ERROR` event when it was rejected,
          // and carries zero in `data` on success. A zero report is an
          // acknowledgement only: neither readiness nor an error.
          if ev.flags & EV_ERROR != 0 {
            if ev.data == 0 {
              continue;
            }
            // The rejection latches on both sides, so either waiter reports the
            // error instead of parking on a filter the kernel never installed.
            if let Some(ready) = inner.reactor.ready.lookup(ReadyKey::decode(ev.udata)) {
              ready.note_interest_error(ev.data as i32, &mut waker_li);
            }
            done += 1;
            continue;
          }
          // Another filter belongs to a layer that is not compiled in.
          if ev.filter != EVFILT_READ && ev.filter != EVFILT_WRITE {
            continue;
          }
          let eof = ev.flags & EV_EOF != 0;
          // XNU reports the pending socket error in `fflags` on EOF and reset.
          let err = eof && ev.fflags != 0;
          // The kernel byte count only describes a readable descriptor, and
          // never exceeds the 32-bit hint field.
          let rd_hint = if ev.filter == EVFILT_READ {
            Some(ev.data.clamp(0, i64::from(u32::MAX)) as u32)
          } else {
            None
          };
          if let Some(ready) = inner.reactor.ready.lookup(ReadyKey::decode(ev.udata)) {
            let report = ready_event(ev.filter, eof, err, rd_hint);
            ready.on_event(report, Self::WRITE_MASK, &mut waker_li);
          }
          done += 1;
        }
      }
    }
    // Wakers run only after the cell borrow is gone, so a woken task can enter
    // the driver again immediately.
    #[cfg(any(feature = "net", feature = "watch", feature = "signal"))]
    self.wake_and_recycle(waker_li);
    done += self.drain_aux();
    Ok(done)
  }

  fn has_dirty_reclaim(&self) -> bool {
    let inner = self.inner.borrow();
    if inner.change_li.capacity() > IDLE_CHANGE_CAP || inner.aux.has_idle_capacity(IDLE_CHANGE_CAP)
    {
      return true;
    }
    #[cfg(any(feature = "net", feature = "watch", feature = "signal"))]
    if inner.waker_buf.capacity() > IDLE_CHANGE_CAP {
      return true;
    }
    #[cfg(feature = "net")]
    {
      // Segments full of live sockets are the steady state and give the idle
      // pass nothing to do, however many of them there are; only a segment with
      // no live slot is worth a pass, so an active loop is never woken at the
      // idle rate.
      if inner.reactor.has_reclaim() || inner.reactor.ready.has_idle_seg() {
        return true;
      }
    }
    drop(inner);
    #[cfg(any(feature = "fs", feature = "watch"))]
    if let Some(pool) = self.fs_pool.get()
      && pool.has_dirty_reclaim()
    {
      return true;
    }
    false
  }

  #[inline]
  fn raw_poll_handle(&self) -> Option<usize> {
    Some(self.kq_fd() as usize)
  }

  fn reclaim_idle(&self) {
    #[cfg(any(feature = "net", feature = "fs", feature = "watch"))]
    let now_ns = mono_now_ns();
    {
      let mut inner = self.inner.borrow_mut();
      if inner.staged_len() == 0 && inner.change_li.capacity() > IDLE_CHANGE_CAP {
        inner.change_li = Vec::new();
        inner.change_head = 0;
        #[cfg(feature = "net")]
        {
          inner.has_dead_staged = false;
        }
      }
      inner.aux.reclaim_idle(IDLE_CHANGE_CAP);
      #[cfg(any(feature = "net", feature = "watch", feature = "signal"))]
      if inner.waker_buf.capacity() > IDLE_CHANGE_CAP {
        inner.waker_buf = Vec::new();
      }
      #[cfg(feature = "net")]
      inner.reactor.ready.reclaim_idle();
    }
    #[cfg(feature = "net")]
    {
      // Dead hooks are pruned while the cell is borrowed, but every callback
      // runs after the borrow ends so a hook may re-enter the driver.
      let hook_li = self.inner.borrow_mut().reactor.reclaim_live();
      for hook in hook_li {
        hook.on_reclaim(now_ns);
      }
    }
    #[cfg(any(feature = "fs", feature = "watch"))]
    if let Some(pool) = self.fs_pool.get() {
      pool.reclaim_idle(now_ns);
    }
  }

  fn local_wake(&self) -> MacWake {
    self.wake.clone()
  }
}
