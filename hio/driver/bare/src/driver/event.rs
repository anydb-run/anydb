//! Completion reaping, submission batches and the driver contract.

use alloc::{sync::Arc, vec::Vec};
use core::{task::Waker, time::Duration};

#[cfg(feature = "signal")]
use hio_trait::SignalSet;
use hio_trait::{Cap, Clock, IoDriver, IoResult, ReactorKind};

#[cfg(any(feature = "fs", feature = "net", feature = "watch"))]
use super::slot::BareMatch;
use super::{core::BareDriver, item::BareQueue, wake::BareWake};
use crate::hook::BareDoneItem;

/// Maximum completions reaped from one ring per pass.
const BARE_REAP_MAX: usize = 32;

/// Descriptors moved by one `flush_submit` call when submit-all is disabled.
const BARE_BATCH: usize = 32;

/// Waker scratch capacity kept while idle; a larger buffer is freed on the
/// 1 Hz reclaim tick so a one-off burst does not stay resident.
const BARE_IDLE_WAKER_CAP: usize = 64;

impl BareDriver {
  /// Reaps both rings and wakes the futures that completed.
  ///
  /// A turn also drains the board interrupt bitmap, because a task parked on
  /// [`crate::BareDriver::signal_next`] is only polled again through its waker:
  /// the delivery therefore counts as progress and keeps `submit_wait` from
  /// sleeping on an interrupt that already arrived.
  fn reap_once(&self) -> usize {
    let mut done_buf = [BareDoneItem::EMPTY; BARE_REAP_MAX];
    let mut waker_li = self.inner.take_waker_buf();
    let mut done_cnt = 0usize;
    loop {
      let n = self
        .inner
        .hook
        .reap_blk_done_li(&mut done_buf)
        .min(BARE_REAP_MAX);
      if n == 0 {
        break;
      }
      done_cnt += self.complete_done_li(&done_buf[..n], &mut waker_li);
    }
    loop {
      let n = self
        .inner
        .hook
        .reap_net_done_li(&mut done_buf)
        .min(BARE_REAP_MAX);
      if n == 0 {
        break;
      }
      done_cnt += self.complete_done_li(&done_buf[..n], &mut waker_li);
    }
    #[cfg(feature = "signal")]
    {
      done_cnt += self.drain_signal_hook(&mut waker_li);
    }
    for waker in waker_li.drain(..) {
      waker.wake();
    }
    self.inner.recycle_waker_buf(waker_li);
    done_cnt
  }

  /// Matches one reaped batch against the slot table.
  fn complete_done_li(&self, done_li: &[BareDoneItem], waker_li: &mut Vec<Waker>) -> usize {
    #[cfg(any(feature = "fs", feature = "net", feature = "watch"))]
    {
      let mut table = self.inner.slot.borrow_mut();
      let mut done_cnt = 0usize;
      for item in done_li {
        match table.complete(item.slot_key, item.res, item.flag) {
          BareMatch::Done(waker) => {
            done_cnt += 1;
            if let Some(waker) = waker {
              waker_li.push(waker);
            }
          }
          BareMatch::Duplicate => {}
          BareMatch::Stale => {
            self.inner.stale_cnt.update(|n| n + 1);
          }
          BareMatch::Orphaned => {
            done_cnt += 1;
            self.inner.orphan_cnt.update(|n| n + 1);
          }
        }
      }
      done_cnt
    }
    #[cfg(not(any(feature = "fs", feature = "net", feature = "watch")))]
    {
      let _ = (done_li, waker_li);
      0
    }
  }
}

impl Clock for BareDriver {
  #[inline]
  fn now_ns(&self) -> u64 {
    self.now_ns()
  }
}

impl IoDriver for BareDriver {
  type Wake = BareWake;

  const CAP: Cap = {
    let cap = Cap::new(ReactorKind::Bare);
    #[cfg(feature = "fs")]
    let cap = cap.with_direct_io(true);
    #[cfg(feature = "watch")]
    let cap = cap.with_watch(true).with_mount_watch(true);
    #[cfg(feature = "shm")]
    let cap = cap.with_shm(true);
    #[cfg(feature = "proc")]
    let cap = cap.with_proc_spawn(true);
    #[cfg(feature = "tty")]
    let cap = cap.with_tty(true);
    #[cfg(feature = "signal")]
    let cap = cap.with_signal(SignalSet::ALL);
    cap
  };

  /// Reports the compile-time promise minus every capability whose board hook
  /// is not mounted, so a caller never attempts a domain a bare image lacks.
  fn cap(&self) -> Cap {
    let cap = Self::CAP;
    #[cfg(feature = "watch")]
    let cap = if self.ext_hook().blk_vol.is_some() {
      cap
    } else {
      cap.with_mount_watch(false)
    };
    #[cfg(feature = "shm")]
    let cap = cap.with_shm(self.ext_hook().shm.is_some());
    #[cfg(feature = "proc")]
    let cap = cap.with_proc_spawn(self.ext_hook().proc_task.is_some());
    #[cfg(feature = "tty")]
    let cap = cap.with_tty(self.ext_hook().console.is_some());
    #[cfg(feature = "signal")]
    let cap = cap.with_signal(
      self
        .ext_hook()
        .signal
        .map_or(SignalSet::EMPTY, |hook| hook.supported()),
    );
    cap
  }

  fn flush_submit(&self) -> IoResult<usize> {
    let mut queue = self.inner.queue.borrow_mut();
    let cfg = &self.inner.cfg;
    // The driver honors `sq_cap` on every flush, so the configured board queue
    // depth bounds each batch under the fixed per-call size.
    let cap = BARE_BATCH.min(cfg.sq_cap as usize);
    let moved = queue.flush(BareQueue::Blk, cap, cfg.submit_all);
    Ok(moved + queue.flush(BareQueue::Net, cap, cfg.submit_all))
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    let _ = self.flush_submit()?;
    let start_ns = self.inner.hook.now_ns();
    let deadline = timeout.map(|dur| start_ns.saturating_add(dur_ns(dur)));
    let mut done_cnt = 0usize;
    loop {
      done_cnt += self.reap_once();
      if done_cnt > 0 {
        return Ok(done_cnt);
      }
      // A wake consumed here belongs to this turn; the loop returns without
      // pretending a completion arrived.
      if self.inner.wake.take() {
        return Ok(0);
      }
      if let Some(until) = deadline
        && self.inner.hook.now_ns() >= until
      {
        return Ok(0);
      }
      let observed = self.inner.wake.generation();
      // Re-check after reading the generation: a completion or an interrupt
      // that landed in between must not be lost under the following sleep.
      done_cnt += self.reap_once();
      if done_cnt > 0 {
        return Ok(done_cnt);
      }
      if self.inner.wake.generation() != observed {
        // The generation moved between the snapshot and the sleep, so this turn
        // observed the wake. Clear the pending flag as well, otherwise the next
        // turn would return immediately on a wake that was already handled.
        self.inner.wake.take();
        return Ok(0);
      }
      match deadline {
        Some(until) => self.inner.hook.long_sleep_wfi(self.inner.core, Some(until)),
        None => self.inner.hook.long_sleep_wfi(self.inner.core, None),
      }
    }
  }

  fn has_dirty_reclaim(&self) -> bool {
    #[cfg(any(feature = "fs", feature = "net", feature = "watch"))]
    let slot_dirty = self.inner.slot.borrow().has_dirty_reclaim();
    #[cfg(not(any(feature = "fs", feature = "net", feature = "watch")))]
    let slot_dirty = false;
    slot_dirty || self.inner.waker_buf.borrow().capacity() > BARE_IDLE_WAKER_CAP
  }

  fn reclaim_idle(&self) {
    {
      let mut buf = self.inner.waker_buf.borrow_mut();
      if buf.capacity() > BARE_IDLE_WAKER_CAP {
        *buf = Vec::new();
      }
    }
    // `PagedSlab` releases only pages whose every slot is free, so an in-flight
    // descriptor can never lose its result buffer or its slot address.
    #[cfg(any(feature = "fs", feature = "net", feature = "watch"))]
    self
      .inner
      .slot
      .borrow_mut()
      .reclaim_idle(self.inner.hook.now_ns());
  }

  fn local_wake(&self) -> Self::Wake {
    BareWake {
      hook: Arc::clone(&self.inner.hook),
      core: self.inner.core,
      wake: Arc::clone(&self.inner.wake),
    }
  }
}

/// Converts a duration to whole nanoseconds, saturating at the `u64` ceiling.
#[inline]
fn dur_ns(dur: Duration) -> u64 {
  dur.as_nanos().min(u128::from(u64::MAX)) as u64
}
