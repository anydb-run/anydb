use core::{
  future::Future,
  hint::spin_loop,
  pin::{Pin, pin},
  task::{Context, Poll},
  time::Duration,
};

use hio_trait::{Clock, ErrorKind, IoDriver, IoResult, WakeSink};

use super::{BlockOnGuard, ExecutorWithClock};
use crate::{fast_wake::CORE_SLEEPING, timer::RECLAIM_INTERVAL_NS};

/// Longest spin the loop spends looking for a follow-up remote wake before it
/// parks.
///
/// The budget is refreshed to this value only when a ticket or a root wake
/// actually crossed a core boundary, then halves after every fruitless spin.
/// A pure single-core I/O loop never earns it, so it reaches the kernel wait
/// with zero spins and an idle core burns no CPU.
const SHORT_SPIN_CNT: usize = 16;

/// Upper bound of zero-timeout harvest rounds one busy-poll turn performs.
///
/// A deterministic clock may not advance inside a zero-timeout wait, so the
/// round bound keeps a busy-poll turn finite even when the budget never
/// elapses.
const BUSY_POLL_ROUND_MAX: u32 = 64;

/// Nanoseconds in one microsecond.
const NS_PER_US: u64 = 1_000;

/// Mask of the reclaim-sample counter, so a timer-free loop reads the clock for
/// the 1 Hz reclaim tick on one turn in 64.
const RECLAIM_SAMPLE_MASK: u8 = 63;

/// Single `submit_wait` park duration that triggers wall-clock resynchronization.
#[cfg(feature = "std")]
const WALL_RESYNC_PARK_NS: u64 = 10_000_000;

/// Accepts `Ok` and `ErrorKind::Interrupted`, propagating every other driver error.
#[inline]
fn ignore_interrupted<T>(res: IoResult<T>) -> IoResult<()> {
  match res {
    Ok(_) => Ok(()),
    Err(err) if err.kind() == ErrorKind::Interrupted => Ok(()),
    Err(err) => Err(err),
  }
}

impl<D: IoDriver, C: Clock> ExecutorWithClock<D, C> {
  /// Whether a queued task, a pending remote ticket or a woken root still owes
  /// the loop one turn before it may park.
  #[inline]
  fn has_wake_work(&self) -> bool {
    self.ctx.has_queued() || self.ctx.wake_sink().has_pending() || self.root.is_woken()
  }

  /// Polls the root future once when a wake mark is pending.
  ///
  /// Returns the output when the future completes. The pre-drive and post-drive
  /// root polls share this path, so a remote mark refreshes the spin budget the
  /// same way on both and neither copy can drift from the other.
  #[inline]
  fn poll_root<F: Future>(
    &self,
    mut fut: Pin<&mut F>,
    cx: &mut Context<'_>,
    spin_budget: &mut usize,
    remote_spin_budget: &mut u8,
  ) -> Option<F::Output> {
    let taken = self.root.take_woken();
    if taken.remote {
      *remote_spin_budget = SHORT_SPIN_CNT as u8;
    }
    if taken.woken {
      *spin_budget = (*spin_budget).saturating_sub(1);
      if let Poll::Ready(out) = fut.as_mut().poll(cx) {
        return Some(out);
      }
    }
    None
  }

  /// Advances the wheel to `known_now_ns` (or reads the clock when `None`)
  /// before one turn, or marks the reading stale when nothing on this turn
  /// needs time.
  ///
  /// A turn with no armed timer and no reclaim work cannot advance anything, so
  /// it skips the clock read. The reading it leaves behind then lags the
  /// timeline, and the next relative deadline or interval tick refreshes it
  /// through the context's clock before resolving against it.
  #[inline]
  pub(crate) fn advance_turn_time_at(&self, dirty: bool, known_now_ns: Option<u64>) {
    // An armed timer makes every turn resolve against a fresh reading. A
    // timer-free loop only touches the clock when reclaim work exists, which the
    // caller samples once per throttle window, so an idle or timerless hot loop
    // issues no `clock.now_ns()` call at all.
    if self.ctx.next_deadline_ns().is_some() || dirty {
      let now_ns = known_now_ns.unwrap_or_else(|| self.clock.now_ns());
      self.ctx.advance_time_entered(now_ns);
      self.ctx.arm_preempt(now_ns);
    } else {
      self.ctx.mark_time_stale();
    }
  }

  /// Advances the wheel and runs the 1 Hz idle reclaim when its deadline passed.
  #[inline]
  pub(crate) fn advance_and_reclaim(&self, dirty: bool, anchor_when_clean: bool) {
    self.advance_and_reclaim_at(dirty, anchor_when_clean, None);
  }

  /// Advances the wheel using `known_now_ns` when already sampled and runs the
  /// 1 Hz idle reclaim when its deadline passed.
  ///
  /// `dirty` reports whether the context or the driver holds reclaimable state.
  /// A clean turn with `anchor_when_clean` moves the anchor forward, so a later
  /// transition to dirty schedules the next tick one interval away instead of
  /// reclaiming on the very next turn.
  #[inline]
  pub(crate) fn advance_and_reclaim_at(
    &self,
    dirty: bool,
    anchor_when_clean: bool,
    known_now_ns: Option<u64>,
  ) {
    self.advance_turn_time_at(dirty, known_now_ns);
    let now = self.ctx.wheel_now_ns();
    if dirty {
      // A clock at `u64::MAX` has no next interval, so a checked add turns the
      // overflow into "never due" instead of wrapping.
      if let Some(reclaim_due) = self.last_reclaim_ns.get().checked_add(RECLAIM_INTERVAL_NS)
        && now >= reclaim_due
      {
        self.last_reclaim_ns.set(now);
        self.driver.reclaim_idle();
        self.ctx.wake_sink().trim_spare();
      }
    } else if anchor_when_clean {
      self.last_reclaim_ns.set(now);
    }
  }

  /// Runs `fut` on the calling thread until it finishes.
  ///
  /// # Panics
  ///
  /// Panics on nested calls or when the underlying driver returns a fatal error
  /// other than [`ErrorKind::Interrupted`].
  pub fn block_on<F: Future>(&self, fut: F) -> F::Output {
    self.try_block_on(fut).expect("executor driver failed")
  }

  /// Runs `fut` on the calling thread until it finishes, propagating driver errors.
  ///
  /// One round drains remote tickets, advances the wheel and the 1 Hz reclaim
  /// tick, polls at most [`COOP_BUDGET`](crate::COOP_BUDGET) queued tasks,
  /// harvests I/O when that budget was reached or the root keeps waking itself,
  /// and finally parks in `submit_wait` only when no local work and no pending
  /// ticket remain. A wake that crossed a core boundary earns a short, halving
  /// spin before the park; a turn without one parks immediately. Only
  /// [`ErrorKind::Interrupted`] is retried; any other driver error is returned
  /// immediately.
  ///
  /// # Errors
  ///
  /// Returns the driver error from `submit_wait` or `flush_submit` whenever it
  /// is not [`ErrorKind::Interrupted`].
  ///
  /// # Panics
  ///
  /// Panics when called from inside a future already driven by this executor,
  /// which would otherwise recurse into the same loop on one thread.
  pub fn try_block_on<F: Future>(&self, fut: F) -> IoResult<F::Output> {
    assert!(
      !self.in_block_on.replace(true),
      "nested block_on on the same executor"
    );
    let _reset = BlockOnGuard {
      flag: &self.in_block_on,
    };
    let _enter = self.ctx.enter();
    let mut fut = pin!(fut);
    let root_waker = self.root.waker();
    let mut cx = Context::from_waker(&root_waker);
    self.root.mark_woken();
    // Polls left before the loop harvests I/O even while the root future keeps
    // waking itself. Without this bound an always-waking root never lets the
    // loop park, so a queued completion would never be delivered. The budget is
    // read again on every turn, so a caller may retune a running loop.
    let mut spin_budget = usize::from(self.poll_budget.get().coop.get());
    // Spins left before the loop parks, refreshed only by a wake that actually
    // crossed a core boundary. A pure single-core I/O loop therefore never spins,
    // while a producer that just handed a ticket back earns a short look for the
    // follow-up wake it is about to raise. The budget decays by half after every
    // spin that found nothing, so a burst converges to a kernel wait.
    let mut remote_spin_budget: u8 = 0;
    // Turns left before the timer-free loop samples the clock for the 1 Hz
    // reclaim tick. The first turn and every turn right after an I/O harvest
    // sample at once, so a parked loop reclaims promptly while a busy timerless
    // loop reads the clock once per 64 turns instead of once per turn.
    let mut reclaim_turn: u8 = 0;
    // Monotonic reading captured right after `submit_wait` returns so the next
    // turn reuses `park_end_ns` instead of issuing another `clock.now_ns()`.
    let mut post_park_now_ns: Option<u64> = None;
    // Set when a post-drive root poll leaves the root future woken (for
    // example via `yield_now`), so the next turn drives queued tasks before
    // polling the root future again.
    let mut defer_root = false;
    loop {
      let budget = self.poll_budget.get();
      let coop = usize::from(budget.coop.get());
      // Step 1: drain the wake-ups and destructor tickets of remote threads.
      if self.ctx.drain_remote_entered() > 0 {
        remote_spin_budget = SHORT_SPIN_CNT as u8;
      }
      // Step 2: advance the wheel to the current reading and run the 1 Hz
      // reclamation of the driver. A clock at `u64::MAX` has no next interval,
      // so the overflow is simply treated as "never due" instead of wrapping.
      // A loop with no armed timer and no reclaim work cannot advance time, so
      // it skips the clock read and leaves the cooperative slice armed by the
      // last real reading; `need_preempt` rebuilds that slice from the monotonic
      // clock as soon as it expires. On the 1/64 sample turn a timer-free loop
      // still refreshes `cached_now_ns` once so readers never stall at zero.
      let known_now = post_park_now_ns.take();
      let dirty = reclaim_turn == 0
        && (self.ctx.has_dirty_reclaim_cached() || self.driver.has_dirty_reclaim());
      self.advance_and_reclaim_at(dirty, false, known_now);
      if reclaim_turn == 0 && !dirty && known_now.is_none() && self.ctx.next_deadline_ns().is_none()
      {
        self.ctx.set_cached_now_ns(self.clock.now_ns());
      }
      reclaim_turn = reclaim_turn.wrapping_add(1) & RECLAIM_SAMPLE_MASK;
      // Step 3: poll the root future (unless deferred after a post-drive yield),
      // then one cooperative budget of tasks, then any root wake raised above.
      // A pre-drive poll that leaves the root woken again means the root future
      // woke itself (for example with `yield_now`). The post-drive poll is then
      // skipped so the next turn advances time before resuming the root instead
      // of re-entering it inside the same turn.
      let mut root_self_woke = false;
      if !defer_root {
        if let Some(out) = self.poll_root(
          fut.as_mut(),
          &mut cx,
          &mut spin_budget,
          &mut remote_spin_budget,
        ) {
          return Ok(out);
        }
        root_self_woke = self.root.is_woken();
      }
      let stat = self.ctx.drive_budget_entered(coop);
      spin_budget = spin_budget.saturating_sub(stat.polled);
      if stat.has_more || stat.polled == coop || spin_budget == 0 {
        // The budget ran out mid-burst or the spin bound was reached, so
        // completions may already wait. The driver contract only submits in
        // `flush_submit`, so harvest with a zero-bounded wait; otherwise the
        // root future or a task that always re-queues itself would keep the
        // loop busy and starve every I/O completion.
        ignore_interrupted(self.driver.submit_wait(Some(Duration::ZERO)))?;
        spin_budget = coop;
        // A completion harvest is the moment the driver may have released
        // reclaimable memory, so the next turn samples the clock at once.
        reclaim_turn = 0;
      }
      if root_self_woke {
        defer_root = false;
      } else if let Some(out) = self.poll_root(
        fut.as_mut(),
        &mut cx,
        &mut spin_budget,
        &mut remote_spin_budget,
      ) {
        return Ok(out);
      } else {
        defer_root = self.root.is_woken();
      }
      // Step 4: spin while local work is queued, otherwise park the loop.
      // Ready local tasks keep their SQEs queued for the zero-bounded harvest
      // above or for the park below, so a whole burst amortizes into one submit.
      if self.has_wake_work() {
        continue;
      }
      // Step 4b: a producer that just woke this core often raises its next wake
      // within a few hundred nanoseconds, and a park/unpark round trip costs far
      // more. Only a remote wake refreshed the budget, so a pure single-core I/O
      // loop reaches this point with `remote_spin_budget == 0` and spins no time
      // before the kernel wait. A spin that finds a pending ticket or root wake
      // refreshes the budget for the next turn; a spin that finds nothing halves
      // it, so a stale producer converges to the kernel wait instead of polling
      // forever.
      if remote_spin_budget > 0 {
        let mut spun = 0u8;
        while spun < remote_spin_budget {
          if self.has_wake_work() {
            break;
          }
          spin_loop();
          spun += 1;
        }
        if self.has_wake_work() {
          remote_spin_budget = SHORT_SPIN_CNT as u8;
          continue;
        }
        remote_spin_budget >>= 1;
      }
      // A busy-poll budget keeps the core in user space for a bounded window
      // before it hands the core back to the kernel. Every round harvests with
      // a zero-bounded wait, so a completion that lands inside the window is
      // delivered without a park/wake round trip. The round bound keeps the
      // window finite when the clock does not advance (a deterministic mock).
      if budget.spin_us > 0 {
        let deadline_ns = u64::from(budget.spin_us) * NS_PER_US;
        let start_ns = self.clock.now_ns();
        let mut round = 0u32;
        while round < BUSY_POLL_ROUND_MAX {
          ignore_interrupted(self.driver.submit_wait(Some(Duration::ZERO)))?;
          if self.has_wake_work() {
            break;
          }
          if self.clock.now_ns().saturating_sub(start_ns) >= deadline_ns {
            break;
          }
          spin_loop();
          round += 1;
        }
        // The busy-poll harvest just touched the driver, so the next turn
        // samples the reclaim clock instead of waiting for the stride.
        reclaim_turn = 0;
        if self.has_wake_work() {
          continue;
        }
      }
      // The clock is read right before sleeping, so a timer armed during the
      // round above yields an exact remaining timeout instead of a stale one.
      // Only a driver that holds reclaimable caches bounds the wait with the
      // next 1 Hz tick, otherwise an empty loop would park for nothing; the
      // context reclaim hooks are already part of `next_wakeup_ns`. A clock at
      // `u64::MAX` has no next interval, so that deadline is dropped.
      let wakeup_ns = if self.driver.has_dirty_reclaim() {
        let reclaim_due = self.last_reclaim_ns.get().checked_add(RECLAIM_INTERVAL_NS);
        match (self.ctx.next_wakeup_ns(), reclaim_due) {
          (Some(timer), Some(reclaim)) => Some(timer.min(reclaim)),
          (timer, reclaim) => timer.or(reclaim),
        }
      } else {
        self.ctx.next_wakeup_ns()
      };
      // An unbounded park needs no clock reading and hands `submit_wait` a
      // plain `None`. When bounded, reuse `now_before_park` for park duration.
      let (now_before_park, timeout) = match wakeup_ns {
        Some(due) => {
          let now_ns = self.clock.now_ns();
          (
            Some(now_ns),
            Some(Duration::from_nanos(due.saturating_sub(now_ns))),
          )
        }
        None => (None, None),
      };
      if timeout == Some(Duration::ZERO) {
        // A deadline is already due but this turn skipped its clock read, so the
        // wheel and the reclaim ticks lag the timeline. Catching them up now
        // reuses `now_before_park` instead of an empty zero-timeout harvest on
        // every skipped turn until the 1/64 sampling turn. The driver-side 1 Hz
        // tick keeps its own gate, so a clean driver still reclaims nothing.
        let dirty = self.ctx.has_dirty_reclaim_cached() || self.driver.has_dirty_reclaim();
        self.advance_and_reclaim_at(dirty, false, now_before_park);
        if let Some(now_ns) = now_before_park {
          self.ctx.set_cached_now_ns(now_ns);
          post_park_now_ns = Some(now_ns);
        }
        ignore_interrupted(self.driver.flush_submit())?;
        continue;
      }
      // Every producer that could satisfy this wait signals the root before it
      // parks: a remote ticket sets `wake_hook`, and a driver completion wakes
      // the root waker. A wake-up therefore never lands in a lost window.
      spin_budget = coop;
      // Arm the single shared `SleepGate` before parking so every remote wake
      // source (`RootWake`, ticket inbox, blocking pool, mesh wake matrix)
      // closes one Dekker edge without stacking a second atomic gate inside
      // the driver wake handle.
      self.core_state.enter_sleep();
      if self.has_wake_work() || self.core_state.load() != CORE_SLEEPING {
        self.core_state.leave_sleep();
        ignore_interrupted(self.driver.flush_submit())?;
        continue;
      }
      #[cfg(feature = "std")]
      let check_wall = !self.ctx.is_wall_pinned() && !self.ctx.is_wall_stale();
      #[cfg(feature = "std")]
      let park_start_ns = if check_wall {
        now_before_park.unwrap_or_else(|| self.ctx.cached_now_ns_raw())
      } else {
        0
      };
      #[cfg(not(feature = "std"))]
      let _ = now_before_park;
      let wait_res = ignore_interrupted(self.driver.submit_wait(timeout));
      self.core_state.leave_sleep();
      wait_res?;
      let park_end_ns = self.clock.now_ns();
      self.ctx.set_cached_now_ns(park_end_ns);
      post_park_now_ns = Some(park_end_ns);
      #[cfg(feature = "std")]
      if check_wall {
        let park_ns = park_end_ns.saturating_sub(park_start_ns);
        if park_ns >= WALL_RESYNC_PARK_NS
          || self.ctx.wall_elapsed_ge(park_end_ns, RECLAIM_INTERVAL_NS)
        {
          self.ctx.mark_wall_stale();
        }
      }
      self.ctx.fire_wake_hooks();
      // A park may last arbitrarily long, so the turn after it samples the
      // reclaim clock before deciding whether idle memory is due.
      reclaim_turn = 0;
    }
  }
}
