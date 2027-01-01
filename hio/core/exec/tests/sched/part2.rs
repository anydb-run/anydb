use super::*;

#[test]
fn sched_group_inherit_and_clamp() {
  assert_eq!(SchedGroup::DEFAULT.as_u8(), 0);
  assert!(SchedGroup::from_raw(MAX_SCHED_GROUP as u8 - 1).is_some());
  assert!(SchedGroup::from_raw(MAX_SCHED_GROUP as u8).is_none());

  let exec = mock_exec();
  let g3 = SchedGroup::from_raw(3).expect("group 3 is in range");
  exec.block_on(async move {
    assert_eq!(sched_group(), SchedGroup::DEFAULT);
    let child = spawn_local_in(g3, async move {
      let parent_g = sched_group();
      set_group_share(g3, NonZeroU32::MIN);
      let grand = spawn_local(async move { sched_group() })
        .await
        .expect("grand child join");
      (parent_g, grand)
    })
    .await
    .expect("child join");
    assert_eq!(child.0, g3);
    assert_eq!(child.1, g3);
  });
  assert_eq!(exec.group_share(g3), 1, "the smallest share is 1");
}

#[test]
fn preempt_slice_zero_and_restore_consistency() {
  let prev = preempt_slice_ns();
  // A fresh thread has no armed deadline, so the restore below must clear the
  // expiry without relying on a deadline rewrite.
  set_preempt_slice_ns(0);
  assert!(
    need_preempt(),
    "zero slice must report preemption immediately"
  );
  assert!(need_preempt(), "zero slice must keep reporting preemption");

  set_preempt_slice_ns(1_000_000);
  assert!(
    !need_preempt(),
    "restoring a non-zero slice must withdraw the explicit expiry"
  );

  // With the slice armed and the sampler warmed, an explicit zero slice must
  // still win over the sampling fast path.
  let _ = need_preempt();
  set_preempt_slice_ns(0);
  assert!(
    need_preempt(),
    "zero slice must bypass the sampling fast path"
  );
  set_preempt_slice_ns(1_000_000);
  assert!(
    !need_preempt(),
    "restoring a non-zero slice must withdraw the explicit expiry"
  );

  set_preempt_slice_ns(prev);
}

/// Group-0 polls that accumulate virtual time before the wake-up under test.
///
/// Miri interprets every poll and charges at least one virtual nanosecond each,
/// so a smaller window still builds a gap far above [`AUX_POLL_MAX`] while
/// keeping the run short.
#[cfg(miri)]
const GROUP0_ACCUM_STEP: usize = 512;
/// Group-0 polls that accumulate virtual time before the wake-up under test.
#[cfg(not(miri))]
const GROUP0_ACCUM_STEP: usize = 2_000;

/// Group-0 polls the steady-state fairness of the woken group is measured over.
const FAIR_WINDOW: usize = 32;

/// Auxiliary polls allowed inside [`FAIR_WINDOW`]: a one-for-one rotation plus
/// slack for the per-poll cost difference between the two tasks.
const AUX_POLL_MAX: u64 = 4 * FAIR_WINDOW as u64;

/// Hard stop of the auxiliary task, far above any fair window, so a lost
/// wake-up floor terminates instead of spinning forever.
const AUX_STEP_STOP: u64 = 1_024;

#[test]
fn ring_fast_path_wake_keeps_group0_floor() {
  // A group-0 task polled by the ring-only drive path never records its group in
  // `running_gid`, and the ready queue no longer holds it. When that task wakes
  // an auxiliary group while the queue is empty, the wake-up floor must still
  // count it, otherwise the auxiliary group keeps its stale lower `vruntime` and
  // bursts until it catches up with group 0.
  let exec = mock_exec();
  // One polled task per drive call: once group 2 finishes, the next drive call
  // enters the ring fast path instead of continuing a WFQ round, which is the
  // window this test needs.
  exec.set_poll_budget(PollBudget::new(NonZeroU8::MIN, 0));
  let aux = SchedGroup::from_raw(1).expect("group 1 is in range");
  let co = SchedGroup::from_raw(2).expect("group 2 is in range");
  exec.block_on(async move {
    spawn_local(async move {
      // Phase 1: use the auxiliary group briefly, so it starts at a low virtual
      // runtime that later becomes stale.
      let aux_done = Rc::new(Cell::new(false));
      {
        let aux_done = Rc::clone(&aux_done);
        spawn_local_in(aux, async move {
          for _ in 0..4 {
            yield_now().await;
          }
          aux_done.set(true);
        });
      }
      while !aux_done.get() {
        yield_now().await;
      }

      // Phase 2: charge group 0 against group 2 while group 1 stays idle, so
      // group 0 ends up far ahead of the idle group's stale value.
      let co_stop = Rc::new(Cell::new(false));
      let co_done = Rc::new(Cell::new(false));
      {
        let co_stop = Rc::clone(&co_stop);
        let co_done = Rc::clone(&co_done);
        spawn_local_in(co, async move {
          while !co_stop.get() {
            yield_now().await;
          }
          co_done.set(true);
        });
      }
      for _ in 0..GROUP0_ACCUM_STEP {
        yield_now().await;
      }
      co_stop.set(true);
      // Phase 3: group 2 clears the mask as it completes, so the poll that
      // observes `co_done` is the ring fast path of a fresh drive call.
      while !co_done.get() {
        yield_now().await;
      }

      let aux_step = Rc::new(Cell::new(0_u64));
      let aux_stop = Rc::new(Cell::new(false));
      {
        let aux_step = Rc::clone(&aux_step);
        let aux_stop = Rc::clone(&aux_stop);
        spawn_local_in(aux, async move {
          while !aux_stop.get() && aux_step.get() < AUX_STEP_STOP {
            aux_step.set(aux_step.get() + 1);
            yield_now().await;
          }
        });
      }
      // The spawn above happened with no group-0 task recorded and an empty
      // ready queue. The window starts here so the first repay of the slice
      // charged to this task still counts against the auxiliary group.
      let base = aux_step.get();
      for _ in 0..FAIR_WINDOW {
        yield_now().await;
      }
      let aux_cnt = aux_step.get() - base;
      aux_stop.set(true);
      assert!(aux_step.get() > 0, "the auxiliary group must still run");
      assert!(
        aux_cnt <= AUX_POLL_MAX,
        "the wake-up from the group-0 fast path let the auxiliary group run {aux_cnt} polls in {FAIR_WINDOW} group-0 polls"
      );
    })
    .await
    .expect("group-0 wake-up task");
  });
}

/// Busy time one auxiliary poll burns before yielding, in microseconds.
///
/// The charge is capped by the cooperative slice, so a burst below the default
/// slice still builds a virtual-runtime lead of at least one unit per poll.
const CROSS_CTX_BURST_US: u64 = if cfg!(miri) { 20 } else { 50 };

/// Auxiliary polls used to build a virtual-runtime lead on a context.
///
/// Every poll charges at least one virtual nanosecond, so this many polls put
/// the auxiliary group that far above an idle group-0 virtual runtime.
const CROSS_CTX_CHARGE_POLL: u64 = if cfg!(miri) { 8 } else { 32 };

/// Auxiliary task that burns a micro-burst and yields, so each poll charges
/// roughly [`CROSS_CTX_BURST_US`] of virtual runtime.
fn burst_yield_task(cnt: Rc<Cell<u64>>) -> impl Future<Output = ()> {
  let burst = Duration::from_micros(CROSS_CTX_BURST_US);
  async move {
    loop {
      let start = Instant::now();
      while start.elapsed() < burst {
        spin_loop();
      }
      cnt.set(cnt.get() + 1);
      yield_now().await;
    }
  }
}

/// Waking an auxiliary group of another context must floor it on that
/// context's active groups, not on the polling context's group 0.
///
/// `ctx1` polls a group-0 task that wakes a parked group-2 task of `ctx2` while
/// `ctx2` runs only an auxiliary group. The woken group must inherit the group-1
/// virtual runtime as its floor, so the tie-break picks group 1 first. A probe
/// that accepts the task polled by `ctx1` would treat `ctx2`'s idle group 0 as
/// active and floor group 2 at zero, letting it burst ahead.
#[test]
fn cross_ctx_wake_keeps_aux_wake_floor() {
  let ctx1 = CoreContext::new();
  let ctx2 = CoreContext::new();
  let aux = SchedGroup::from_raw(1).expect("group 1 is in range");
  let woken = SchedGroup::from_raw(2).expect("group 2 is in range");

  let parked = Rc::new(Cell::new(false));
  let waker_slot = Rc::new(RefCell::new(None::<Waker>));
  let woken_cnt = Rc::new(Cell::new(0_u64));
  let _parked_task = {
    let slot = Rc::clone(&waker_slot);
    let cnt = Rc::clone(&woken_cnt);
    let parked = Rc::clone(&parked);
    ctx2.spawn_in(woken, async move {
      poll_fn(move |cx| {
        cnt.set(cnt.get() + 1);
        *slot.borrow_mut() = Some(cx.waker().clone());
        parked.set(true);
        Poll::Pending::<()>
      })
      .await
    })
  };
  ctx2.drive_budget(1);
  assert!(parked.get(), "the group-2 task must park before the wake");
  let woken_before = woken_cnt.get();

  // Charge the auxiliary group far above the idle group-0 virtual runtime.
  let aux_cnt = Rc::new(Cell::new(0_u64));
  let _aux_task = ctx2.spawn_in(aux, burst_yield_task(Rc::clone(&aux_cnt)));
  for _ in 0..CROSS_CTX_CHARGE_POLL {
    ctx2.drive_budget(1);
  }
  let aux_before = aux_cnt.get();
  assert_eq!(
    aux_before, CROSS_CTX_CHARGE_POLL,
    "every charging drive must poll the auxiliary group"
  );

  // The group-0 fast path of `ctx1` wakes the parked group-2 task of `ctx2`.
  let _waker_task = ctx1.spawn_in(SchedGroup::DEFAULT, {
    let slot = Rc::clone(&waker_slot);
    async move {
      let waker = slot.borrow().clone().expect("group-2 task parked");
      waker.wake();
    }
  });
  ctx1.drive_budget(1);
  assert!(
    ctx2.has_queued(),
    "the cross-context wake must enqueue work"
  );

  // The woken group ties the auxiliary floor, so group 1 wins the lower-index
  // tie-break instead of the woken group bursting from a zero floor.
  ctx2.drive_budget(1);
  assert_eq!(
    aux_cnt.get(),
    aux_before + 1,
    "the woken auxiliary group must not burst ahead of an already-running group"
  );
  assert_eq!(
    woken_cnt.get(),
    woken_before,
    "the woken group must sit on the auxiliary floor, not at zero"
  );
}

/// Waking group 0 of another context must still normalize it against that
/// context's active auxiliary groups.
///
/// `ctx1` polls a group-0 task that wakes `ctx2`'s parked group-0 task while
/// `ctx2` runs only an auxiliary group. If the scheduler accepts the task polled
/// by `ctx1` as a self-requeue of `ctx2`, the normalization is skipped and the
/// woken group-0 task bursts until it repays the auxiliary virtual runtime.
#[test]
fn cross_ctx_wake_normalizes_group0() {
  let ctx1 = CoreContext::new();
  let ctx2 = CoreContext::new();
  let aux = SchedGroup::from_raw(1).expect("group 1 is in range");

  let armed = Rc::new(Cell::new(false));
  let waker_slot = Rc::new(RefCell::new(None::<Waker>));
  let group0_cnt = Rc::new(Cell::new(0_u64));
  let _parked_task = {
    let armed = Rc::clone(&armed);
    let slot = Rc::clone(&waker_slot);
    let cnt = Rc::clone(&group0_cnt);
    ctx2.spawn_in(SchedGroup::DEFAULT, async move {
      poll_fn(move |cx| {
        if !armed.replace(true) {
          *slot.borrow_mut() = Some(cx.waker().clone());
          return Poll::Pending::<()>;
        }
        cnt.set(cnt.get() + 1);
        // Requeue after every poll to emulate a yielding group-0 task.
        cx.waker().wake_by_ref();
        Poll::Pending::<()>
      })
      .await
    })
  };
  ctx2.drive_budget(1);
  assert!(!waker_slot.borrow().is_none(), "the group-0 task must park");
  assert_eq!(group0_cnt.get(), 0);

  // Charge the auxiliary group far above the idle group-0 virtual runtime.
  let aux_cnt = Rc::new(Cell::new(0_u64));
  let _aux_task = ctx2.spawn_in(aux, burst_yield_task(Rc::clone(&aux_cnt)));
  for _ in 0..CROSS_CTX_CHARGE_POLL {
    ctx2.drive_budget(1);
  }
  let aux_before = aux_cnt.get();
  assert_eq!(aux_before, CROSS_CTX_CHARGE_POLL);

  // The group-0 fast path of `ctx1` wakes the parked group-0 task of `ctx2`.
  let _waker_task = ctx1.spawn_in(SchedGroup::DEFAULT, {
    let slot = Rc::clone(&waker_slot);
    async move {
      let waker = slot.borrow().clone().expect("group-0 task parked");
      waker.wake();
    }
  });
  ctx1.drive_budget(1);
  assert!(
    ctx2.has_queued(),
    "the cross-context wake must enqueue work"
  );

  // The first poll must run group 0, and the second must hand off to the
  // auxiliary group instead of letting group 0 burst. Driving one poll at a
  // time avoids breaking the round early on Miri's wall-clock slice limit.
  ctx2.drive_budget(1);
  assert_eq!(
    group0_cnt.get(),
    1,
    "a normalized group 0 must run once, not burst ahead of the auxiliary group"
  );
  assert_eq!(aux_cnt.get(), aux_before);

  ctx2.drive_budget(1);
  assert_eq!(
    group0_cnt.get(),
    1,
    "a normalized group 0 must not burst ahead of the auxiliary group"
  );
  assert_eq!(
    aux_cnt.get(),
    aux_before + 1,
    "the auxiliary group must run right after the normalized group-0 poll"
  );
}

/// Clock the test moves by hand, so a huge reading never touches the host clock.
struct ManualClock(Rc<Cell<u64>>);

impl Clock for ManualClock {
  fn now_ns(&self) -> u64 {
    self.0.get()
  }
}

/// Hook that keeps the context dirty, so every turn refreshes the preemption
/// anchor from the clock reading.
struct DirtyHook;

impl ReclaimHook for DirtyHook {
  fn on_reclaim(&self, _now_ns: u64) {}
}

/// A `u64::MAX` slice must not overflow the host `Instant`, even with the
/// anchored clock reading `u64::MAX`: the slice simply never expires.
#[test]
fn max_slice_and_saturated_anchor_never_overflow_the_instant() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::default()).expect("mock driver");
  let now = Rc::new(Cell::new(0_u64));
  let exec = Executor::with_clock(driver, ManualClock(Rc::clone(&now)));
  // The anchor maps the clock reading onto `Instant + Duration`, the exact
  // arithmetic that used to panic on macOS and Windows.
  exec.ctx().set_clock_anchor(Instant::now(), 0);
  let id = exec.register_reclaim(Rc::new(DirtyHook));
  let prev = preempt_slice_ns();
  set_preempt_slice_ns(u64::MAX);
  now.set(u64::MAX);
  let done = Rc::new(Cell::new(false));
  let flag = Rc::clone(&done);
  exec.block_on(async move {
    // Burn past the sampling stride so the clock check arms a deadline, then
    // hand the core back through the cooperative path.
    for _ in 0..64 {
      let _ = need_preempt();
      spin_loop();
    }
    maybe_yield().await;
    flag.set(true);
  });
  set_preempt_slice_ns(prev);
  assert!(
    done.get(),
    "the root future must complete under a max slice"
  );
  assert!(exec.unregister_reclaim(id));
}

/// Ring fast-path self-requeue must preserve Group 0's `vruntime` lead when
/// the same poll wakes an auxiliary group.
#[test]
fn ring_fast_path_self_requeue_keeps_group0_vruntime_lead() {
  let ctx = CoreContext::new();
  let aux = SchedGroup::from_raw(1).expect("group 1 is in range");
  let prev_slice = preempt_slice_ns();
  // Cap each poll charge so Group 0 (`share = 1_000_000`) adds at most ~50 ns
  // of virtual time per poll while Group 1 (`share = 1`) adds at least 1000 ns
  // per poll regardless of OS scheduling or Miri speed.
  set_preempt_slice_ns(50_000);
  ctx.set_group_share(SchedGroup::DEFAULT, NonZeroU32::new(1_000_000).unwrap());
  ctx.set_group_share(aux, NonZeroU32::MIN);

  let g0_step = Rc::new(Cell::new(0_u64));
  let aux_step = Rc::new(Cell::new(0_u64));

  let g0_join = {
    let g0_step = Rc::clone(&g0_step);
    let aux_step = Rc::clone(&aux_step);
    ctx.spawn_in(SchedGroup::DEFAULT, async move {
      g0_step.set(g0_step.get() + 1);
      yield_now().await;

      // Polled via the `drive_budget` ring fast path once `aux_init` drains:
      // wake `aux` and self-requeue in the same poll.
      let aux2 = {
        let aux_step = Rc::clone(&aux_step);
        spawn_local_in(aux, async move {
          aux_step.set(aux_step.get() + 1);
        })
      };
      g0_step.set(g0_step.get() + 1);
      yield_now().await;

      // Subsequent WFQ rounds must still pick Group 0 while it leads `aux`.
      g0_step.set(g0_step.get() + 1);
      yield_now().await;

      g0_step.set(g0_step.get() + 1);
      aux2.detach();
    })
  };

  let aux_init = {
    let aux_step = Rc::clone(&aux_step);
    ctx.spawn_in(aux, async move {
      aux_step.set(aux_step.get() + 1);
    })
  };

  // Poll 1: WFQ tie-break picks Group 0; `vruntime_li[0]` gains at most 49 ns.
  ctx.drive_budget(1);
  let g0_after_1 = g0_step.get();
  let aux_after_1 = aux_step.get();

  // Poll 2: WFQ picks Group 1, which completes (`non_default_mask` becomes 0)
  // and gains >= 1000 vruntime while Group 0 remains queued in `ready`.
  ctx.drive_budget(1);
  let aux_after_2 = aux_step.get();

  // Poll 3: `non_default_mask == 0`, so `drive_budget` runs Group 0 on the ring
  // fast path; Group 0 spawns `aux2` and self-requeues in `complete_pending`.
  ctx.drive_budget(1);
  let g0_after_3 = g0_step.get();
  let aux_after_3 = aux_step.get();

  // Poll 4 & 5: Group 0 must retain its lead and run both polls before `aux2`.
  ctx.drive_budget(1);
  let g0_after_4 = g0_step.get();
  let aux_after_4 = aux_step.get();

  ctx.drive_budget(1);
  let g0_after_5 = g0_step.get();
  let aux_after_5 = aux_step.get();

  // Poll 6: Group 0 finished, so `aux2` runs now.
  ctx.drive_budget(1);
  let aux_after_6 = aux_step.get();

  set_preempt_slice_ns(prev_slice);

  assert_eq!(g0_after_1, 1);
  assert_eq!(aux_after_1, 0);
  assert_eq!(aux_after_2, 1);
  assert_eq!(g0_after_3, 2);
  assert_eq!(aux_after_3, 1);
  assert_eq!(g0_after_4, 3);
  assert_eq!(aux_after_4, 1);
  assert_eq!(g0_after_5, 4);
  assert_eq!(
    aux_after_5, 1,
    "Group 0 must retain its vruntime lead across ring fast-path self-requeue"
  );
  assert_eq!(aux_after_6, 2);
  drop((g0_join, aux_init));
}

#[test]
fn spawn_local_detached_and_boxed_inherit_group_and_auto_enter() {
  use hio_exec::{ExecError, spawn_local_detached, try_spawn_local_detached};
  use hio_trait::LocalSpawn;

  assert_eq!(
    try_spawn_local_detached(async {}),
    Err(ExecError::NoExecutor)
  );

  let exec = mock_exec();
  let g3 = SchedGroup::from_raw(3).expect("group 3 is in range");
  let seen_detached = Rc::new(Cell::new(None));
  let seen_boxed = Rc::new(Cell::new(None));

  let seen_detached_c = Rc::clone(&seen_detached);
  let seen_boxed_c = Rc::clone(&seen_boxed);
  exec.block_on(async move {
    let parent = spawn_local_in(g3, async move {
      spawn_local_detached(async move {
        seen_detached_c.set(Some(sched_group()));
      });
      try_spawn_local_detached(async {}).expect("entered context accepts detached spawn");
    });
    parent.await.expect("parent join");
  });
  assert_eq!(seen_detached.get(), Some(g3));

  // `LocalSpawn::spawn_boxed` outside an entered guard must auto-enter `CoreContext`.
  LocalSpawn::spawn_boxed(
    exec.ctx(),
    Box::pin(async move {
      seen_boxed_c.set(Some(sched_group()));
    }),
  );
  exec.ctx().drive_until_idle();
  assert_eq!(seen_boxed.get(), Some(SchedGroup::DEFAULT));

  // `LocalSpawn::spawn_boxed` inside an auxiliary group must inherit that group.
  let ctx = Rc::new(CoreContext::new());
  let seen_boxed_g3 = Rc::new(Cell::new(None));
  let ctx_c = Rc::clone(&ctx);
  let seen_boxed_g3_c = Rc::clone(&seen_boxed_g3);
  let _j = ctx.spawn_in(g3, async move {
    LocalSpawn::spawn_boxed(
      &*ctx_c,
      Box::pin(async move {
        seen_boxed_g3_c.set(Some(sched_group()));
      }),
    );
  });
  ctx.drive_until_idle();
  assert_eq!(seen_boxed_g3.get(), Some(g3));
}
