//! Cooperative time-slice preemption and multi-group WFQ scheduling tests.

pub(crate) use core::{
  array,
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  hint::spin_loop,
  num::{NonZeroU8, NonZeroU32},
  task::{Poll, Waker},
  time::Duration,
};
pub(crate) use std::{rc::Rc, time::Instant};

pub(crate) use hio_exec::{
  CoreContext, Executor, JoinHandle, MAX_SCHED_GROUP, PollBudget, SchedGroup, maybe_yield,
  need_preempt, preempt_slice_ns, sched_group, set_group_share, set_preempt_slice_ns, sleep,
  spawn_local, spawn_local_in, yield_now,
};
pub(crate) use hio_mock::MockDriver;
pub(crate) use hio_trait::{Clock, DriverCfg, ReclaimHook};

pub(crate) fn mock_exec() -> Executor<MockDriver> {
  let (driver, _wake) = MockDriver::new(&DriverCfg::default()).expect("mock driver");
  Executor::new(driver)
}

/// One worker loop: burn a fixed CPU burst, count it, then hand the core back.
pub(crate) async fn spin_task(cnt: Rc<Cell<u64>>, stop: Rc<Cell<bool>>, burst: Duration) {
  while !stop.get() {
    let start = Instant::now();
    while start.elapsed() < burst {
      spin_loop();
    }
    cnt.set(cnt.get() + 1);
    yield_now().await;
  }
}

/// Scheduler polls one measurement window runs under Miri.
///
/// Miri interprets a single poll in milliseconds, so a wall-clock window closes
/// after the first step and leaves most groups unmeasured. Counting the polls
/// instead keeps the same fairness ratio observable, and every poll still
/// charges its measured duration through the WFQ table.
pub(crate) const MIRI_STEP: u64 = 32;

/// Measurement rounds a share-ratio assertion may take.
///
/// A window is one sample of a long-run weight: on a shared host an unrelated
/// process can hold the thread for most of it, and the gate runs this binary
/// beside thirty others. A registry that lost the weight skews every round, so
/// best-of-three keeps the detection while dropping the false failures. Miri
/// interprets each poll, so it keeps the single round.
pub(crate) const SHARE_ROUND_MAX: usize = if cfg!(miri) { 1 } else { 3 };

/// Retries `round` until `ok` accepts its result, and returns the last result.
///
/// The caller asserts on the returned value, so a failure still reports the
/// numbers of the final attempt.
///
/// Only valid for a judge whose failure can come from a spoiled sample of a
/// long-run ratio. A deterministic property, such as a strict WFQ rotation,
/// must be asserted directly: retrying it would only hide the regression.
pub(crate) fn best_of_rounds<R>(mut round: impl FnMut() -> R, ok: impl Fn(&R) -> bool) -> R {
  let mut last = round();
  for _ in 1..SHARE_ROUND_MAX {
    if ok(&last) {
      break;
    }
    last = round();
  }
  last
}

/// Runs the root future until the measurement window closes.
///
/// Under Miri the window is a definite poll count: the shared step counters
/// must advance by `step_target`, so the WFQ rotation is exercised regardless
/// of interpreter speed.
#[cfg(miri)]
pub(crate) async fn wait_window(step_li: &[Rc<Cell<u64>>], _window: Duration, step_target: u64) {
  let base: u64 = step_li.iter().map(|step| step.get()).sum();
  while step_li.iter().map(|step| step.get()).sum::<u64>() - base < step_target {
    yield_now().await;
  }
}

/// Runs the root future for the wall-clock measurement window.
#[cfg(not(miri))]
pub(crate) async fn wait_window(_step_li: &[Rc<Cell<u64>>], window: Duration, _step_target: u64) {
  sleep(window).await;
}

#[test]
fn preempt_slice_interrupts_cpu_loop_for_foreground_task() {
  let exec = mock_exec();
  let bg = SchedGroup::from_raw(1).expect("group 1 is in range");
  let prev = preempt_slice_ns();
  set_preempt_slice_ns(200_000);
  exec.set_group_share(SchedGroup::DEFAULT, NonZeroU32::new(1000).unwrap());
  exec.set_group_share(bg, NonZeroU32::new(100).unwrap());

  let outcome = exec.block_on(async move {
    // The verdict must not depend on a wall-clock window: a loaded host can
    // hold the foreground task past any fixed millisecond budget. The
    // background loop publishes how many preemptions it observed, and the
    // foreground task yields until that count proves it was interrupted; the
    // only bounds left are iteration counts, which do not move with load.
    const BG_BURST_MAX: u32 = 10_000;
    const FG_YIELD_MAX: u32 = 1_000_000;
    let stop = Rc::new(Cell::new(false));
    let fg_ran = Rc::new(Cell::new(false));
    let bg_done = Rc::new(Cell::new(false));
    let fg_saw_bg_incomplete = Rc::new(Cell::new(false));
    let bg_preempted = Rc::new(Cell::new(0_u32));

    let bg_task = spawn_local_in(bg, {
      let stop = Rc::clone(&stop);
      let bg_done = Rc::clone(&bg_done);
      let bg_preempted = Rc::clone(&bg_preempted);
      async move {
        let mut preempted_cnt = 0_u32;
        let mut burst_cnt = 0_u32;
        while !stop.get() && burst_cnt < BG_BURST_MAX {
          burst_cnt += 1;
          let chunk = Instant::now();
          while chunk.elapsed() < Duration::from_micros(25) && !need_preempt() {
            spin_loop();
          }
          if need_preempt() {
            preempted_cnt += 1;
            bg_preempted.set(preempted_cnt);
            yield_now().await;
          } else {
            maybe_yield().await;
          }
        }
        bg_done.set(true);
        preempted_cnt
      }
    });

    let fg_task = spawn_local_in(SchedGroup::DEFAULT, {
      let stop = Rc::clone(&stop);
      let fg_ran = Rc::clone(&fg_ran);
      let bg_done = Rc::clone(&bg_done);
      let fg_saw_bg_incomplete = Rc::clone(&fg_saw_bg_incomplete);
      let bg_preempted = Rc::clone(&bg_preempted);
      async move {
        let mut yield_cnt = 0_u32;
        while bg_preempted.get() < 3 && !bg_done.get() && yield_cnt < FG_YIELD_MAX {
          yield_cnt += 1;
          yield_now().await;
        }
        fg_saw_bg_incomplete.set(bg_preempted.get() >= 3 && !bg_done.get());
        fg_ran.set(true);
        stop.set(true);
      }
    });

    let _ = fg_task.await;
    let preempted = bg_task.await.expect("bg task join");
    (fg_ran.get(), fg_saw_bg_incomplete.get(), preempted)
  });

  set_preempt_slice_ns(prev);
  assert!(outcome.0, "foreground task must finish");
  assert!(
    outcome.1,
    "foreground timer task must preempt background CPU loop before completion"
  );
  assert!(outcome.2 > 0, "need_preempt must report slice exhaustion");
}

#[test]
fn maybe_yield_cpu_loop_preempted_by_foreground() {
  let exec = mock_exec();
  let bg = SchedGroup::from_raw(1).expect("group 1 is in range");
  let prev = preempt_slice_ns();
  set_preempt_slice_ns(100_000);
  exec.set_group_share(SchedGroup::DEFAULT, NonZeroU32::new(1000).unwrap());
  exec.set_group_share(bg, NonZeroU32::new(100).unwrap());

  let (fg_ran, fg_saw_bg_running, bg_burst_cnt) = exec.block_on(async move {
    // Same rule as the preemption test above: wait for the background loop to
    // prove it made progress instead of sleeping a fixed millisecond and
    // hoping a loaded host scheduled the foreground task inside the window.
    const BG_BURST_MAX: u64 = 10_000;
    const FG_YIELD_MAX: u32 = 1_000_000;
    let stop = Rc::new(Cell::new(false));
    let bg_done = Rc::new(Cell::new(false));
    let fg_ran = Rc::new(Cell::new(false));
    let fg_saw_bg_running = Rc::new(Cell::new(false));
    let bg_burst_cnt = Rc::new(Cell::new(0_u64));

    // The loop never inspects `need_preempt`: `maybe_yield` alone must surrender
    // the core within its sampling stride.
    let bg_task = spawn_local_in(bg, {
      let stop = Rc::clone(&stop);
      let bg_done = Rc::clone(&bg_done);
      let bg_burst_cnt = Rc::clone(&bg_burst_cnt);
      async move {
        let mut burst_cnt = 0_u64;
        while !stop.get() && burst_cnt < BG_BURST_MAX {
          let chunk = Instant::now();
          while chunk.elapsed() < Duration::from_micros(20) {
            spin_loop();
          }
          burst_cnt += 1;
          bg_burst_cnt.set(burst_cnt);
          maybe_yield().await;
        }
        bg_done.set(true);
      }
    });

    let fg_task = spawn_local_in(SchedGroup::DEFAULT, {
      let stop = Rc::clone(&stop);
      let bg_done = Rc::clone(&bg_done);
      let fg_ran = Rc::clone(&fg_ran);
      let fg_saw_bg_running = Rc::clone(&fg_saw_bg_running);
      let bg_burst_cnt = Rc::clone(&bg_burst_cnt);
      async move {
        let mut yield_cnt = 0_u32;
        while bg_burst_cnt.get() < 3 && !bg_done.get() && yield_cnt < FG_YIELD_MAX {
          yield_cnt += 1;
          yield_now().await;
        }
        fg_saw_bg_running.set(bg_burst_cnt.get() >= 3 && !bg_done.get());
        fg_ran.set(true);
        stop.set(true);
      }
    });

    let _ = fg_task.await;
    bg_task.await.expect("bg task join");
    (fg_ran.get(), fg_saw_bg_running.get(), bg_burst_cnt.get())
  });

  set_preempt_slice_ns(prev);
  assert!(fg_ran, "foreground task must run");
  assert!(
    fg_saw_bg_running,
    "a loop that only awaits maybe_yield must still be preempted"
  );
  assert!(bg_burst_cnt > 0, "background loop must make progress");
}

#[test]
fn maybe_yield_root_future_yields_expired_slice() {
  let exec = mock_exec();
  let prev = preempt_slice_ns();
  let task_ran = Rc::new(Cell::new(false));

  exec.block_on(async move {
    // A zero slice makes every preemption check report an expired trigger.
    set_preempt_slice_ns(0);
    let _task = spawn_local({
      let task_ran = Rc::clone(&task_ran);
      async move {
        task_ran.set(true);
      }
    });
    // The root future owns no task header, so the yield must wake its own waker
    // and let the drive step poll the spawned task before the root resumes.
    maybe_yield().await;
    set_preempt_slice_ns(prev);
    assert!(
      task_ran.get(),
      "a root future awaiting maybe_yield must yield to the drive step"
    );
  });
}

#[test]
fn sched_group_wfq_converges_to_share_ratio() {
  let exec = mock_exec();
  let fg_group = SchedGroup::DEFAULT;
  let bg_group = SchedGroup::from_raw(2).expect("group 2 is in range");
  exec.set_group_share(fg_group, NonZeroU32::new(1000).unwrap());
  exec.set_group_share(bg_group, NonZeroU32::new(100).unwrap());
  assert_eq!(exec.group_share(bg_group), 100);

  let (fg_step_cnt, bg_step_cnt) = best_of_rounds(
    || {
      exec.block_on(async move {
        let stop = Rc::new(Cell::new(false));
        let fg_cnt = Rc::new(Cell::new(0_u64));
        let bg_cnt = Rc::new(Cell::new(0_u64));
        let step_li = [Rc::clone(&fg_cnt), Rc::clone(&bg_cnt)];

        let j_fg = spawn_local_in(
          fg_group,
          spin_task(
            Rc::clone(&fg_cnt),
            Rc::clone(&stop),
            Duration::from_micros(60),
          ),
        );

        let j_bg = spawn_local_in(
          bg_group,
          spin_task(
            Rc::clone(&bg_cnt),
            Rc::clone(&stop),
            Duration::from_micros(60),
          ),
        );

        wait_window(&step_li, Duration::from_millis(50), MIRI_STEP).await;
        stop.set(true);
        let _ = j_fg.await;
        let _ = j_bg.await;
        (fg_cnt.get(), bg_cnt.get())
      })
    },
    |(fg, bg)| *fg >= *bg * 4 && *bg >= 1,
  );

  assert!(
    fg_step_cnt >= bg_step_cnt * 4,
    "1000:100 share ratio must favor foreground heavily: fg={fg_step_cnt} bg={bg_step_cnt}"
  );
  assert!(bg_step_cnt >= 1, "background group must not starve");
}

#[test]
fn set_group_share_runtime_converges() {
  let exec = mock_exec();
  let fg_group = SchedGroup::DEFAULT;
  let bg_group = SchedGroup::from_raw(2).expect("group 2 is in range");

  let (fg_hot, bg_hot, fg_cold, bg_cold) = best_of_rounds(
    || {
      // The weights are part of the round, not of the test: a retry after a
      // spoiled window must start from the original split, or the second and
      // third rounds measure the flipped split they inherited and can never
      // satisfy the first assertion.
      exec.set_group_share(fg_group, NonZeroU32::new(1000).unwrap());
      exec.set_group_share(bg_group, NonZeroU32::new(100).unwrap());
      exec.block_on(async move {
        let stop = Rc::new(Cell::new(false));
        let fg_cnt = Rc::new(Cell::new(0_u64));
        let bg_cnt = Rc::new(Cell::new(0_u64));
        let step_li = [Rc::clone(&fg_cnt), Rc::clone(&bg_cnt)];

        let j_fg = spawn_local_in(
          fg_group,
          spin_task(
            Rc::clone(&fg_cnt),
            Rc::clone(&stop),
            Duration::from_micros(40),
          ),
        );
        let j_bg = spawn_local_in(
          bg_group,
          spin_task(
            Rc::clone(&bg_cnt),
            Rc::clone(&stop),
            Duration::from_micros(40),
          ),
        );

        // Phase one keeps the configured 1000:100 ratio long enough to settle.
        wait_window(&step_li, Duration::from_millis(50), MIRI_STEP).await;
        let fg_hot = fg_cnt.get();
        let bg_hot = bg_cnt.get();

        // Flip the weights at runtime; only the second window is measured.
        set_group_share(fg_group, NonZeroU32::new(100).unwrap());
        set_group_share(bg_group, NonZeroU32::new(1000).unwrap());
        wait_window(&step_li, Duration::from_millis(50), MIRI_STEP).await;
        let fg_cold = fg_cnt.get() - fg_hot;
        let bg_cold = bg_cnt.get() - bg_hot;

        stop.set(true);
        let _ = j_fg.await;
        let _ = j_bg.await;
        (fg_hot, bg_hot, fg_cold, bg_cold)
      })
    },
    |(fg_hot, bg_hot, fg_cold, bg_cold)| *fg_hot >= *bg_hot * 3 && *bg_cold >= *fg_cold * 3,
  );

  assert!(
    fg_hot >= bg_hot * 3,
    "1000:100 must favor foreground before the switch: fg={fg_hot} bg={bg_hot}"
  );
  assert!(
    bg_cold >= fg_cold * 3,
    "100:1000 must favor background after the switch: fg={fg_cold} bg={bg_cold}"
  );
}

/// Cooperative slice used by the equal-share test.
///
/// Far below the spin burst, so 2067's clamp charges every poll exactly this
/// quantum and the WFQ pick becomes a load-independent rotation.
pub(crate) const EQUAL_SHARE_SLICE_NS: u64 = 1_000;

/// Wall-clock length of one spin burst in the equal-share test.
pub(crate) const EQUAL_SHARE_BURST_US: u64 = 30;

/// Polls the equal-share test drives before asserting rotation.
///
/// A multiple of the four groups leaves a strict rotation level. Miri interprets
/// one poll per step, so it takes a shorter window with the same 8-per-group
/// coverage.
pub(crate) const EQUAL_SHARE_STEPS: u64 = if cfg!(miri) { 32 } else { 4096 };

#[test]
fn sched_group_multi_group_no_starvation() {
  let exec = mock_exec();
  let group_li = [0_u8, 1, 2, 3].map(|id| SchedGroup::from_raw(id).expect("group id is in range"));
  for group in group_li {
    exec.set_group_share(group, NonZeroU32::new(1000).unwrap());
  }

  // Equal shares make the WFQ pick a strict `0,1,2,3` rotation once every poll
  // is charged the same quantum, so any prefix differs by at most one poll.
  // This is a deterministic property, not a wall-clock ratio: no retry.
  let cnt_li = measure_equal_share(&exec, group_li);
  let min_cnt = *cnt_li.iter().min().expect("four counters");
  let max_cnt = *cnt_li.iter().max().expect("four counters");
  assert!(
    min_cnt > 0,
    "every equal-share group must run at least once: {cnt_li:?}"
  );
  assert!(
    max_cnt - min_cnt <= 1,
    "equal shares must rotate strictly across groups: {cnt_li:?}"
  );
}

/// Drives the four equal-share groups for a fixed poll count.
///
/// The window closes on the counter sum, never on the clock, so an OS
/// preemption only stretches the duration. Pinning the cooperative slice below
/// the spin burst makes every poll charge one quantum, which turns the count
/// difference into a pure rotation test.
pub(crate) fn measure_equal_share(
  exec: &Executor<MockDriver>,
  group_li: [SchedGroup; 4],
) -> [u64; 4] {
  let prev = preempt_slice_ns();
  set_preempt_slice_ns(EQUAL_SHARE_SLICE_NS);
  let cnt_li = exec.block_on(async move {
    let stop = Rc::new(Cell::new(false));
    let cnt_li: [Rc<Cell<u64>>; 4] = array::from_fn(|_| Rc::new(Cell::new(0_u64)));
    let join_li: [JoinHandle<()>; 4] = array::from_fn(|i| {
      spawn_local_in(
        group_li[i],
        spin_task(
          Rc::clone(&cnt_li[i]),
          Rc::clone(&stop),
          Duration::from_micros(EQUAL_SHARE_BURST_US),
        ),
      )
    });

    while cnt_li.iter().map(|cnt| cnt.get()).sum::<u64>() < EQUAL_SHARE_STEPS {
      yield_now().await;
    }
    stop.set(true);
    for join in join_li {
      let _ = join.await;
    }
    cnt_li.each_ref().map(|cnt| cnt.get())
  });
  set_preempt_slice_ns(prev);
  cnt_li
}

mod part2;
