//! Runtime-generic scheduling and timer scenarios.
//!
//! Every scenario is written once against [`Drive`] and instantiated on each
//! adapter by `rt::reg`, so the measured body only captures its integer
//! parameters and runs as a real task of the driving runtime.

use std::{
  future::{Future, poll_fn},
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};

use crate::{
  CAL_MAX, CaseSpec, Registry,
  base::{Drive, Work},
};

/// Sleep span used by the virtual arm and fire scenes, one millisecond.
const SPAN_NS: u64 = 1_000_000;
/// Concurrent sleepers of one virtual fire batch.
const FIRE_BATCH: u64 = 1000;
/// Calibration cap of the virtual fire batch scene, counted in batches.
const FIRE_CAP: u64 = 2048;

/// Sleep span of the wall-clock fire scene, short enough to fill a sample.
const WALL_SPAN_NS: u64 = 50_000;
/// Concurrent sleepers of one wall-clock fire batch.
const WALL_BATCH: u64 = 64;
/// Calibration cap of the wall-clock fire batch scene.
const WALL_CAP: u64 = 1024;

/// Sleepers of one sub-tick batch, each with a distinct span.
const SUB_TICK_CNT: u64 = 512;
/// Span step between two sub-tick sleepers, one microsecond.
const SUB_TICK_STEP_NS: u64 = 1_000;

/// Tasks spawned and joined together by one `spawn/many_batch` round.
const MANY_BATCH: u64 = 64;
/// Calibration cap of the batched spawn scene, counted in batches.
const MANY_CAP: u64 = 2048;

/// Scene id of the virtual clock fire batch.
const SCENE_FIRE_VIRTUAL: &str = "timer/fire_batch_virtual";
/// Scene id of the wall clock fire batch.
const SCENE_FIRE_WALL: &str = "timer/fire_batch";
/// Scene id of the sub-tick staggered fire batch.
const SCENE_FIRE_SUB_TICK: &str = "timer/fire_sub_tick";
/// Scene id of the already-ready timeout fast path.
const SCENE_TIMEOUT_READY: &str = "timer/timeout_ready";
/// Scene id of the batched spawn scene.
const SCENE_MANY_BATCH: &str = "spawn/many_batch";

/// Registers the scheduling and timer scenes on one adapter.
pub fn reg<D: Drive + Default>(reg: &mut Registry) {
  reg.r#async(
    CaseSpec {
      scene: "spawn/done",
      work: Work::Op,
      unit_li: vec![],
      iter_max: CAL_MAX,
    },
    done::<D>,
    D::default,
  );
  if D::YIELD_ROUNDTRIP {
    reg.r#async(
      CaseSpec {
        scene: "spawn/yield_rt",
        work: Work::Op,
        unit_li: vec![],
        iter_max: CAL_MAX,
      },
      yield_rt::<D>,
      D::default,
    );
  }
  if D::TIMER_ARM_SAFE {
    reg.r#async(
      CaseSpec {
        scene: "timer/arm_cancel",
        work: Work::Op,
        unit_li: vec![("span_ns", SPAN_NS)],
        iter_max: CAL_MAX,
      },
      arm_cancel::<D>,
      D::default,
    );
  }
  // The virtual wheel and the wall clock are different clocks, so they never
  // share one scene id and the report never averages across them.
  if D::VIRTUAL_SLEEP {
    reg.r#async(
      CaseSpec {
        scene: SCENE_FIRE_VIRTUAL,
        work: Work::Op,
        unit_li: vec![("span_ns", SPAN_NS), ("batch", FIRE_BATCH)],
        iter_max: FIRE_CAP,
      },
      fire_virtual::<D>,
      D::default,
    );
  } else {
    reg.r#async(
      CaseSpec {
        scene: SCENE_FIRE_WALL,
        work: Work::Op,
        unit_li: vec![("span_ns", WALL_SPAN_NS), ("batch", WALL_BATCH)],
        iter_max: WALL_CAP,
      },
      fire_wall::<D>,
      D::default,
    );
  }
  // Every span is shorter than one wheel tick, so the batch fills the
  // sub-millisecond lane. K rounds of `n * step` measure the stagger instead of
  // a single same-deadline burst, which would hide a quadratic re-arm.
  reg.r#async(
    CaseSpec {
      scene: SCENE_FIRE_SUB_TICK,
      work: Work::Op,
      unit_li: vec![("span_ns", SPAN_NS), ("batch", SUB_TICK_CNT)],
      iter_max: WALL_CAP,
    },
    fire_sub_tick::<D>,
    D::default,
  );
  reg.r#async(
    CaseSpec {
      scene: SCENE_TIMEOUT_READY,
      work: Work::Op,
      unit_li: vec![("span_ns", SPAN_NS)],
      iter_max: CAL_MAX,
    },
    timeout_ready::<D>,
    D::default,
  );
  reg.r#async(
    CaseSpec {
      scene: SCENE_MANY_BATCH,
      work: Work::Op,
      unit_li: vec![("batch", MANY_BATCH)],
      iter_max: MANY_CAP,
    },
    many_batch::<D>,
    D::default,
  );
}

/// Polls a batch of futures to completion without an extra scheduler.
///
/// The futures stay in one owned vector, so the batch pays no per-future box
/// and no dynamic dispatch; the measured arm-and-fire protocol is unchanged.
fn join_all<F: Future<Output = ()>>(mut fut_li: Vec<F>) -> impl Future<Output = ()> {
  let mut done_li = vec![false; fut_li.len()];
  poll_fn(move |cx| {
    let mut pending = false;
    for (idx, fut) in fut_li.iter_mut().enumerate() {
      if done_li[idx] {
        continue;
      }
      // SAFETY: `fut_li` is owned by the returned future, never reallocated or
      // shrunk after the first poll, and no element is moved out. Its heap
      // buffer therefore keeps every element in place, so the `&mut F` handed
      // to the poll is a valid pinned reference for the rest of the batch.
      let fut = unsafe { Pin::new_unchecked(fut) };
      if fut.poll(cx).is_ready() {
        done_li[idx] = true;
      } else {
        pending = true;
      }
    }
    if pending {
      Poll::Pending
    } else {
      Poll::Ready(())
    }
  })
}

/// Spawns and joins one empty task per round.
fn done<D: Drive>(rt: &mut D, iter: u64) -> u64 {
  rt.drive(async move {
    for _ in 0..iter {
      D::spawn_worker(async {}).await;
    }
    iter
  })
}

/// Yields the driving task back to the scheduler per round.
fn yield_rt<D: Drive>(rt: &mut D, iter: u64) -> u64 {
  rt.drive(async move {
    for _ in 0..iter {
      D::yield_once().await;
    }
    iter
  })
}

/// Arms one sleep then cancels it before it can fire.
fn arm_cancel<D: Drive>(rt: &mut D, iter: u64) -> u64 {
  rt.drive(async move {
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    for _ in 0..iter {
      // One poll arms the wheel with the no-op waker; dropping the sleep
      // before the span elapses exercises the cancel path only.
      let mut s = pin!(D::sleep(SPAN_NS));
      let _ = s.as_mut().poll(&mut cx);
    }
    iter
  })
}

/// Fires one batch of concurrent sleepers per round on the virtual clock.
fn fire_virtual<D: Drive>(rt: &mut D, iter: u64) -> u64 {
  rt.drive(async move {
    for _ in 0..iter {
      let fut_li = (0..FIRE_BATCH).map(|_| D::sleep(SPAN_NS)).collect();
      join_all(fut_li).await;
    }
    iter * FIRE_BATCH
  })
}

/// Fires one batch of concurrent sleepers per round on the wall clock.
fn fire_wall<D: Drive>(rt: &mut D, iter: u64) -> u64 {
  rt.drive(async move {
    for _ in 0..iter {
      let fut_li = (0..WALL_BATCH).map(|_| D::sleep(WALL_SPAN_NS)).collect();
      join_all(fut_li).await;
    }
    iter * WALL_BATCH
  })
}

/// Fires one batch of staggered sub-tick sleepers per round.
fn fire_sub_tick<D: Drive>(rt: &mut D, iter: u64) -> u64 {
  rt.drive(async move {
    for _ in 0..iter {
      let fut_li = (0..SUB_TICK_CNT)
        .map(|idx| D::sleep((idx + 1) * SUB_TICK_STEP_NS))
        .collect();
      join_all(fut_li).await;
    }
    iter * SUB_TICK_CNT
  })
}

/// Wraps an already ready body in a timeout, so the timer never fires.
fn timeout_ready<D: Drive>(rt: &mut D, iter: u64) -> u64 {
  rt.drive(async move {
    for _ in 0..iter {
      assert!(D::timeout(SPAN_NS, async {}).await.is_some());
    }
    iter
  })
}

/// Spawns one batch of empty tasks and joins the whole batch per round.
fn many_batch<D: Drive>(rt: &mut D, iter: u64) -> u64 {
  rt.drive(async move {
    for _ in 0..iter {
      let mut join_li = Vec::with_capacity(MANY_BATCH as usize);
      for _ in 0..MANY_BATCH {
        join_li.push(D::spawn_worker(async {}));
      }
      for join in join_li {
        join.await;
      }
    }
    iter * MANY_BATCH
  })
}
