//! Behavior of the four-level timing wheel.

#![cfg(feature = "std")]

use std::{num::NonZeroU64, pin::Pin, ptr::NonNull, task::Waker};

use hio_exec::{NS_PER_TICK, NS_PER_TICK_NZ, TimerNode, TimerWheel};

fn wheel_span() -> u64 {
  TimerWheel::new(0).span_ns() / NS_PER_TICK
}

#[cfg(miri)]
const BATCH_CNT: usize = 64;
#[cfg(not(miri))]
const BATCH_CNT: usize = 500;

#[cfg(miri)]
const RAND_OP_CNT: usize = 120;
#[cfg(not(miri))]
const RAND_OP_CNT: usize = 2_000;

#[cfg(not(miri))]
const SAME_TICK_CNT: usize = 1000;
#[cfg(miri)]
const SAME_TICK_CNT: usize = 64;

type NonNullNode = NonNull<TimerNode>;

fn raw_node(node: &Pin<Box<TimerNode>>) -> NonNullNode {
  NonNull::from(&**node)
}

fn arm_node(wheel: &mut TimerWheel, node: NonNullNode) -> bool {
  // SAFETY: the caller keeps the node pinned and unlinked from every wheel.
  let (armed, old) = unsafe { wheel.arm(node, Waker::noop().clone()) };
  drop(old);
  armed
}

fn disarm_node(wheel: &mut TimerWheel, node: NonNullNode) {
  // SAFETY: the caller keeps the node pinned, and its slot index names this wheel or `UNLINKED`.
  let old = unsafe { wheel.disarm(node) };
  drop(old);
}

fn advance(wheel: &mut TimerWheel, now_ns: u64) -> usize {
  let mut waker_li = Vec::new();
  let fired = wheel.advance_into(now_ns, &mut waker_li);
  waker_li.clear();
  fired
}

fn advance_tick(wheel: &mut TimerWheel, tick: u64) -> usize {
  advance(wheel, tick.saturating_mul(NS_PER_TICK))
}

fn lcg_next(state: &mut u64) -> u64 {
  *state = state
    .wrapping_mul(6_364_136_223_846_793_005)
    .wrapping_add(1_442_695_040_888_963_407);
  *state
}

#[test]
fn empty_wheel_has_no_deadline() {
  let wheel = TimerWheel::new(0);
  assert!(wheel.is_empty());
  assert!(wheel.next_deadline_ns().is_none());
}

#[test]
fn level_boundary_precision() {
  let span = wheel_span();
  let boundary_tick_li = [1, 63, 64, 4095, 4096, 262_143, 262_144, span - 1, span];
  for tick in boundary_tick_li {
    let deadline_ns = tick * NS_PER_TICK;
    let mut wheel = TimerWheel::new(0);
    let node = Box::pin(TimerNode::new(deadline_ns));
    assert!(arm_node(&mut wheel, raw_node(&node)), "tick {tick}");
    assert_eq!(advance(&mut wheel, deadline_ns - 1), 0, "tick {tick}");
    assert!(!node.is_fired(), "tick {tick} must not fire early");
    assert_eq!(advance(&mut wheel, deadline_ns), 1, "tick {tick}");
    assert!(node.is_fired(), "tick {tick} must fire at its deadline");
    assert!(wheel.next_deadline_ns().is_none());
  }
}

#[test]
fn ultra_long_replay() {
  let span = wheel_span();
  let deadline_tick = 3 * span + 12_345;
  let deadline_ns = deadline_tick * NS_PER_TICK;

  let mut wheel = TimerWheel::new(0);
  let node = Box::pin(TimerNode::new(deadline_ns));
  assert!(arm_node(&mut wheel, raw_node(&node)));
  let step_ns = (span / 2) * NS_PER_TICK;
  let mut now_ns = 0;
  while now_ns + step_ns < deadline_ns {
    now_ns += step_ns;
    assert_eq!(advance(&mut wheel, now_ns), 0, "step at {now_ns}");
    assert!(!node.is_fired());
  }
  assert_eq!(advance(&mut wheel, deadline_ns - 1), 0);
  assert!(!node.is_fired());
  assert_eq!(advance(&mut wheel, deadline_ns), 1);
  assert!(node.is_fired());

  let mut jump_wheel = TimerWheel::new(0);
  let jump_node = Box::pin(TimerNode::new(deadline_ns));
  assert!(arm_node(&mut jump_wheel, raw_node(&jump_node)));
  assert_eq!(advance(&mut jump_wheel, deadline_ns - 1), 0);
  assert!(!jump_node.is_fired());
  assert_eq!(advance(&mut jump_wheel, deadline_ns), 1);
  assert!(jump_node.is_fired());
}

#[test]
fn ultra_long_no_short_churn() {
  let span = wheel_span();
  let mut wheel = TimerWheel::new(0);
  assert_eq!(advance_tick(&mut wheel, 1), 0);

  let ultra = Box::pin(TimerNode::new(2 * span * NS_PER_TICK));
  assert!(arm_node(&mut wheel, raw_node(&ultra)));

  let short_tick_li = [2, 10, 64];
  let short_li: Vec<_> = short_tick_li
    .iter()
    .map(|&tick| Box::pin(TimerNode::new(tick * NS_PER_TICK)))
    .collect();
  for node in &short_li {
    assert!(arm_node(&mut wheel, raw_node(node)));
  }

  assert_eq!(advance_tick(&mut wheel, 64), 3);
  assert!(short_li.iter().all(|node| node.is_fired()));
  assert!(!ultra.is_fired());
  assert!(ultra.is_armed(), "the ultra-long timer stays linked");
  assert_eq!(
    wheel.next_deadline_ns(),
    Some(span * NS_PER_TICK),
    "short ticks must not detach and re-insert the clamped timer",
  );
  drop(wheel);
}

#[test]
fn next_deadline_skip_empty() {
  let mut wheel = TimerWheel::new(0);
  let late = Box::pin(TimerNode::new(5000 * NS_PER_TICK));
  let early = Box::pin(TimerNode::new(50 * NS_PER_TICK));

  assert!(arm_node(&mut wheel, raw_node(&late)));
  assert_eq!(wheel.next_deadline_ns(), Some(4096 * NS_PER_TICK));

  assert!(arm_node(&mut wheel, raw_node(&early)));
  assert_eq!(wheel.next_deadline_ns(), Some(50 * NS_PER_TICK));

  disarm_node(&mut wheel, raw_node(&early));
  assert_eq!(wheel.next_deadline_ns(), Some(4096 * NS_PER_TICK));

  assert_eq!(advance_tick(&mut wheel, 50), 0);
  assert_eq!(advance_tick(&mut wheel, 5000), 1);
  assert!(late.is_fired());
  assert!(wheel.next_deadline_ns().is_none());
  assert!(wheel.is_empty());
}

#[test]
fn clear_resets_cached_next_deadline() {
  let mut wheel = TimerWheel::new(0);
  let lane = Box::pin(TimerNode::new(250_000));
  let coarse = Box::pin(TimerNode::new(100 * NS_PER_TICK));
  assert!(arm_node(&mut wheel, raw_node(&lane)));
  assert!(arm_node(&mut wheel, raw_node(&coarse)));
  assert_eq!(wheel.next_deadline_ns(), Some(250_000));

  let mut waker_li = Vec::new();
  wheel.clear(&mut waker_li);
  assert!(wheel.is_empty());
  assert_eq!(wheel.next_deadline_ns(), None);
}

#[test]
fn same_ms_batch_fire() {
  let mut wheel = TimerWheel::new(0);
  let deadline_ns = 100 * NS_PER_TICK;
  let mut node_li = Vec::with_capacity(BATCH_CNT);
  for _ in 0..BATCH_CNT {
    let node = Box::pin(TimerNode::new(deadline_ns));
    assert!(arm_node(&mut wheel, raw_node(&node)));
    node_li.push(node);
  }
  assert_eq!(advance(&mut wheel, deadline_ns), BATCH_CNT);
  assert!(node_li.iter().all(|node| node.is_fired()));
  assert!(wheel.next_deadline_ns().is_none());
}

#[test]
fn aligned_deadline_mixed_level() {
  let deadline_tick = 1 << 17;
  let deadline_ns = deadline_tick * NS_PER_TICK;
  let mut wheel = TimerWheel::new(0);

  let coarse = Box::pin(TimerNode::new(deadline_ns));
  assert!(arm_node(&mut wheel, raw_node(&coarse)));
  assert_eq!(advance_tick(&mut wheel, deadline_tick - 64), 0);

  let fine = Box::pin(TimerNode::new(deadline_ns));
  assert!(arm_node(&mut wheel, raw_node(&fine)));
  assert_eq!(advance_tick(&mut wheel, deadline_tick), 2);
  assert!(coarse.is_fired());
  assert!(fine.is_fired());
  assert!(wheel.next_deadline_ns().is_none());
}

#[test]
fn aligned_span_deadline_mixed_level() {
  let deadline_tick = wheel_span();
  let deadline_ns = deadline_tick * NS_PER_TICK;
  let mut wheel = TimerWheel::new(0);

  let coarse = Box::pin(TimerNode::new(deadline_ns));
  assert!(arm_node(&mut wheel, raw_node(&coarse)));
  assert_eq!(advance_tick(&mut wheel, deadline_tick - 64), 0);

  let fine = Box::pin(TimerNode::new(deadline_ns));
  assert!(arm_node(&mut wheel, raw_node(&fine)));
  assert_eq!(advance_tick(&mut wheel, deadline_tick), 2);
  assert!(coarse.is_fired());
  assert!(fine.is_fired());
  assert!(wheel.is_empty());
}

#[test]
fn random_insert_and_drop_miri() {
  let span = wheel_span();
  let seed_li = [
    0x2545_f491_4f6c_dd1d_u64,
    0x9e37_79b9_7f4a_7c15,
    0x5851_f42d_4c95_7f2d,
  ];
  for seed in seed_li {
    let mut wheel = TimerWheel::new(0);
    let mut node_li: Vec<Pin<Box<TimerNode>>> = Vec::new();
    let mut state = seed;
    for _ in 0..RAND_OP_CNT {
      match lcg_next(&mut state) % 3 {
        0 => {
          let offset_tick = 1 + lcg_next(&mut state) % (4 * span);
          let deadline_tick = wheel.elapsed_tick().saturating_add(offset_tick);
          let node = Box::pin(TimerNode::new(deadline_tick.saturating_mul(NS_PER_TICK)));
          assert!(arm_node(&mut wheel, raw_node(&node)));
          node_li.push(node);
        }
        1 => {
          if node_li.is_empty() {
            continue;
          }
          let idx = (lcg_next(&mut state) as usize) % node_li.len();
          disarm_node(&mut wheel, raw_node(&node_li[idx]));
        }
        _ => {
          let delta_tick = 1 + lcg_next(&mut state) % span;
          let now_ns = wheel
            .now_ns()
            .saturating_add(delta_tick.saturating_mul(NS_PER_TICK));
          advance(&mut wheel, now_ns);
        }
      }
      assert!(wheel.next_deadline_ns().is_some() == !wheel.is_empty());
    }
    for node in &node_li {
      disarm_node(&mut wheel, raw_node(node));
    }
    assert!(wheel.is_empty());
    assert!(wheel.next_deadline_ns().is_none());
  }
}

#[test]
fn sub_ms_exact_precision() {
  let mut wheel = TimerWheel::new(0);
  let n1 = Box::pin(TimerNode::new(150_000));
  let n2 = Box::pin(TimerNode::new(350_000));
  let n3 = Box::pin(TimerNode::new(1_500_000));

  assert!(arm_node(&mut wheel, raw_node(&n1)));
  assert!(arm_node(&mut wheel, raw_node(&n2)));
  assert!(arm_node(&mut wheel, raw_node(&n3)));
  assert_eq!(wheel.next_deadline_ns(), Some(150_000));

  assert_eq!(advance(&mut wheel, 149_999), 0);
  assert!(!n1.is_fired());
  assert_eq!(wheel.next_deadline_ns(), Some(150_000));

  assert_eq!(advance(&mut wheel, 150_000), 1);
  assert!(n1.is_fired());
  assert_eq!(wheel.next_deadline_ns(), Some(350_000));

  disarm_node(&mut wheel, raw_node(&n2));
  assert_eq!(wheel.next_deadline_ns(), Some(1_000_000));

  assert_eq!(advance(&mut wheel, 1_000_000), 0);
  assert!(!n3.is_fired());
  assert_eq!(wheel.next_deadline_ns(), Some(1_500_000));

  assert_eq!(advance(&mut wheel, 1_500_000), 1);
  assert!(n3.is_fired());
  assert!(wheel.is_empty());
  assert_eq!(wheel.next_deadline_ns(), None);
}

#[test]
fn batch_cascade_crosses_every_level() {
  let span = wheel_span();
  let mut wheel = TimerWheel::new(0);
  let tick_li = [1u64, 64, 4096, span - 1];
  let node_li: Vec<_> = tick_li
    .iter()
    .map(|&tick| Box::pin(TimerNode::new(tick * NS_PER_TICK)))
    .collect();
  for node in &node_li {
    assert!(arm_node(&mut wheel, raw_node(node)));
  }

  assert_eq!(advance(&mut wheel, 64 * NS_PER_TICK), 2);
  assert!(node_li[0].is_fired());
  assert!(node_li[1].is_fired());
  assert!(!node_li[2].is_fired());
  assert!(!node_li[3].is_fired());

  let fired = advance(&mut wheel, (span - 1) * NS_PER_TICK);
  assert_eq!(fired, 2);
  assert!(node_li[2].is_fired());
  assert!(node_li[3].is_fired());
  assert!(wheel.is_empty());
  assert_eq!(wheel.next_deadline_ns(), None);
}

#[test]
fn thousand_timer_on_one_tick_fire_once() {
  let mut wheel = TimerWheel::new(0);
  let deadline_tick = 100u64;
  let node_li: Vec<_> = (0..SAME_TICK_CNT)
    .map(|_| Box::pin(TimerNode::new(deadline_tick * NS_PER_TICK)))
    .collect();
  for node in &node_li {
    assert!(arm_node(&mut wheel, raw_node(node)));
  }
  assert!(wheel.next_deadline_ns().is_some());

  assert_eq!(advance(&mut wheel, (deadline_tick - 1) * NS_PER_TICK), 0);
  assert!(node_li.iter().all(|node| !node.is_fired()));

  assert_eq!(
    advance(&mut wheel, deadline_tick * NS_PER_TICK),
    SAME_TICK_CNT
  );
  assert!(node_li.iter().all(|node| node.is_fired()));
  assert!(wheel.is_empty());
  assert_eq!(advance(&mut wheel, deadline_tick * NS_PER_TICK), 0);
}

#[test]
fn configurable_tick_preserves_layout_and_rounds_up() {
  let wheel = TimerWheel::with_tick_ns(0, NonZeroU64::new(250_000).unwrap());
  assert_eq!(wheel.tick_ns(), 250_000);
  assert_eq!(wheel.span_ns(), wheel_span() * 250_000);
  assert_eq!(
    TimerWheel::with_tick_ns(0, NS_PER_TICK_NZ).tick_ns(),
    NS_PER_TICK
  );
  drop(wheel);

  let mut wheel = TimerWheel::with_tick_ns(0, NonZeroU64::new(250_000).unwrap());
  let short = Box::pin(TimerNode::new(50_000));
  assert!(arm_node(&mut wheel, raw_node(&short)));
  assert_eq!(wheel.next_deadline_ns(), Some(50_000));
  assert_eq!(advance(&mut wheel, 49_999), 0);
  assert_eq!(advance(&mut wheel, 50_000), 1);
  assert!(short.is_fired());

  let long = Box::pin(TimerNode::new(310_000));
  assert!(arm_node(&mut wheel, raw_node(&long)));
  assert_eq!(advance(&mut wheel, 309_999), 0);
  assert!(!long.is_fired());
  assert_eq!(advance(&mut wheel, 310_000), 1);
  assert!(long.is_fired());
  assert!(wheel.is_empty());
}
