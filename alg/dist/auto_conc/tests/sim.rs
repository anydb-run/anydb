//! Integration and discrete-event simulation tests for `auto_conc`.

mod common;

use std::{cell::RefCell, future::Future, num::NonZeroU16, rc::Rc, time::Duration};

use aok::{OK, Void};
use auto_conc::{Acquire, Cfg, Hub, Outcome, Phase, Prio, SlotSet};
use hio_exec::{sleep, spawn_local, timeout};

fn run_async<F: Future<Output = Void>>(fut: F) -> Void {
  common::block_on(Box::pin(fut))?
}

#[ctor::ctor(unsafe)]
fn _log_init() {
  log_init::init();
}

fn fast_cfg(max_conc: u16) -> Cfg {
  Cfg {
    max_conc: NonZeroU16::new(max_conc).unwrap(),
    probe_step: Duration::from_millis(45),
    base_cool: Duration::from_millis(40),
    max_cool: Duration::from_millis(400),
    pace_gap: Duration::from_millis(1),
  }
}

#[test]
fn waits_for_first_byte_before_expanding_fast_start() -> Void {
  run_async(async {
    let hub = Rc::new(Hub::with_cfg(1, fast_cfg(64)));
    let avoid = SlotSet::new(1);

    // First acquire succeeds immediately with cwnd = 1
    let mut lease1 = match hub.acquire(Prio::New, &avoid).await {
      Acquire::Lease(l) => l,
      other => panic!("unexpected: {other:?}"),
    };
    assert_eq!(hub.slot_snap(0).unwrap().cwnd, 1);
    assert_eq!(hub.snap().in_flight, 1);

    // Second and third requests wait until prior in-flight requests actually receive first data
    let hub2 = hub.clone();
    let t2 = spawn_local(async move {
      let mut l = match hub2.acquire(Prio::New, &SlotSet::new(1)).await {
        Acquire::Lease(l) => l,
        other => panic!("unexpected: {other:?}"),
      };
      sleep(Duration::from_millis(60)).await;
      l.on_first_byte(Duration::from_millis(60));
      sleep(Duration::from_millis(80)).await;
      l.settle(Outcome::Ok { tok: 10 });
    });

    let hub3 = hub.clone();
    let t3 = spawn_local(async move {
      let mut l = match hub3.acquire(Prio::New, &SlotSet::new(1)).await {
        Acquire::Lease(l) => l,
        other => panic!("unexpected: {other:?}"),
      };
      l.on_first_byte(Duration::from_millis(10));
      sleep(Duration::from_millis(80)).await;
      l.settle(Outcome::Ok { tok: 10 });
    });

    // Waiting > 3x probe_step WITHOUT first data must keep cwnd = 1 and block t2/t3
    sleep(Duration::from_millis(150)).await;
    assert_eq!(hub.slot_snap(0).unwrap().cwnd, 1);
    assert_eq!(hub.snap().peak, 1);
    assert_eq!(hub.snap().queued, 2);

    // Once lease1 receives data, cwnd opens to 2 and dispatches t2 while t3 stays queued until t2 receives data
    lease1.on_first_byte(Duration::from_millis(150));
    sleep(Duration::from_millis(20)).await;
    assert_eq!(hub.slot_snap(0).unwrap().cwnd, 2);
    assert_eq!(hub.snap().in_flight, 2);
    assert_eq!(hub.snap().queued, 1);

    // Wait for t2 to emit first data (60ms + probe_step 45ms): cwnd expands to 3 and dispatches t3
    sleep(Duration::from_millis(100)).await;
    assert!(
      hub.slot_snap(0).unwrap().cwnd >= 3,
      "cwnd={}",
      hub.slot_snap(0).unwrap().cwnd
    );
    assert!(hub.snap().peak >= 3, "peak={}", hub.snap().peak);

    lease1.settle(Outcome::Ok { tok: 10 });
    let _ = t2.await;
    let _ = t3.await;
    assert_eq!(hub.snap().tok, 30);
    OK
  })
}

#[test]
fn zero_probe_step_expands_immediately_on_first_byte() -> Void {
  run_async(async {
    let mut cfg = fast_cfg(16);
    cfg.probe_step = Duration::ZERO;
    cfg.pace_gap = Duration::ZERO;
    let hub = Rc::new(Hub::with_cfg(1, cfg));

    let mut l1 = match hub.acquire(Prio::New, &SlotSet::new(1)).await {
      Acquire::Lease(l) => l,
      other => panic!("unexpected: {other:?}"),
    };
    let hub2 = hub.clone();
    let t2 = spawn_local(async move {
      let l = match hub2.acquire(Prio::New, &SlotSet::new(1)).await {
        Acquire::Lease(l) => l,
        other => panic!("unexpected: {other:?}"),
      };
      l.settle(Outcome::Ok { tok: 1 });
    });

    // Yield first: t2 enters queue and remains blocked because l1 has no data yet
    sleep(Duration::from_millis(30)).await;
    assert_eq!(hub.slot_snap(0).unwrap().cwnd, 1);
    assert_eq!(hub.snap().queued, 1);

    // With probe_step = ZERO, on_first_byte immediately opens cwnd to 2 and wakes t2
    l1.on_first_byte(Duration::from_millis(30));
    assert_eq!(hub.slot_snap(0).unwrap().cwnd, 2);
    t2.await.unwrap();
    l1.settle(Outcome::Ok { tok: 1 });
    OK
  })
}

#[test]
fn per_slot_isolation_and_dead_failover() -> Void {
  run_async(async {
    // Two slots: slot 0 is 401 Dead, slot 1 remains healthy and keeps probing
    let hub = Hub::with_cfg(2, fast_cfg(16));
    let mut avoid = SlotSet::new(2);

    let l0 = match hub.acquire(Prio::New, &avoid).await {
      Acquire::Lease(l) => l,
      other => panic!("unexpected: {other:?}"),
    };
    let dead_slot = l0.slot();
    l0.settle(Outcome::Dead { code: 401 });
    assert_eq!(hub.slot_snap(dead_slot).unwrap().phase, Phase::Dead);
    assert_eq!(hub.snap().alive_cnt, 1);

    // Even without adding to avoid, dead slot is skipped and only alive slot is chosen
    let mut l1 = match hub.acquire(Prio::New, &avoid).await {
      Acquire::Lease(l) => l,
      other => panic!("unexpected: {other:?}"),
    };
    let alive_slot = l1.slot();
    assert_ne!(alive_slot, dead_slot);
    l1.on_first_byte(Duration::from_millis(20));
    l1.settle(Outcome::Ok { tok: 42 });

    // Adding the only alive slot to avoid yields Exhausted
    avoid.set(alive_slot);
    assert!(matches!(
      hub.acquire(Prio::Retry, &avoid).await,
      Acquire::Exhausted
    ));

    // Killing the last slot yields AllDead
    let l_last = match hub.acquire(Prio::New, &SlotSet::new(2)).await {
      Acquire::Lease(l) => l,
      other => panic!("unexpected: {other:?}"),
    };
    l_last.settle(Outcome::Dead { code: 401 });
    assert!(matches!(
      hub.acquire(Prio::New, &SlotSet::new(2)).await,
      Acquire::AllDead
    ));
    OK
  })
}

#[test]
fn in_stream_anchor_and_epoch_dedup_on_429() -> Void {
  run_async(async {
    let hub = Rc::new(Hub::with_cfg(1, fast_cfg(64)));

    // Ramp up cwnd by confirming the first 4 requests via on_first_byte (plus 1 unconfirmed),
    // then hold cwnd >= 6 by letting queued waiters wait for the probe step after data arrives
    let mut holder_li = Vec::new();
    for i in 0..6 {
      let mut l = match hub.acquire(Prio::New, &SlotSet::new(1)).await {
        Acquire::Lease(l) => l,
        other => panic!("unexpected: {other:?}"),
      };
      if i < 5 {
        // Simulate fast-start data arrival to unlock next probe step
        l.on_first_byte(Duration::from_millis(10));
        sleep(Duration::from_millis(50)).await;
      }
      holder_li.push(l);
    }
    assert!(hub.slot_snap(0).unwrap().cwnd >= 6);
    // Settle 3 confirmed slots cleanly to leave 2 confirmed (`0`, `1`) plus 1 unconfirmed (`5`).
    for l in holder_li.drain(2..5) {
      l.settle(Outcome::Ok { tok: 5 });
    }
    assert_eq!(hub.slot_snap(0).unwrap().in_stream, 2);

    // Settle one confirmed and the unconfirmed request as same-epoch 429:
    // anchor = min(cwnd >= 6, in_stream + 1 = 3) = 3, cut once -> cwnd in [2, 3].
    let drop_li: Vec<_> = holder_li.drain(1..).collect();
    for l in drop_li {
      l.settle(Outcome::Congest {
        severity: 1.0,
        retry_after: Some(Duration::from_millis(50)),
        tok: 0,
      });
    }
    let snap = hub.slot_snap(0).unwrap();
    // Multiple 429s from the same epoch deduplicate window cuts and do NOT collapse cwnd to 1
    assert_eq!(snap.phase, Phase::Cool);
    assert!(snap.cwnd >= 2 && snap.cwnd <= 3, "cwnd={}", snap.cwnd);

    // Finish the remaining in-stream request normally
    for l in holder_li {
      l.settle(Outcome::Ok { tok: 5 });
    }
    OK
  })
}

#[test]
fn priority_order_and_abort_zero_leak() -> Void {
  run_async(async {
    let hub = Rc::new(Hub::with_cfg(1, fast_cfg(1)));
    let order = Rc::new(RefCell::new(Vec::new()));

    // Occupy the single global slot (max_conc = 1)
    let holder = match hub.acquire(Prio::New, &SlotSet::new(1)).await {
      Acquire::Lease(l) => l,
      other => panic!("unexpected: {other:?}"),
    };

    let spawn_waiter = |label: &'static str, prio: Prio| {
      let hub = hub.clone();
      let order = order.clone();
      spawn_local(async move {
        let l = match hub.acquire(prio, &SlotSet::new(1)).await {
          Acquire::Lease(l) => l,
          other => panic!("unexpected: {other:?}"),
        };
        order.borrow_mut().push(label);
        l.settle(Outcome::Ok { tok: 1 });
      })
    };

    // Enqueue in reverse priority order: New -> Cont -> Retry, plus one timed-out New waiter
    let t_new = spawn_waiter("new", Prio::New);
    let hub_cancel = hub.clone();
    let t_cancel = spawn_local(async move {
      let _ = timeout(
        Duration::from_millis(5),
        hub_cancel.acquire(Prio::New, &SlotSet::new(1)),
      )
      .await;
    });
    let t_cont = spawn_waiter("cont", Prio::Cont);
    let t_retry = spawn_waiter("retry", Prio::Retry);

    let _ = t_cancel.await;

    holder.settle(Outcome::Ok { tok: 1 });
    let _ = t_retry.await;
    let _ = t_cont.await;
    let _ = t_new.await;

    assert_eq!(*order.borrow(), vec!["retry", "cont", "new"]);
    assert_eq!(hub.snap().in_flight, 0);
    assert_eq!(hub.snap().queued, 0);
    OK
  })
}

#[test]
fn global_cap_across_slots_and_lease_drop_zero_leak() -> Void {
  run_async(async {
    // 4 slots, each wants to expand, but global max_conc = 2 caps total in-flight
    let hub = Rc::new(Hub::with_cfg(4, fast_cfg(2)));
    let l1 = match hub.acquire(Prio::New, &SlotSet::new(4)).await {
      Acquire::Lease(l) => l,
      other => panic!("unexpected: {other:?}"),
    };
    let l2 = match hub.acquire(Prio::New, &SlotSet::new(4)).await {
      Acquire::Lease(l) => l,
      other => panic!("unexpected: {other:?}"),
    };
    assert_eq!(hub.snap().in_flight, 2);

    // Third waiter must block until one lease is dropped (testing Lease::drop cleanup too)
    let hub3 = hub.clone();
    let got3 = Rc::new(RefCell::new(false));
    let got3_c = got3.clone();
    let t3 = spawn_local(async move {
      let mut l3 = match hub3.acquire(Prio::New, &SlotSet::new(4)).await {
        Acquire::Lease(l) => l,
        other => panic!("unexpected: {other:?}"),
      };
      *got3_c.borrow_mut() = true;
      l3.on_first_byte(Duration::from_millis(5));
      drop(l3);
    });

    sleep(Duration::from_millis(20)).await;
    assert!(!*got3.borrow());
    assert_eq!(hub.snap().peak, 2);

    drop(l1);
    let _ = t3.await;
    assert!(*got3.borrow());
    drop(l2);

    let snap = hub.snap();
    assert_eq!(snap.in_flight, 0);
    assert_eq!(snap.in_stream, 0);
    assert_eq!(snap.peak, 2);
    OK
  })
}

#[test]
fn cooldown_then_recover_canary_promotes_to_cruise() -> Void {
  run_async(async {
    let hub = Rc::new(Hub::with_cfg(1, fast_cfg(16)));
    let l = match hub.acquire(Prio::New, &SlotSet::new(1)).await {
      Acquire::Lease(l) => l,
      other => panic!("unexpected: {other:?}"),
    };
    l.settle(Outcome::Congest {
      severity: 1.0,
      retry_after: Some(Duration::from_millis(45)),
      tok: 0,
    });
    assert_eq!(hub.slot_snap(0).unwrap().phase, Phase::Cool);

    // Next acquire waits out cooldown, then gets canary lease (Recover)
    let mut l2 = match hub.acquire(Prio::Retry, &SlotSet::new(1)).await {
      Acquire::Lease(l) => l,
      other => panic!("unexpected: {other:?}"),
    };
    assert_eq!(hub.slot_snap(0).unwrap().phase, Phase::Recover);

    // Once 200 header arrives, slot transitions Recover -> Cruise
    l2.on_first_byte(Duration::from_millis(12));
    assert_eq!(hub.slot_snap(0).unwrap().phase, Phase::Cruise);
    l2.settle(Outcome::Ok { tok: 7 });
    assert_eq!(hub.snap().tok, 7);
    OK
  })
}

#[test]
fn dead_slot_wakes_avoiding_waiter_as_exhausted() -> Void {
  run_async(async {
    // Two slots: slot A stays alive and idle, slot B is busy then dies with 401;
    // a waiter avoiding slot A must wake promptly and receive Exhausted rather than hanging.
    let hub = Rc::new(Hub::with_cfg(2, fast_cfg(16)));
    let l_first = match hub.acquire(Prio::New, &SlotSet::new(2)).await {
      Acquire::Lease(l) => l,
      other => panic!("unexpected: {other:?}"),
    };
    let busy_slot = l_first.slot();
    let mut avoid = SlotSet::new(2);
    avoid.set(1 - busy_slot);

    let hub_w = hub.clone();
    let waiter = spawn_local(async move {
      let res = timeout(
        Duration::from_millis(300),
        hub_w.acquire(Prio::Retry, &avoid),
      )
      .await
      .expect("waiter must wake immediately when its only eligible slot dies");
      assert!(matches!(res, Acquire::Exhausted), "got {res:?}");
    });

    // Yield once so the waiter enters wait_q before busy_slot settles as Dead
    sleep(Duration::from_millis(10)).await;
    l_first.settle(Outcome::Dead { code: 401 });
    waiter.await.unwrap();
    assert_eq!(hub.snap().alive_cnt, 1);
    assert_eq!(hub.snap().queued, 0);
    OK
  })
}

#[test]
fn fast_start_ignores_ttft_variance_until_first_error() -> Void {
  run_async(async {
    let hub = Rc::new(Hub::with_cfg(1, fast_cfg(64)));
    let avoid = SlotSet::new(1);

    let mut holder_li = Vec::new();
    let mut l0 = match hub.acquire(Prio::New, &avoid).await {
      Acquire::Lease(l) => l,
      other => panic!("unexpected: {other:?}"),
    };
    assert_eq!(hub.slot_snap(0).unwrap().phase, Phase::Fast);
    // Establish low TTFT baseline, then feed huge TTFT variance across ramped requests
    l0.on_first_byte(Duration::from_millis(10));
    holder_li.push(l0);

    for _ in 0..4 {
      let mut l = match hub.acquire(Prio::New, &avoid).await {
        Acquire::Lease(l) => l,
        other => panic!("unexpected: {other:?}"),
      };
      l.on_first_byte(Duration::from_millis(2500));
      holder_li.push(l);
    }

    let snap = hub.slot_snap(0).unwrap();
    assert_eq!(snap.phase, Phase::Fast);
    assert!(snap.cwnd >= 5, "expected Fast cwnd >= 5, got {}", snap.cwnd);
    let pre_err_cwnd = snap.cwnd;

    // Even a low-severity error (0.3) must immediately terminate Fast, shrink cwnd, and enter Cool
    holder_li.pop().unwrap().settle(Outcome::Congest {
      severity: 0.3,
      retry_after: Some(Duration::from_millis(25)),
      tok: 0,
    });
    let snap = hub.slot_snap(0).unwrap();
    assert_eq!(snap.phase, Phase::Cool);
    assert!(
      snap.cwnd < pre_err_cwnd,
      "cwnd={} pre={pre_err_cwnd}",
      snap.cwnd
    );

    for l in holder_li {
      l.settle(Outcome::Ok { tok: 1 });
    }
    let mut canary = match hub.acquire(Prio::Retry, &avoid).await {
      Acquire::Lease(l) => l,
      other => panic!("unexpected: {other:?}"),
    };
    assert_eq!(hub.slot_snap(0).unwrap().phase, Phase::Recover);
    canary.on_first_byte(Duration::from_millis(20));
    assert_eq!(hub.slot_snap(0).unwrap().phase, Phase::Cruise);
    canary.settle(Outcome::Ok { tok: 1 });
    OK
  })
}

#[test]
fn new_demand_rearms_timer_when_earlier_waiter_avoids_slot() -> Void {
  run_async(async {
    let hub = Rc::new(Hub::with_cfg(2, fast_cfg(16)));
    let l0 = match hub.acquire(Prio::New, &SlotSet::new(2)).await {
      Acquire::Lease(l) => l,
      other => panic!("unexpected: {other:?}"),
    };
    let slot_a = l0.slot();
    let slot_b = 1 - slot_a;

    // Move slot_b into saturated Cruise (no timer wakeups)
    let mut avoid_a = SlotSet::new(2);
    avoid_a.set(slot_a);
    let l_b0 = match hub.acquire(Prio::New, &avoid_a).await {
      Acquire::Lease(l) => l,
      other => panic!("unexpected: {other:?}"),
    };
    assert_eq!(l_b0.slot(), slot_b);
    l_b0.settle(Outcome::Congest {
      severity: 1.0,
      retry_after: Some(Duration::from_millis(10)),
      tok: 0,
    });
    let mut l_b = match hub.acquire(Prio::Retry, &avoid_a).await {
      Acquire::Lease(l) => l,
      other => panic!("unexpected: {other:?}"),
    };
    l_b.on_first_byte(Duration::from_millis(5));
    assert_eq!(hub.slot_snap(slot_b).unwrap().phase, Phase::Cruise);

    // Put slot_a into cooldown after slot_b is cruising
    l0.settle(Outcome::Congest {
      severity: 1.0,
      retry_after: Some(Duration::from_millis(45)),
      tok: 0,
    });

    // Waiter 1 avoids slot_a so its timer deadline is None
    let hub1 = hub.clone();
    let t1 = spawn_local(async move {
      let l = match hub1.acquire(Prio::New, &avoid_a).await {
        Acquire::Lease(l) => l,
        other => panic!("unexpected: {other:?}"),
      };
      l.settle(Outcome::Ok { tok: 1 });
    });
    sleep(Duration::from_millis(10)).await;

    // Waiter 2 can use slot_a; it must wake the timer owner so slot_a's cooldown fires promptly
    let l2 = timeout(
      Duration::from_millis(250),
      hub.acquire(Prio::New, &SlotSet::new(2)),
    )
    .await
    .expect("waiter 2 must rearm timer for newly demanded cooling slot");
    let l2 = match l2 {
      Acquire::Lease(l) => l,
      other => panic!("unexpected: {other:?}"),
    };
    assert_eq!(l2.slot(), slot_a);
    l2.settle(Outcome::Ok { tok: 1 });
    l_b.settle(Outcome::Ok { tok: 1 });
    t1.await.unwrap();
    OK
  })
}

#[test]
fn stale_epoch_tail_error_after_cruise_keeps_cruise() -> Void {
  run_async(async {
    let hub = Rc::new(Hub::with_cfg(1, fast_cfg(16)));
    let avoid = SlotSet::new(1);

    // Ramp cwnd to 4 with confirmed streams so backoff leaves cap >= 2 and canary can run while l_stale stays in-stream
    let mut holder_li = Vec::new();
    for i in 0..4 {
      let mut l = match hub.acquire(Prio::New, &avoid).await {
        Acquire::Lease(l) => l,
        other => panic!("unexpected: {other:?}"),
      };
      if i < 3 {
        l.on_first_byte(Duration::from_millis(5));
        sleep(Duration::from_millis(50)).await;
      }
      holder_li.push(l);
    }
    let l_wave = holder_li.pop().unwrap();
    let l_stale = holder_li.remove(0);

    l_wave.settle(Outcome::Congest {
      severity: 1.0,
      retry_after: Some(Duration::from_millis(30)),
      tok: 0,
    });
    for l in holder_li {
      l.settle(Outcome::Ok { tok: 1 });
    }
    let mut canary = match hub.acquire(Prio::Retry, &avoid).await {
      Acquire::Lease(l) => l,
      other => panic!("unexpected: {other:?}"),
    };
    canary.on_first_byte(Duration::from_millis(5));
    assert_eq!(hub.slot_snap(0).unwrap().phase, Phase::Cruise);
    canary.settle(Outcome::Ok { tok: 1 });

    // Stale epoch-0 error without Retry-After must not demote Cruise back to Cool/Recover
    l_stale.settle(Outcome::Congest {
      severity: 1.0,
      retry_after: None,
      tok: 0,
    });
    assert_eq!(hub.slot_snap(0).unwrap().phase, Phase::Cruise);
    OK
  })
}
