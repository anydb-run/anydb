//! Lazy SPSC matrix, intrusive MPSC inbox and sleep-edge wake gate.
#![expect(
  clippy::undocumented_unsafe_blocks,
  reason = "the tests drive one matrix from a single thread"
)]

use core::sync::atomic::{AtomicUsize, Ordering};
use std::{sync::Arc, thread};

use hio_exec::{CORE_NOTIFIED, CORE_RUNNING, CORE_SLEEPING, CoreState};
use hio_mesh::{CoreWakeGate, MeshError, MeshSpscMatrix, MpscInbox, WakeMatrix};
use hio_trait::{CoreId, ErrorKind, IoError, IoResult, RemoteWake};

/// Counts drops of values left unpopped in an inbox.
struct DropSpy(Arc<AtomicUsize>);

impl Drop for DropSpy {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::AcqRel);
  }
}

/// Remote wake handle that only counts invocations.
#[derive(Clone)]
struct CountWake {
  wake_cnt: Arc<AtomicUsize>,
}

impl RemoteWake for CountWake {
  fn wake(&self) -> IoResult<()> {
    self.wake_cnt.fetch_add(1, Ordering::AcqRel);
    Ok(())
  }

  fn wake_from_core(&self, _from: CoreId) -> IoResult<()> {
    self.wake()
  }
}

#[test]
fn spsc_matrix_allocates_only_active_pair() {
  const CORE_CNT: usize = 8;
  const RING_CAP: usize = 64;
  let mesh = MeshSpscMatrix::<u32>::new(CORE_CNT, RING_CAP).expect("matrix");
  assert_eq!(mesh.core_cnt(), CORE_CNT);
  assert_eq!(mesh.ring_cap(), RING_CAP);
  assert_eq!(mesh.allocated_cnt(), 0);
  for from in 0..CORE_CNT {
    for to in 0..CORE_CNT {
      assert!(!mesh.is_allocated(from, to).expect("probe"));
    }
  }

  let active_li = [(0usize, 1usize), (1, 2), (7, 0), (3, 5)];
  for &(from, to) in &active_li {
    unsafe { mesh.try_push(from, to, 11) }.expect("push");
  }
  assert_eq!(mesh.allocated_cnt(), active_li.len());
  assert!(mesh.has_pending(1).expect("pending to 1"));
  assert!(!mesh.has_pending(6).expect("idle to 6"));
  assert!(mesh.has_pending(CORE_CNT).is_err());
  for core in 0..CORE_CNT {
    assert!(!mesh.is_allocated(core, core).expect("diagonal"));
  }
  for &(from, to) in &active_li {
    assert!(mesh.is_allocated(from, to).expect("active"));
    assert_eq!(unsafe { mesh.try_pop(from, to) }.expect("pop"), Some(11));
  }
  assert!(!mesh.has_pending(1).expect("drained to 1"));
  // Popping frees the elements but keeps the slot array for reuse.
  for &(from, to) in &active_li {
    assert!(mesh.is_allocated(from, to).expect("retained"));
  }
}

#[test]
fn spsc_matrix_reports_full_and_invalid_core() {
  let mesh = MeshSpscMatrix::<u32>::new(2, 4).expect("matrix");
  for val in 0..4 {
    unsafe { mesh.try_push(0, 1, val) }.expect("push");
  }
  assert_eq!(
    unsafe { mesh.try_push(0, 1, 9) }.expect_err("full"),
    (9, MeshError::QueueFull { core: 1 })
  );
  assert_eq!(
    unsafe { mesh.try_push(2, 0, 8) }.expect_err("bad from"),
    (
      8,
      MeshError::InvalidCore {
        core: 2,
        core_cnt: 2
      }
    )
  );
  assert_eq!(
    unsafe { mesh.try_pop(0, 2) }.expect_err("bad to"),
    MeshError::InvalidCore {
      core: 2,
      core_cnt: 2
    }
  );
  assert!(mesh.is_allocated(0, 2).is_err());

  assert!(matches!(
    MeshSpscMatrix::<u8>::new(0, 8),
    Err(MeshError::ZeroCore)
  ));
  assert!(matches!(
    MeshSpscMatrix::<u8>::new(8, 0),
    Err(MeshError::ZeroRingCap)
  ));
}

#[test]
fn spsc_matrix_rejects_grid_limit() {
  // A count past `u16::MAX` cannot index a `CoreId` slot, so the constructor
  // rejects it up front; the grid bound also answers before the `core_cnt²`
  // header math could wrap a 64-bit `usize`.
  assert_eq!(
    MeshSpscMatrix::<u8>::new(usize::MAX, 4).err(),
    Some(MeshError::CoreLimit {
      core_cnt: usize::MAX
    })
  );
}

#[test]
fn spsc_matrix_batch_and_drain_to() {
  let mesh = MeshSpscMatrix::<u32>::new(4, 16).expect("matrix");
  let sender_li = [0usize, 1, 3];
  for &from in &sender_li {
    let mut src = vec![(from as u32) * 10, (from as u32) * 10 + 1];
    assert_eq!(
      unsafe { mesh.push_batch(from, 2, &mut src) }.expect("batch"),
      2
    );
    assert!(src.is_empty());
  }
  assert_eq!(mesh.allocated_cnt(), sender_li.len());

  let mut out = Vec::new();
  assert_eq!(
    unsafe { mesh.drain_to(2, &mut out, 3) }.expect("drain head"),
    3
  );
  assert_eq!(out, [0, 1, 10]);

  out.clear();
  assert_eq!(
    unsafe { mesh.drain_to(2, &mut out, 100) }.expect("drain tail"),
    3
  );
  assert_eq!(out, [30, 31, 11]);
  assert_eq!(
    unsafe { mesh.drain_to(2, &mut out, 100) }.expect("drain empty"),
    0
  );
  assert!(unsafe { mesh.try_pop(0, 2) }.expect("pop empty").is_none());

  let mut one = Vec::new();
  unsafe { mesh.try_push(1, 0, 5) }.expect("push back");
  assert_eq!(
    unsafe { mesh.pop_batch(1, 0, &mut one, 1) }.expect("pop batch"),
    1
  );
  assert_eq!(one, [5]);
  assert!(matches!(
    unsafe { mesh.drain_to(9, &mut out, 1) },
    Err(MeshError::InvalidCore { core: 9, .. })
  ));
}

#[test]
fn spsc_matrix_split_endpoint_transfer() {
  const CORE_CNT: usize = 3;
  let msg_cnt = if cfg!(miri) { 8 } else { 500 };
  let mut mesh = MeshSpscMatrix::<usize>::new(CORE_CNT, msg_cnt).expect("matrix");
  let endpoint_li = mesh.split();
  assert_eq!(endpoint_li.len(), CORE_CNT);
  let mut endpoint_iter = endpoint_li.into_iter();
  let ep0 = endpoint_iter.next().expect("core 0");
  let ep1 = endpoint_iter.next().expect("core 1");
  let ep2 = endpoint_iter.next().expect("core 2");
  drop(endpoint_iter);
  assert_eq!(ep0.core(), 0);
  assert_eq!(ep1.core(), 1);

  thread::scope(|scope| {
    scope.spawn(move || {
      for val in 0..msg_cnt {
        ep0.try_push(1, val).expect("push 0->1");
      }
    });
    scope.spawn(move || {
      let mut got = 0;
      while got < msg_cnt {
        if let Some(val) = ep1.try_pop(0).expect("pop 1<-0") {
          assert_eq!(val, got);
          got += 1;
        } else {
          thread::yield_now();
        }
      }
      for val in 0..msg_cnt {
        ep1.try_push(2, val).expect("push 1->2");
      }
    });
    scope.spawn(move || {
      let mut got = 0;
      while got < msg_cnt {
        if let Some(val) = ep2.try_pop(1).expect("pop 2<-1") {
          assert_eq!(val, got);
          got += 1;
        } else {
          thread::yield_now();
        }
      }
    });
  });

  assert_eq!(mesh.allocated_cnt(), 2);
  assert!(!mesh.is_allocated(0, 0).expect("diagonal"));
  assert!(!mesh.is_allocated(2, 0).expect("idle"));
}

#[test]
fn spsc_endpoint_batch_drain_across_threads() {
  const CORE_CNT: usize = 3;
  let batch = if cfg!(miri) { 4 } else { 32 };
  let round_cnt = if cfg!(miri) { 4 } else { 200 };
  let total = batch * round_cnt;
  let spin_max = if cfg!(miri) { 1_000_000 } else { 100_000_000 };
  let mut mesh = MeshSpscMatrix::<u32>::new(CORE_CNT, batch * 2).expect("matrix");
  let mut endpoint_iter = mesh.split().into_iter();
  let ep0 = endpoint_iter.next().expect("core 0");
  let ep1 = endpoint_iter.next().expect("core 1");
  let ep2 = endpoint_iter.next().expect("core 2");
  drop(endpoint_iter);

  thread::scope(|scope| {
    scope.spawn(move || {
      for round in 0..round_cnt {
        let base = (round * batch) as u32;
        let mut src_li: Vec<u32> = (0..batch).map(|idx| base + idx as u32).collect();
        while !src_li.is_empty() {
          ep0.push_batch(1, &mut src_li).expect("push batch");
          if !src_li.is_empty() {
            thread::yield_now();
          }
        }
      }
    });

    scope.spawn(move || {
      // Wait through `has_pending` so the non-destructive probe is covered on a
      // column that really receives traffic.
      let mut spin = 0usize;
      while !ep1.has_pending().expect("pending probe") {
        spin += 1;
        assert!(spin < spin_max, "producer never queued a batch");
        thread::yield_now();
      }

      let mut out_li: Vec<u32> = Vec::with_capacity(batch * 2);
      let mut got = 0usize;
      let mut idle = 0usize;
      let mut use_drain = false;
      while got < total {
        out_li.clear();
        let took = if use_drain {
          ep1.drain(&mut out_li, batch).expect("drain")
        } else {
          ep1.pop_batch(0, &mut out_li, batch).expect("pop batch")
        };
        use_drain = !use_drain;
        for (idx, &val) in out_li.iter().enumerate() {
          assert_eq!(val as usize, got + idx, "out-of-order element");
        }
        got += took;
        if took == 0 {
          idle += 1;
          assert!(idle < spin_max, "consumer stalled at {got} of {total}");
          thread::yield_now();
        } else {
          idle = 0;
        }
      }
    });
  });

  // Probes on an idle core must not allocate any peer slot.
  assert!(!ep2.has_pending().expect("pending probe"));
  assert!(ep2.try_pop(0).expect("peer pop probe").is_none());
  assert!(ep2.try_pop(CORE_CNT - 1).expect("self pop probe").is_none());
  let mut out_li = Vec::new();
  assert_eq!(ep2.drain(&mut out_li, 8).expect("drain probe"), 0);
  assert!(out_li.is_empty());

  assert_eq!(mesh.allocated_cnt(), 1);
  assert!(mesh.is_allocated(0, 1).expect("active pair"));
  for from in 0..CORE_CNT {
    for to in 0..CORE_CNT {
      if (from, to) != (0, 1) {
        assert!(
          !mesh.is_allocated(from, to).expect("idle pair"),
          "idle pair ({from}, {to}) allocated a slot array"
        );
      }
    }
  }
}

#[test]
fn mpsc_inbox_multi_producer_drain() {
  let inbox = MpscInbox::<usize>::new();
  let prod_cnt = if cfg!(miri) { 2 } else { 4 };
  let per_prod = if cfg!(miri) { 16 } else { 2_000 };
  let total = prod_cnt * per_prod;

  thread::scope(|scope| {
    for prod in 0..prod_cnt {
      let push = inbox.producer();
      scope.spawn(move || {
        for idx in 0..per_prod {
          push.push(prod * per_prod + idx);
        }
      });
    }

    let mut got = 0;
    let mut sum = 0usize;
    let mut idle = 0usize;
    let idle_max = if cfg!(miri) { 100_000 } else { 10_000_000 };
    while got < total {
      let batch = inbox.drain_batch(total - got, |val| {
        sum += val;
        got += 1;
      });
      if batch == 0 {
        idle += 1;
        assert!(idle < idle_max, "consumer stalled at {got} of {total}");
        thread::yield_now();
      } else {
        idle = 0;
      }
    }
    assert_eq!(sum, (0..total).sum::<usize>());
  });
  assert!(!inbox.has_pending());
}

#[test]
fn mpsc_inbox_drop_releases_queued_value() {
  let drop_cnt = Arc::new(AtomicUsize::new(0));
  let inbox = MpscInbox::new();
  assert!(inbox.try_pop().is_none());
  for _ in 0..3 {
    inbox.push(DropSpy(Arc::clone(&drop_cnt)));
  }
  assert!(inbox.has_pending());
  assert_eq!(inbox.drain_batch(1, drop), 1);
  assert_eq!(drop_cnt.load(Ordering::Acquire), 1);
  drop(inbox);
  assert_eq!(drop_cnt.load(Ordering::Acquire), 3);
}

#[test]
fn mpsc_inbox_trim_spare_keeps_queue_usable() {
  let inbox = MpscInbox::<usize>::new();
  // Crossing a 64-slot block hands the drained block to the two-slot spare pool.
  for val in 0..200 {
    inbox.push(val);
  }
  assert_eq!(inbox.drain_batch(usize::MAX, drop), 200);
  assert!(!inbox.has_pending());
  assert!(inbox.trim_spare() <= 2);
  // A trimmed inbox still accepts values and serves them in order.
  inbox.push(7);
  assert!(inbox.has_pending());
  assert_eq!(inbox.try_pop(), Some(7));
  assert!(!inbox.has_pending());
}

#[test]
fn core_wake_gate_sleep_edge() {
  let wake_cnt = Arc::new(AtomicUsize::new(0));
  let gate = CoreWakeGate::new(CountWake {
    wake_cnt: Arc::clone(&wake_cnt),
  });

  assert_eq!(gate.state(), CORE_RUNNING);
  // Pending work cancels the sleep without a wake.
  assert!(!gate.prepare_sleep(|| true));
  assert_eq!(gate.state(), CORE_RUNNING);
  assert_eq!(wake_cnt.load(Ordering::Acquire), 0);

  // A running consumer stays in user space.
  gate.notify_from(CoreId(1)).expect("notify running");
  assert_eq!(wake_cnt.load(Ordering::Acquire), 0);

  // Exactly one notification claims the sleep edge.
  assert!(gate.prepare_sleep(|| false));
  assert_eq!(gate.state(), CORE_SLEEPING);
  gate.notify_from(CoreId(2)).expect("notify sleeping");
  assert_eq!(gate.state(), CORE_NOTIFIED);
  assert_eq!(wake_cnt.load(Ordering::Acquire), 1);
  gate.notify_from(CoreId(3)).expect("notify twice");
  gate.notify().expect("notify external");
  assert_eq!(wake_cnt.load(Ordering::Acquire), 1);

  gate.finish_sleep();
  assert_eq!(gate.state(), CORE_RUNNING);

  // A notification racing into the recheck also cancels the sleep.
  assert!(!gate.prepare_sleep(|| {
    gate.notify_from(CoreId(4)).expect("race notify");
    false
  }));
  assert_eq!(gate.state(), CORE_RUNNING);
  assert_eq!(wake_cnt.load(Ordering::Acquire), 2);
}

#[test]
fn core_wake_gate_shares_core_state() {
  let wake_cnt = Arc::new(AtomicUsize::new(0));
  let state = CoreState::new();
  let gate = CoreWakeGate::new_with_state(
    CountWake {
      wake_cnt: Arc::clone(&wake_cnt),
    },
    state.clone(),
  );

  assert!(gate.prepare_sleep(|| false));
  assert_eq!(state.load(), CORE_SLEEPING);
  gate.notify_from(CoreId(1)).expect("notify");
  assert_eq!(state.load(), CORE_NOTIFIED);
  assert_eq!(wake_cnt.load(Ordering::Acquire), 1);
  gate.finish_sleep();
  assert_eq!(state.load(), CORE_RUNNING);

  let wake_b = Arc::new(AtomicUsize::new(0));
  let matrix = WakeMatrix::new_with_state(vec![
    (
      CountWake {
        wake_cnt: Arc::clone(&wake_cnt),
      },
      CoreState::new(),
    ),
    (
      CountWake {
        wake_cnt: Arc::clone(&wake_b),
      },
      CoreState::new(),
    ),
  ])
  .expect("matrix");
  assert_eq!(matrix.core_cnt(), 2);
  assert!(matrix.prepare_sleep(1, || false).expect("prepare"));
  matrix
    .gate(1)
    .expect("gate")
    .notify_from(CoreId(0))
    .expect("notify");
  assert_eq!(wake_b.load(Ordering::Acquire), 1);
}

#[test]
fn wake_matrix_index_and_edge() {
  let wake_a = Arc::new(AtomicUsize::new(0));
  let wake_b = Arc::new(AtomicUsize::new(0));
  let remote_li = vec![
    CountWake {
      wake_cnt: Arc::clone(&wake_a),
    },
    CountWake {
      wake_cnt: Arc::clone(&wake_b),
    },
  ];
  let matrix = WakeMatrix::new(remote_li).expect("matrix");
  assert_eq!(matrix.core_cnt(), 2);
  assert_eq!(matrix.state(0).expect("state"), CORE_RUNNING);
  assert!(matches!(
    matrix.gate(2),
    Err(MeshError::InvalidCore { core: 2, .. })
  ));
  assert!(matrix.gate_id(CoreId(9)).is_err());
  assert!(matches!(
    matrix.prepare_sleep(2, || false),
    Err(MeshError::InvalidCore { .. })
  ));

  assert!(matrix.prepare_sleep(1, || false).expect("prepare"));
  assert_eq!(matrix.state(1).expect("state"), CORE_SLEEPING);
  matrix
    .gate_id(CoreId(1))
    .expect("gate")
    .notify_from(CoreId(0))
    .expect("notify");
  assert_eq!(wake_b.load(Ordering::Acquire), 1);
  matrix.finish_sleep(1).expect("finish");
  assert_eq!(matrix.state(1).expect("state"), CORE_RUNNING);
  assert_eq!(wake_a.load(Ordering::Acquire), 0);

  assert!(matches!(
    WakeMatrix::<CountWake>::new(Vec::new()),
    Err(MeshError::ZeroCore)
  ));
}

#[test]
fn core_wake_gate_never_loses_wakeup() {
  let wake_cnt = Arc::new(AtomicUsize::new(0));
  let gate = CoreWakeGate::new(CountWake {
    wake_cnt: Arc::clone(&wake_cnt),
  });
  // A monotonic round counter cannot collapse producer rounds the way a
  // boolean handshake can, so a consumer that slept for round `idx` is woken by
  // any later round the producer publishes.
  let round = AtomicUsize::new(0);
  let round_cnt = if cfg!(miri) { 64 } else { 50_000 };
  let spin_max = 100_000u32;

  let mut prepare_cnt = 0usize;
  thread::scope(|scope| {
    scope.spawn(|| {
      for idx in 0..round_cnt {
        round.store(idx + 1, Ordering::Release);
        gate.notify_from(CoreId(0)).expect("notify");
      }
    });

    for idx in 0..round_cnt {
      prepare_cnt += 1;
      if gate.prepare_sleep(|| round.load(Ordering::Acquire) > idx) {
        let mut spin = 0u32;
        while gate.state() != CORE_NOTIFIED {
          spin += 1;
          assert!(
            spin < spin_max,
            "lost wakeup: state stayed {}",
            gate.state()
          );
          thread::yield_now();
        }
        gate.finish_sleep();
      }
    }
  });
  // A producer can only claim the sleep edge that one `prepare_sleep` armed
  // (a racing claim is still inside the same call), so wakes cannot outnumber
  // the arms that happened.
  assert!(wake_cnt.load(Ordering::Acquire) <= prepare_cnt);
}

/// A failed backend wake hands the edge back, so the next producer wakes the
/// target instead of reading a claim that was never delivered.
///
/// A plain rollback that published the edge as notified would leave the second
/// producer skipping its own wake while the core stays parked.
#[test]
fn failed_wake_is_retried_by_the_next_producer() {
  /// Wake handle whose calls fail while `fail_cnt` is non-zero.
  #[derive(Clone)]
  struct FlakyWake {
    fail_cnt: Arc<AtomicUsize>,
    call_cnt: Arc<AtomicUsize>,
  }

  impl RemoteWake for FlakyWake {
    fn wake(&self) -> IoResult<()> {
      self.call_cnt.fetch_add(1, Ordering::AcqRel);
      if self.fail_cnt.load(Ordering::Acquire) > 0 {
        self.fail_cnt.fetch_sub(1, Ordering::AcqRel);
        return Err(IoError::new(ErrorKind::Other));
      }
      Ok(())
    }

    fn wake_from_core(&self, _from: CoreId) -> IoResult<()> {
      self.wake()
    }
  }

  let fail_cnt = Arc::new(AtomicUsize::new(1));
  let call_cnt = Arc::new(AtomicUsize::new(0));
  let gate = CoreWakeGate::new(FlakyWake {
    fail_cnt: Arc::clone(&fail_cnt),
    call_cnt: Arc::clone(&call_cnt),
  });
  assert!(gate.prepare_sleep(|| false), "the gate may park");
  assert_eq!(gate.state(), CORE_SLEEPING);
  assert!(
    gate.notify().is_err(),
    "the failed backend wake reaches the producer"
  );
  assert_eq!(
    gate.state(),
    CORE_SLEEPING,
    "a failed wake must leave the edge claimable instead of notified"
  );
  // The next producer claims the edge and retries the wake.
  gate
    .notify_from(CoreId(1))
    .expect("the next producer retries the wake");
  assert_eq!(call_cnt.load(Ordering::Acquire), 2);
  assert_eq!(gate.state(), CORE_NOTIFIED);
  // With the wake delivered, another notification stays in user space.
  gate.notify().expect("already notified");
  assert_eq!(call_cnt.load(Ordering::Acquire), 2);
  gate.finish_sleep();
  assert_eq!(gate.state(), CORE_RUNNING);
}
