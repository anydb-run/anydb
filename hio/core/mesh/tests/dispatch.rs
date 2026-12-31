//! Socket dispatch: load accounting, selection policies, linear socket transfer
//! and steady-state wake behavior.

use core::{
  mem::{align_of, size_of},
  ptr::eq as ptr_eq,
  sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering},
};
#[cfg(not(miri))]
use std::time::Duration;
use std::{
  net::SocketAddr,
  sync::{Arc, Barrier, Condvar, Mutex},
  thread,
};

use hio_exec::CORE_SLEEPING;
use hio_mesh::{
  CoreLoadTable, CoreSelector, MeshError, OwnedConnGuard, SelectPolicy, SockCorePort,
  SockDispatchSplit, SockDispatcher, WakeMatrix,
};
use hio_queue::CachePad;
use hio_trait::{CoreId, IoResult, RemoteWake};

/// Linear unbound socket token: deliberately non-`Copy` to model ownership move.
struct MockUnboundSock {
  fd_id: usize,
}

/// Deterministic peer address derived from the socket's unique identifier.
fn addr_for(fd_id: usize) -> SocketAddr {
  SocketAddr::from(([127, 0, 0, 1], (fd_id % 60_000 + 1) as u16))
}

/// Remote wake handle that counts claimed sleep-edge notifications.
#[derive(Clone, Default)]
struct CountWake {
  wake_cnt: Arc<AtomicUsize>,
}

impl CountWake {
  /// Creates a handle together with the counter it increments.
  fn new() -> (Self, Arc<AtomicUsize>) {
    let wake_cnt = Arc::new(AtomicUsize::new(0));
    let wake = Self {
      wake_cnt: Arc::clone(&wake_cnt),
    };
    (wake, wake_cnt)
  }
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

/// Summary returned by one worker core in the acceptance test.
struct CoreReport {
  core: usize,
  fd_li: Vec<usize>,
  peak_total: u64,
}

#[test]
fn load_table_pad_and_bound() {
  let min_align = if cfg!(any(
    target_arch = "x86_64",
    target_arch = "aarch64",
    target_arch = "arm64ec",
    target_arch = "powerpc64"
  )) {
    128
  } else {
    32
  };
  assert!(align_of::<CachePad<AtomicU32>>() >= min_align);
  // Each padded counter must also be at least one cache line apart in the array.
  assert!(size_of::<CachePad<AtomicU32>>() >= min_align);

  assert!(matches!(CoreLoadTable::new(0), Err(MeshError::ZeroCore)));

  let table = Arc::new(CoreLoadTable::new(4).expect("load table"));
  assert_eq!(table.core_cnt(), 4);
  assert_eq!(table.load(0).expect("load"), 0);
  assert_eq!(table.total(), 0);
  assert_eq!(table.least_loaded(), 0);

  assert!(matches!(
    table.load(4),
    Err(MeshError::InvalidCore {
      core: 4,
      core_cnt: 4
    })
  ));
  assert!(matches!(
    OwnedConnGuard::acquire(&table, 4),
    Err(MeshError::InvalidCore { .. })
  ));
}

#[test]
fn conn_guard_tracks_loads() {
  let table = Arc::new(CoreLoadTable::new(2).expect("load table"));

  let first = OwnedConnGuard::acquire(&table, 1).expect("acquire");
  assert_eq!(first.core(), 1);
  assert_eq!(table.load(1).expect("load"), 1);

  let second = OwnedConnGuard::acquire(&table, 1).expect("acquire");
  assert_eq!(table.load(1).expect("load"), 2);
  assert_eq!(table.total(), 2);

  drop(first);
  assert_eq!(table.load(1).expect("load"), 1);
  drop(second);
  assert_eq!(table.total(), 0);

  assert!(matches!(
    OwnedConnGuard::acquire(&table, 2),
    Err(MeshError::InvalidCore { .. })
  ));
}

#[test]
fn selector_round_robin() {
  let table = CoreLoadTable::new(4).expect("load table");
  let mut selector = CoreSelector::new(SelectPolicy::RoundRobin);
  let core_li: Vec<usize> = (0..10).map(|_| selector.select(&table)).collect();
  assert_eq!(core_li, [0, 1, 2, 3, 0, 1, 2, 3, 0, 1]);
}

#[test]
fn selector_least_loaded() {
  let table = Arc::new(CoreLoadTable::new(4).expect("load table"));
  let mut guard_li = Vec::new();
  for _ in 0..3 {
    guard_li.push(OwnedConnGuard::acquire(&table, 0).expect("inc"));
  }
  for _ in 0..2 {
    guard_li.push(OwnedConnGuard::acquire(&table, 1).expect("inc"));
  }
  guard_li.push(OwnedConnGuard::acquire(&table, 2).expect("inc"));
  for _ in 0..5 {
    guard_li.push(OwnedConnGuard::acquire(&table, 3).expect("inc"));
  }
  assert_eq!(table.least_loaded(), 2);

  let mut selector = CoreSelector::new(SelectPolicy::LeastLoaded);
  assert_eq!(selector.select(&table), 2);

  // Cores 1 and 2 now tie at two; the lowest index wins.
  guard_li.push(OwnedConnGuard::acquire(&table, 2).expect("inc"));
  assert_eq!(selector.select(&table), 1);
}

#[test]
fn selector_power_of_two_balances() {
  let table = Arc::new(CoreLoadTable::new(4).expect("load table"));
  let mut selector = CoreSelector::new_seeded(SelectPolicy::PowerOfTwo, 0x1234_5678_9ABC_DEF1);
  let round_cnt = if cfg!(miri) { 400 } else { 20_000 };
  let mut guard_li = Vec::with_capacity(round_cnt);
  for _ in 0..round_cnt {
    let core = selector.select(&table);
    guard_li.push(OwnedConnGuard::acquire(&table, core).expect("inc"));
  }

  let load_li: Vec<u32> = (0..4).map(|core| table.load(core).expect("load")).collect();
  let min = load_li.iter().copied().min().expect("min");
  let max = load_li.iter().copied().max().expect("max");
  assert!(
    max - min <= 8,
    "power-of-two skew too wide: min={min} max={max} load={load_li:?}"
  );
  assert_eq!(table.total(), round_cnt as u64);

  let single = CoreLoadTable::new(1).expect("load table");
  let mut selector = CoreSelector::new(SelectPolicy::PowerOfTwo);
  assert_eq!(selector.select(&single), 0);
}

#[test]
fn dispatch_notifies_sleeping_target() {
  let (wake_0, cnt_0) = CountWake::new();
  let (wake_1, cnt_1) = CountWake::new();
  let wake = WakeMatrix::new(vec![wake_0, wake_1]).expect("wake matrix");
  let dispatcher =
    SockDispatcher::<MockUnboundSock, CountWake>::new(2, 8, wake, SelectPolicy::PowerOfTwo)
      .expect("dispatcher");
  let (port_li, load_table, _wake) = dispatcher.split();
  let mut port_iter = port_li.into_iter();
  let port_0 = port_iter.next().expect("core 0");
  let mut port_1 = port_iter.next().expect("core 1");
  drop(port_iter);

  // Put core 1 to sleep before the producer publishes anything.
  assert!(port_1.wake_gate().prepare_sleep(|| port_1.has_pending()));
  let addr = addr_for(7);
  port_0
    .dispatch_to(1, MockUnboundSock { fd_id: 7 }, addr)
    .expect("dispatch");
  assert_eq!(
    cnt_1.load(Ordering::Acquire),
    1,
    "a sleeping target must receive a backend wake"
  );
  assert_eq!(cnt_0.load(Ordering::Acquire), 0);
  port_1.wake_gate().finish_sleep();

  let adopted = port_1
    .try_recv_from(0)
    .expect("recv")
    .expect("one envelope");
  assert_eq!(adopted.sock.fd_id, 7);
  assert_eq!(adopted.peer_addr, addr);
  assert_eq!(adopted.core(), 1);
  assert_eq!(load_table.load(1).expect("load"), 1);
  drop(adopted);
  assert_eq!(load_table.total(), 0);
}

#[test]
fn port_gate_access_uses_the_validated_index() {
  // `SockDispatcher::new` accepts a wake matrix wider than the mesh, so gates
  // past `core_cnt` exist without owning a port. A port's unchecked gate access
  // must resolve the same gate the checked lookup returns.
  let wake = WakeMatrix::new(vec![
    CountWake::default(),
    CountWake::default(),
    CountWake::default(),
  ])
  .expect("wake matrix");
  let dispatcher =
    SockDispatcher::<MockUnboundSock, CountWake>::new(2, 8, wake, SelectPolicy::LeastLoaded)
      .expect("dispatcher");
  let (port_li, load_table, wake) = dispatcher.split();
  assert_eq!(wake.core_cnt(), 3);
  for port in &port_li {
    assert!(port.core_id() < load_table.core_cnt());
    let checked = wake.gate(port.core_id()).expect("gate in range");
    assert!(ptr_eq(port.wake_gate(), checked));
  }
  // The load table bound is the one `dispatch_to` still rejects, and the wake
  // matrix covers every index it lets through.
  assert!(matches!(
    port_li[0].dispatch_to(
      load_table.core_cnt(),
      MockUnboundSock { fd_id: 0 },
      addr_for(0)
    ),
    Err(MeshError::InvalidCore { .. })
  ));
}

#[test]
fn queue_full_and_shutdown_roll_back_load() {
  let wake =
    WakeMatrix::new(vec![CountWake::default(), CountWake::default()]).expect("wake matrix");
  let dispatcher =
    SockDispatcher::<MockUnboundSock, CountWake>::new(2, 1, wake, SelectPolicy::PowerOfTwo)
      .expect("dispatcher");
  let (port_li, load_table, _wake) = dispatcher.split();
  let mut port_iter = port_li.into_iter();
  let port_0 = port_iter.next().expect("core 0");
  let port_1 = port_iter.next().expect("core 1");
  drop(port_iter);

  port_0
    .dispatch_to(1, MockUnboundSock { fd_id: 0 }, addr_for(0))
    .expect("first");
  assert_eq!(load_table.load(1).expect("load"), 1);

  let err = port_0
    .dispatch_to(1, MockUnboundSock { fd_id: 1 }, addr_for(1))
    .expect_err("full ring");
  assert_eq!(err, MeshError::QueueFull { core: 1 });
  assert_eq!(load_table.load(1).expect("rollback"), 1);

  // Dropping the only matrix owner must release the still-queued envelope.
  drop(port_0);
  assert_eq!(load_table.load(1).expect("still queued"), 1);
  drop(port_1);
  assert_eq!(
    load_table.total(),
    0,
    "shutdown must release every queued load guard"
  );
}

/// Runs one worker core until the acceptor is done and its inbox is empty.
fn run_core(
  mut port: SockCorePort<MockUnboundSock, CountWake>,
  core_cnt: usize,
  conn_cnt: usize,
  done: &AtomicBool,
  barrier: &Barrier,
) -> CoreReport {
  let core = port.core_id();

  if core == 0 {
    for fd_id in 0..conn_cnt {
      let target = port
        .dispatch(MockUnboundSock { fd_id }, addr_for(fd_id))
        .expect("dispatch");
      assert!(target < core_cnt, "target {target} outside 0..{core_cnt}");
    }
    done.store(true, Ordering::Release);
  }

  let mut held_li = Vec::new();
  loop {
    let got = port.drain_inbox(&mut held_li, usize::MAX);
    if got == 0 && done.load(Ordering::Acquire) && !port.has_pending() {
      break;
    }
    if got == 0 {
      thread::yield_now();
    }
  }

  let mut fd_li = Vec::with_capacity(held_li.len());
  for adopted in &held_li {
    let fd_id = adopted.sock.fd_id;
    assert_eq!(adopted.peer_addr, addr_for(fd_id), "peer address changed");
    assert_eq!(adopted.core(), core, "load guard moved cores");
    fd_li.push(fd_id);
  }

  // Hold every adopted socket until all four cores have drained and observed
  // the peak count, then release them together.
  let _ = barrier.wait();
  let peak_total = port.load_table().total();
  let _ = barrier.wait();
  drop(held_li);

  CoreReport {
    core,
    fd_li,
    peak_total,
  }
}

#[test]
fn four_core_dispatch_balances_load() {
  const CORE_CNT: usize = 4;
  let conn_cnt = if cfg!(miri) { 200 } else { 4_000 };

  let wake_cnt_li: Vec<Arc<AtomicUsize>> = (0..CORE_CNT)
    .map(|_| Arc::new(AtomicUsize::new(0)))
    .collect();
  let remote_li: Vec<CountWake> = wake_cnt_li
    .iter()
    .map(|wake_cnt| CountWake {
      wake_cnt: Arc::clone(wake_cnt),
    })
    .collect();
  let wake = WakeMatrix::new(remote_li).expect("wake matrix");
  let dispatcher = SockDispatcher::<MockUnboundSock, CountWake>::new(
    CORE_CNT,
    conn_cnt,
    wake,
    SelectPolicy::PowerOfTwo,
  )
  .expect("dispatcher");
  let (port_li, load_table, _wake) = dispatcher.split();

  let done = AtomicBool::new(false);
  let barrier = Barrier::new(CORE_CNT);
  let report_li: Vec<CoreReport> = thread::scope(|scope| {
    let mut handle_li = Vec::with_capacity(CORE_CNT);
    let done_ref = &done;
    let barrier_ref = &barrier;
    for port in port_li {
      handle_li
        .push(scope.spawn(move || run_core(port, CORE_CNT, conn_cnt, done_ref, barrier_ref)));
    }
    handle_li
      .into_iter()
      .map(|handle| handle.join().expect("core thread"))
      .collect()
  });

  let mut core_load_li = vec![0usize; CORE_CNT];
  let mut seen_li = vec![false; conn_cnt];
  for report in &report_li {
    core_load_li[report.core] = report.fd_li.len();
    assert_eq!(
      report.peak_total, conn_cnt as u64,
      "core {} observed a wrong peak",
      report.core
    );
    for &fd_id in &report.fd_li {
      assert!(fd_id < conn_cnt, "fd_id {fd_id} outside range");
      assert!(!seen_li[fd_id], "duplicate fd_id {fd_id}");
      seen_li[fd_id] = true;
    }
  }
  assert!(
    seen_li.iter().all(|&seen| seen),
    "a dispatched socket went missing"
  );

  let max_cap = conn_cnt * 7 / 20;
  let min_cap = conn_cnt * 3 / 20;
  let min_load = core_load_li.iter().copied().min().expect("min");
  let max_load = core_load_li.iter().copied().max().expect("max");
  assert!(
    max_load <= max_cap,
    "unbalanced max {max_load} > {max_cap}: {core_load_li:?}"
  );
  assert!(
    min_load >= min_cap,
    "unbalanced min {min_load} < {min_cap}: {core_load_li:?}"
  );
  assert_eq!(
    load_table.total(),
    0,
    "every adopted socket must release its load slot"
  );
  assert!(
    wake_cnt_li
      .iter()
      .all(|wake_cnt| wake_cnt.load(Ordering::Acquire) == 0),
    "a running core must not receive a backend wake"
  );
}

/// Sticky flag and condition variable of one parked core.
#[derive(Default)]
struct ParkSig {
  /// Set by a remote wake and taken by the next park.
  flag: Mutex<bool>,
  /// Signalled whenever `flag` is set.
  cond: Condvar,
}

/// Remote wake handle that counts claimed sleep-edge wakes and releases a park.
#[derive(Clone)]
struct ParkWake {
  /// Park signalling state shared with the parked core thread.
  sig: Arc<ParkSig>,
  /// Number of backend wakes claimed by this handle.
  wake_cnt: Arc<AtomicUsize>,
}

impl ParkWake {
  /// Builds a handle with no pending wake-up.
  fn new() -> Self {
    Self {
      sig: Arc::new(ParkSig::default()),
      wake_cnt: Arc::new(AtomicUsize::new(0)),
    }
  }

  /// Publishes one wake-up to the parked thread.
  fn notify(&self) {
    let mut flag = self
      .sig
      .flag
      .lock()
      .unwrap_or_else(|poison| poison.into_inner());
    *flag = true;
    self.sig.cond.notify_all();
  }

  /// Blocks until a wake-up is pending, then takes it.
  ///
  /// A lost wakeup hangs this test, so the native build turns a long park into a
  /// clean failure instead of a stuck CI job.
  fn park(&self) {
    let mut flag = self
      .sig
      .flag
      .lock()
      .unwrap_or_else(|poison| poison.into_inner());
    while !*flag {
      #[cfg(miri)]
      {
        flag = self
          .sig
          .cond
          .wait(flag)
          .unwrap_or_else(|poison| poison.into_inner());
      }
      #[cfg(not(miri))]
      {
        let (next, timeout) = self
          .sig
          .cond
          .wait_timeout(flag, Duration::from_secs(60))
          .unwrap_or_else(|poison| poison.into_inner());
        assert!(
          !timeout.timed_out() || *next,
          "wakeup lost: parked for 60 s without a notification"
        );
        flag = next;
      }
    }
    *flag = false;
  }
}

impl RemoteWake for ParkWake {
  fn wake(&self) -> IoResult<()> {
    self.wake_cnt.fetch_add(1, Ordering::AcqRel);
    self.notify();
    Ok(())
  }

  fn wake_from_core(&self, _from: CoreId) -> IoResult<()> {
    self.wake()
  }
}

#[test]
fn dispatch_wakes_sleeping_core_across_threads() {
  const CORE_CNT: usize = 2;
  let conn_cnt = if cfg!(miri) { 4 } else { 64 };
  let park = ParkWake::new();
  let wake = WakeMatrix::new(vec![ParkWake::new(), park.clone()]).expect("wake matrix");
  // A ring sized to the burst holds every socket while the target is asleep.
  let dispatcher = SockDispatcher::<MockUnboundSock, ParkWake>::new(
    CORE_CNT,
    conn_cnt,
    wake,
    SelectPolicy::LeastLoaded,
  )
  .expect("dispatcher");
  let (port_li, load_table, _wake) = dispatcher.split();
  let mut port_iter = port_li.into_iter();
  let port_0 = port_iter.next().expect("core 0");
  let mut port_1 = port_iter.next().expect("core 1");
  drop(port_iter);

  let start = Barrier::new(2);
  let start_ref = &start;
  let park_ref = &park;
  let held_li = thread::scope(|scope| {
    let core_handle = scope.spawn(move || {
      let gate = port_1.wake_gate();
      assert!(
        gate.prepare_sleep(|| port_1.has_pending()),
        "work appeared before the park"
      );
      assert_eq!(gate.state(), CORE_SLEEPING);
      start_ref.wait();
      park_ref.park();
      gate.finish_sleep();

      let mut held = Vec::with_capacity(conn_cnt);
      while held.len() < conn_cnt {
        port_1.drain_inbox(&mut held, usize::MAX);
        thread::yield_now();
      }
      held
    });

    start.wait();
    for fd_id in 0..conn_cnt {
      port_0
        .dispatch_to(1, MockUnboundSock { fd_id }, addr_for(fd_id))
        .expect("dispatch");
    }
    core_handle.join().expect("core thread")
  });

  assert_eq!(held_li.len(), conn_cnt);
  assert_eq!(load_table.load(1).expect("load"), conn_cnt as u32);
  assert_eq!(
    park.wake_cnt.load(Ordering::Acquire),
    1,
    "the sleep edge must issue exactly one backend wake"
  );
  drop(held_li);
  assert_eq!(
    load_table.total(),
    0,
    "adopted sockets must release their slots"
  );
}

#[test]
fn dispatch_routes_by_policy() {
  const CORE_CNT: usize = 3;
  const CONN_CNT: usize = 6;
  for policy in [SelectPolicy::RoundRobin, SelectPolicy::LeastLoaded] {
    let remote_li: Vec<CountWake> = (0..CORE_CNT).map(|_| CountWake::default()).collect();
    let wake = WakeMatrix::new(remote_li).expect("wake matrix");
    let dispatcher =
      SockDispatcher::<MockUnboundSock, CountWake>::new(CORE_CNT, CONN_CNT, wake, policy)
        .expect("dispatcher");
    let split: SockDispatchSplit<MockUnboundSock, CountWake> = dispatcher.split();
    let (port_li, load_table, _wake) = split;
    let mut port_iter = port_li.into_iter();
    let mut port_0 = port_iter.next().expect("core 0");
    let mut port_1 = port_iter.next().expect("core 1");
    let mut port_2 = port_iter.next().expect("core 2");
    drop(port_iter);

    let target_li: Vec<usize> = (0..CONN_CNT)
      .map(|fd_id| {
        port_0
          .dispatch(MockUnboundSock { fd_id }, addr_for(fd_id))
          .expect("dispatch")
      })
      .collect();
    assert_eq!(
      target_li,
      [0, 1, 2, 0, 1, 2],
      "unexpected target order for {policy:?}"
    );

    let mut held = Vec::with_capacity(CONN_CNT);
    port_0.drain_inbox(&mut held, usize::MAX);
    port_1.drain_inbox(&mut held, usize::MAX);
    port_2.drain_inbox(&mut held, usize::MAX);
    assert_eq!(held.len(), CONN_CNT);

    let mut per_core = [0usize; CORE_CNT];
    for adopted in &held {
      let fd_id = adopted.sock.fd_id;
      assert_eq!(adopted.peer_addr, addr_for(fd_id), "peer address changed");
      per_core[adopted.core()] += 1;
    }
    assert_eq!(per_core, [2, 2, 2], "unbalanced placement for {policy:?}");
    assert_eq!(load_table.total(), CONN_CNT as u64);
    drop(held);
    assert_eq!(load_table.total(), 0);
  }
}

#[test]
fn envelope_and_adopted_expose_guard() {
  let dispatcher = SockDispatcher::<MockUnboundSock, CountWake>::new_from_remote_li(
    1,
    4,
    vec![CountWake::default()],
    SelectPolicy::LeastLoaded,
  )
  .expect("dispatcher");
  assert_eq!(dispatcher.core_cnt(), 1);
  let (mut port_li, load_table, _wake) = dispatcher.split();
  let mut port = port_li.pop().expect("port");

  let addr = addr_for(3);
  assert_eq!(
    port
      .dispatch(MockUnboundSock { fd_id: 3 }, addr)
      .expect("dispatch"),
    0
  );
  assert_eq!(load_table.load(0).expect("load"), 1);

  let envelope = port
    .try_recv_envelope_from(0)
    .expect("recv")
    .expect("envelope");
  let (sock, peer_addr, guard) = envelope.into_inner_with_guard();
  assert_eq!(sock.fd_id, 3);
  assert_eq!(peer_addr, addr);
  assert_eq!(guard.core(), 0);
  assert_eq!(load_table.load(0).expect("held"), 1);
  drop(guard);
  assert_eq!(load_table.total(), 0);

  port
    .dispatch(MockUnboundSock { fd_id: 4 }, addr_for(4))
    .expect("dispatch");
  let adopted = port.try_recv_from(0).expect("recv").expect("adopted");
  let (sock, peer_addr, guard) = adopted.into_inner_with_guard();
  assert_eq!(sock.fd_id, 4);
  assert_eq!(peer_addr, addr_for(4));
  assert_eq!(load_table.load(0).expect("held"), 1);
  drop(guard);
  assert_eq!(load_table.total(), 0);

  // A bounded drain takes at most `max_cnt`, and a zero cap takes nothing.
  port
    .dispatch(MockUnboundSock { fd_id: 5 }, addr_for(5))
    .expect("dispatch");
  port
    .dispatch(MockUnboundSock { fd_id: 6 }, addr_for(6))
    .expect("dispatch");
  let mut out_li = Vec::new();
  assert_eq!(port.drain_inbox(&mut out_li, 0), 0);
  assert!(out_li.is_empty());
  assert_eq!(port.drain_inbox(&mut out_li, 1), 1);
  assert_eq!(out_li.len(), 1);
  assert_eq!(port.drain_inbox(&mut out_li, usize::MAX), 1);
  assert_eq!(out_li.len(), 2);
  drop(out_li);
  assert_eq!(load_table.total(), 0);
}
