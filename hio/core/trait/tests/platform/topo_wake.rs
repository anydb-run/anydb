//! Placement order of the topology contract and the cross-core ticket round trip.
//!
//! Miri runs this file with Tree Borrows and strict provenance, so every raw
//! pointer below keeps the provenance of the allocation it releases, and the
//! `!Send` payload is only ever freed from the owning-side sink.

#![expect(
  clippy::disallowed_methods,
  reason = "the contract test crosses a real thread boundary to exercise RemoteWake"
)]

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  mem::{size_of, take},
  ptr::NonNull,
  rc::Rc,
  sync::mpsc::{self, Receiver, Sender},
  thread,
};

use hio_trait::{
  CoreId, CoreKind, CpuInfo, DropReturn, DropTicket, ErrorKind, IoError, IoResult, NumaId,
  Placement, RemoteWake, Topology, WakeSink, assert_size,
};

// The hot per-core tables are sized from these two counts, so a layout change
// must fail the build instead of silently doubling a cache footprint.
assert_size!(CpuInfo, 8);
assert_size!(DropTicket <= 16);
const _: () = assert!(size_of::<DropTicket>() == 2 * size_of::<usize>());

/// Builds the CPU map in an order the selection logic must not rely on.
///
/// NUMA 0 holds two SMT pairs of performance cores plus one lone efficiency
/// core; NUMA 1 holds one SMT pair of efficiency cores plus one lone
/// performance core.
fn mock_cpu_li() -> Vec<CpuInfo> {
  const PERF: CoreKind = CoreKind::Perf;
  const EFF: CoreKind = CoreKind::Eff;
  vec![
    CpuInfo {
      id: 4,
      kind: PERF,
      numa: NumaId(0),
      smt_group: 0,
    },
    CpuInfo {
      id: 8,
      kind: EFF,
      numa: NumaId(1),
      smt_group: 0,
    },
    CpuInfo {
      id: 1,
      kind: PERF,
      numa: NumaId(0),
      smt_group: 1,
    },
    CpuInfo {
      id: 6,
      kind: EFF,
      numa: NumaId(1),
      smt_group: 0,
    },
    CpuInfo {
      id: 0,
      kind: PERF,
      numa: NumaId(0),
      smt_group: 0,
    },
    CpuInfo {
      id: 7,
      kind: PERF,
      numa: NumaId(1),
      smt_group: 1,
    },
    CpuInfo {
      id: 2,
      kind: EFF,
      numa: NumaId(0),
      smt_group: 2,
    },
    CpuInfo {
      id: 5,
      kind: PERF,
      numa: NumaId(0),
      smt_group: 1,
    },
  ]
}

/// Topology over a fixed, deliberately uneven machine.
struct MockTopo {
  allowed_li: Vec<CpuInfo>,
}

impl MockTopo {
  fn mock() -> Self {
    Self {
      allowed_li: mock_cpu_li(),
    }
  }

  fn bare() -> Self {
    Self {
      allowed_li: Vec::new(),
    }
  }
}

impl Topology for MockTopo {
  fn probe() -> IoResult<Self> {
    Ok(Self::mock())
  }

  fn allowed_cpu_li(&self) -> &[CpuInfo] {
    &self.allowed_li
  }

  fn pin_current(_cpu: &CpuInfo) -> IoResult<()> {
    Ok(())
  }

  fn pin_verify(_cpu: u16) -> bool {
    // The mock never binds anything, so nothing is ever verified as pinned.
    false
  }
}

/// Collects the CPU ids of a selection result.
fn id_li(cpu_li: &[CpuInfo]) -> Vec<u16> {
  cpu_li.iter().map(|info| info.id).collect()
}

#[test]
fn perf_core_first_spreads_then_fills_smt() {
  let topo = MockTopo::probe().unwrap();
  let got = topo.select_core_li(usize::MAX, Placement::PerfCoreFirst);
  // All primary performance threads, then the lone efficiency core, then the
  // efficiency pair of NUMA 1, and only then the performance SMT siblings.
  assert_eq!(id_li(&got), [0, 1, 7, 2, 6, 4, 5, 8]);
}

#[test]
fn auto_spreads_over_every_physical_core_then_fills_smt() {
  let topo = MockTopo::probe().unwrap();
  let got = topo.select_core_li(usize::MAX, Placement::Auto);
  // One thread per physical core in node order, then the three siblings.
  assert_eq!(id_li(&got), [0, 1, 2, 6, 7, 4, 5, 8]);
}

#[test]
fn select_stops_at_cnt() {
  let topo = MockTopo::probe().unwrap();
  let perf_first = topo.select_core_li(3, Placement::PerfCoreFirst);
  let auto = topo.select_core_li(3, Placement::Auto);
  assert_eq!(id_li(&perf_first), [0, 1, 7]);
  assert_eq!(id_li(&auto), [0, 1, 2]);
}

#[test]
fn pin_li_keeps_caller_order_and_drops_unknown_and_repeat() {
  let topo = MockTopo::probe().unwrap();
  let got = topo.select_core_li(usize::MAX, Placement::PinList(vec![7, 0, 7, 99, 2, 4]));
  // `99` is not an allowed CPU, the second `7` is a repeat, and the order is
  // the caller's, not the machine order.
  assert_eq!(id_li(&got), [7, 0, 2, 4]);
}

#[test]
fn pin_li_is_capped_at_cnt() {
  let topo = MockTopo::probe().unwrap();
  let got = topo.select_core_li(2, Placement::PinList(vec![7, 0, 2, 4]));
  assert_eq!(id_li(&got), [7, 0]);
  let nothing = topo.select_core_li(usize::MAX, Placement::PinList(Vec::new()));
  assert!(nothing.is_empty());
}

#[test]
fn select_zero_cnt_returns_empty() {
  let topo = MockTopo::probe().unwrap();
  assert!(topo.select_core_li(0, Placement::PerfCoreFirst).is_empty());
  assert!(topo.select_core_li(0, Placement::Auto).is_empty());
  assert!(
    topo
      .select_core_li(0, Placement::PinList(vec![0, 1]))
      .is_empty()
  );
}

#[test]
fn select_empty_allowed_returns_empty() {
  let topo = MockTopo::bare();
  assert!(topo.select_core_li(4, Placement::PerfCoreFirst).is_empty());
  assert!(topo.select_core_li(4, Placement::Auto).is_empty());
  assert!(
    topo
      .select_core_li(4, Placement::PinList(vec![0]))
      .is_empty()
  );
}

/// Wake handle that reports every notification through a channel.
#[derive(Clone)]
struct MockWake {
  tx: Sender<()>,
}

impl RemoteWake for MockWake {
  fn wake(&self) -> IoResult<()> {
    self
      .tx
      .send(())
      .map_err(|_| IoError::new(ErrorKind::BrokenPipe))
  }
}

#[test]
fn wake_from_core_defaults_to_wake() {
  let (tx, rx) = mpsc::channel();
  let wake = MockWake { tx };
  wake.wake_from_core(CoreId(3)).unwrap();
  assert_eq!(rx.try_iter().count(), 1);
}

#[test]
fn wake_handle_crosses_thread() {
  let (tx, rx) = mpsc::channel();
  let wake = MockWake { tx };
  let peer = wake.clone();
  thread::spawn(move || peer.wake_from_core(CoreId(1)))
    .join()
    .unwrap()
    .unwrap();
  assert_eq!(rx.try_iter().count(), 1);
}

/// Producer handle handed to whatever thread drops the last reference.
#[derive(Clone)]
struct TicketQueue {
  tx: Sender<DropTicket>,
}

impl DropReturn for TicketQueue {
  fn send_ticket(&self, ticket: DropTicket) -> Result<(), DropTicket> {
    self.tx.send(ticket).map_err(|err| err.0)
  }
}

/// Owning-core side of the ticket queue; it only runs on the loop thread.
struct TicketSink {
  return_handle: TicketQueue,
  rx: Receiver<DropTicket>,
  stage_li: RefCell<VecDeque<DropTicket>>,
}

impl TicketSink {
  fn new() -> Self {
    let (tx, rx) = mpsc::channel();
    Self {
      return_handle: TicketQueue { tx },
      rx,
      stage_li: RefCell::new(VecDeque::new()),
    }
  }

  /// Moves every queued ticket into the local stage, so the queue can be
  /// inspected without consuming an entry.
  fn stage(&self) {
    let mut stage_li = self.stage_li.borrow_mut();
    while let Ok(ticket) = self.rx.try_recv() {
      stage_li.push_back(ticket);
    }
  }
}

impl WakeSink for TicketSink {
  type Return = TicketQueue;

  fn drop_return(&self) -> TicketQueue {
    self.return_handle.clone()
  }

  fn drain_ticket_li(&self, mut f: impl FnMut(DropTicket)) -> usize {
    self.stage();
    let batch = take(&mut *self.stage_li.borrow_mut());
    let drained = batch.len();
    for ticket in batch {
      f(ticket);
    }
    drained
  }

  fn has_pending(&self) -> bool {
    self.stage();
    !self.stage_li.borrow().is_empty()
  }
}

/// Payload that must never be dropped off its creating core thread.
///
/// The shared counter stands in for `!Send` task state reachable only through
/// an `Rc`, which is exactly why the ticket, not the payload, crosses cores.
struct OwnedCell {
  tag: u32,
  free_cnt: Rc<Cell<usize>>,
}

/// Payload marker, checked at release time to prove the allocation survived
/// the trip untouched.
const CELL_TAG: u32 = 0x5A;

impl OwnedCell {
  /// Leaks one payload on the heap and returns the only pointer to it.
  fn leak(free_cnt: &Rc<Cell<usize>>) -> NonNull<()> {
    let boxed = Box::new(Self {
      tag: CELL_TAG,
      free_cnt: Rc::clone(free_cnt),
    });
    // SAFETY: the box is handed to the raw pointer and never freed here; the
    // ticket's `release_cell` reclaims it exactly once with `Box::from_raw`.
    unsafe { NonNull::new_unchecked(Box::into_raw(boxed)) }.cast()
  }
}

/// Destructor stored in the ticket; the owning core runs it exactly once.
///
/// # Safety
///
/// `ptr` must come from [`OwnedCell::leak`] and must not have been released.
unsafe fn release_cell(ptr: NonNull<()>) {
  // SAFETY: the pointer keeps the provenance of the `Box` leaked by
  // `OwnedCell::leak`, and the ticket contract makes this the single release.
  let cell = unsafe { Box::from_raw(ptr.cast::<OwnedCell>().as_ptr()) };
  assert_eq!(
    cell.tag, CELL_TAG,
    "payload must survive until its owner runs"
  );
  cell.free_cnt.set(cell.free_cnt.get() + 1);
  drop(cell);
}

#[test]
fn ticket_round_trip_releases_on_owner() {
  let free_cnt = Rc::new(Cell::new(0));
  let sink = TicketSink::new();
  let queue = sink.drop_return();
  let ptr = OwnedCell::leak(&free_cnt);
  // SAFETY: `ptr` owns one live `OwnedCell`, released once by `release_cell`.
  let ticket = unsafe { DropTicket::new(ptr, release_cell) };
  assert_eq!(ticket.ptr(), ptr);

  // The last reference is dropped off the owner core: only the `Send` ticket
  // and a cloned handle cross the thread boundary, never the payload.
  thread::spawn(move || queue.send_ticket(ticket).unwrap())
    .join()
    .unwrap();
  assert_eq!(
    free_cnt.get(),
    0,
    "the producer thread must not free payload"
  );
  assert!(sink.has_pending());

  let drained = sink.drain_ticket_li(|ticket| {
    // SAFETY: the loop thread is the owner and the ticket runs once here.
    unsafe { ticket.exec_on_owner() };
  });
  assert_eq!(drained, 1);
  assert_eq!(free_cnt.get(), 1);
  assert!(!sink.has_pending());
}

#[test]
fn send_ticket_returns_ticket_when_sink_dropped() {
  let free_cnt = Rc::new(Cell::new(0));
  let sink = TicketSink::new();
  let queue = sink.drop_return();
  let ptr = OwnedCell::leak(&free_cnt);
  // SAFETY: `ptr` owns one live `OwnedCell`, released once by `release_cell`.
  let ticket = unsafe { DropTicket::new(ptr, release_cell) };
  // Closing the receiver makes every later send hand the ticket back.
  drop(sink);

  let ticket = queue
    .send_ticket(ticket)
    .expect_err("a dropped sink must return the ticket");
  assert_eq!(ticket.ptr(), ptr);
  assert_eq!(free_cnt.get(), 0, "a refused ticket must not free payload");

  // SAFETY: the returned ticket still owns the payload and runs once here.
  unsafe { ticket.exec_on_owner() };
  assert_eq!(free_cnt.get(), 1, "the surviving ticket frees exactly once");
}

#[test]
fn into_raw_decomposes_ticket() {
  let free_cnt = Rc::new(Cell::new(0));
  let ptr = OwnedCell::leak(&free_cnt);
  // SAFETY: `ptr` owns one live `OwnedCell`, released once by `release_cell`.
  let ticket = unsafe { DropTicket::new(ptr, release_cell) };

  let (raw, release) = ticket.into_raw();
  assert_eq!(raw, ptr);
  // SAFETY: the raw halves still own the live allocation and it is released
  // exactly once here.
  unsafe { release(raw) };
  assert_eq!(free_cnt.get(), 1);
}
