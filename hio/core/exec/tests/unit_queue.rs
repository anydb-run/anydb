//! Internal behavior of the hybrid ready queue: layout, ring cursors, overflow
//! chain and drop accounting.

#![cfg(feature = "std")]

use std::{
  cell::{Cell, RefCell},
  future::{Future, ready},
  pin::Pin,
  ptr::NonNull,
  rc::Rc,
  task::{Context, Poll},
};

use hio_exec::{
  __test_queue::{L1_RING_CAP, LIFO_STREAK_MAX, ReadyQueue},
  CoreContext, RawTask, TaskHdr, TaskSched, WakeDrainQueue, WakeReturn, spawn_local,
};
use hio_trait::{DropReturn, DropTicket, WakeSink};

#[cfg(miri)]
const BURST_TASK_CNT: usize = 1_000;
#[cfg(not(miri))]
const BURST_TASK_CNT: usize = 100_000;

#[derive(Clone)]
struct SoloSched {
  ret: WakeReturn,
}

impl TaskSched for SoloSched {
  fn schedule_local(&self, _hdr: NonNull<TaskHdr>) {
    panic!("a self-driving burst task must never reschedule itself");
  }

  fn send_remote_ticket(&self, ticket: DropTicket) -> Result<(), DropTicket> {
    self.ret.send_ticket(ticket)
  }
}

struct SelfWakeFut {
  cnt: Rc<Cell<usize>>,
  stop: Rc<Cell<bool>>,
}

impl Future for SelfWakeFut {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    if self.stop.get() {
      return Poll::Ready(());
    }
    self.cnt.set(self.cnt.get() + 1);
    cx.waker().wake_by_ref();
    Poll::Pending
  }
}

#[test]
fn lifo_streak_cap_three() {
  let ctx = CoreContext::new();
  let poll_cnt = Rc::new(Cell::new(0));
  let stop = Rc::new(Cell::new(false));
  let seen = Rc::new(Cell::new(0));

  {
    let _guard = ctx.enter();
    let seen_slot = Rc::clone(&seen);
    let stop_slot = Rc::clone(&stop);
    let poll_slot = Rc::clone(&poll_cnt);
    spawn_local(async move {
      seen_slot.set(poll_slot.get());
      stop_slot.set(true);
    })
    .detach();
    spawn_local(SelfWakeFut {
      cnt: Rc::clone(&poll_cnt),
      stop: Rc::clone(&stop),
    })
    .detach();
    ctx.drive_until_idle();
  }

  assert!(stop.get());
  assert_eq!(poll_cnt.get(), usize::from(LIFO_STREAK_MAX));
  assert_eq!(seen.get(), usize::from(LIFO_STREAK_MAX));
  assert!(!ctx.has_active());
}

struct OrderFut {
  id: usize,
  next: Rc<Cell<usize>>,
}

impl Future for OrderFut {
  type Output = ();

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
    assert_eq!(
      self.next.get(),
      self.id,
      "ring and overflow chain must stay in strict FIFO order"
    );
    self.next.set(self.id + 1);
    Poll::Ready(())
  }
}

struct ProbeFut {
  probe: Rc<Cell<usize>>,
}

impl Future for ProbeFut {
  type Output = ();

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
    Poll::Pending
  }
}

impl Drop for ProbeFut {
  fn drop(&mut self) {
    self.probe.set(self.probe.get() + 1);
  }
}

unsafe fn ignore_ticket(_ptr: NonNull<()>) {}

#[derive(Clone)]
struct CountSched {
  ret: WakeReturn,
}

impl TaskSched for CountSched {
  fn schedule_local(&self, _hdr: NonNull<TaskHdr>) {
    // SAFETY: the callback ignores its argument; the ticket only marks a schedule.
    let ticket = unsafe { DropTicket::new(NonNull::dangling(), ignore_ticket) };
    let _ = self.ret.send_ticket(ticket);
  }

  fn send_remote_ticket(&self, ticket: DropTicket) -> Result<(), DropTicket> {
    self.ret.send_ticket(ticket)
  }
}

fn release_task(hdr: NonNull<TaskHdr>) {
  // SAFETY: the queue handed back one reference to the caller.
  drop(unsafe { RawTask::from_raw(hdr) });
}

fn push_fifo(queue: &mut ReadyQueue, hdr: NonNull<TaskHdr>) {
  // SAFETY: the caller transfers one unqueued reference on this thread.
  unsafe { queue.push_fifo(hdr) };
}

fn push_lifo(queue: &mut ReadyQueue, hdr: NonNull<TaskHdr>) {
  // SAFETY: the caller transfers one unqueued reference on this thread.
  unsafe { queue.push_lifo(hdr) };
}

#[test]
fn ready_queue_initial_state() {
  let mut queue = ReadyQueue::<L1_RING_CAP>::new();
  assert!(queue.is_empty());
  assert_eq!(queue.len(), 0);
  assert_eq!(queue.pop(), None);
}

#[test]
fn burst_100k_zero_queue_alloc() {
  let sink = WakeDrainQueue::new();
  let sched = SoloSched {
    ret: sink.drop_return(),
  };
  let next = Rc::new(Cell::new(0));
  let ready = RefCell::new(ReadyQueue::<L1_RING_CAP>::new());

  for id in 0..BURST_TASK_CNT {
    let task = RawTask::new_detached(
      OrderFut {
        id,
        next: Rc::clone(&next),
      },
      sched.clone(),
    );
    // SAFETY: the handle owns one unqueued reference and the queue takes it.
    unsafe { ready.borrow_mut().push_fifo(task.into_raw()) };
  }

  {
    let queue = ready.borrow();
    assert_eq!(queue.len(), BURST_TASK_CNT);
  }

  let mut polled = 0;
  while polled < BURST_TASK_CNT {
    let Some(hdr) = ({ ready.borrow_mut().pop() }) else {
      break;
    };
    // SAFETY: the queue entry owns one reference and transfers it to the poll.
    unsafe { RawTask::from_raw(hdr) }.poll_once();
    polled += 1;
  }
  assert_eq!(polled, BURST_TASK_CNT);
  assert_eq!(next.get(), BURST_TASK_CNT);

  let queue = ready.borrow();
  assert!(queue.is_empty());
  assert_eq!(queue.len(), 0);
}

#[test]
fn ring_u16_wraparound() {
  const TASK_CNT: usize = 200;
  const ROUND_CNT: usize = 350;
  let sink = WakeDrainQueue::new();
  let sched = SoloSched {
    ret: sink.drop_return(),
  };
  let mut queue = ReadyQueue::new();
  let hdr_li: Vec<NonNull<TaskHdr>> = (0..TASK_CNT)
    .map(|_| RawTask::new_detached(ready(()), sched.clone()).into_raw())
    .collect();

  for round in 0..ROUND_CNT {
    for &hdr in &hdr_li {
      push_fifo(&mut queue, hdr);
    }
    assert_eq!(queue.len(), TASK_CNT, "round {round}");
    for &hdr in &hdr_li {
      assert_eq!(queue.pop_fifo(), Some(hdr), "round {round}");
    }
    assert!(queue.is_empty(), "round {round}");
  }

  for hdr in hdr_li {
    release_task(hdr);
  }
}

#[test]
fn ring_overflow_lifo_edge() {
  const EXTRA: usize = 4;
  let sink = WakeDrainQueue::new();
  let sched = SoloSched {
    ret: sink.drop_return(),
  };
  let mut queue = ReadyQueue::new();
  let hdr_li: Vec<NonNull<TaskHdr>> = (0..L1_RING_CAP + EXTRA)
    .map(|_| RawTask::new_detached(ready(()), sched.clone()).into_raw())
    .collect();

  for &hdr in &hdr_li {
    push_fifo(&mut queue, hdr);
  }
  assert_eq!(queue.len(), L1_RING_CAP + EXTRA);

  let first = queue.pop_fifo().expect("ring entry");
  assert_eq!(first, hdr_li[0]);
  assert_eq!(queue.len(), L1_RING_CAP + EXTRA - 1);

  let tail_task = RawTask::new_detached(ready(()), sched.clone()).into_raw();
  push_fifo(&mut queue, tail_task);
  assert_eq!(queue.len(), L1_RING_CAP + EXTRA);

  release_task(first);
  for (idx, &hdr) in hdr_li.iter().enumerate().skip(1) {
    let got = queue.pop_fifo().expect("strict fifo entry");
    assert_eq!(got, hdr, "fifo idx {idx}");
    release_task(got);
  }
  let got = queue.pop_fifo().expect("overflow tail");
  assert_eq!(got, tail_task);
  release_task(got);
  assert_eq!(queue.pop_fifo(), None);
  assert!(queue.is_empty());

  let fifo_li: Vec<NonNull<TaskHdr>> = (0..3)
    .map(|_| RawTask::new_detached(ready(()), sched.clone()).into_raw())
    .collect();
  for &hdr in &fifo_li {
    push_fifo(&mut queue, hdr);
  }
  let lifo_d = RawTask::new_detached(ready(()), sched.clone()).into_raw();
  let lifo_e = RawTask::new_detached(ready(()), sched.clone()).into_raw();
  push_lifo(&mut queue, lifo_d);
  push_lifo(&mut queue, lifo_e);
  for &hdr in &fifo_li {
    let got = queue.pop_fifo().expect("fifo entry");
    assert_eq!(got, hdr);
    release_task(got);
  }
  let got = queue.pop_fifo().expect("displaced lifo entry");
  assert_eq!(got, lifo_d);
  release_task(got);
  assert_eq!(queue.pop_fifo(), None);
  let got = queue.pop().expect("lifo slot");
  assert_eq!(got, lifo_e);
  release_task(got);

  let mut streak_q = ReadyQueue::new();
  for _ in 0..LIFO_STREAK_MAX {
    let hdr = RawTask::new_detached(ready(()), sched.clone()).into_raw();
    push_lifo(&mut streak_q, hdr);
    assert_eq!(streak_q.pop(), Some(hdr));
    release_task(hdr);
  }
  let edge = RawTask::new_detached(ready(()), sched.clone()).into_raw();
  push_lifo(&mut streak_q, edge);
  assert_eq!(streak_q.pop(), Some(edge));
  release_task(edge);
  assert!(streak_q.is_empty());
}

#[test]
fn ready_queue_drop_clears_state() {
  let sink = WakeDrainQueue::new();
  let sched = CountSched {
    ret: sink.drop_return(),
  };
  let probe = Rc::new(Cell::new(0));
  let mut queue = ReadyQueue::new();
  let mut keep = Vec::new();

  for _ in 0..L1_RING_CAP {
    let task = RawTask::new_detached(
      ProbeFut {
        probe: Rc::clone(&probe),
      },
      sched.clone(),
    );
    let waker = task.waker();
    let hdr = task.into_raw();
    push_fifo(&mut queue, hdr);
    keep.push((hdr, waker));
  }
  for fifo in [true, false] {
    let task = RawTask::new_detached(
      ProbeFut {
        probe: Rc::clone(&probe),
      },
      sched.clone(),
    );
    let waker = task.waker();
    let hdr = task.into_raw();
    if fifo {
      push_fifo(&mut queue, hdr);
    } else {
      push_lifo(&mut queue, hdr);
    }
    keep.push((hdr, waker));
  }
  let detached_probe = Rc::new(Cell::new(0));
  let detached = RawTask::new_detached(
    ProbeFut {
      probe: Rc::clone(&detached_probe),
    },
    sched.clone(),
  )
  .into_raw();
  push_fifo(&mut queue, detached);

  assert_eq!(queue.len(), L1_RING_CAP + 3);

  drop(queue);
  assert_eq!(
    detached_probe.get(),
    1,
    "a lone queue reference drops at once"
  );
  assert_eq!(probe.get(), 0, "a surviving waker keeps its task alive");
  assert!(!sink.has_pending());

  let (woke_hdr, woke_waker) = keep.remove(0);
  woke_waker.wake();
  assert!(
    sink.has_pending(),
    "the wake must be scheduled after the queue cleared the state"
  );
  release_task(woke_hdr);
  drop(keep);
  assert_eq!(probe.get(), L1_RING_CAP + 2);
}
