//! Single-core `OnceCell` and `Barrier` behavior.

use core::{
  cell::Cell,
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};

use hio_sync::{Barrier, OnceCell};

mod support;

use support::{poll_once, probe_waker};

fn poll_noop<F: Future>(fut: Pin<&mut F>) -> Poll<F::Output> {
  fut.poll(&mut Context::from_waker(Waker::noop()))
}

#[test]
fn once_cell_initializes_once_and_keeps_the_first_value() {
  let cell: OnceCell<u32> = OnceCell::new();
  assert!(!cell.is_initialized());
  assert_eq!(cell.get(), None);
  assert_eq!(cell.set(7), Ok(()));
  assert_eq!(cell.set(9), Err(9));
  assert!(cell.is_initialized());
  assert_eq!(cell.get(), Some(&7));

  let init_cnt = Cell::new(0u32);
  let vec_cell: OnceCell<Vec<u8>> = OnceCell::new();
  let first = vec_cell.get_or_init(|| {
    init_cnt.set(init_cnt.get() + 1);
    vec![1, 2, 3]
  });
  assert_eq!(first.as_slice(), &[1, 2, 3]);
  let second = vec_cell.get_or_init(|| {
    init_cnt.set(init_cnt.get() + 1);
    vec![4]
  });
  assert_eq!(second.as_slice(), &[1, 2, 3]);
  assert_eq!(init_cnt.get(), 1, "the initializer runs only once");
}

#[test]
fn once_cell_try_init_keeps_the_cell_empty_on_error() {
  let cell: OnceCell<u8> = OnceCell::new();
  let failed = cell.get_or_try_init(|| Err::<u8, &'static str>("boom"));
  assert_eq!(failed, Err("boom"));
  assert!(!cell.is_initialized());

  let stored = cell.get_or_try_init(|| Ok::<u8, &'static str>(5));
  assert_eq!(stored, Ok(&5));
  assert!(cell.is_initialized());
  let again = cell.get_or_try_init(|| Ok::<u8, &'static str>(9));
  assert_eq!(again, Ok(&5));
}

#[test]
fn once_cell_takes_resets_and_clones() {
  let mut cell: OnceCell<u32> = OnceCell::new();
  assert_eq!(cell.take(), None);
  assert_eq!(cell.set(11), Ok(()));
  assert_eq!(cell.get_mut().copied(), Some(11));
  let copy = cell.clone();
  assert_eq!(copy.get(), Some(&11));
  assert_eq!(cell.take(), Some(11));
  assert!(!cell.is_initialized());
  assert_eq!(cell.into_inner(), None);

  let empty: OnceCell<u32> = OnceCell::new();
  assert_eq!(empty.clone().get(), None);
}

#[test]
fn barrier_releases_waiters_when_the_last_participant_arrives() {
  let barrier = Barrier::new(2);
  assert_eq!(barrier.total(), 2);
  let (w1, probe1) = probe_waker();
  let mut first = pin!(barrier.wait());
  assert_eq!(poll_once(first.as_mut(), &w1), Poll::Pending);
  assert_eq!(barrier.arrived(), 1);
  assert_eq!(barrier.round(), 0);
  assert_eq!(probe1.wake_cnt.get(), 0);

  let (w2, _probe2) = probe_waker();
  let mut second = pin!(barrier.wait());
  assert_eq!(poll_once(second.as_mut(), &w2), Poll::Ready(true));
  assert_eq!(barrier.arrived(), 0);
  assert_eq!(barrier.round(), 1);
  assert_eq!(probe1.wake_cnt.get(), 1);

  assert_eq!(poll_once(first.as_mut(), &w1), Poll::Ready(false));
  // A resolved future reports no further arrival.
  assert_eq!(poll_once(first.as_mut(), &w1), Poll::Ready(false));
  assert_eq!(barrier.arrived(), 0);
  assert_eq!(barrier.round(), 1);
}

#[test]
fn barrier_wakes_every_earlier_waiter() {
  let barrier = Barrier::new(3);
  let (w1, probe1) = probe_waker();
  let (w2, probe2) = probe_waker();
  let mut f1 = pin!(barrier.wait());
  let mut f2 = pin!(barrier.wait());
  assert_eq!(poll_once(f1.as_mut(), &w1), Poll::Pending);
  assert_eq!(poll_once(f2.as_mut(), &w2), Poll::Pending);
  assert_eq!(barrier.arrived(), 2);

  let (w3, probe3) = probe_waker();
  let mut f3 = pin!(barrier.wait());
  assert_eq!(poll_once(f3.as_mut(), &w3), Poll::Ready(true));
  assert_eq!(probe1.wake_cnt.get(), 1);
  assert_eq!(probe2.wake_cnt.get(), 1);
  assert_eq!(probe3.wake_cnt.get(), 0);

  assert_eq!(poll_once(f1.as_mut(), &w1), Poll::Ready(false));
  assert_eq!(poll_once(f2.as_mut(), &w2), Poll::Ready(false));
  assert_eq!(barrier.round(), 1);
  assert_eq!(barrier.arrived(), 0);
}

#[test]
fn barrier_completes_successive_rounds() {
  let barrier = Barrier::new(2);
  for expect_round in 1..=3u64 {
    let (waker, _probe) = probe_waker();
    let mut f1 = pin!(barrier.wait());
    assert_eq!(poll_once(f1.as_mut(), &waker), Poll::Pending);
    let mut f2 = pin!(barrier.wait());
    assert_eq!(poll_once(f2.as_mut(), &waker), Poll::Ready(true));
    assert_eq!(poll_once(f1.as_mut(), &waker), Poll::Ready(false));
    assert_eq!(barrier.round(), expect_round);
    assert_eq!(barrier.arrived(), 0);
  }
}

#[test]
fn barrier_refunds_an_arrival_whose_future_is_dropped() {
  let barrier = Barrier::new(2);
  let (waker, _probe) = probe_waker();
  {
    let mut first = pin!(barrier.wait());
    assert_eq!(poll_once(first.as_mut(), &waker), Poll::Pending);
    assert_eq!(barrier.arrived(), 1);
  }
  assert_eq!(barrier.arrived(), 0);
  assert_eq!(barrier.round(), 0);

  // The round still completes with the two participants that remain.
  let mut a = pin!(barrier.wait());
  let mut b = pin!(barrier.wait());
  assert_eq!(poll_noop(a.as_mut()), Poll::Pending);
  assert_eq!(poll_noop(b.as_mut()), Poll::Ready(true));
  assert_eq!(barrier.round(), 1);
}

#[test]
fn barrier_with_one_participant_completes_immediately() {
  let barrier = Barrier::new(1);
  let mut f = pin!(barrier.wait());
  assert_eq!(poll_noop(f.as_mut()), Poll::Ready(true));
  assert_eq!(barrier.round(), 1);

  // A zero total behaves like one participant.
  let zero = Barrier::new(0);
  assert_eq!(zero.total(), 1);
  let mut g = pin!(zero.wait());
  assert_eq!(poll_noop(g.as_mut()), Poll::Ready(true));
  assert_eq!(zero.round(), 1);
}
