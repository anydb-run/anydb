//! Hierarchical cancellation through `AbortToken::child`.

use core::{
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};

use hio_sync::AbortSource;

mod support;

use support::{poll_once, probe_waker};

fn poll_noop<F: Future>(fut: Pin<&mut F>) -> Poll<F::Output> {
  fut.poll(&mut Context::from_waker(Waker::noop()))
}

#[test]
fn parent_abort_cascades_to_every_descendant() {
  let src = AbortSource::new();
  let child = src.token().child();
  let grandchild = child.token().child();
  assert!(!child.is_aborted());
  assert!(!grandchild.is_aborted());
  assert_ne!(src.id(), child.id());
  assert_ne!(child.id(), grandchild.id());

  let child_tok = child.token();
  let grand_tok = grandchild.token();
  let (w_child, probe_child) = probe_waker();
  let (w_grand, probe_grand) = probe_waker();
  let mut child_fut = pin!(child_tok.aborted());
  let mut grand_fut = pin!(grand_tok.aborted());
  assert_eq!(poll_once(child_fut.as_mut(), &w_child), Poll::Pending);
  assert_eq!(poll_once(grand_fut.as_mut(), &w_grand), Poll::Pending);

  src.abort();
  assert!(src.check().is_err());
  assert!(child.is_aborted());
  assert!(grandchild.is_aborted());
  assert!(child_tok.check().is_err());
  assert!(grand_tok.check().is_err());
  assert_eq!(probe_child.wake_cnt.get(), 1);
  assert_eq!(probe_grand.wake_cnt.get(), 1);
  assert_eq!(poll_once(child_fut.as_mut(), &w_child), Poll::Ready(()));
  assert_eq!(poll_once(grand_fut.as_mut(), &w_grand), Poll::Ready(()));
}

#[test]
fn child_abort_leaves_the_parent_and_siblings_active() {
  let src = AbortSource::new();
  let parent = src.token();
  let left = parent.child();
  let right = parent.child();
  let grand = left.token().child();

  let right_tok = right.token();
  let (w_right, probe_right) = probe_waker();
  let mut right_fut = pin!(right_tok.aborted());
  assert_eq!(poll_once(right_fut.as_mut(), &w_right), Poll::Pending);

  left.abort();
  assert!(left.is_aborted());
  assert!(grand.is_aborted(), "a child abort reaches its own subtree");
  assert!(!right.is_aborted());
  assert!(!parent.is_aborted());
  assert!(!src.is_aborted());
  assert_eq!(probe_right.wake_cnt.get(), 0);
  assert_eq!(poll_once(right_fut.as_mut(), &w_right), Poll::Pending);

  src.abort();
  assert!(right.is_aborted());
  assert_eq!(probe_right.wake_cnt.get(), 1);
  assert_eq!(poll_once(right_fut.as_mut(), &w_right), Poll::Ready(()));
}

#[test]
fn child_created_after_abort_starts_aborted() {
  let src = AbortSource::new();
  src.abort();
  let late = src.token().child();
  assert!(late.is_aborted());
  let deeper = late.token().child();
  assert!(deeper.is_aborted());

  let late_tok = late.token();
  let mut fut = pin!(late_tok.aborted());
  assert_eq!(poll_noop(fut.as_mut()), Poll::Ready(()));
}

#[test]
fn dropped_child_stops_receiving_aborts() {
  let src = AbortSource::new();
  let parent = src.token();
  let kept = parent.child();
  {
    let dropped = parent.child();
    assert!(!dropped.is_aborted());
  }
  // Pruning on the next registration keeps the child list proportional to the
  // live subtrees.
  let _other = parent.child();
  src.abort();
  assert!(kept.is_aborted());
  assert!(parent.is_aborted());
}
