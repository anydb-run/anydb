//! Remote advisory-lock replay behaviour.

use core::{
  cell::RefCell,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::rc::Rc;

use anydb_sysview::{
  AdvisoryCall, AdvisoryFuture, AdvisoryKey, AdvisoryOp, AdvisoryRemote, AdvisoryReply,
};

/// Operations observed by the test host callback.
type SeenOpLi = Rc<RefCell<Vec<AdvisoryOp>>>;

fn block_on<F: Future>(future: F) -> F::Output {
  let mut future = pin!(future);
  let mut context = Context::from_waker(Waker::noop());
  loop {
    match future.as_mut().poll(&mut context) {
      Poll::Ready(value) => return value,
      Poll::Pending => {}
    }
  }
}

fn remote(reply: AdvisoryReply) -> (AdvisoryRemote, SeenOpLi) {
  let seen = Rc::new(RefCell::new(Vec::new()));
  let recorded = Rc::clone(&seen);
  let call = AdvisoryCall::new(Rc::new(move |op| {
    recorded.borrow_mut().push(op);
    Box::pin(async move { Ok(reply) }) as AdvisoryFuture
  }));
  (AdvisoryRemote::new(call), seen)
}

#[test]
fn replays_multiple_advisory_operations_across_suspends() {
  let (remote, seen) = remote(AdvisoryReply::Granted);
  let first = AdvisoryOp::Acquire {
    key: AdvisoryKey::Big(1),
    xact: false,
    blocking: true,
    shared: false,
  };
  let second = AdvisoryOp::Acquire {
    key: AdvisoryKey::Big(2),
    xact: false,
    blocking: true,
    shared: true,
  };

  assert_eq!(remote.take_reply(first), None);
  assert!(remote.request(first).is_err());
  block_on(remote.run_pending()).expect("first operation resolves");
  assert_eq!(seen.borrow().as_slice(), &[first]);

  remote.reset_cursor();
  assert_eq!(remote.take_reply(first), Some(AdvisoryReply::Granted));
  assert_eq!(remote.take_reply(second), None);
  assert!(remote.request(second).is_err());
  block_on(remote.run_pending()).expect("second operation resolves");
  assert_eq!(seen.borrow().as_slice(), &[first, second]);

  remote.reset_cursor();
  assert_eq!(remote.take_reply(first), Some(AdvisoryReply::Granted));
  assert_eq!(remote.take_reply(second), Some(AdvisoryReply::Granted));
  assert_eq!(remote.take_reply(second), None);

  remote.reset_eval();
  assert!(!remote.has_pending());
  assert_eq!(remote.take_reply(first), None);
}

#[test]
fn shared_acquire_and_unlock_forward_with_their_mode() {
  let (remote, seen) = remote(AdvisoryReply::Granted);
  let acquire = AdvisoryOp::Acquire {
    key: AdvisoryKey::Big(7),
    xact: false,
    blocking: false,
    shared: true,
  };
  assert!(remote.request(acquire).is_err());
  block_on(remote.run_pending()).expect("shared acquisition resolves");

  let unlock = AdvisoryOp::Unlock {
    key: AdvisoryKey::Big(7),
    shared: true,
  };
  remote.reset_cursor();
  assert_eq!(remote.take_reply(acquire), Some(AdvisoryReply::Granted));
  assert!(remote.request(unlock).is_err());
  block_on(remote.run_pending()).expect("shared unlock resolves");

  assert_eq!(seen.borrow().as_slice(), &[acquire, unlock]);
}

#[test]
fn reset_cursor_replays_the_same_reply_again() {
  let (remote, seen) = remote(AdvisoryReply::Denied);
  let op = AdvisoryOp::Unlock {
    key: AdvisoryKey::Pair(1, 2),
    shared: true,
  };
  assert!(remote.request(op).is_err());
  block_on(remote.run_pending()).expect("operation resolves");
  remote.reset_cursor();
  assert_eq!(remote.take_reply(op), Some(AdvisoryReply::Denied));
  remote.reset_cursor();
  assert_eq!(remote.take_reply(op), Some(AdvisoryReply::Denied));
  assert_eq!(seen.borrow().len(), 1);
}
