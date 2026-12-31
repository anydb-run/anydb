use std::rc::Rc;

use hio_slab::DeferQueue;

#[test]
fn reentrant_push_keeps_the_drained_allocation() {
  let queue = DeferQueue::<(), u8>::new();
  for item in 0..32 {
    queue.push((), item);
  }
  let cap = queue.capacity();
  let mut seen = 0;
  queue.drain_with(|_, _| {
    seen += 1;
    if seen == 1 {
      queue.push((), 99);
    }
  });
  assert_eq!(seen, 32);
  let mut tail = Vec::new();
  queue.drain_with(|_, item| tail.push(item));
  assert_eq!(tail, [99]);
  assert!(queue.is_empty());
  assert!(queue.capacity() >= cap);
}

#[test]
fn drain_owner_keeps_other_owners_and_predicate_rejects_in_place() {
  let queue = DeferQueue::<Rc<u8>, u8>::new();
  let one = Rc::new(1);
  let two = Rc::new(2);
  for (owner, item) in [
    (one.clone(), 10),
    (two.clone(), 20),
    (one.clone(), 11),
    (one.clone(), 21),
    (two.clone(), 22),
  ] {
    queue.push(owner, item);
  }
  let mut drained = Vec::new();
  queue.drain_owner_if(&one, |item| *item < 20, |item| drained.push(item));
  assert_eq!(drained, [10, 11]);
  assert!(!queue.is_empty());
  let kept: Vec<_> = queue
    .take_all()
    .into_iter()
    .map(|(owner, item)| (Rc::as_ptr(&owner), item))
    .collect();
  assert_eq!(
    kept,
    [
      (Rc::as_ptr(&two), 20),
      (Rc::as_ptr(&one), 21),
      (Rc::as_ptr(&two), 22)
    ]
  );
  assert!(queue.is_empty());
}

#[test]
fn drain_owner_appends_reentrant_push_after_survivors() {
  let queue = DeferQueue::<Rc<u8>, u8>::new();
  let one = Rc::new(1);
  let two = Rc::new(2);
  queue.push(one.clone(), 10);
  queue.push(two.clone(), 20);
  let mut drained = Vec::new();
  queue.drain_owner(&one, |item| {
    drained.push(item);
    queue.push(one.clone(), 11);
  });
  assert_eq!(drained, [10]);
  let kept: Vec<_> = queue
    .take_all()
    .into_iter()
    .map(|(owner, item)| (Rc::as_ptr(&owner), item))
    .collect();
  assert_eq!(kept, [(Rc::as_ptr(&two), 20), (Rc::as_ptr(&one), 11)]);
}
