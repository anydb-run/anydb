use super::*;

#[test]
fn signal_kind_index_and_bit_roundtrip() {
  let kind_li = [
    SignalKind::Interrupt,
    SignalKind::Terminate,
    SignalKind::Hangup,
    SignalKind::Quit,
    SignalKind::Close,
    SignalKind::Logoff,
    SignalKind::WindowResize,
    SignalKind::User1,
    SignalKind::User2,
    SignalKind::Child,
    SignalKind::Pipe,
    SignalKind::Alarm,
    SignalKind::Continue,
  ];
  assert_eq!(kind_li.len(), SignalKind::COUNT);

  for (index, kind) in kind_li.iter().enumerate() {
    assert_eq!(kind.index(), index);
    assert_eq!(*kind as u8 as usize, index);
    assert_eq!(SignalKind::from_index(index), Some(*kind));
    assert_eq!(kind.bit(), 1u16 << index);
    assert_eq!(kind.as_set(), SignalSet::from_kind(*kind));
    assert_eq!(SignalSet::from(*kind), kind.as_set());
  }

  assert_eq!(SignalKind::from_index(SignalKind::COUNT), None);
  assert_eq!(SignalKind::from_index(SignalKind::COUNT + 1), None);
  assert_eq!(SignalKind::from_index(usize::MAX), None);
}

#[test]
fn signal_set_bitwise_contract() {
  let set = SignalSet::INTERRUPT | SignalKind::Pipe.as_set();
  assert_eq!(
    set.raw(),
    SignalKind::Interrupt.bit() | SignalKind::Pipe.bit()
  );
  assert_eq!(set.len(), 2);
  assert!(set.contains(SignalKind::Interrupt));
  assert!(!set.contains(SignalKind::Terminate));
  assert_eq!(set.first(), Some(SignalKind::Interrupt));
  assert_eq!(set.intersect(SignalSet::TERM), SignalSet::INTERRUPT);
  assert_eq!(
    set.difference(SignalSet::INTERRUPT),
    SignalKind::Pipe.as_set()
  );
  assert_eq!(set.union(SignalKind::Terminate.as_set()).len(), 3);
  assert_eq!(set.with(SignalKind::Pipe), set);
  assert_eq!(set.without(SignalKind::Pipe), SignalSet::INTERRUPT);

  assert!(SignalSet::EMPTY.is_empty());
  assert_eq!(SignalSet::EMPTY.len(), 0);
  assert_eq!(SignalSet::EMPTY.first(), None);
  assert!(!SignalSet::EMPTY.contains(SignalKind::Interrupt));
  assert_eq!(
    SignalSet::TERM,
    SignalSet::INTERRUPT | SignalKind::Terminate.as_set()
  );
  assert_eq!(SignalSet::RELOAD, SignalKind::Hangup.as_set());
  assert_eq!(
    SignalSet::SHUTDOWN,
    SignalSet::INTERRUPT
      | SignalKind::Terminate.as_set()
      | SignalKind::Quit.as_set()
      | SignalKind::Close.as_set()
      | SignalKind::Logoff.as_set()
  );
  assert_eq!(SignalSet::SHUTDOWN.len(), 5);
  assert!(!SignalSet::SHUTDOWN.contains(SignalKind::Hangup));
  assert!(!SignalSet::SHUTDOWN.contains(SignalKind::WindowResize));
  assert!(SignalSet::SHUTDOWN.intersect(SignalSet::RELOAD).is_empty());
  assert_eq!(SignalSet::ALL.len(), SignalKind::COUNT);
  assert_eq!(SignalSet::ALL.raw(), (1u16 << SignalKind::COUNT) - 1);

  // Undefined high bits are dropped by `from_raw`.
  assert_eq!(SignalSet::from_raw(0), SignalSet::EMPTY);
  assert_eq!(SignalSet::from_raw(u16::MAX), SignalSet::ALL);
  assert_eq!(SignalSet::from_raw(0x8000), SignalSet::EMPTY);
  assert_eq!(
    SignalSet::from_raw(SignalSet::ALL.raw() | 0xFF00),
    SignalSet::ALL
  );

  let mut acc = SignalSet::EMPTY;
  acc |= SignalKind::Child.as_set();
  acc |= SignalKind::Hangup.as_set();
  assert_eq!(
    acc,
    SignalKind::Child.as_set() | SignalKind::Hangup.as_set()
  );
  acc &= SignalKind::Child.as_set();
  assert_eq!(acc, SignalKind::Child.as_set());
}

/// Returns the remaining length and head of an exact-size signal iterator.
fn iter_summary<I>(mut it: I) -> (usize, Option<SignalKind>)
where
  I: ExactSizeIterator<Item = SignalKind> + Copy,
{
  let len = it.len();
  (len, it.next())
}

#[test]
fn signal_set_iteration_contract() {
  let set = SignalKind::Hangup.as_set() | SignalKind::User2.as_set() | SignalKind::Pipe.as_set();
  let mut iter: SignalSetIter = set.iter();
  assert_eq!(iter.len(), 3);
  assert_eq!(iter.size_hint(), (3, Some(3)));
  assert_eq!(iter.next(), Some(SignalKind::Hangup));
  assert_eq!(iter.size_hint(), (2, Some(2)));
  assert_eq!(iter.next(), Some(SignalKind::User2));
  assert_eq!(iter.next(), Some(SignalKind::Pipe));
  assert_eq!(iter.next(), None);
  assert_eq!(iter.next(), None);
  assert_eq!(iter.len(), 0);

  assert_eq!(
    iter_summary(SignalSet::ALL.iter()),
    (SignalKind::COUNT, Some(SignalKind::Interrupt))
  );
  assert_eq!(iter_summary(SignalSet::EMPTY.iter()), (0, None));

  // A full pass yields every kind once, in ascending index order.
  let all: Vec<SignalKind> = SignalSet::ALL.iter().collect();
  assert_eq!(all.len(), SignalKind::COUNT);
  assert!(
    all
      .iter()
      .enumerate()
      .all(|(index, kind)| kind.index() == index)
  );

  let collected: Vec<SignalKind> = set.into_iter().collect();
  assert_eq!(
    collected,
    [SignalKind::Hangup, SignalKind::User2, SignalKind::Pipe]
  );

  let mut rest = SignalSet::INTERRUPT | SignalKind::Terminate.as_set() | SignalKind::Alarm.as_set();
  assert_eq!(rest.pop_first(), Some(SignalKind::Interrupt));
  assert_eq!(rest.pop_first(), Some(SignalKind::Terminate));
  assert_eq!(rest.pop_first(), Some(SignalKind::Alarm));
  assert_eq!(rest.pop_first(), None);
  assert!(rest.is_empty());
}

#[test]
fn signal_driver_stream_contract() {
  let drv = DummyDriver;
  let supported = drv.cap().signal;
  assert!(supported.contains(SignalKind::Interrupt));
  assert!(supported.contains(SignalKind::Child));
  assert!(!supported.contains(SignalKind::Alarm));

  let sig = drv.signal_open(SignalSet::TERM).expect("signal open");
  let first = poll_ready(drv.signal_next(&sig)).expect("signal next");
  assert_eq!(first, SignalKind::Interrupt);
  drv.signal_close(sig).expect("signal close");

  let empty = drv.signal_open(SignalSet::EMPTY).expect("empty open");
  assert!(poll_ready(drv.signal_next(&empty)).is_err());
  drv.signal_close(empty).expect("empty close");
}
