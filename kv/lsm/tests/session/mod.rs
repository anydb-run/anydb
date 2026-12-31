mod store;

use core::{
  array::from_fn,
  future::Future,
  pin::pin,
  task::{Context, Waker},
};
use std::{
  rc::Rc,
  sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
  },
  task::Wake,
};

use anydb_spi_obj::{ObjErr, ObjKey, ObjResult, ObjStore, PutCond, RangeSpec};
use hio_sync::Notify;
use store::SessionTrackObj;

use super::SstReadSession;

#[derive(Default)]
struct WakeFlag(AtomicBool);

impl Wake for WakeFlag {
  fn wake(self: Arc<Self>) {
    self.0.store(true, Ordering::Relaxed);
  }
}

fn gated_store() -> (SessionTrackObj, Rc<Notify>) {
  let gate = Rc::new(Notify::new());
  let store = SessionTrackObj {
    gate: Some(gate.clone()),
    ..SessionTrackObj::default()
  };
  (store, gate)
}

#[hio::test]
async fn long_key_is_borrowed_across_concurrent_and_sequential_ranges() -> ObjResult<()> {
  let (store, gate) = gated_store();
  let key = ObjKey::parse(&"k".repeat(4096))?;
  let bytes: [u8; 32] = from_fn(|i| i as u8);
  store.put(&key, &bytes, PutCond::if_absent()).await?;
  let session = SstReadSession::new(&store, &key);
  let read = |off| session.range_read(RangeSpec { off, len: 1 });
  let mut first = pin!(read(0));
  let mut second = pin!(read(1));
  let mut cx = Context::from_waker(Waker::noop());
  assert!(first.as_mut().poll(&mut cx).is_pending());
  assert!(second.as_mut().poll(&mut cx).is_pending());
  assert_eq!(store.open_session_cnt.get(), 1);
  gate.notify_one();
  assert_eq!(first.await?, [0]);
  assert_eq!(second.await?, [1]);
  // Compare the retained key too. A temporary copy may reuse a freed allocation's address.
  assert_eq!(
    session.session.get().map(|s| s.key().as_str().as_ptr()),
    Some(store.opened_key.get())
  );
  for off in 2..32 {
    assert_eq!(read(off).await?, [off as u8]);
  }
  assert_eq!(store.open_session_cnt.get(), 1);
  assert_eq!(store.session_range_cnt.get(), 32);
  Ok(())
}

#[hio::test]
async fn failed_and_cancelled_open_can_retry() -> ObjResult<()> {
  let (store, gate) = gated_store();
  let key = ObjKey::parse("session/retry")?;
  let session = SstReadSession::new(&store, &key);
  let read = || session.range_read(RangeSpec { off: 0, len: 1 });
  gate.notify_one();
  assert!(matches!(read().await, Err(ObjErr::NotFound)));
  store.put(&key, b"x", PutCond::if_absent()).await?;
  let mut waiter = pin!(read());
  let wake = Arc::new(WakeFlag::default());
  let waker = Waker::from(wake.clone());
  {
    let mut opening = pin!(read());
    let mut cx = Context::from_waker(Waker::noop());
    assert!(opening.as_mut().poll(&mut cx).is_pending());
    assert!(
      waiter
        .as_mut()
        .poll(&mut Context::from_waker(&waker))
        .is_pending()
    );
    assert!(!wake.0.load(Ordering::Relaxed));
    assert_eq!(store.open_session_cnt.get(), 2);
  }
  assert!(wake.0.load(Ordering::Relaxed));
  gate.notify_one();
  assert_eq!(waiter.await?, b"x");
  assert_eq!(read().await?, b"x");
  assert_eq!(store.open_session_cnt.get(), 3);
  Ok(())
}
