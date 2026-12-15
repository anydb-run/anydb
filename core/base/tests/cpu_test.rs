use std::{
  cell::Cell,
  future::{Future, pending, poll_fn},
  hint::spin_loop,
  num::NonZeroU32,
  pin::pin,
  rc::Rc,
  task::{Context, Poll, Waker},
};

use anydb_base::{
  Error, Result, RoleId, TenantId,
  cpu::{CpuClock, CpuMeter, GroupPolicy, ThreadClock, checkpoint},
};

thread_local! {static NOW:Cell<u64>=const{Cell::new(0)};}
struct Clock;
impl CpuClock for Clock {
  fn thread_ns() -> Result<u64> {
    Ok(NOW.get())
  }
}

fn ready<F: Future>(f: F) -> F::Output {
  let mut cx = Context::from_waker(Waker::noop());
  match pin!(f).as_mut().poll(&mut cx) {
    Poll::Ready(out) => out,
    Poll::Pending => unreachable!(),
  }
}

#[test]
fn suspension_and_inline_requests_are_excluded() {
  NOW.set(0);
  let mut outer = CpuMeter::with_clock::<Clock>(NonZeroU32::new(1));
  let mut inner = CpuMeter::with_clock::<Clock>(NonZeroU32::new(1));
  let mut cx = Context::from_waker(Waker::noop());
  {
    let mut first = true;
    let mut task = pin!(outer.track(async {
      poll_fn(|_| {
        if first {
          first = false;
          NOW.set(400_000);
          Poll::Pending
        } else {
          Poll::Ready(())
        }
      })
      .await;
      inner
        .track(async {
          NOW.set(101_000_000);
          assert!(matches!(checkpoint(), Err(Error::CpuLimit)));
        })
        .await
        .unwrap();
      NOW.set(101_599_999);
      checkpoint().unwrap();
      NOW.set(101_600_000);
      assert!(matches!(checkpoint(), Err(Error::CpuLimit)));
    }));
    assert!(task.as_mut().poll(&mut cx).is_pending());
    NOW.set(100_000_000);
    checkpoint().unwrap();
    assert!(matches!(task.as_mut().poll(&mut cx), Poll::Ready(Ok(()))));
  }
  assert_eq!(outer.used_ns(), 1_000_000);
  assert_eq!(inner.used_ns(), 1_000_000);
  assert!(matches!(ready(outer.track(async {})), Err(Error::CpuLimit)));
  checkpoint().unwrap();
}

#[test]
fn cancellation_leaves_only_the_polled_work() {
  NOW.set(0);
  let mut meter = CpuMeter::with_clock::<Clock>(NonZeroU32::new(2));
  {
    let mut task = pin!(meter.run(async {
      NOW.set(7);
      pending::<()>().await;
    }));
    assert!(
      task
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending()
    );
    NOW.set(u64::MAX);
  }
  assert_eq!(meter.used_ns(), 7);
  checkpoint().unwrap();
  assert!(ready(meter.run(async { NOW.set(0) })).is_err());
  checkpoint().unwrap();
}

#[test]
fn group_refresh_affects_only_new_requests() {
  let policy = GroupPolicy::default();
  policy.enable();
  let tenant = TenantId::new(1);
  let login = RoleId::new(2);
  let group = Rc::new(Cell::new(NonZeroU32::new(30_000).unwrap()));
  policy.bind(tenant, login, Some(Rc::clone(&group)));
  let mut meter = CpuMeter::with_clock::<Clock>(policy.limit(tenant, login));
  group.set(NonZeroU32::new(1).unwrap());
  NOW.set(0);
  ready(meter.run(async {
    NOW.set(1_000_000);
    checkpoint().unwrap()
  }))
  .unwrap();
  assert_eq!(policy.limit(tenant, login), NonZeroU32::new(1));
  assert_eq!(policy.limit(TenantId::new(2), login), NonZeroU32::new(10));
  policy.bind(tenant, login, None);
  assert_eq!(policy.limit(tenant, login), NonZeroU32::new(10));
}

#[test]
fn actual_thread_clock_excludes_blocked_socket_time() {
  use std::{
    io::{ErrorKind, Read},
    net::{TcpListener, TcpStream},
    time::Duration,
  };
  let server = TcpListener::bind("127.0.0.1:0").unwrap();
  let mut client = TcpStream::connect(server.local_addr().unwrap()).unwrap();
  let (_peer, _) = server.accept().unwrap();
  client
    .set_read_timeout(Some(Duration::from_millis(80)))
    .unwrap();
  let mut meter = CpuMeter::new(NonZeroU32::new(30));
  ready(meter.run(async {
    let error = client.read_exact(&mut [0]).unwrap_err();
    assert!(matches!(
      error.kind(),
      ErrorKind::WouldBlock | ErrorKind::TimedOut
    ));
    let start = ThreadClock::thread_ns().unwrap();
    while ThreadClock::thread_ns().unwrap() - start < 200_000 {
      spin_loop()
    }
    checkpoint().unwrap();
  }))
  .unwrap();
  assert!((200_000..30_000_000).contains(&meter.used_ns()));
}

#[test]
fn pending_and_ready_overruns_interrupt_without_an_extra_poll() {
  let mut cx = Context::from_waker(Waker::noop());
  for suspend in [true, false] {
    NOW.set(0);
    let mut meter = CpuMeter::with_clock::<Clock>(NonZeroU32::new(1));
    let future = async {
      NOW.set(1_000_001);
      if suspend {
        pending::<()>().await
      }
    };
    assert!(matches!(
      pin!(meter.run(future)).as_mut().poll(&mut cx),
      Poll::Ready(Err(Error::CpuLimit))
    ));
    assert_eq!(meter.used_ns(), 1_000_001);
    checkpoint().unwrap();
  }
}

#[test]
fn policy_cache_coalesces_requests_and_keeps_legacy_logins_separate() {
  use std::time::Duration;

  use anydb_base::{UserId, cpu::GroupCache};
  let (cache, mut queue) = GroupCache::channel(Duration::from_secs(5));
  let pg = GroupPolicy::default();
  let valkey = GroupPolicy::default();
  pg.attach(Rc::clone(&cache));
  valkey.attach(cache);
  let tenant = TenantId::new(42);
  let user = UserId::new(7);
  let role = RoleId::new(7);
  let mut cx = Context::from_waker(Waker::noop());
  let mut a = pin!(pg.resolve(tenant, role, Some(user)));
  let mut b = pin!(valkey.resolve(tenant, RoleId::new(3), Some(user)));
  assert!(a.as_mut().poll(&mut cx).is_pending());
  assert!(b.as_mut().poll(&mut cx).is_pending());
  let lookup = queue.try_recv().unwrap();
  assert_eq!(lookup.owner, Some((tenant, user)));
  assert!(queue.try_recv().is_err());
  let ms = NonZeroU32::new(75);
  lookup.complete(ms);
  assert_eq!(ready(a).unwrap(), ms);
  assert_eq!(ready(b).unwrap(), ms);
  assert_eq!(ready(pg.resolve(tenant, role, Some(user))).unwrap(), ms);
  assert!(queue.try_recv().is_err());

  for (id, owner) in [(tenant, None), (TenantId::new(43), Some(user))] {
    let mut task = pin!(valkey.resolve(id, role, owner));
    assert!(task.as_mut().poll(&mut cx).is_pending());
    let lookup = queue.try_recv().unwrap();
    assert_eq!(lookup.owner, owner.map(|u| (id, u)));
    lookup.complete(None);
    assert!(ready(task).is_err());
  }
  assert_eq!(ready(pg.resolve(tenant, role, Some(user))).unwrap(), ms);
}

#[test]
fn active_group_refreshes_once_and_never_reuses_expired_permissions() {
  use std::time::Duration;

  use anydb_base::{UserId, cpu::GroupCache};
  let ttl = Duration::from_secs(60);
  let (cache, mut queue) = GroupCache::channel(ttl);
  let policy = GroupPolicy::default();
  policy.attach(cache);
  let mut cx = Context::from_waker(Waker::noop());
  let resolve = || policy.resolve(TenantId::new(1), RoleId::new(2), Some(UserId::new(3)));
  let mut first = pin!(resolve());
  assert!(first.as_mut().poll(&mut cx).is_pending());
  let paid = NonZeroU32::new(30_000);
  let mut read = queue.try_recv().unwrap();
  read.started -= ttl / 2;
  read.complete(paid);
  assert_eq!(ready(first).unwrap(), paid);
  assert_eq!(ready(resolve()).unwrap(), paid);
  assert_eq!(ready(resolve()).unwrap(), paid);
  let refresh = queue.try_recv().unwrap();
  assert!(queue.try_recv().is_err());
  refresh.complete(None);
  assert!(ready(resolve()).is_err());

  // A policy can expire while the caller is waiting to be scheduled.
  let (cache, mut queue) = GroupCache::channel(ttl);
  policy.attach(cache);
  let mut task = pin!(resolve());
  assert!(task.as_mut().poll(&mut cx).is_pending());
  let mut stale = queue.try_recv().unwrap();
  stale.started -= ttl;
  stale.complete(paid);
  assert!(ready(task).is_err());
  let mut retry = pin!(resolve());
  assert!(retry.as_mut().poll(&mut cx).is_pending());
  let free = NonZeroU32::new(10);
  queue.try_recv().unwrap().complete(free);
  assert_eq!(ready(retry).unwrap(), free);
}
