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
  Error, OrgId, Result, RoleId,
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
fn nested_children_share_one_group_budget() {
  NOW.set(0);
  let mut parent = CpuMeter::with_clock::<Clock>(NonZeroU32::new(1));
  let mut child = parent.child();
  let mut grandchild = child.child();
  ready(grandchild.track(async { NOW.set(600_000) })).unwrap();
  assert_eq!(grandchild.used_ns(), 600_000);
  assert_eq!(child.used_ns(), 0);
  assert_eq!(parent.used_ns(), 0);
  ready(child.track(async { NOW.set(900_000) })).unwrap();
  assert_eq!(child.used_ns(), 300_000);
  parent.check().unwrap();
  assert!(matches!(
    ready(parent.run(async { NOW.set(1_000_001) })),
    Err(Error::CpuLimit)
  ));
  assert_eq!(parent.used_ns(), 100_001);
  assert!(matches!(grandchild.check(), Err(Error::CpuLimit)));
}

#[test]
fn child_overrun_stops_parent_and_parent_budget_covers_children() {
  NOW.set(0);
  let mut parent = CpuMeter::with_clock::<Clock>(NonZeroU32::new(1));
  let mut worker = parent.child();
  assert!(matches!(
    ready(worker.run(async { NOW.set(1_200_000) })),
    Err(Error::CpuLimit)
  ));
  assert_eq!(worker.used_ns(), 1_200_000);
  assert!(matches!(parent.check(), Err(Error::CpuLimit)));
  assert!(matches!(ready(parent.run(async {})), Err(Error::CpuLimit)));
}

#[test]
fn cancelled_worker_publishes_latest_poll_and_parent_absorbs() {
  NOW.set(0);
  let mut parent = CpuMeter::with_clock::<Clock>(NonZeroU32::new(1));
  let mut worker = parent.child();
  let published = Rc::new(Cell::new(0));
  let mut cx = Context::from_waker(Waker::noop());
  {
    let mut poll_cnt = 0;
    let mut task = pin!(worker.track_observed(
      Rc::clone(&published),
      poll_fn(move |_| -> Poll<()> {
        poll_cnt += 1;
        NOW.set(if poll_cnt == 1 { 250_000 } else { 400_000 });
        Poll::Pending
      }),
    ));
    assert!(task.as_mut().poll(&mut cx).is_pending());
    assert_eq!(published.get(), 250_000);
    assert!(task.as_mut().poll(&mut cx).is_pending());
    assert_eq!(published.get(), 400_000);
  }
  assert_eq!(published.get(), 400_000);
  assert_eq!(worker.used_ns(), 400_000);
  parent.absorb(published.get());
  assert_eq!(parent.used_ns(), 400_000);
  // The child already charged the shared budget, so absorbing must not double charge it.
  parent.check().unwrap();
  assert!(matches!(
    ready(parent.run(async { NOW.set(1_000_000) })),
    Err(Error::CpuLimit)
  ));
  assert_eq!(parent.used_ns(), 1_000_000);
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
  let org = OrgId::new(1);
  let login = RoleId::new(2);
  let group = Rc::new(Cell::new(NonZeroU32::new(30_000).unwrap()));
  policy.bind(org, login, Some(Rc::clone(&group)));
  let mut meter = CpuMeter::with_clock::<Clock>(policy.limit(org, login));
  group.set(NonZeroU32::new(1).unwrap());
  NOW.set(0);
  ready(meter.run(async {
    NOW.set(1_000_000);
    checkpoint().unwrap()
  }))
  .unwrap();
  assert_eq!(policy.limit(org, login), NonZeroU32::new(1));
  assert_eq!(policy.limit(OrgId::new(2), login), NonZeroU32::new(1_000));
  policy.bind(org, login, None);
  let mut free = CpuMeter::with_clock::<Clock>(policy.limit(org, login));
  NOW.set(0);
  let result = ready(free.run(async {
    NOW.set(999_999_999);
    checkpoint().unwrap();
    NOW.set(1_000_000_000);
    checkpoint()
  }));
  assert!(matches!(result, Err(Error::CpuLimit)));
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
fn synchronous_billing_charges_decode_and_encode_and_reset_reuses_parent() {
  NOW.set(0);
  let mut parent = CpuMeter::with_clock::<Clock>(NonZeroU32::new(1));
  let mut child = parent.child();
  let decoded = child
    .bill(|| {
      NOW.set(300_000);
      7_u32
    })
    .unwrap();
  assert_eq!(decoded, 7, "bill returns the section value");
  assert_eq!(child.used_ns(), 300_000);
  child.bill(|| NOW.set(1_000_001)).unwrap();
  assert!(matches!(child.check(), Err(Error::CpuLimit)));
  drop(child);
  parent.reset(NonZeroU32::new(2));
  assert_eq!(parent.used_ns(), 0);
  let mut next = parent.child();
  NOW.set(0);
  next.bill(|| NOW.set(500_000)).unwrap();
  assert_eq!(next.used_ns(), 500_000);
  assert!(next.check().is_ok(), "reset installs a fresh shared budget");
}

#[test]
fn wait_between_polls_is_not_billed() {
  NOW.set(0);
  let mut meter = CpuMeter::with_clock::<Clock>(NonZeroU32::new(1));
  let mut cx = Context::from_waker(Waker::noop());
  let mut poll_cnt = 0_u32;
  {
    let mut task = pin!(meter.track(async {
      poll_fn(|_| {
        poll_cnt += 1;
        if poll_cnt == 1 {
          NOW.set(120_000);
          Poll::Pending
        } else {
          NOW.set(NOW.get() + 300_000);
          Poll::Ready(())
        }
      })
      .await;
    }));
    assert!(task.as_mut().poll(&mut cx).is_pending());
    // Another task on the thread used 50 ms of CPU while this request waited
    // for socket readiness; only its own two polls are billable.
    NOW.set(50_000_000);
    assert!(task.as_mut().poll(&mut cx).is_ready());
  }
  assert_eq!(meter.used_ns(), 420_000);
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
  let org = OrgId::new(42);
  let user = UserId::new(7);
  let role = RoleId::new(7);
  let mut cx = Context::from_waker(Waker::noop());
  let mut a = pin!(pg.resolve(org, role, Some(user)));
  let mut b = pin!(valkey.resolve(org, RoleId::new(3), Some(user)));
  assert!(a.as_mut().poll(&mut cx).is_pending());
  assert!(b.as_mut().poll(&mut cx).is_pending());
  let lookup = queue.try_recv().unwrap();
  assert_eq!(lookup.owner, Some((org, user)));
  assert!(queue.try_recv().is_err());
  let ms = NonZeroU32::new(75);
  lookup.complete(ms);
  assert_eq!(ready(a).unwrap(), ms);
  assert_eq!(ready(b).unwrap(), ms);
  assert_eq!(ready(pg.resolve(org, role, Some(user))).unwrap(), ms);
  assert!(queue.try_recv().is_err());

  for (id, owner) in [(org, None), (OrgId::new(43), Some(user))] {
    let mut task = pin!(valkey.resolve(id, role, owner));
    assert!(task.as_mut().poll(&mut cx).is_pending());
    let lookup = queue.try_recv().unwrap();
    assert_eq!(lookup.owner, owner.map(|u| (id, u)));
    lookup.complete(None);
    assert!(ready(task).is_err());
  }
  assert_eq!(ready(pg.resolve(org, role, Some(user))).unwrap(), ms);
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
  let resolve = || policy.resolve(OrgId::new(1), RoleId::new(2), Some(UserId::new(3)));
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
  let free = NonZeroU32::new(1_000);
  queue.try_recv().unwrap().complete(free);
  assert_eq!(ready(retry).unwrap(), free);
}

#[test]
fn idle_group_entry_does_not_refresh_until_used() {
  use std::time::Duration;

  use anydb_base::{UserId, cpu::GroupCache};
  let ttl = Duration::from_secs(60);
  let (cache, mut queue) = GroupCache::channel(ttl);
  let policy = GroupPolicy::default();
  policy.attach(cache);
  let mut cx = Context::from_waker(Waker::noop());
  let resolve = || policy.resolve(OrgId::new(5), RoleId::new(6), Some(UserId::new(7)));
  let mut first = pin!(resolve());
  assert!(first.as_mut().poll(&mut cx).is_pending());
  let mut stale = queue.try_recv().unwrap();
  stale.started -= ttl / 2;
  let paid = NonZeroU32::new(500);
  stale.complete(paid);
  assert_eq!(ready(first).unwrap(), paid);
  // An idle entry issues no background refresh while it is not queried.
  assert!(queue.try_recv().is_err());
  // The next active hit returns the cached limit and coalesces one refresh.
  assert_eq!(ready(resolve()).unwrap(), paid);
  let refresh = queue.try_recv().unwrap();
  assert_eq!(ready(resolve()).unwrap(), paid);
  assert!(queue.try_recv().is_err());
  let updated = NonZeroU32::new(1_000);
  refresh.complete(updated);
  assert_eq!(ready(resolve()).unwrap(), updated);
  assert!(queue.try_recv().is_err());
}

#[test]
fn full_cold_load_queue_falls_back_instead_of_rejecting() {
  use std::time::Duration;

  use anydb_base::{UserId, cpu::GroupCache};
  let ttl = Duration::from_secs(60);
  let (cache, mut queue) = GroupCache::channel(ttl);
  assert_eq!(cache.capacity(), 65_536);
  let policy = GroupPolicy::default();
  policy.attach(Rc::clone(&cache));
  let mut cx = Context::from_waker(Waker::noop());

  // Seed one expired entry so we also verify stale-snapshot fallback.
  let stale_org = OrgId::new(900);
  let stale_user = Some(UserId::new(1));
  let mut seed = pin!(policy.resolve(stale_org, RoleId::new(1), stale_user));
  assert!(seed.as_mut().poll(&mut cx).is_pending());
  let mut seed_req = queue.try_recv().unwrap();
  seed_req.started -= ttl;
  let paid = NonZeroU32::new(4_200).unwrap();
  seed_req.complete(Some(paid));
  // Mark it settled with an expired timestamp directly via a fresh lookup wait.
  assert!(ready(seed).is_err());

  // Re-seed with a valid cached entry, then saturate the queue.
  let kept_org = OrgId::new(901);
  let kept_user = Some(UserId::new(2));
  let mut kept = pin!(policy.resolve(kept_org, RoleId::new(1), kept_user));
  assert!(kept.as_mut().poll(&mut cx).is_pending());
  queue.try_recv().unwrap().complete(Some(paid));
  assert_eq!(ready(kept).unwrap(), Some(paid));

  // Saturate all 256 pending slots.
  let mut pending_li = Vec::with_capacity(256);
  for idx in 1..=256_u64 {
    let mut fut = Box::pin(policy.resolve(OrgId::new(idx), RoleId::new(1), Some(UserId::new(idx))));
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    pending_li.push(fut);
  }

  // A brand-new cold lookup must fall back to the default group instead of failing.
  let fallback = ready(policy.resolve(OrgId::new(999), RoleId::new(1), Some(UserId::new(999))));
  assert_eq!(fallback.unwrap(), NonZeroU32::new(1_000));
  assert_eq!(policy.fallback_cnt(), 1);

  // Explicit invalidation helpers evict the targeted entries.
  GroupCache::invalidate_user_local(kept_org, UserId::new(2));
  let after_inval = ready(policy.resolve(kept_org, RoleId::new(1), kept_user));
  assert_eq!(after_inval.unwrap(), NonZeroU32::new(1_000));
  assert_eq!(policy.fallback_cnt(), 2);

  drop(pending_li);
  while queue.try_recv().is_ok() {}
}
