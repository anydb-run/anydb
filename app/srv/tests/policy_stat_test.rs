//! Policy cache counters observe cache hits, coalescing, refreshes and rejects.

use std::{
  future::Future,
  num::NonZeroU32,
  pin::pin,
  task::{Context, Poll, Waker},
  time::Duration,
};

use anydb_base::{
  OrgId, RoleId, UserId,
  cpu::{GroupCache, GroupCacheStat, GroupPolicy},
};

fn ready<F: Future>(f: F) -> F::Output {
  let mut cx = Context::from_waker(Waker::noop());
  match pin!(f).as_mut().poll(&mut cx) {
    Poll::Ready(out) => out,
    Poll::Pending => unreachable!(),
  }
}

#[test]
fn cache_hit_and_merge_are_counted() {
  let (cache, mut queue) = GroupCache::channel(Duration::from_secs(60));
  let policy = GroupPolicy::default();
  assert!(policy.cache_stat().is_none());
  policy.attach(cache);
  let org = OrgId::new(1);
  let role = RoleId::new(2);
  let user = Some(UserId::new(3));
  let mut cx = Context::from_waker(Waker::noop());

  // A cold lookup is neither a hit nor a merge until its response arrives.
  let mut first = pin!(policy.resolve(org, role, user));
  assert!(first.as_mut().poll(&mut cx).is_pending());
  let lookup = queue.try_recv().unwrap();
  assert_eq!(policy.cache_stat().unwrap(), GroupCacheStat::default());

  // A concurrent caller shares the in-flight lookup.
  let mut merged = pin!(policy.resolve(org, role, user));
  assert!(merged.as_mut().poll(&mut cx).is_pending());
  assert_eq!(policy.cache_stat().unwrap().merge, 1);
  let paid = NonZeroU32::new(30_000);
  lookup.complete(paid);
  assert_eq!(ready(first).unwrap(), paid);
  assert_eq!(ready(merged).unwrap(), paid);
  assert!(queue.try_recv().is_err());

  // Settled entries hit without touching storage.
  assert_eq!(ready(policy.resolve(org, role, user)).unwrap(), paid);
  assert_eq!(ready(policy.resolve(org, role, user)).unwrap(), paid);
  let stat = policy.cache_stat().unwrap();
  assert_eq!(stat.hit, 2);
  assert_eq!(stat.merge, 1);
  assert_eq!(stat.refresh, 0);
  assert_eq!(stat.reject, 0);
}

#[test]
fn active_refresh_and_failed_policy_are_counted() {
  let ttl = Duration::from_secs(60);
  let (cache, mut queue) = GroupCache::channel(ttl);
  let policy = GroupPolicy::default();
  policy.attach(cache);
  let org = OrgId::new(5);
  let role = RoleId::new(6);
  let user = Some(UserId::new(7));
  let mut cx = Context::from_waker(Waker::noop());

  let mut first = pin!(policy.resolve(org, role, user));
  assert!(first.as_mut().poll(&mut cx).is_pending());
  let mut aging = queue.try_recv().unwrap();
  aging.started -= ttl / 2;
  let paid = NonZeroU32::new(500);
  aging.complete(paid);
  assert_eq!(ready(first).unwrap(), paid);
  assert_eq!(policy.cache_stat().unwrap().refresh, 0);

  // The first active use schedules one refresh and still returns the old value.
  assert_eq!(ready(policy.resolve(org, role, user)).unwrap(), paid);
  let stat = policy.cache_stat().unwrap();
  assert_eq!(stat.hit, 1);
  assert_eq!(stat.refresh, 1);
  let refresh = queue.try_recv().unwrap();
  assert!(queue.try_recv().is_err());

  // Callers during the refresh coalesce instead of scheduling more reads.
  assert_eq!(ready(policy.resolve(org, role, user)).unwrap(), paid);
  assert_eq!(policy.cache_stat().unwrap().merge, 1);
  assert!(queue.try_recv().is_err());

  // A failed refresh rejects waiting and cached-failure lookups.
  refresh.complete(None);
  assert!(ready(policy.resolve(org, role, user)).is_err());
  assert!(ready(policy.resolve(org, role, user)).is_err());
  let stat = policy.cache_stat().unwrap();
  assert_eq!(stat.reject, 2);
  assert_eq!(stat.refresh, 1);
}

#[test]
fn idle_entries_never_increment_refresh() {
  let ttl = Duration::from_secs(60);
  let (cache, mut queue) = GroupCache::channel(ttl);
  let policy = GroupPolicy::default();
  policy.attach(cache);
  let mut cx = Context::from_waker(Waker::noop());
  let resolve = || policy.resolve(OrgId::new(8), RoleId::new(9), Some(UserId::new(10)));
  let mut first = pin!(resolve());
  assert!(first.as_mut().poll(&mut cx).is_pending());
  let mut lookup = queue.try_recv().unwrap();
  lookup.started -= ttl / 2;
  let paid = NonZeroU32::new(500);
  lookup.complete(paid);
  assert_eq!(ready(first).unwrap(), paid);
  assert!(queue.try_recv().is_err());
  assert_eq!(policy.cache_stat().unwrap().refresh, 0);
}

#[test]
fn attach_policy_reads_effective_limit_from_tikv_admin_plane() {
  use anydb_admin_core::{AdminIdentity, GroupAdminSpi as _, OrgAdminSpi as _, TiKvAdminPlane};
  use anydb_base::{RoleScope, TimeoutBudget};
  use anydb_kv_mock::{MockCluster, MockTiKvClient};
  use anydb_org::{DEFAULT_ORG, seed_org_id};
  use anydb_srv::server::scope::ModuleScope;
  use hio::MockRuntime;

  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").expect("codec");
    let client = MockTiKvClient::new(cluster, codec);
    let plane = TiKvAdminPlane::new(client, seed_org_id(DEFAULT_ORG), DEFAULT_ORG);
    let budget = TimeoutBudget::empty();
    let plat = AdminIdentity {
      org_id: seed_org_id(DEFAULT_ORG),
      org_name: DEFAULT_ORG.to_owned(),
      role_id: RoleId::new(1),
      role_name: "root".to_owned(),
      user_id: None,
      scope: RoleScope::OrgAdmin,
      platform: true,
    };
    plane
      .init_default_groups(&plat, budget)
      .await
      .expect("init");
    let org = plane.org_ensure(&plat, 1, 77, budget).await.expect("org");
    plane
      .set_group(&plat, 9, 4_200, budget)
      .await
      .expect("set group 9");
    plane
      .grant_org_group(&plat, org, 9, budget)
      .await
      .expect("grant 9");

    let policy = GroupPolicy::default();
    let scope = ModuleScope::new();
    scope
      .attach_policy(&policy, plane.clone())
      .expect("attach policy");
    let default_limit = policy
      .resolve(org, RoleId::new(1), None)
      .await
      .expect("default limit");
    assert_eq!(default_limit.expect("non-zero limit").get(), 1_000);
  });
}
