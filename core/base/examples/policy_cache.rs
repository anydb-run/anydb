//! Print policy cache hit, merge, refresh and reject counters from an example run.

use std::{
  io::{self, Write},
  num::NonZeroU32,
  time::Duration,
};

use anydb_base::{
  OrgId, Result, RoleId, UserId,
  cpu::{GroupCache, GroupPolicy},
};
use hio::{MockRuntime, join};

fn main() -> Result<()> {
  let ttl = Duration::from_secs(60);
  let (cache, mut queue) = GroupCache::channel(ttl);
  let policy = GroupPolicy::default();
  policy.attach(cache);
  let org = OrgId::new(1);
  let role = RoleId::new(2);
  let user = Some(UserId::new(3));
  MockRuntime::new()?.block_on(async {
    // Two concurrent callers share one cold lookup. The entry is aged past
    // half its TTL so the next hit also schedules one background refresh.
    let lookup = async {
      let mut request = queue.recv().await.expect("cold lookup");
      request.started -= ttl / 2;
      request.complete(NonZeroU32::new(1_000));
    };
    let (((), ()), ()) = join(
      join(
        async {
          let ms = policy
            .resolve(org, role, user)
            .await
            .unwrap()
            .unwrap()
            .get();
          assert_eq!(ms, 1_000);
        },
        async {
          let ms = policy
            .resolve(org, role, user)
            .await
            .unwrap()
            .unwrap()
            .get();
          assert_eq!(ms, 1_000);
        },
      ),
      lookup,
    )
    .await;
    let ms = policy
      .resolve(org, role, user)
      .await
      .unwrap()
      .unwrap()
      .get();
    assert_eq!(ms, 1_000);
    queue.recv().await.expect("refresh").complete(None);
    assert!(policy.resolve(org, role, user).await.is_err());
    let stat = policy.cache_stat().expect("attached cache");
    let _ = writeln!(
      io::stdout(),
      "policy_cache hit={} merge={} refresh={} reject={}",
      stat.hit,
      stat.merge,
      stat.refresh,
      stat.reject
    );
    assert_eq!(
      (stat.hit, stat.merge, stat.refresh, stat.reject),
      (1, 1, 1, 1)
    );
    Ok(())
  })
}
