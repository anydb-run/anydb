use core::{cell::Cell, future::Future};

use anydb_base::{DatabaseId, TenantId};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{Error, SRandMember, SScanCfg, SScanCursor, ValkeyKeyspace, ValkeyStore};
use hio::MockRuntime;

thread_local! {
  static NOW_MS: Cell<u64> = const { Cell::new(1_700_000_000_000) };
}

fn now_ms() -> u64 {
  NOW_MS.with(Cell::get)
}

fn block_on<F: Future>(fut: F) -> F::Output {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let out = fut.await;
    // Let spawned phase-two commits settle before the runtime is dropped.
    hio::yield_now().await;
    out
  })
}

fn tenant() -> TenantId {
  TenantId::new(1)
}

fn db() -> DatabaseId {
  DatabaseId::new(2)
}

fn store() -> ValkeyStore<MockTiKvClient> {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster, codec);
  ValkeyStore::new(client, keyspace, tenant(), db())
    .unwrap()
    .with_clock(now_ms)
}

fn member_li(prefix: &str, cnt: usize) -> Vec<Vec<u8>> {
  (0..cnt)
    .map(|idx| format!("{prefix}{idx:03}").into_bytes())
    .collect()
}

fn scan_all(store: &ValkeyStore<MockTiKvClient>, key: &[u8], cfg: &SScanCfg) -> Vec<Vec<u8>> {
  let mut cursor = SScanCursor::start();
  let mut out = Vec::new();
  for _ in 0..10_000 {
    let page = block_on(store.sscan(key, &cursor, cfg)).unwrap();
    out.extend(page.member_li);
    if page.cursor.is_start() {
      break;
    }
    cursor = page.cursor;
  }
  out
}

fn single(result: SRandMember) -> Option<Vec<u8>> {
  match result {
    SRandMember::Member(member) => member,
    SRandMember::MemberList(_) => None,
  }
}

fn list(result: SRandMember) -> Vec<Vec<u8>> {
  match result {
    SRandMember::Member(member) => member.into_iter().collect(),
    SRandMember::MemberList(member_li) => member_li,
  }
}

#[test]
fn sscan_inline_pages_cover_every_member_once() {
  let store = store();
  let expected = member_li("m", 20);
  block_on(store.sadd(b"s", &expected)).unwrap();
  let cfg = SScanCfg {
    pattern: None,
    count: 7,
  };
  let mut got = scan_all(&store, b"s", &cfg);
  got.sort();
  assert_eq!(got, expected);
}

#[test]
fn sscan_inline_applies_the_pattern() {
  let store = store();
  let expected = member_li("m", 20);
  block_on(store.sadd(b"s", &expected)).unwrap();
  let cfg = SScanCfg {
    pattern: Some(b"m01*".to_vec()),
    count: 100,
  };
  let mut got = scan_all(&store, b"s", &cfg);
  got.sort();
  let expected: Vec<Vec<u8>> = (10..20)
    .map(|idx| format!("m{idx:03}").into_bytes())
    .collect();
  assert_eq!(got, expected);
}

#[test]
fn sscan_external_pages_cover_every_member_once() {
  let store = store();
  let expected = member_li("m", 200);
  block_on(store.sadd(b"s", &expected)).unwrap();
  let cfg = SScanCfg {
    pattern: None,
    count: 37,
  };
  let mut got = scan_all(&store, b"s", &cfg);
  got.sort();
  assert_eq!(got, expected);
}

#[test]
fn sscan_external_applies_the_pattern() {
  let store = store();
  block_on(store.sadd(b"s", &member_li("m", 200))).unwrap();
  let cfg = SScanCfg {
    pattern: Some(b"m1*".to_vec()),
    count: 50,
  };
  let mut got = scan_all(&store, b"s", &cfg);
  got.sort();
  let expected: Vec<Vec<u8>> = (100..200)
    .map(|idx| format!("m{idx:03}").into_bytes())
    .collect();
  assert_eq!(got, expected);
}

#[test]
fn sscan_missing_key_finishes_immediately() {
  let store = store();
  let page =
    block_on(store.sscan(b"missing", &SScanCursor::start(), &SScanCfg::default())).unwrap();
  assert!(page.cursor.is_start());
  assert!(page.member_li.is_empty());
}

#[test]
fn srandmember_inline_shapes() {
  let store = store();
  let seed_li = member_li("m", 5);
  block_on(store.sadd(b"s", &seed_li)).unwrap();

  let one = single(block_on(store.srandmember(b"s", None)).unwrap()).unwrap();
  assert!(seed_li.contains(&one));
  assert!(list(block_on(store.srandmember(b"s", Some(0))).unwrap()).is_empty());

  let three = list(block_on(store.srandmember(b"s", Some(3))).unwrap());
  assert_eq!(three.len(), 3);
  let mut unique = three.clone();
  unique.sort();
  unique.dedup();
  assert_eq!(unique.len(), 3);
  assert!(three.iter().all(|member| seed_li.contains(member)));

  let mut all = list(block_on(store.srandmember(b"s", Some(10))).unwrap());
  all.sort();
  assert_eq!(all, seed_li);

  let repeated = list(block_on(store.srandmember(b"s", Some(-7))).unwrap());
  assert_eq!(repeated.len(), 7);
  assert!(repeated.iter().all(|member| seed_li.contains(member)));

  assert_eq!(
    single(block_on(store.srandmember(b"missing", None)).unwrap()),
    None
  );
  assert!(list(block_on(store.srandmember(b"missing", Some(3))).unwrap()).is_empty());
}

#[test]
fn srandmember_external_single_draws_stay_inside_the_set() {
  let store = store();
  let seed_li = member_li("m", 256);
  block_on(store.sadd(b"s", &seed_li)).unwrap();

  let mut ordered = Vec::with_capacity(4_096);
  for _ in 0..4_096 {
    let member = single(block_on(store.srandmember(b"s", None)).unwrap()).unwrap();
    assert!(seed_li.contains(&member));
    ordered.push(member);
  }
  ordered.sort();
  let mut unique = ordered.clone();
  unique.dedup();
  assert!(
    unique.len() >= 180,
    "only {} distinct members were drawn",
    unique.len()
  );

  let mut cnt_li = Vec::new();
  let mut idx = 0;
  while idx < ordered.len() {
    let member = &ordered[idx];
    let mut cnt = 0;
    while idx < ordered.len() && &ordered[idx] == member {
      cnt += 1;
      idx += 1;
    }
    cnt_li.push(cnt);
  }
  let max_cnt = cnt_li.iter().copied().max().unwrap_or(0);
  assert!(max_cnt <= 400, "one member dominated the draws");
}

#[test]
fn srandmember_external_count_shapes() {
  let store = store();
  let seed_li = member_li("m", 256);
  block_on(store.sadd(b"s", &seed_li)).unwrap();

  let hundred = list(block_on(store.srandmember(b"s", Some(100))).unwrap());
  assert_eq!(hundred.len(), 100);
  let mut unique = hundred.clone();
  unique.sort();
  unique.dedup();
  assert_eq!(unique.len(), 100);
  assert!(hundred.iter().all(|member| seed_li.contains(member)));

  let mut all = list(block_on(store.srandmember(b"s", Some(1_000))).unwrap());
  all.sort();
  assert_eq!(all, seed_li);

  let repeated = list(block_on(store.srandmember(b"s", Some(-50))).unwrap());
  assert_eq!(repeated.len(), 50);
  assert!(repeated.iter().all(|member| seed_li.contains(member)));
}

#[test]
fn srandmember_distinct_count_fills_the_reply_when_the_cursor_wraps() {
  let store = store();
  let seed_li = member_li("m", 256);
  block_on(store.sadd(b"s", &seed_li)).unwrap();
  // A random cursor past the first two rows makes the first scan short, so the
  // continuation must wrap to the rows before it and still fill the reply.
  for _ in 0..32 {
    let sample = list(block_on(store.srandmember(b"s", Some(255))).unwrap());
    assert_eq!(sample.len(), 255, "wrapped sample returned a short reply");
    let mut unique = sample.clone();
    unique.sort();
    unique.dedup();
    assert_eq!(unique.len(), 255);
    assert!(sample.iter().all(|member| seed_li.contains(member)));
  }
}

#[test]
fn srandmember_positive_count_above_the_negative_cap_returns_every_member() {
  let store = store();
  let seed_li = member_li("m", 5);
  block_on(store.sadd(b"s", &seed_li)).unwrap();
  let mut all = list(block_on(store.srandmember(b"s", Some(2_000_000))).unwrap());
  all.sort();
  assert_eq!(all, seed_li);

  let large_li = member_li("x", 200);
  block_on(store.sadd(b"ext", &large_li)).unwrap();
  let mut all = list(block_on(store.srandmember(b"ext", Some(2_000_000))).unwrap());
  all.sort();
  assert_eq!(all, large_li);

  assert!(list(block_on(store.srandmember(b"missing", Some(2_000_000))).unwrap()).is_empty());
  assert!(matches!(
    block_on(store.srandmember(b"s", Some(-1_000_001))),
    Err(Error::TooLarge)
  ));
}

#[test]
fn spop_removes_every_member_exactly_once() {
  let store = store();
  let seed_li = member_li("m", 100);
  block_on(store.sadd(b"s", &seed_li)).unwrap();

  let mut popped = Vec::new();
  for _ in 0..200 {
    if block_on(store.scard(b"s")).unwrap() == 0 {
      break;
    }
    popped.extend(list(block_on(store.spop(b"s", Some(7))).unwrap()));
  }
  popped.sort();
  let mut unique = popped.clone();
  unique.dedup();
  assert_eq!(unique.len(), popped.len());
  assert_eq!(popped, seed_li);
  assert_eq!(block_on(store.scard(b"s")).unwrap(), 0);
}

#[test]
fn spop_count_zero_and_full_and_negative() {
  let store = store();
  block_on(store.sadd(b"s", &member_li("m", 50))).unwrap();
  assert!(list(block_on(store.spop(b"s", Some(0))).unwrap()).is_empty());
  assert_eq!(block_on(store.scard(b"s")).unwrap(), 50);
  assert!(matches!(
    block_on(store.spop(b"s", Some(-1))),
    Err(Error::BadCount)
  ));

  let all = list(block_on(store.spop(b"s", Some(500))).unwrap());
  assert_eq!(all.len(), 50);
  assert_eq!(block_on(store.scard(b"s")).unwrap(), 0);

  assert_eq!(
    single(block_on(store.spop(b"missing", None)).unwrap()),
    None
  );
  assert!(list(block_on(store.spop(b"missing", Some(3))).unwrap()).is_empty());
}

#[test]
fn spop_single_removes_the_returned_member() {
  let store = store();
  let seed_li = member_li("m", 5);
  block_on(store.sadd(b"s", &seed_li)).unwrap();
  let member = single(block_on(store.spop(b"s", None)).unwrap()).unwrap();
  assert!(!block_on(store.sismember(b"s", &member)).unwrap());
  assert_eq!(block_on(store.scard(b"s")).unwrap(), 4);
}
