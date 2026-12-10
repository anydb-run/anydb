use core::{cell::Cell, future::Future};

use anydb_base::{DatabaseId, TenantId};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  Error, KeyValue, SetCfg, ValkeyKeyspace, ValkeyStore, ValkeyType, ZAddCfg, ZAggregate, ZItem,
};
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

fn store() -> ValkeyStore<MockTiKvClient> {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster, codec);
  ValkeyStore::new(client, keyspace, TenantId::new(1), DatabaseId::new(2))
    .unwrap()
    .with_clock(now_ms)
}

fn item(score: f64, member: &[u8]) -> ZItem {
  ZItem::new(score, member.to_vec())
}

fn seed(store: &ValkeyStore<MockTiKvClient>, key: &[u8], item_li: &[ZItem]) {
  block_on(store.zadd(key, item_li, ZAddCfg::default())).unwrap();
}

fn zip(item_li: &[ZItem]) -> Vec<(Vec<u8>, f64)> {
  item_li
    .iter()
    .map(|entry| (entry.member.clone(), entry.score))
    .collect()
}

#[test]
fn union_applies_weights_and_aggregates() {
  let s = store();
  seed(&s, b"a", &[item(1.0, b"a1"), item(2.0, b"a2")]);
  seed(&s, b"b", &[item(3.0, b"a1"), item(4.0, b"b1")]);
  let key_li = vec![b"a".to_vec(), b"b".to_vec()];
  let sum = block_on(s.zunion(&key_li, &[2.0, 0.5], ZAggregate::Sum)).unwrap();
  assert_eq!(
    zip(&sum),
    vec![
      (b"b1".to_vec(), 2.0),
      (b"a1".to_vec(), 3.5),
      (b"a2".to_vec(), 4.0)
    ]
  );
  let min = block_on(s.zunion(&key_li, &[2.0, 0.5], ZAggregate::Min)).unwrap();
  assert_eq!(
    zip(&min),
    vec![
      (b"a1".to_vec(), 1.5),
      (b"b1".to_vec(), 2.0),
      (b"a2".to_vec(), 4.0)
    ]
  );
  let max = block_on(s.zunion(&key_li, &[2.0, 0.5], ZAggregate::Max)).unwrap();
  assert_eq!(
    zip(&max),
    vec![
      (b"a1".to_vec(), 2.0),
      (b"b1".to_vec(), 2.0),
      (b"a2".to_vec(), 4.0)
    ]
  );
  let default_weight = block_on(s.zunion(&key_li, &[], ZAggregate::Sum)).unwrap();
  assert_eq!(default_weight.len(), 3);
  assert!(matches!(
    block_on(s.zunion(&key_li, &[1.0], ZAggregate::Sum)),
    Err(Error::BadOption)
  ));
}

#[test]
fn intersection_and_difference_follow_membership() {
  let s = store();
  seed(&s, b"a", &[item(1.0, b"a1"), item(2.0, b"a2")]);
  seed(&s, b"b", &[item(3.0, b"a1"), item(4.0, b"b1")]);
  let ab = vec![b"a".to_vec(), b"b".to_vec()];
  let inter = block_on(s.zinter(&ab, &[2.0, 0.5], ZAggregate::Sum)).unwrap();
  assert_eq!(zip(&inter), vec![(b"a1".to_vec(), 3.5)]);
  let diff = block_on(s.zdiff(&ab)).unwrap();
  assert_eq!(zip(&diff), vec![(b"a2".to_vec(), 2.0)]);
  let reverse = vec![b"b".to_vec(), b"a".to_vec()];
  let reverse_diff = block_on(s.zdiff(&reverse)).unwrap();
  assert_eq!(zip(&reverse_diff), vec![(b"b1".to_vec(), 4.0)]);
  let missing = vec![b"a".to_vec(), b"absent".to_vec()];
  assert!(
    block_on(s.zinter(&missing, &[], ZAggregate::Sum))
      .unwrap()
      .is_empty()
  );
}

#[test]
fn store_forms_overwrite_a_string_destination() {
  let s = store();
  seed(&s, b"a", &[item(1.0, b"a1"), item(2.0, b"a2")]);
  seed(&s, b"b", &[item(3.0, b"a1"), item(4.0, b"b1")]);
  block_on(s.set(b"dst", b"plain", SetCfg::default())).unwrap();
  let key_li = vec![b"a".to_vec(), b"b".to_vec()];
  assert_eq!(
    block_on(s.zunionstore(b"dst", &key_li, &[], ZAggregate::Sum)).unwrap(),
    3
  );
  assert_eq!(block_on(s.type_of(b"dst")).unwrap(), Some(ValkeyType::ZSet));
  assert_eq!(block_on(s.zcard(b"dst")).unwrap(), 3);
  assert_eq!(block_on(s.zscore(b"dst", b"a1")).unwrap(), Some(4.0));
  let external = vec![b'x'; 400];
  block_on(s.set(b"dst", &external, SetCfg::default())).unwrap();
  assert_eq!(
    block_on(s.zinterstore(b"dst", &key_li, &[1.0, 1.0], ZAggregate::Max)).unwrap(),
    1
  );
  assert_eq!(block_on(s.zscore(b"dst", b"a1")).unwrap(), Some(3.0));
}

#[test]
fn store_forms_overwrite_a_hash_destination() {
  let s = store();
  seed(&s, b"a", &[item(1.0, b"a1")]);
  let pair_li: Vec<KeyValue> = (0..16)
    .map(|idx| (format!("f{idx:02}").into_bytes(), b"value".to_vec()))
    .collect();
  block_on(s.hset(b"dst", &pair_li)).unwrap();
  let key_li = vec![b"a".to_vec()];
  assert_eq!(block_on(s.zdiffstore(b"dst", &key_li)).unwrap(), 1);
  assert_eq!(block_on(s.type_of(b"dst")).unwrap(), Some(ValkeyType::ZSet));
  assert_eq!(block_on(s.zcard(b"dst")).unwrap(), 1);
}

#[test]
fn empty_store_result_deletes_the_destination() {
  let s = store();
  seed(&s, b"a", &[item(1.0, b"a1")]);
  seed(&s, b"b", &[item(2.0, b"b1")]);
  block_on(s.set(b"dst", b"plain", SetCfg::default())).unwrap();
  let key_li = vec![b"a".to_vec(), b"b".to_vec()];
  assert_eq!(
    block_on(s.zinterstore(b"dst", &key_li, &[], ZAggregate::Sum)).unwrap(),
    0
  );
  assert_eq!(block_on(s.type_of(b"dst")).unwrap(), None);
}

#[test]
fn wrong_type_is_raised_on_sources_only() {
  let s = store();
  seed(&s, b"a", &[item(1.0, b"a1")]);
  block_on(s.set(b"str", b"v", SetCfg::default())).unwrap();
  block_on(s.set(b"dst", b"plain", SetCfg::default())).unwrap();
  let key_li = vec![b"a".to_vec(), b"str".to_vec()];
  assert!(matches!(
    block_on(s.zunion(&key_li, &[], ZAggregate::Sum)),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(s.zunionstore(b"dst", &key_li, &[], ZAggregate::Sum)),
    Err(Error::WrongType)
  ));
  assert_eq!(
    block_on(s.type_of(b"dst")).unwrap(),
    Some(ValkeyType::String)
  );
}
