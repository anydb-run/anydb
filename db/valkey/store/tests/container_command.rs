use core::{cell::Cell, future::Future};

use anydb_base::{DatabaseId, TenantId};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  Error, ExpireCond, STRING_CHUNK_BYTES, SetCfg, ValkeyKeyspace, ValkeyStore,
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

#[test]
fn expire_conditions_and_absolute_deadline() {
  let store = store();
  block_on(store.set(b"k", b"v", SetCfg::default())).unwrap();
  assert_eq!(block_on(store.expire_time(b"k")).unwrap(), -1);
  assert_eq!(block_on(store.pexpire_time(b"k")).unwrap(), -1);

  assert!(block_on(store.expire_cond(b"k", 10, ExpireCond::Nx)).unwrap());
  let first = block_on(store.expire_time(b"k")).unwrap();
  assert_eq!(first, i64::try_from((now_ms() + 10_000) / 1_000).unwrap());
  assert!(!block_on(store.expire_cond(b"k", 20, ExpireCond::Nx)).unwrap());
  assert!(block_on(store.expire_cond(b"k", 20, ExpireCond::Gt)).unwrap());
  assert!(!block_on(store.expire_cond(b"k", 5, ExpireCond::Gt)).unwrap());
  assert!(block_on(store.expire_cond(b"k", 5, ExpireCond::Lt)).unwrap());
  assert!(block_on(store.expire_cond(b"k", 5, ExpireCond::Xx)).unwrap());

  assert!(block_on(store.persist(b"k")).unwrap());
  assert_eq!(block_on(store.expire_time(b"k")).unwrap(), -1);
  assert!(!block_on(store.expire_cond(b"k", 10, ExpireCond::Gt)).unwrap());
  assert!(block_on(store.expire_cond(b"k", 10, ExpireCond::Lt)).unwrap());

  assert!(!block_on(store.expire_cond(b"missing", 10, ExpireCond::Always)).unwrap());
  assert_eq!(block_on(store.expire_time(b"missing")).unwrap(), -2);
  assert!(block_on(store.expire_cond(b"k", -1, ExpireCond::Always)).unwrap());
  assert_eq!(block_on(store.get(b"k")).unwrap(), None);
}

#[test]
fn rename_and_copy_across_inline_and_external_values() {
  let store = store();
  block_on(store.set(b"src", b"hello", SetCfg::default())).unwrap();
  block_on(store.rename(b"src", b"dst")).unwrap();
  assert_eq!(block_on(store.get(b"src")).unwrap(), None);
  assert_eq!(
    block_on(store.get(b"dst")).unwrap(),
    Some(b"hello".to_vec())
  );

  assert!(block_on(store.rename_nx(b"dst", b"dst2")).unwrap());
  block_on(store.set(b"taken", b"x", SetCfg::default())).unwrap();
  assert!(!block_on(store.rename_nx(b"dst2", b"taken")).unwrap());
  assert!(matches!(
    block_on(store.rename(b"missing", b"nowhere")),
    Err(Error::NoSuchKey)
  ));

  assert!(block_on(store.copy(b"dst2", b"copy", false)).unwrap());
  assert_eq!(
    block_on(store.get(b"copy")).unwrap(),
    Some(b"hello".to_vec())
  );
  assert!(block_on(store.copy(b"dst2", b"copy", false)).is_ok());
  assert!(!block_on(store.copy(b"dst2", b"copy", false)).unwrap());
  assert!(block_on(store.copy(b"dst2", b"copy", true)).unwrap());

  let big = vec![b'z'; STRING_CHUNK_BYTES + 8];
  block_on(store.set(b"big", &big, SetCfg::default())).unwrap();
  assert!(block_on(store.copy(b"big", b"bigcopy", false)).unwrap());
  assert_eq!(block_on(store.get(b"bigcopy")).unwrap(), Some(big));

  // A copy above one 256-row page commits its chunk rows in several bounded
  // transactions while keeping the source snapshot stable.
  let huge = vec![b'q'; STRING_CHUNK_BYTES * 300 + 7];
  block_on(store.set(b"huge", &huge, SetCfg::default())).unwrap();
  assert!(block_on(store.copy(b"huge", b"hugecopy", false)).unwrap());
  assert_eq!(block_on(store.get(b"hugecopy")).unwrap(), Some(huge));
}

#[test]
fn dbsize_keys_and_random_key_cover_live_containers() {
  let store = store();
  for key in [b"alpha".as_slice(), b"beta", b"gamma"] {
    block_on(store.set(key, b"v", SetCfg::default())).unwrap();
  }
  assert_eq!(block_on(store.db_size()).unwrap(), 3);
  let mut matched = block_on(store.keys(b"*a")).unwrap();
  matched.sort();
  assert_eq!(
    matched,
    vec![b"alpha".to_vec(), b"beta".to_vec(), b"gamma".to_vec()]
  );
  let random = block_on(store.random_key()).unwrap().unwrap();
  assert!([b"alpha".as_slice(), b"beta", b"gamma"].contains(&random.as_slice()));
  block_on(store.del(&[b"alpha".to_vec()])).unwrap();
  assert_eq!(block_on(store.db_size()).unwrap(), 2);
}

#[test]
fn binary_keys_and_values_keep_every_byte() {
  let store = store();
  let key = vec![b'k', 0, 0xFF, 0x80];
  let value = vec![0, 0xFF, 0x00, b'a', 0xFF];
  block_on(store.set(&key, &value, SetCfg::default())).unwrap();
  assert_eq!(block_on(store.get(&key)).unwrap(), Some(value.clone()));
  block_on(store.rename(&key, b"moved")).unwrap();
  assert_eq!(block_on(store.get(b"moved")).unwrap(), Some(value));
  assert_eq!(block_on(store.get(&key)).unwrap(), None);
}
