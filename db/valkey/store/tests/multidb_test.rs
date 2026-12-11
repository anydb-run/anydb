//! Sparse multi-database map, rotation, swap, move and copy behaviour.

use core::future::Future;

use anydb_base::{DatabaseId, TenantId, TimeoutBudget};
use anydb_kv::{MutationEntry, TiKvTxn, TxnCfg};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  DbMapCache, DbMapEntry, Error, SetCfg, ValkeyKeyspace, ValkeyStore, db_map_decode, db_map_encode,
  db_map_key,
};
use hio::MockRuntime;

fn block_on<F: Future>(fut: F) -> F::Output {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(fut)
}

fn tenant() -> TenantId {
  TenantId::new(1)
}

struct Fixture {
  cluster: MockCluster,
  keyspace: ValkeyKeyspace,
}

impl Fixture {
  fn new() -> Self {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").expect("keyspace codec");
    let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
    Self { cluster, keyspace }
  }

  fn client(&self) -> MockTiKvClient {
    MockTiKvClient::new(self.cluster.clone(), self.keyspace.codec().clone())
  }

  fn store(&self, db_id: DatabaseId) -> ValkeyStore<MockTiKvClient> {
    ValkeyStore::new(self.client(), self.keyspace.clone(), tenant(), db_id).expect("store")
  }

  fn store_at(&self, db_id: DatabaseId, entry: DbMapEntry) -> ValkeyStore<MockTiKvClient> {
    ValkeyStore::new(self.client(), self.keyspace.clone(), tenant(), db_id)
      .expect("store")
      .with_db_map(entry)
  }

  async fn resolve(&self, db_id: DatabaseId) -> DbMapEntry {
    let cache = DbMapCache::new();
    cache
      .resolve(&self.client(), &self.keyspace, tenant(), db_id.get(), false)
      .await
      .expect("resolve")
  }
}

#[test]
fn sparse_database_ids_stay_isolated() {
  let fx = Fixture::new();
  let value_li = [0_u64, 15, 1_000_000, u64::MAX];
  for db_raw in value_li {
    let store = fx.store(DatabaseId::new(db_raw));
    block_on(store.set(b"k", format!("v{db_raw}").as_bytes(), SetCfg::default())).unwrap();
  }
  for db_raw in value_li {
    let store = fx.store(DatabaseId::new(db_raw));
    assert_eq!(
      block_on(store.get(b"k")).unwrap(),
      Some(format!("v{db_raw}").into_bytes())
    );
  }
}

#[test]
fn missing_map_row_is_identity_and_corruption_fails() {
  let fx = Fixture::new();
  assert_eq!(
    block_on(fx.resolve(DatabaseId::new(15))),
    DbMapEntry::identity(15)
  );
  let key = db_map_key(tenant(), 15);
  block_on(async {
    let mut txn = TiKvTxn::begin(fx.client(), TxnCfg::optimistic(), TimeoutBudget::empty())
      .await
      .expect("begin");
    txn
      .record_mutation_li(vec![MutationEntry::put(&key, b"bad")], &key)
      .expect("record");
    txn.commit().await.expect("commit");
  });
  let cache = DbMapCache::new();
  let err = block_on(cache.resolve(&fx.client(), &fx.keyspace, tenant(), 15, false))
    .expect_err("corrupt row");
  assert!(matches!(err, Error::CorruptMeta));
}

#[test]
fn flush_db_rotates_the_map_and_increments_the_epoch() {
  let fx = Fixture::new();
  let db_id = DatabaseId::new(15);
  let store = fx.store(db_id);
  block_on(store.set(b"k", b"v", SetCfg::default())).unwrap();
  block_on(store.flush_db()).unwrap();
  assert_eq!(block_on(store.get(b"k")).unwrap(), None);
  let entry = block_on(fx.resolve(db_id));
  assert_eq!(entry.db_epoch, 1);
  assert_ne!(entry.phys_db_id, db_id.get());
  // A fresh engine bound to the rotated entry sees the same empty database.
  let rotated = fx.store_at(db_id, entry);
  assert_eq!(block_on(rotated.get(b"k")).unwrap(), None);
  block_on(rotated.set(b"k", b"v2", SetCfg::default())).unwrap();
  assert_eq!(block_on(rotated.get(b"k")).unwrap(), Some(b"v2".to_vec()));
}

#[test]
fn swap_db_exchanges_physical_ranges_and_bumps_epochs() {
  let fx = Fixture::new();
  let db1 = DatabaseId::new(0);
  let db2 = DatabaseId::new(1_000_000);
  let first = fx.store(db1);
  let second = fx.store(db2);
  block_on(first.set(b"k", b"one", SetCfg::default())).unwrap();
  block_on(second.set(b"k", b"two", SetCfg::default())).unwrap();
  block_on(first.swap_db(db1, db2)).unwrap();
  let entry1 = block_on(fx.resolve(db1));
  let entry2 = block_on(fx.resolve(db2));
  assert_eq!(entry1.db_epoch, 1);
  assert_eq!(entry2.db_epoch, 1);
  let first = fx.store_at(db1, entry1);
  let second = fx.store_at(db2, entry2);
  assert_eq!(block_on(first.get(b"k")).unwrap(), Some(b"two".to_vec()));
  assert_eq!(block_on(second.get(b"k")).unwrap(), Some(b"one".to_vec()));
}

#[test]
fn move_db_carries_external_rows_and_ttl() {
  let fx = Fixture::new();
  let src = fx.store(DatabaseId::new(0));
  let payload = vec![b'a'; 70_000];
  block_on(src.set(
    b"big",
    &payload,
    SetCfg {
      expire: Some(anydb_valkey_store::Expire::Px(600_000)),
      ..SetCfg::default()
    },
  ))
  .unwrap();
  let dst_db = DatabaseId::new(15);
  assert!(block_on(src.move_to_db(b"big", dst_db, b"big", false)).unwrap());
  assert_eq!(block_on(src.get(b"big")).unwrap(), None);
  let dst = fx.store(dst_db);
  assert_eq!(block_on(dst.get(b"big")).unwrap(), Some(payload));
  let ttl = block_on(dst.pttl(b"big")).unwrap();
  assert!(ttl > 0, "TTL must survive MOVE, got {ttl}");
}

#[test]
fn move_db_rejects_same_database_and_honours_replace() {
  let fx = Fixture::new();
  let src = fx.store(DatabaseId::new(0));
  block_on(src.set(b"k", b"src", SetCfg::default())).unwrap();
  let err = block_on(src.move_to_db(b"k", DatabaseId::new(0), b"k", false)).unwrap_err();
  assert!(matches!(err, Error::SameObject));
  let dst_db = DatabaseId::new(15);
  let dst = fx.store(dst_db);
  block_on(dst.set(b"k", b"dst", SetCfg::default())).unwrap();
  assert!(!block_on(src.move_to_db(b"k", dst_db, b"k", false)).unwrap());
  assert_eq!(block_on(dst.get(b"k")).unwrap(), Some(b"dst".to_vec()));
  assert!(block_on(src.move_to_db(b"k", dst_db, b"k", true)).unwrap());
  assert_eq!(block_on(dst.get(b"k")).unwrap(), Some(b"src".to_vec()));
}

#[test]
fn copy_db_inherits_ttl_and_rows() {
  let fx = Fixture::new();
  let src = fx.store(DatabaseId::new(0));
  let payload = vec![b'b'; 70_000];
  block_on(src.set(
    b"src",
    &payload,
    SetCfg {
      expire: Some(anydb_valkey_store::Expire::Px(600_000)),
      ..SetCfg::default()
    },
  ))
  .unwrap();
  let dst_db = DatabaseId::new(15);
  assert!(block_on(src.copy_to_db(b"src", dst_db, b"dst", false)).unwrap());
  let dst = fx.store(dst_db);
  assert_eq!(block_on(dst.get(b"dst")).unwrap(), Some(payload));
  let ttl = block_on(dst.pttl(b"dst")).unwrap();
  assert!(ttl > 0, "TTL must survive COPY, got {ttl}");
}

#[test]
fn copy_db_replace_overwrites_only_when_requested() {
  let fx = Fixture::new();
  let src = fx.store(DatabaseId::new(0));
  block_on(src.set(b"src", b"new", SetCfg::default())).unwrap();
  let dst_db = DatabaseId::new(15);
  let dst = fx.store(dst_db);
  block_on(dst.set(b"dst", b"old", SetCfg::default())).unwrap();
  assert!(!block_on(src.copy_to_db(b"src", dst_db, b"dst", false)).unwrap());
  assert_eq!(block_on(dst.get(b"dst")).unwrap(), Some(b"old".to_vec()));
  assert!(block_on(src.copy_to_db(b"src", dst_db, b"dst", true)).unwrap());
  assert_eq!(block_on(dst.get(b"dst")).unwrap(), Some(b"new".to_vec()));
  assert_eq!(block_on(src.get(b"src")).unwrap(), Some(b"new".to_vec()));
}

#[test]
fn db_map_rows_are_tenant_scoped() {
  let fx = Fixture::new();
  let key = db_map_key(tenant(), 15);
  let entry = DbMapEntry {
    phys_db_id: 40,
    db_epoch: 2,
  };
  block_on(async {
    let mut txn = TiKvTxn::begin(fx.client(), TxnCfg::optimistic(), TimeoutBudget::empty())
      .await
      .expect("begin");
    let value = db_map_encode(entry);
    txn
      .record_mutation_li(vec![MutationEntry::put(&key, &value)], &key)
      .expect("record");
    txn.commit().await.expect("commit");
  });
  let cache = DbMapCache::new();
  assert_eq!(
    block_on(cache.resolve(&fx.client(), &fx.keyspace, tenant(), 15, false)).unwrap(),
    entry
  );
  assert_eq!(
    block_on(cache.resolve(&fx.client(), &fx.keyspace, TenantId::new(2), 15, false)).unwrap(),
    DbMapEntry::identity(15)
  );
}

#[test]
fn db_map_value_roundtrip_is_zerocopy() {
  let entry = DbMapEntry {
    phys_db_id: 7,
    db_epoch: 3,
  };
  let raw = db_map_encode(entry);
  assert_eq!(db_map_decode(9, Some(&raw)).unwrap(), entry);
}
