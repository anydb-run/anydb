use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_base::{DatabaseId, TenantId, TimeoutBudget};
use anydb_kv::{TiKvTxn, TxnCfg};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_search::SearchEngine;
use anydb_valkey_store::{DbMapEntry, PhysDb, ValkeyKeyspace};

pub fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(value) = fut.as_mut().poll(&mut cx) {
      return value;
    }
  }
}

pub fn begin(fixture: &Fixture) -> TiKvTxn<MockTiKvClient> {
  block_on(TiKvTxn::begin(
    fixture.client(),
    TxnCfg::optimistic(),
    TimeoutBudget::empty(),
  ))
  .unwrap()
}

pub fn tenant() -> TenantId {
  TenantId::new(1)
}

pub fn db() -> DatabaseId {
  DatabaseId::new(0)
}

pub fn phys() -> PhysDb {
  PhysDb::identity(db().get())
}

fn identity_entry(phys_db: PhysDb) -> DbMapEntry {
  DbMapEntry {
    phys: phys_db,
    db_epoch: 0,
  }
}

pub struct Fixture {
  pub cluster: MockCluster,
  pub keyspace: ValkeyKeyspace,
}

impl Fixture {
  pub fn new() -> Self {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").unwrap();
    let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
    Self { cluster, keyspace }
  }

  pub fn engine(&self) -> SearchEngine<MockTiKvClient> {
    self.engine_in(self.cluster.clone())
  }

  pub fn client(&self) -> MockTiKvClient {
    MockTiKvClient::new(self.cluster.clone(), self.keyspace.codec().clone())
  }

  pub fn engine_in(&self, cluster: MockCluster) -> SearchEngine<MockTiKvClient> {
    let codec = self.keyspace.codec().clone();
    let client = MockTiKvClient::new(cluster, codec);
    SearchEngine::with_scope(
      client,
      self.keyspace.clone(),
      tenant(),
      db().get(),
      identity_entry(phys()),
      1,
    )
  }

  pub fn engine_at(
    &self,
    tenant_id: TenantId,
    logical_db_id: u64,
    phys_db: PhysDb,
    version: u64,
  ) -> SearchEngine<MockTiKvClient> {
    let codec = self.keyspace.codec().clone();
    let client = MockTiKvClient::new(self.cluster.clone(), codec);
    SearchEngine::with_scope(
      client,
      self.keyspace.clone(),
      tenant_id,
      logical_db_id,
      identity_entry(phys_db),
      version,
    )
  }

  pub fn physical(&self, logical: &[u8]) -> Vec<u8> {
    self.keyspace.pack(logical)
  }

  pub fn key_li(&self) -> Vec<Vec<u8>> {
    self.cluster.key_li()
  }
}

#[test]
fn helper_wiring_is_alive() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  let other = fixture.engine_in(fixture.cluster.clone());
  let _client = fixture.client();
  let scoped = fixture.engine_at(TenantId::new(2), 3, PhysDb::identity(3), 1);
  assert_eq!(tenant().get(), 1);
  assert_eq!(db().get(), 0);
  assert_eq!(block_on(engine.ft_list()).unwrap().len(), 0);
  assert_eq!(block_on(other.ft_list()).unwrap().len(), 0);
  assert_eq!(block_on(scoped.ft_list()).unwrap().len(), 0);
  assert_eq!(fixture.physical(b"x"), fixture.keyspace.pack(b"x"));
  assert!(fixture.key_li().is_empty());
  let txn = begin(&fixture);
  assert!(block_on(txn.get(b"wiring")).unwrap().is_none());
}
