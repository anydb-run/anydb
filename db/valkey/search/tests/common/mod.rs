use anydb_kv_mock::{MockCluster, MockTiKvClient};
use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_base::{DatabaseId, TenantId};

use anydb_valkey_search::SearchEngine;
use anydb_valkey_store::ValkeyKeyspace;

pub fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(value) = fut.as_mut().poll(&mut cx) {
      return value;
    }
  }
}

pub fn tenant() -> TenantId {
  TenantId::new(1)
}

pub fn db() -> DatabaseId {
  DatabaseId::new(0)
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
    SearchEngine::with_scope(client, self.keyspace.clone(), tenant(), db(), 1)
  }
}

#[test]
fn helper_wiring_is_alive() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  let other = fixture.engine_in(fixture.cluster.clone());
  let _client = fixture.client();
  assert_eq!(tenant().get(), 1);
  assert_eq!(db().get(), 0);
  assert_eq!(block_on(engine.ft_list()).unwrap().len(), 0);
  assert_eq!(block_on(other.ft_list()).unwrap().len(), 0);
}
