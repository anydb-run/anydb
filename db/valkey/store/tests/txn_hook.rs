//! Single-transaction hook contract of the data commands.

use core::{cell::Cell, future::Future};

use anydb_base::{DatabaseId, TenantId};
use anydb_kv::TiKvTxn;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{Error, KeyValue, TxnHook, ValkeyKeyspace, ValkeyStore};
use hio::MockRuntime;

fn block_on<F: Future>(fut: F) -> F::Output {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let out = fut.await;
    hio::yield_now().await;
    out
  })
}

fn store() -> ValkeyStore<MockTiKvClient> {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster, codec);
  ValkeyStore::new(client, keyspace, TenantId::new(1), DatabaseId::new(2)).unwrap()
}

/// Hook that rejects every transaction before its commit.
struct FailHook;

impl TxnHook<MockTiKvClient> for FailHook {
  type Error = Error;

  async fn attach<'a>(
    &'a self,
    _txn: &'a mut TiKvTxn<MockTiKvClient>,
    _key_li: &'a [&'a [u8]],
  ) -> Result<Vec<Box<str>>, Error> {
    Err(Error::BadOption)
  }

  async fn after_commit<'a>(&'a self, _name_li: &'a [Box<str>]) -> Result<(), Error> {
    Ok(())
  }
}

/// Hook that records the two phases of one data transaction.
#[derive(Default)]
struct CountingHook {
  attach_cnt: Cell<usize>,
  commit_cnt: Cell<usize>,
}

impl TxnHook<MockTiKvClient> for CountingHook {
  type Error = Error;

  async fn attach<'a>(
    &'a self,
    _txn: &'a mut TiKvTxn<MockTiKvClient>,
    key_li: &'a [&'a [u8]],
  ) -> Result<Vec<Box<str>>, Error> {
    self.attach_cnt.set(self.attach_cnt.get() + key_li.len());
    Ok(vec![Box::from("vec")])
  }

  async fn after_commit<'a>(&'a self, name_li: &'a [Box<str>]) -> Result<(), Error> {
    self.commit_cnt.set(self.commit_cnt.get() + name_li.len());
    Ok(())
  }
}

#[test]
fn hook_failure_rolls_back_the_container_write() {
  let store = store();
  let pair_li: Vec<KeyValue> = vec![(b"title".to_vec(), b"never".to_vec())];
  let res: Result<u64, Error> = block_on(store.hset_with_hook(b"doc:1", &pair_li, &FailHook));
  assert!(matches!(res, Err(Error::BadOption)));
  assert_eq!(
    block_on(store.hget(b"doc:1", b"title")).unwrap(),
    None,
    "a rejected hook must keep the staged container rows invisible"
  );
}

#[test]
fn hook_runs_once_inside_the_data_transaction() {
  let store = store();
  let hook = CountingHook::default();
  let pair_li: Vec<KeyValue> = vec![(b"title".to_vec(), b"kept".to_vec())];
  let res: Result<u64, Error> = block_on(store.hset_with_hook(b"doc:1", &pair_li, &hook));
  assert_eq!(res.unwrap(), 1);
  assert_eq!(hook.attach_cnt.get(), 1);
  assert_eq!(hook.commit_cnt.get(), 1);
  assert_eq!(
    block_on(store.hget(b"doc:1", b"title")).unwrap(),
    Some(b"kept".to_vec())
  );
}

#[test]
fn hook_failure_aborts_a_delete_before_it_commits() {
  let store = store();
  block_on(store.set(b"doc:1", b"value", Default::default())).unwrap();
  let res: Result<u64, Error> = block_on(store.del_with_hook(&[b"doc:1".to_vec()], &FailHook));
  assert!(matches!(res, Err(Error::BadOption)));
  assert_eq!(
    block_on(store.get(b"doc:1")).unwrap(),
    Some(b"value".to_vec()),
    "a rejected hook must keep the container alive"
  );
}
