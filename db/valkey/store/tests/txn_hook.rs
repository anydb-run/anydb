//! Single-transaction hook contract of the data commands.

use core::{cell::Cell, future::Future};
use std::cell::RefCell;

use anydb_base::{DatabaseId, TenantId};
use anydb_kv::TiKvTxn;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{Error, Expire, KeyValue, SetCfg, TxnHook, ValkeyKeyspace, ValkeyStore};
use hio::MockRuntime;

thread_local! {
  static COPY_NOW: Cell<u64> = const { Cell::new(1_000_000) };
}

fn copy_now() -> u64 {
  COPY_NOW.with(Cell::get)
}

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

/// Hook that records every key reported by `attach`.
#[derive(Default)]
struct KeyRecordHook {
  key_li: RefCell<Vec<Vec<u8>>>,
}

impl TxnHook<MockTiKvClient> for KeyRecordHook {
  type Error = Error;

  async fn attach<'a>(
    &'a self,
    _txn: &'a mut TiKvTxn<MockTiKvClient>,
    key_li: &'a [&'a [u8]],
  ) -> Result<Vec<Box<str>>, Error> {
    self
      .key_li
      .borrow_mut()
      .extend(key_li.iter().map(|key| key.to_vec()));
    Ok(Vec::new())
  }

  async fn after_commit<'a>(&'a self, _name_li: &'a [Box<str>]) -> Result<(), Error> {
    Ok(())
  }
}

fn copy_store() -> ValkeyStore<MockTiKvClient> {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster, codec);
  ValkeyStore::new(client, keyspace, TenantId::new(1), DatabaseId::new(2))
    .unwrap()
    .with_clock(copy_now)
}

#[test]
fn copy_early_exit_reports_only_the_containers_it_dropped() {
  let store = copy_store();
  block_on(store.set(b"dst", b"keep", SetCfg::default())).unwrap();
  // The source is written before the clock advances past its deadline.
  COPY_NOW.with(|now| now.set(1_000));
  block_on(store.set(
    b"src",
    b"gone",
    SetCfg {
      expire: Some(Expire::Px(10)),
      ..SetCfg::default()
    },
  ))
  .unwrap();
  COPY_NOW.with(|now| now.set(2_000));

  let hook = KeyRecordHook::default();
  let res: Result<bool, Error> = block_on(store.copy_with_hook(b"src", b"dst", false, &hook));
  assert!(matches!(res, Err(Error::NoSuchKey)));
  assert_eq!(
    hook.key_li.borrow().as_slice(),
    &[b"src".to_vec()],
    "the hook must clean the expired source instead of the untouched target"
  );

  // An absent source stages no mutation, so the live target never reaches the
  // hook at all.
  let absent_hook = KeyRecordHook::default();
  let res: Result<bool, Error> =
    block_on(store.copy_with_hook(b"absent", b"dst", false, &absent_hook));
  assert!(matches!(res, Err(Error::NoSuchKey)));
  assert!(absent_hook.key_li.borrow().is_empty());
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
