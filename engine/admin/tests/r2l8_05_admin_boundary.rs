//! Regression tests for R2L8_05: snapshot-isolated name lookup, invalid input errors, and zero tenant rejection.

mod support;

use std::{cell::RefCell, rc::Rc};

use anydb_admin_core::{
  AdminIdentity, CAP_PLATFORM_ADMIN, CAP_TENANT_ADMIN, CAP_VIEW, Error, FrozenAdminSpi,
  KvAdminPlane, OrgAdminSpi, UserAdminSpi,
};
use anydb_base::{OrgId, TimeoutBudget};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_rel_sys::{PRINCIPAL_SCHEMA, PrincipalRowKey, schema_to_table_meta};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_rel::{RelKey, RelTable, ShardKey};
use anydb_spi_type::{Datum, DeadlineMs, Epoch, IndexId};
use anydb_store::KvRelTable;
use hlc_clock::HlcTs;
use support::block_on;

fn budget() -> TimeoutBudget {
  TimeoutBudget::empty()
}

fn platform_identity(org_id: u64) -> AdminIdentity {
  AdminIdentity::new(
    OrgId::new(org_id),
    1,
    true,
    CAP_PLATFORM_ADMIN.union(CAP_TENANT_ADMIN).union(CAP_VIEW),
    true,
  )
}

type HookWritePair = (Vec<u8>, Vec<u8>);

#[derive(Default)]
struct HookState {
  store_get_cnt: usize,
  on_begin_write: Option<HookWritePair>,
}

#[derive(Clone)]
struct SnapshotHookStore {
  inner: ScopedMemKvStore,
  state: Rc<RefCell<HookState>>,
}

impl SnapshotHookStore {
  fn new(inner: ScopedMemKvStore) -> Self {
    Self {
      inner,
      state: Rc::new(RefCell::new(HookState::default())),
    }
  }

  fn arm_on_next_begin(&self, key: Vec<u8>, val: Vec<u8>) {
    let mut state = self.state.borrow_mut();
    state.store_get_cnt = 0;
    state.on_begin_write = Some((key, val));
  }

  fn store_get_cnt(&self) -> usize {
    self.state.borrow().store_get_cnt
  }
}

struct SnapshotHookTxn(ScopedMemKvTxn);

impl KvTxn for SnapshotHookTxn {
  fn start_ts(&self) -> HlcTs {
    self.0.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.0.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.0.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.0.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.0.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.0.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.0.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.0.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.0.delete_cond(key, cond)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.0.set_txn_source(txn_source);
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.0.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.0.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.0.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.0.rollback().await
  }
}

impl KvStore for SnapshotHookStore {
  type Txn = SnapshotHookTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.state.borrow_mut().store_get_cnt += 1;
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    let txn = self.inner.begin(deadline).await?;
    let pending = self.state.borrow_mut().on_begin_write.take();
    if let Some((key, val)) = pending {
      let fence = self.inner.shard_fence(&key)?;
      let mut ext = self.inner.begin(None).await?;
      ext.put(key, val)?;
      let _ = ext.commit(&[fence], None).await?;
    }
    Ok(SnapshotHookTxn(txn))
  }
}

#[test]
fn is_account_frozen_rejects_zero_org_and_invalid_login() {
  block_on(async {
    let cluster = MockKvCluster::new();
    let client = cluster.scoped_by_name("anydb").expect("scoped store");
    let plane = KvAdminPlane::new(client, OrgId::new(1), "sys");
    let plat = platform_identity(1);
    let org_a = plane
      .org_ensure(&plat, 20, 1, budget())
      .await
      .expect("org a");

    assert!(matches!(
      plane
        .is_account_frozen(OrgId::new(0), "alice", budget())
        .await,
      Err(Error::InvalidInput(_))
    ));
    assert!(matches!(
      plane.is_account_frozen(org_a, "", budget()).await,
      Err(Error::InvalidInput(_))
    ));
    let too_long = "x".repeat(513);
    assert!(matches!(
      plane.is_account_frozen(org_a, &too_long, budget()).await,
      Err(Error::InvalidInput(_))
    ));
  });
}

#[test]
fn zero_tenant_id_is_rejected_without_root_fallback() {
  block_on(async {
    let cluster = MockKvCluster::new();
    let client = cluster.scoped_by_name("anydb").expect("scoped store");
    let plat = platform_identity(1);

    let zero_plane = KvAdminPlane::new(client.clone(), OrgId::new(0), "sys");
    assert!(matches!(
      zero_plane.org_ensure(&plat, 20, 1, budget()).await,
      Err(Error::InvalidInput("invalid tenant id"))
    ));

    let plane = KvAdminPlane::new(client, OrgId::new(1), "sys");
    assert!(matches!(
      plane
        .user_create(&plat, Some(OrgId::new(0)), "alice", None, budget())
        .await,
      Err(Error::InvalidInput("invalid tenant id"))
    ));
  });
}

#[test]
fn lookup_principal_by_name_txn_stays_inside_txn_snapshot() {
  block_on(async {
    let cluster = MockKvCluster::new();
    let raw_store = cluster.scoped_by_name("anydb").expect("scoped store");
    let hook = SnapshotHookStore::new(raw_store);
    let plane = KvAdminPlane::new(hook.clone(), OrgId::new(1), "sys");
    let plat = platform_identity(1);
    let org_a = plane
      .org_ensure(&plat, 20, 1, budget())
      .await
      .expect("org a");

    assert!(
      plane
        .freeze_account(&plat, "bob", org_a, budget())
        .await
        .expect("freeze bob")
    );
    let page = plane
      .scan_frozen_filtered(&plat, Some(org_a.get()), None, 10, budget())
      .await
      .expect("scan frozen");
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].login, "bob");

    let tbl = KvRelTable::new(schema_to_table_meta(&PRINCIPAL_SCHEMA));
    let shard = ShardKey::from_u64(org_a.get());
    let bob_idx = tbl
      .index_key(
        &shard,
        IndexId::new(1),
        &[Datum::Uint8(org_a.get()), Datum::Text("bob")],
      )
      .expect("bob index key");
    let bob_handle = plane
      .get_one(bob_idx.into_vec(), budget())
      .await
      .expect("get bob handle")
      .expect("bob handle exists");
    let bob_pk = PrincipalRowKey::decode(&bob_handle).expect("decode bob pk");
    assert!(bob_pk.principal_id > 0);
    assert_eq!(bob_pk.to_handle().as_slice(), bob_handle.as_slice());

    let alice_idx = tbl
      .index_key(
        &shard,
        IndexId::new(1),
        &[Datum::Uint8(org_a.get()), Datum::Text("alice")],
      )
      .expect("alice index key");

    // Simulate a concurrent external commit pointing ("alice") index to bob's principal key
    // right after unfreeze_account("alice") begins its transaction snapshot.
    hook.arm_on_next_begin(alice_idx.into_vec(), bob_handle);
    let unfrozen = plane
      .unfreeze_account(&plat, "alice", org_a, budget())
      .await
      .expect("unfreeze alice should inspect T1 snapshot cleanly");
    assert!(
      !unfrozen,
      "alice did not exist in T1 snapshot and must not read external T2 index commit"
    );
    assert_eq!(
      hook.store_get_cnt(),
      0,
      "lookup_principal_by_name_txn must not escape KvTxn via KvStore::get"
    );
    assert!(
      plane
        .is_account_frozen(org_a, "bob", budget())
        .await
        .expect("check bob frozen"),
      "bob must remain frozen"
    );
  });
}
