//! Regression verifying R03 org and principal pagination stay bounded by `limit + 1`.

mod support;

use std::{cell::RefCell, error::Error as StdError, rc::Rc};

use anydb_admin_core::{
  AdminIdentity, CAP_PLATFORM_ADMIN, CAP_TENANT_ADMIN, CAP_VIEW, KvAdminPlane, OrgAdminSpi,
  UserAdminSpi,
};
use anydb_base::{OrgId, TimeoutBudget};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use hlc_clock::HlcTs;
use support::block_on;

#[derive(Default)]
struct TraceCtrl {
  scan_limit_li: RefCell<Vec<u32>>,
}

#[derive(Clone)]
struct LimitTraceStore {
  inner: ScopedMemKvStore,
  ctrl: Rc<TraceCtrl>,
}

impl LimitTraceStore {
  fn new(inner: ScopedMemKvStore) -> Self {
    Self {
      inner,
      ctrl: Rc::new(TraceCtrl::default()),
    }
  }

  fn scan_call_cnt(&self) -> usize {
    self.ctrl.scan_limit_li.borrow().len()
  }

  fn scan_limit_li(&self) -> Vec<u32> {
    self.ctrl.scan_limit_li.borrow().clone()
  }
}

struct LimitTraceTxn {
  inner: ScopedMemKvTxn,
  ctrl: Rc<TraceCtrl>,
}

impl KvTxn for LimitTraceTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self
      .ctrl
      .scan_limit_li
      .borrow_mut()
      .push(u32::try_from(range.limit).unwrap_or(u32::MAX));
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self
      .ctrl
      .scan_limit_li
      .borrow_mut()
      .push(u32::try_from(range.limit).unwrap_or(u32::MAX));
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    fence_li: &[anydb_spi_kv::ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for LimitTraceStore {
  type Txn = LimitTraceTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<anydb_spi_kv::ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<anydb_spi_kv::VersionedVal>> {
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
    self
      .ctrl
      .scan_limit_li
      .borrow_mut()
      .push(u32::try_from(range.limit).unwrap_or(u32::MAX));
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self
      .ctrl
      .scan_limit_li
      .borrow_mut()
      .push(u32::try_from(range.limit).unwrap_or(u32::MAX));
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[anydb_spi_kv::ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[anydb_spi_kv::ShardFence],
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
    Ok(LimitTraceTxn {
      inner: self.inner.begin(deadline).await?,
      ctrl: Rc::clone(&self.ctrl),
    })
  }
}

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

#[test]
fn org_and_user_pages_scan_bounded_keys_only() -> Result<(), Box<dyn StdError>> {
  block_on(async {
    let cluster = MockKvCluster::new();
    let trace = LimitTraceStore::new(cluster.scoped_by_name("anydb")?);
    let plane = KvAdminPlane::new(trace.clone(), OrgId::new(9_999), "sys");
    let plat = platform_identity(9_999);

    let mut target_org = OrgId::new(2);
    for idx in 1..=60_u64 {
      let org = plane.org_ensure(&plat, 10, idx, budget()).await?;
      if idx == 12 {
        target_org = org;
      }
    }
    for idx in 1..=40_u64 {
      plane
        .user_create(&plat, Some(target_org), &format!("u_{idx}"), None, budget())
        .await?;
    }

    let page_len = 25_usize;
    let scan_before = trace.scan_call_cnt();
    let page = plane.org_list_page(&plat, None, page_len, budget()).await?;
    assert_eq!(page.item_li.len(), page_len);
    assert_eq!(
      trace.scan_call_cnt() - scan_before,
      1,
      "R03 org page scans only the bounded GlobalName directory index"
    );
    let limit_li = trace.scan_limit_li();
    let last_limit = *limit_li.last().expect("scan recorded");
    assert!(last_limit as usize <= page_len + 1);

    let cursor = page
      .item_li
      .last()
      .map(|org| org.org_id)
      .expect("non-empty org page");
    let scan_before = trace.scan_call_cnt();
    let next_page = plane
      .org_list_page(&plat, Some(cursor), page_len, budget())
      .await?;
    assert_eq!(next_page.item_li.len(), page_len);
    assert!(next_page.item_li.iter().all(|org| org.org_id > cursor));
    assert_eq!(trace.scan_call_cnt() - scan_before, 1);

    let scan_before = trace.scan_call_cnt();
    let user_page = plane
      .user_list_page(&plat, Some(target_org), None, 10, budget())
      .await?;
    let user_scan_cnt = trace.scan_call_cnt() - scan_before;
    assert_eq!(user_page.item_li.len(), 10);
    assert_eq!(user_scan_cnt, 1, "R03 user page uses 1 scan + 1 batch_get");
    assert!(user_page.item_li.iter().all(|user| user.enabled));
    assert!(user_page.item_li.iter().all(|user| user.effective));
    let user_scan_limit = *trace.scan_limit_li().last().expect("user scan limit");
    assert!(user_scan_limit <= 11);
    Ok(())
  })
}

#[test]
fn org_page_returns_batched_source_bindings() -> Result<(), Box<dyn StdError>> {
  block_on(async {
    let cluster = MockKvCluster::new();
    let trace = LimitTraceStore::new(cluster.scoped_by_name("anydb")?);
    let plane = KvAdminPlane::new(trace.clone(), OrgId::new(9_999), "sys");
    let plat = platform_identity(9_999);
    let mut expect_li = Vec::new();
    for binding in [101_u64, 202, 303] {
      let org_id = plane.org_ensure(&plat, 10, binding, budget()).await?;
      expect_li.push((org_id.get(), binding));
    }
    let check_binding = |org_id: u64, binding: Option<u64>| {
      let expected = expect_li
        .iter()
        .find_map(|&(id, value)| (id == org_id).then_some(value));
      assert_eq!(binding, expected, "unexpected binding for org {org_id}");
    };

    let scan_before = trace.scan_call_cnt();
    let page1 = plane.org_list_page(&plat, None, 2, budget()).await?;
    assert_eq!(page1.item_li.len(), 2);
    assert_eq!(trace.scan_call_cnt() - scan_before, 1);
    for org in &page1.item_li {
      assert_eq!(org.source, Some(10));
      check_binding(org.org_id, org.binding);
    }

    let cursor = page1.item_li.last().map(|org| org.org_id);
    let scan_before = trace.scan_call_cnt();
    let page2 = plane.org_list_page(&plat, cursor, 2, budget()).await?;
    assert_eq!(page2.item_li.len(), 1);
    assert!(page2.next.is_none());
    assert_eq!(trace.scan_call_cnt() - scan_before, 1);
    assert_eq!(page2.item_li[0].source, Some(10));
    check_binding(page2.item_li[0].org_id, page2.item_li[0].binding);
    Ok(())
  })
}
