//! LA5_28 regression tests: prefix rebalance must size-check the pinned source generation
//! instead of trusting stale listing metadata, both without and with a shared heal budget.

mod common;

use core::future::Future;
use std::{cell::RefCell, rc::Rc};

use anydb_mock_obj::MemObjStore;
use anydb_obj_heal::{
  HealBudget, HealBudgetCfg, HealErr, LocatorSwitch, PoolRebalancer, RebalanceCfg,
  RebalanceCheckpoint, RebalanceTarget, StoreLocatorSwitch,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use common::SpyMemStore;

type PendingOverwrites = Rc<RefCell<Vec<(ObjKey, Vec<u8>)>>>;

/// Source store that overwrites objects immediately after a listing, simulating a stale
/// listing that reported an older, smaller generation than the object read afterwards.
#[derive(Clone)]
struct ListStaleSrc {
  inner: MemObjStore,
  overwrite_after_list: PendingOverwrites,
}

impl ListStaleSrc {
  fn new(overwrite: Vec<(ObjKey, Vec<u8>)>) -> Self {
    Self {
      inner: MemObjStore::new(),
      overwrite_after_list: Rc::new(RefCell::new(overwrite)),
    }
  }
}

impl ObjStore for ListStaleSrc {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    let page = self.inner.list_page(req).await?;
    let pending: Vec<(ObjKey, Vec<u8>)> =
      self.overwrite_after_list.borrow_mut().drain(..).collect();
    for (key, data) in pending {
      self.inner.put(&key, &data, PutCond::overwrite()).await?;
    }
    Ok(page)
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for ListStaleSrc {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

/// Arms a fresh source whose listing reports a 1-byte generation before being overwritten with
/// `big`; the overwrite stays stable for the remainder of the pass.
async fn stale_src_big(key: &ObjKey, big: &[u8]) -> ListStaleSrc {
  let src = ListStaleSrc::new(vec![(key.clone(), big.to_vec())]);
  src.put(key, b"x", PutCond::if_absent()).await.unwrap();
  src
}

/// Arms a fresh source where the first object fits the pass byte limit and the second one is
/// overwritten to `v1` right after the listing.
async fn stale_src_second_big(k0: &ObjKey, v0: &[u8], k1: &ObjKey, v1: &[u8]) -> ListStaleSrc {
  let src = ListStaleSrc::new(vec![(k1.clone(), v1.to_vec())]);
  src.put(k0, v0, PutCond::if_absent()).await.unwrap();
  src.put(k1, b"y", PutCond::if_absent()).await.unwrap();
  src
}

async fn assert_dst_empty(dst: &SpyMemStore, prefix: &str) {
  assert!(
    dst
      .list_page(&ListPageReq::prefix(prefix, 10))
      .await
      .unwrap()
      .item_li
      .is_empty()
  );
}

#[hio::test]
async fn la5_28_prefix_rebalance_rejects_oversized_pinned_generation() {
  let key = ObjKey::parse("la5_28/stale/big").unwrap();
  let big = vec![0x77_u8; 8192];
  let reb = PoolRebalancer::new(RebalanceCfg {
    max_obj_per_pass: 4,
    max_byte_per_pass: 4096,
  });

  // Without a shared budget.
  let src = stale_src_big(&key, &big).await;
  let switch = StoreLocatorSwitch::new(MemObjStore::new());
  let dst = SpyMemStore::new();
  let mut ckpt = RebalanceCheckpoint::default();
  let err = reb
    .rebalance_prefix_resumable(&src, &dst, &switch, "la5_28/stale/", &mut ckpt)
    .await
    .unwrap_err();
  assert!(matches!(
    err,
    HealErr::BudgetExceeded {
      limit: 4096,
      actual: 8192,
    }
  ));
  assert_dst_empty(&dst, "la5_28/stale/").await;
  let src_meta = src.head(&key).await.unwrap();
  assert_eq!(src_meta.size_byte, 8192);
  assert_eq!(src.get(&key).await.unwrap().data, big);
  assert!(
    switch
      .lookup_commit(&key, src_meta.version)
      .await
      .unwrap()
      .is_none()
  );

  // With a shared budget wider than the per-pass limit.
  let src = stale_src_big(&key, &big).await;
  let switch = StoreLocatorSwitch::new(MemObjStore::new());
  let dst = SpyMemStore::new();
  let mut ckpt = RebalanceCheckpoint::default();
  let mut budget = HealBudget::new(HealBudgetCfg {
    max_byte_per_pass: 1024 * 1024,
    ..HealBudgetCfg::default()
  });
  let err = reb
    .rebalance_prefix_budgeted(
      RebalanceTarget::new(&src, &dst, &switch, "la5_28/stale/"),
      &mut ckpt,
      &mut budget,
    )
    .await
    .unwrap_err();
  assert!(matches!(
    err,
    HealErr::BudgetExceeded {
      limit: 4096,
      actual: 8192,
    }
  ));
  assert_dst_empty(&dst, "la5_28/stale/").await;
  assert_eq!(src.get(&key).await.unwrap().data, big);

  // Streaming prefix migration enforces the same limit.
  let src = stale_src_big(&key, &big).await;
  let switch = StoreLocatorSwitch::new(MemObjStore::new());
  let dst = SpyMemStore::new();
  let mut ckpt = RebalanceCheckpoint::default();
  let err = reb
    .rebalance_stream_resumable(&src, &dst, &switch, "la5_28/stale/", &mut ckpt)
    .await
    .unwrap_err();
  assert!(matches!(
    err,
    HealErr::BudgetExceeded {
      limit: 4096,
      actual: 8192,
    }
  ));
  assert_dst_empty(&dst, "la5_28/stale/").await;
  assert_eq!(src.get(&key).await.unwrap().data, big);
}

#[hio::test]
async fn la5_28_prefix_rebalance_stops_before_oversized_second_generation_and_resumes() {
  let k0 = ObjKey::parse("la5_28/second/k0").unwrap();
  let k1 = ObjKey::parse("la5_28/second/k1").unwrap();
  let v0 = vec![0x11_u8; 1024];
  let v1 = vec![0x22_u8; 8192];
  let reb = PoolRebalancer::new(RebalanceCfg {
    max_obj_per_pass: 4,
    max_byte_per_pass: 4096,
  });
  let wide = PoolRebalancer::new(RebalanceCfg {
    max_obj_per_pass: 4,
    max_byte_per_pass: 16 * 1024,
  });

  // Without a shared budget.
  let src = stale_src_second_big(&k0, &v0, &k1, &v1).await;
  let dst = SpyMemStore::new();
  let switch = StoreLocatorSwitch::new(MemObjStore::new());
  let mut ckpt = RebalanceCheckpoint::default();
  let s1 = reb
    .rebalance_prefix_resumable(&src, &dst, &switch, "la5_28/second/", &mut ckpt)
    .await
    .unwrap();
  assert_eq!(s1.migrated, 1);
  assert_eq!(s1.bytes_moved, 1024);
  assert!(!ckpt.completed);
  assert_eq!(
    ckpt.next_cursor.as_ref().map(|c| c.as_str()),
    Some("la5_28/second/k0")
  );
  assert!(matches!(src.head(&k0).await, Err(ObjErr::NotFound)));
  assert!(matches!(dst.head(&k1).await, Err(ObjErr::NotFound)));
  assert_eq!(src.get(&k1).await.unwrap().data.len(), 8192);

  // Raising the per-pass limit resumes from the preserved cursor.
  let s2 = wide
    .rebalance_prefix_resumable(&src, &dst, &switch, "la5_28/second/", &mut ckpt)
    .await
    .unwrap();
  assert_eq!(s2.migrated, 1);
  assert_eq!(s2.bytes_moved, 8192);
  assert!(ckpt.completed);
  assert!(matches!(src.head(&k1).await, Err(ObjErr::NotFound)));
  assert_eq!(dst.get(&k1).await.unwrap().data, v1);

  // With a shared budget wider than the per-pass limit.
  let src = stale_src_second_big(&k0, &v0, &k1, &v1).await;
  let dst = SpyMemStore::new();
  let switch = StoreLocatorSwitch::new(MemObjStore::new());
  let mut ckpt = RebalanceCheckpoint::default();
  let mut budget = HealBudget::new(HealBudgetCfg {
    max_byte_per_pass: 64 * 1024,
    ..HealBudgetCfg::default()
  });
  let sb = reb
    .rebalance_prefix_budgeted(
      RebalanceTarget::new(&src, &dst, &switch, "la5_28/second/"),
      &mut ckpt,
      &mut budget,
    )
    .await
    .unwrap();
  assert_eq!(sb.migrated, 1);
  assert_eq!(sb.bytes_moved, 1024);
  assert!(!ckpt.completed);
  assert_eq!(
    ckpt.next_cursor.as_ref().map(|c| c.as_str()),
    Some("la5_28/second/k0")
  );
  assert!(matches!(dst.head(&k1).await, Err(ObjErr::NotFound)));

  // Streaming prefix migration stops at the same boundary and resumes.
  let src = stale_src_second_big(&k0, &v0, &k1, &v1).await;
  let dst = SpyMemStore::new();
  let switch = StoreLocatorSwitch::new(MemObjStore::new());
  let mut ckpt = RebalanceCheckpoint::default();
  let ss1 = reb
    .rebalance_stream_resumable(&src, &dst, &switch, "la5_28/second/", &mut ckpt)
    .await
    .unwrap();
  assert_eq!(ss1.migrated, 1);
  assert_eq!(ss1.bytes_moved, 1024);
  assert!(!ckpt.completed);
  assert_eq!(
    ckpt.next_cursor.as_ref().map(|c| c.as_str()),
    Some("la5_28/second/k0")
  );
  assert!(matches!(dst.head(&k1).await, Err(ObjErr::NotFound)));
  let ss2 = wide
    .rebalance_stream_resumable(&src, &dst, &switch, "la5_28/second/", &mut ckpt)
    .await
    .unwrap();
  assert_eq!(ss2.migrated, 1);
  assert_eq!(ss2.bytes_moved, 8192);
  assert!(ckpt.completed);
  assert_eq!(dst.get(&k1).await.unwrap().data, v1);
}
