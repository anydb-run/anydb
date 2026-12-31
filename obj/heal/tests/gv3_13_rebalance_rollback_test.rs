//! GV3_13 regression tests: pre-switch source conflicts roll back uncommitted destination
//! copies, and completed migrations leave zero switch journal records behind.

use core::future::Future;
use std::{
  cell::{Cell, RefCell},
  rc::Rc,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_heal::{PoolRebalancer, RebalanceCfg, RebalanceCheckpoint, StoreLocatorSwitch};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;

type DstWriteSlot = Rc<RefCell<Option<(MemObjStore, Vec<u8>)>>>;

#[derive(Clone)]
struct HeadOverwriteSrc {
  inner: MemObjStore,
  overwrite_on_head_n: Rc<Cell<Option<usize>>>,
  head_calls: Rc<Cell<usize>>,
  dst_write: DstWriteSlot,
  dst_write_meta: Rc<RefCell<Option<ObjMeta>>>,
}

impl HeadOverwriteSrc {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      overwrite_on_head_n: Rc::new(Cell::new(None)),
      head_calls: Rc::new(Cell::new(0)),
      dst_write: Rc::new(RefCell::new(None)),
      dst_write_meta: Rc::new(RefCell::new(None)),
    }
  }

  fn write_dst_on_head(&self, dst: MemObjStore, data: &[u8]) {
    *self.dst_write.borrow_mut() = Some((dst, data.to_vec()));
  }
}

impl ObjStore for HeadOverwriteSrc {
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
    let n = self.head_calls.get() + 1;
    self.head_calls.set(n);
    if self.overwrite_on_head_n.get() == Some(n) {
      self.overwrite_on_head_n.set(None);
      let dst_write = self.dst_write.borrow_mut().take();
      if let Some((dst, data)) = dst_write {
        let meta = dst.put(key, &data, PutCond::overwrite()).await?;
        *self.dst_write_meta.borrow_mut() = Some(meta);
      }
      self.inner.put(key, b"v2-new", PutCond::overwrite()).await?;
    }
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for HeadOverwriteSrc {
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

async fn switch_record_count<M: ObjStore>(meta: &M) -> usize {
  match meta
    .list_page(&ListPageReq::prefix("sys/mig/switch/", 32))
    .await
  {
    Ok(page) => page.item_li.len(),
    Err(_) => usize::MAX,
  }
}

#[hio::test]
async fn gv3_13_prefix_pre_switch_source_conflict_rolls_back_dst_and_migrates_v2() {
  let src = HeadOverwriteSrc::new();
  let dst = MemObjStore::new();
  let meta = MemObjStore::new();
  let switch = StoreLocatorSwitch::new(meta.clone());
  let key = ObjKey::parse("obj/prefix-race").unwrap();
  src
    .put(&key, b"v1-prefix", PutCond::if_absent())
    .await
    .unwrap();
  // Head call #1 is the pre-switch check right after the destination put.
  src.overwrite_on_head_n.set(Some(1));

  let reb = PoolRebalancer::new(RebalanceCfg::default());
  let first = reb
    .rebalance_prefix_checked(&src, &dst, &switch, "obj/")
    .await
    .unwrap();
  assert_eq!(first.migrated, 0);
  assert_eq!(first.skipped, 1);
  assert_eq!(first.version_conflicts, 1);
  assert!(matches!(dst.head(&key).await, Err(ObjErr::NotFound)));
  assert_eq!(switch_record_count(&meta).await, 0);

  let second = reb
    .rebalance_prefix_checked(&src, &dst, &switch, "obj/")
    .await
    .unwrap();
  assert_eq!(second.migrated, 1);
  assert_eq!(second.version_conflicts, 0);
  assert!(matches!(src.head(&key).await, Err(ObjErr::NotFound)));
  assert_eq!(dst.get(&key).await.unwrap().data, b"v2-new");
  assert_eq!(switch_record_count(&meta).await, 0);
}

#[hio::test]
async fn gv3_13_stream_pre_switch_source_conflict_rolls_back_dst_and_clears_journal() {
  let src = HeadOverwriteSrc::new();
  let dst = MemObjStore::new();
  let meta = MemObjStore::new();
  let switch = StoreLocatorSwitch::new(meta.clone());
  let key = ObjKey::parse("obj/stream-race").unwrap();
  let payload = vec![0x5a; 8192];
  src.put(&key, &payload, PutCond::if_absent()).await.unwrap();
  // Head #1 pins metadata, head #2 confirms the streamed source generation,
  // head #3 is the pre-switch check that observes the concurrent overwrite.
  src.overwrite_on_head_n.set(Some(3));

  let reb = PoolRebalancer::new(RebalanceCfg::default());
  let mut ckpt = RebalanceCheckpoint::default();
  let first = reb
    .rebalance_stream_resumable(&src, &dst, &switch, "obj/", &mut ckpt)
    .await
    .unwrap();
  assert_eq!(first.migrated, 0);
  assert_eq!(first.skipped, 1);
  assert_eq!(first.version_conflicts, 1);
  assert!(matches!(dst.head(&key).await, Err(ObjErr::NotFound)));
  assert_eq!(switch_record_count(&meta).await, 0);

  let mut ckpt2 = RebalanceCheckpoint::default();
  let second = reb
    .rebalance_stream_resumable(&src, &dst, &switch, "obj/", &mut ckpt2)
    .await
    .unwrap();
  assert_eq!(second.migrated, 1);
  assert_eq!(second.version_conflicts, 0);
  assert!(matches!(src.head(&key).await, Err(ObjErr::NotFound)));
  assert_eq!(dst.get(&key).await.unwrap().data, b"v2-new");
  assert_eq!(switch_record_count(&meta).await, 0);
}

#[hio::test]
async fn gv3_13_stream_source_conflict_aborts_without_dst_copy() {
  let src = HeadOverwriteSrc::new();
  let dst = MemObjStore::new();
  let meta = MemObjStore::new();
  let switch = StoreLocatorSwitch::new(meta.clone());
  let key = ObjKey::parse("obj/stream-partial").unwrap();
  src
    .put(&key, &vec![0x33; 8192], PutCond::if_absent())
    .await
    .unwrap();
  // Head #2 observes the overwrite while the stream is still in flight.
  src.overwrite_on_head_n.set(Some(2));

  let reb = PoolRebalancer::new(RebalanceCfg::default());
  let mut ckpt = RebalanceCheckpoint::default();
  let stats = reb
    .rebalance_stream_resumable(&src, &dst, &switch, "obj/", &mut ckpt)
    .await
    .unwrap();
  assert_eq!(stats.migrated, 0);
  assert_eq!(stats.skipped, 1);
  assert_eq!(stats.version_conflicts, 1);
  assert!(matches!(dst.head(&key).await, Err(ObjErr::NotFound)));
  assert_eq!(switch_record_count(&meta).await, 0);
}

#[hio::test]
async fn gv3_13_matrix_prefix_dst_existing_same_value_preserved() {
  let src = HeadOverwriteSrc::new();
  let dst = MemObjStore::new();
  let meta = MemObjStore::new();
  let switch = StoreLocatorSwitch::new(meta.clone());
  let key = ObjKey::parse("obj/matrix-prefix-same").unwrap();
  src
    .put(&key, b"v1-same", PutCond::if_absent())
    .await
    .unwrap();
  dst
    .put(&key, b"v1-same", PutCond::if_absent())
    .await
    .unwrap();
  let before = dst.head(&key).await.unwrap();
  src.overwrite_on_head_n.set(Some(1));

  let reb = PoolRebalancer::new(RebalanceCfg::default());
  let stats = reb
    .rebalance_prefix_checked(&src, &dst, &switch, "obj/")
    .await
    .unwrap();
  assert_eq!(stats.migrated, 0);
  assert_eq!(stats.skipped, 1);
  assert_eq!(stats.version_conflicts, 1);
  let after = dst.head(&key).await.unwrap();
  assert_eq!(after.version, before.version);
  assert_eq!(after.etag, before.etag);
  assert_eq!(after.checksum, before.checksum);
  assert_eq!(dst.get(&key).await.unwrap().data, b"v1-same");
  assert_eq!(switch_record_count(&meta).await, 0);
}

#[hio::test]
async fn gv3_13_matrix_stream_dst_existing_same_value_preserved() {
  let src = HeadOverwriteSrc::new();
  let dst = MemObjStore::new();
  let meta = MemObjStore::new();
  let switch = StoreLocatorSwitch::new(meta.clone());
  let key = ObjKey::parse("obj/matrix-stream-same").unwrap();
  let payload = vec![0x5a; 8192];
  src.put(&key, &payload, PutCond::if_absent()).await.unwrap();
  dst.put(&key, &payload, PutCond::if_absent()).await.unwrap();
  let before = dst.head(&key).await.unwrap();
  // Head #1 pins metadata; `put_stream` reuses the existing copy via `AlreadyExists`,
  // then head #2 is the pre-switch check that observes the source change.
  src.overwrite_on_head_n.set(Some(2));

  let reb = PoolRebalancer::new(RebalanceCfg::default());
  let mut ckpt = RebalanceCheckpoint::default();
  let stats = reb
    .rebalance_stream_resumable(&src, &dst, &switch, "obj/", &mut ckpt)
    .await
    .unwrap();
  assert_eq!(stats.migrated, 0);
  assert_eq!(stats.skipped, 1);
  assert_eq!(stats.version_conflicts, 1);
  let after = dst.head(&key).await.unwrap();
  assert_eq!(after.version, before.version);
  assert_eq!(after.etag, before.etag);
  assert_eq!(after.checksum, before.checksum);
  assert_eq!(dst.get(&key).await.unwrap().data, payload);
  assert_eq!(switch_record_count(&meta).await, 0);
}

#[hio::test]
async fn gv3_13_matrix_prefix_concurrent_dst_write_preserved() {
  let src = HeadOverwriteSrc::new();
  let dst = MemObjStore::new();
  let meta = MemObjStore::new();
  let switch = StoreLocatorSwitch::new(meta.clone());
  let key = ObjKey::parse("obj/matrix-prefix-concurrent").unwrap();
  src
    .put(&key, b"v1-race", PutCond::if_absent())
    .await
    .unwrap();
  src.overwrite_on_head_n.set(Some(1));
  src.write_dst_on_head(dst.clone(), b"dst-concurrent");

  let reb = PoolRebalancer::new(RebalanceCfg::default());
  let stats = reb
    .rebalance_prefix_checked(&src, &dst, &switch, "obj/")
    .await
    .unwrap();
  assert_eq!(stats.migrated, 0);
  assert_eq!(stats.skipped, 1);
  assert_eq!(stats.version_conflicts, 1);
  let written = src.dst_write_meta.borrow().clone().unwrap();
  let after = dst.head(&key).await.unwrap();
  assert_eq!(after.version, written.version);
  assert_eq!(after.etag, written.etag);
  assert_eq!(after.checksum, written.checksum);
  assert_eq!(dst.get(&key).await.unwrap().data, b"dst-concurrent");
  assert_eq!(switch_record_count(&meta).await, 0);
}

#[hio::test]
async fn gv3_13_matrix_stream_concurrent_dst_write_preserved() {
  let src = HeadOverwriteSrc::new();
  let dst = MemObjStore::new();
  let meta = MemObjStore::new();
  let switch = StoreLocatorSwitch::new(meta.clone());
  let key = ObjKey::parse("obj/matrix-stream-concurrent").unwrap();
  src
    .put(&key, &vec![0x33; 8192], PutCond::if_absent())
    .await
    .unwrap();
  // Head #2 observes the source overwrite while the stream is in flight, and a concurrent
  // foreground write lands on the destination before `put_stream` aborts.
  src.overwrite_on_head_n.set(Some(2));
  src.write_dst_on_head(dst.clone(), b"dst-concurrent");

  let reb = PoolRebalancer::new(RebalanceCfg::default());
  let mut ckpt = RebalanceCheckpoint::default();
  let stats = reb
    .rebalance_stream_resumable(&src, &dst, &switch, "obj/", &mut ckpt)
    .await
    .unwrap();
  assert_eq!(stats.migrated, 0);
  assert_eq!(stats.skipped, 1);
  assert_eq!(stats.version_conflicts, 1);
  let written = src.dst_write_meta.borrow().clone().unwrap();
  let after = dst.head(&key).await.unwrap();
  assert_eq!(after.version, written.version);
  assert_eq!(after.etag, written.etag);
  assert_eq!(after.checksum, written.checksum);
  assert_eq!(dst.get(&key).await.unwrap().data, b"dst-concurrent");
  assert_eq!(switch_record_count(&meta).await, 0);
}

#[hio::test]
async fn gv3_13_matrix_prefix_created_copy_rolls_back_without_orphan() {
  let src = HeadOverwriteSrc::new();
  let dst = MemObjStore::new();
  let meta = MemObjStore::new();
  let switch = StoreLocatorSwitch::new(meta.clone());
  let key = ObjKey::parse("obj/matrix-prefix-created").unwrap();
  src
    .put(&key, b"v1-created", PutCond::if_absent())
    .await
    .unwrap();
  src.overwrite_on_head_n.set(Some(1));

  let reb = PoolRebalancer::new(RebalanceCfg::default());
  let stats = reb
    .rebalance_prefix_checked(&src, &dst, &switch, "obj/")
    .await
    .unwrap();
  assert_eq!(stats.migrated, 0);
  assert_eq!(stats.skipped, 1);
  assert_eq!(stats.version_conflicts, 1);
  assert!(matches!(dst.head(&key).await, Err(ObjErr::NotFound)));
  assert_eq!(switch_record_count(&meta).await, 0);
}

#[hio::test]
async fn gv3_13_matrix_stream_created_copy_rolls_back_without_orphan() {
  let src = HeadOverwriteSrc::new();
  let dst = MemObjStore::new();
  let meta = MemObjStore::new();
  let switch = StoreLocatorSwitch::new(meta.clone());
  let key = ObjKey::parse("obj/matrix-stream-created").unwrap();
  src
    .put(&key, &vec![0x33; 8192], PutCond::if_absent())
    .await
    .unwrap();
  // Head #1 pins, head #2 confirms the streamed generation, head #3 is pre-switch.
  src.overwrite_on_head_n.set(Some(3));

  let reb = PoolRebalancer::new(RebalanceCfg::default());
  let mut ckpt = RebalanceCheckpoint::default();
  let stats = reb
    .rebalance_stream_resumable(&src, &dst, &switch, "obj/", &mut ckpt)
    .await
    .unwrap();
  assert_eq!(stats.migrated, 0);
  assert_eq!(stats.skipped, 1);
  assert_eq!(stats.version_conflicts, 1);
  assert!(matches!(dst.head(&key).await, Err(ObjErr::NotFound)));
  assert_eq!(switch_record_count(&meta).await, 0);
}
