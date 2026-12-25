//! Regression tests for `R2L5_02`: conditional source deletion during rebalance must use atomic
//! `delete_if_version` rather than `head` + unconditional `delete` so concurrent overwrites survive.

use core::{
  future::poll_fn,
  task::{Poll, Waker},
};
use std::{
  cell::{Cell, RefCell},
  rc::Rc,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_heal::{
  ConditionalDeleteStore, HealResult, LocatorSwitch, PoolRebalancer, RebalanceCfg,
  RebalanceCheckpoint, StoreLocatorSwitch, SwitchCommit,
};
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::Epoch;
use hio::spawn_local;

#[derive(Clone, Default)]
struct Signal {
  fired: Rc<Cell<bool>>,
  waiter: Rc<RefCell<Option<Waker>>>,
}

impl Signal {
  fn fire(&self) {
    self.fired.set(true);
    if let Some(w) = self.waiter.borrow_mut().take() {
      w.wake();
    }
  }

  async fn wait(&self) {
    poll_fn(|cx| {
      if self.fired.replace(false) {
        Poll::Ready(())
      } else {
        *self.waiter.borrow_mut() = Some(cx.waker().clone());
        Poll::Pending
      }
    })
    .await;
  }
}

#[derive(Clone, Default)]
struct RaceSrc {
  inner: MemObjStore,
  pause_del_ver: Rc<Cell<bool>>,
  hit_del_ver: Signal,
  resume_del_ver: Signal,
  blind_delete_cnt: Rc<Cell<usize>>,
  cond_delete_cnt: Rc<Cell<usize>>,
}

impl ObjStore for RaceSrc {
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

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.blind_delete_cnt.set(self.blind_delete_cnt.get() + 1);
    self.inner.delete(key).await
  }

  async fn delete_if_version(&self, key: &ObjKey, expected_version: u64) -> ObjResult<bool> {
    self.cond_delete_cnt.set(self.cond_delete_cnt.get() + 1);
    if self.pause_del_ver.replace(false) {
      self.hit_del_ver.fire();
      self.resume_del_ver.wait().await;
    }
    self.inner.delete_if_version(key, expected_version).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[derive(Clone)]
struct VersionCheckedTestAdapter(RaceSrc);

impl ObjStore for VersionCheckedTestAdapter {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.0.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.0.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.0.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.0.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.0.delete(key).await
  }

  async fn delete_if_version(&self, key: &ObjKey, expected_version: u64) -> ObjResult<bool> {
    self.0.delete_if_version(key, expected_version).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.0.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.0.fence_epoch(scope, epoch).await
  }
}

impl ConditionalDeleteStore for VersionCheckedTestAdapter {
  async fn delete_if_match(&self, key: &ObjKey, expected: &ObjMeta) -> ObjResult<bool> {
    self.0.delete_if_version(key, expected.version).await
  }
}

#[derive(Clone)]
struct GateSwitch {
  inner: StoreLocatorSwitch<MemObjStore>,
  pause_after_commit: Rc<Cell<bool>>,
  hit_after_commit: Signal,
  resume_after_commit: Signal,
}

impl LocatorSwitch for GateSwitch {
  async fn lookup_commit(
    &self,
    key: &ObjKey,
    src_version: u64,
  ) -> HealResult<Option<SwitchCommit>> {
    self.inner.lookup_commit(key, src_version).await
  }

  async fn commit_switch(&self, commit: &SwitchCommit) -> HealResult<()> {
    self.inner.commit_switch(commit).await?;
    if self.pause_after_commit.replace(false) {
      self.hit_after_commit.fire();
      self.resume_after_commit.wait().await;
    }
    Ok(())
  }
}

#[hio::test]
async fn r2l5_02_rebalance_prefix_concurrent_v2_overwrite_preserves_src_without_blind_delete() {
  let src = RaceSrc::default();
  let dst = MemObjStore::new();
  let key = ObjKey::parse("obj/rebalance-race").unwrap();
  src
    .put(&key, b"v1-initial", PutCond::if_absent())
    .await
    .unwrap();
  src.pause_del_ver.set(true);

  let src_reb = src.clone();
  let dst_reb = dst.clone();
  let reb_task = spawn_local(async move {
    PoolRebalancer::new(RebalanceCfg::default())
      .rebalance_prefix(&src_reb, &dst_reb, "obj/")
      .await
  });

  // Wait until rebalance_prefix reaches delete_if_version(v1), then concurrently overwrite with v2.
  src.hit_del_ver.wait().await;
  let m2 = src
    .put(&key, b"v2-concurrent-write", PutCond::overwrite())
    .await
    .unwrap();
  src.resume_del_ver.fire();

  let stats = reb_task.await.unwrap().unwrap();
  assert_eq!(src.blind_delete_cnt.get(), 0);
  assert_eq!(src.cond_delete_cnt.get(), 1);
  assert_eq!(stats.version_conflicts, 1);
  assert_eq!(stats.skipped, 1);
  assert_eq!(stats.migrated, 0);

  let src_obj = src.get(&key).await.unwrap();
  assert_eq!(src_obj.data, b"v2-concurrent-write");
  assert_eq!(src_obj.meta.version, m2.version);
  assert_eq!(dst.get(&key).await.unwrap().data, b"v1-initial");
}

#[hio::test]
async fn r2l5_02_resumable_pause_after_switch_commit_preserves_foreground_v2_write() {
  let src = RaceSrc::default();
  let dst = MemObjStore::new();
  let sw_store = MemObjStore::new();
  let sw = GateSwitch {
    inner: StoreLocatorSwitch::new(sw_store),
    pause_after_commit: Rc::new(Cell::new(true)),
    hit_after_commit: Signal::default(),
    resume_after_commit: Signal::default(),
  };

  let key = ObjKey::parse("obj/resumable-race").unwrap();
  src
    .put(&key, b"v1-old", PutCond::if_absent())
    .await
    .unwrap();

  let src_reb = VersionCheckedTestAdapter(src.clone());
  let dst_reb = dst.clone();
  let sw_reb = sw.clone();
  let reb_task = spawn_local(async move {
    let mut ckpt = RebalanceCheckpoint::default();
    PoolRebalancer::new(RebalanceCfg::default())
      .rebalance_prefix_resumable(&src_reb, &dst_reb, &sw_reb, "obj/", &mut ckpt)
      .await
  });

  // Pause right after switch.commit_switch completes and before source deletion runs.
  sw.hit_after_commit.wait().await;
  let m2 = src
    .put(&key, b"v2-after-switch", PutCond::overwrite())
    .await
    .unwrap();
  sw.resume_after_commit.fire();

  let stats = reb_task.await.unwrap().unwrap();
  assert_eq!(src.blind_delete_cnt.get(), 0);
  assert_eq!(src.cond_delete_cnt.get(), 1);
  assert_eq!(stats.version_conflicts, 1);
  assert_eq!(stats.skipped, 1);
  assert_eq!(stats.migrated, 0);

  let src_obj = src.get(&key).await.unwrap();
  assert_eq!(src_obj.data, b"v2-after-switch");
  assert_eq!(src_obj.meta.version, m2.version);
}
