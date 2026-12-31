//! Regression tests for `LR2_40` EC-08: post-commit `delete_if_version` returning `Ok(false)`
//! confirms source state via `head` before clearing stale switch records, without deleting `dst`.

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
  HealResult, LocatorSwitch, PoolRebalancer, RebalanceCfg, RebalanceCheckpoint, StoreLocatorSwitch,
  SwitchCommit,
};
use anydb_spi_obj::{
  DeleteCond, DeleteMatch, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, PutCond, RangeSpec,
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
  blind_delete_cnt: Rc<Cell<usize>>,
  cond_delete_cnt: Rc<Cell<usize>>,
  force_false_delete: Rc<Cell<bool>>,
  fail_next_head: Rc<Cell<bool>>,
  seen_cond_delete: Rc<Cell<bool>>,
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
    if self.seen_cond_delete.get() && self.fail_next_head.replace(false) {
      return Err(ObjErr::Backend("injected head failure".into()));
    }
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    match cond.match_cond {
      DeleteMatch::Any => {
        self.blind_delete_cnt.set(self.blind_delete_cnt.get() + 1);
      }
      DeleteMatch::IfVersion(_) => {
        self.cond_delete_cnt.set(self.cond_delete_cnt.get() + 1);
        self.seen_cond_delete.set(true);
        if self.force_false_delete.replace(false) {
          return Ok(false);
        }
      }
    }
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[derive(Clone)]
struct GateSwitch {
  inner: StoreLocatorSwitch<MemObjStore>,
  pause_after_commit: Rc<Cell<bool>>,
  hit_after_commit: Signal,
  resume_after_commit: Signal,
}

impl GateSwitch {
  fn new(meta: MemObjStore) -> Self {
    Self {
      inner: StoreLocatorSwitch::new(meta),
      pause_after_commit: Rc::new(Cell::new(true)),
      hit_after_commit: Signal::default(),
      resume_after_commit: Signal::default(),
    }
  }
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

  async fn clear_commit(&self, key: &ObjKey, src_version: u64) -> HealResult<()> {
    self.inner.clear_commit(key, src_version).await
  }
}

async fn switch_record_count(meta: &MemObjStore) -> usize {
  meta
    .list_page(&ListPageReq::prefix("sys/mig/switch/", 32))
    .await
    .unwrap()
    .item_li
    .len()
}

#[hio::test]
async fn lr2_40_ec08_post_commit_v2_overwrite_clears_switch_and_preserves_dst() {
  let src = RaceSrc::default();
  let dst = MemObjStore::new();
  let sw_meta = MemObjStore::new();
  let sw = GateSwitch::new(sw_meta.clone());

  let key = ObjKey::parse("obj/ec08-overwrite").unwrap();
  let m1 = src
    .put(&key, b"v1-old", PutCond::if_absent())
    .await
    .unwrap();

  let src_reb = src.clone();
  let dst_reb = dst.clone();
  let sw_reb = sw.clone();
  let reb_task = spawn_local(async move {
    let mut ckpt = RebalanceCheckpoint::default();
    PoolRebalancer::new(RebalanceCfg::default())
      .rebalance_prefix_resumable(&src_reb, &dst_reb, &sw_reb, "obj/", &mut ckpt)
      .await
  });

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
  assert_eq!(dst.get(&key).await.unwrap().data, b"v1-old");
  assert!(sw.lookup_commit(&key, m1.version).await.unwrap().is_none());
  assert_eq!(switch_record_count(&sw_meta).await, 0);
}

#[hio::test]
async fn lr2_40_ec08_post_commit_src_deleted_clears_switch_and_keeps_sole_dst_copy() {
  let src = RaceSrc::default();
  let dst = MemObjStore::new();
  let sw_meta = MemObjStore::new();
  let sw = GateSwitch::new(sw_meta.clone());

  let key = ObjKey::parse("obj/ec08-deleted").unwrap();
  let m1 = src
    .put(&key, b"v1-only-copy", PutCond::if_absent())
    .await
    .unwrap();

  let src_reb = src.clone();
  let dst_reb = dst.clone();
  let sw_reb = sw.clone();
  let reb_task = spawn_local(async move {
    let mut ckpt = RebalanceCheckpoint::default();
    PoolRebalancer::new(RebalanceCfg::default())
      .rebalance_prefix_resumable(&src_reb, &dst_reb, &sw_reb, "obj/", &mut ckpt)
      .await
  });

  sw.hit_after_commit.wait().await;
  assert!(
    src
      .inner
      .delete(&key, DeleteCond::if_version(m1.version))
      .await
      .unwrap()
  );
  sw.resume_after_commit.fire();

  let stats = reb_task.await.unwrap().unwrap();
  assert_eq!(src.blind_delete_cnt.get(), 0);
  assert_eq!(src.cond_delete_cnt.get(), 1);
  assert_eq!(stats.version_conflicts, 1);
  assert_eq!(stats.skipped, 1);
  assert_eq!(stats.migrated, 0);

  assert!(matches!(src.head(&key).await, Err(ObjErr::NotFound)));
  assert_eq!(dst.get(&key).await.unwrap().data, b"v1-only-copy");
  assert!(sw.lookup_commit(&key, m1.version).await.unwrap().is_none());
  assert_eq!(switch_record_count(&sw_meta).await, 0);
}

#[hio::test]
async fn lr2_40_ec08_false_delete_with_unchanged_src_retains_switch_until_recovery() {
  let src = RaceSrc::default();
  let dst = MemObjStore::new();
  let sw_meta = MemObjStore::new();
  let sw = StoreLocatorSwitch::new(sw_meta.clone());

  let key = ObjKey::parse("obj/ec08-unchanged").unwrap();
  let m1 = src
    .put(&key, b"v1-unchanged", PutCond::if_absent())
    .await
    .unwrap();
  src.force_false_delete.set(true);

  let reb = PoolRebalancer::new(RebalanceCfg::default());
  let first = reb
    .rebalance_prefix_checked(&src, &dst, &sw, "obj/")
    .await
    .unwrap();
  assert_eq!(first.version_conflicts, 1);
  assert_eq!(first.skipped, 1);
  assert_eq!(first.migrated, 0);
  assert_eq!(src.get(&key).await.unwrap().data, b"v1-unchanged");
  assert_eq!(dst.get(&key).await.unwrap().data, b"v1-unchanged");
  assert!(sw.lookup_commit(&key, m1.version).await.unwrap().is_some());
  assert_eq!(switch_record_count(&sw_meta).await, 1);

  let second = reb
    .rebalance_prefix_checked(&src, &dst, &sw, "obj/")
    .await
    .unwrap();
  assert_eq!(second.cleaned_up, 1);
  assert_eq!(second.migrated, 0);
  assert!(matches!(src.head(&key).await, Err(ObjErr::NotFound)));
  assert_eq!(dst.get(&key).await.unwrap().data, b"v1-unchanged");
  assert_eq!(switch_record_count(&sw_meta).await, 0);
}

#[hio::test]
async fn lr2_40_ec08_false_delete_with_head_err_retains_switch_record() {
  let src = RaceSrc::default();
  let dst = MemObjStore::new();
  let sw_meta = MemObjStore::new();
  let sw = StoreLocatorSwitch::new(sw_meta.clone());

  let key = ObjKey::parse("obj/ec08-head-err").unwrap();
  let m1 = src
    .put(&key, b"v1-head-err", PutCond::if_absent())
    .await
    .unwrap();
  src.force_false_delete.set(true);
  src.fail_next_head.set(true);

  let stats = PoolRebalancer::new(RebalanceCfg::default())
    .rebalance_prefix_checked(&src, &dst, &sw, "obj/")
    .await
    .unwrap();
  assert_eq!(stats.version_conflicts, 1);
  assert_eq!(stats.skipped, 1);
  assert_eq!(stats.migrated, 0);
  assert_eq!(src.get(&key).await.unwrap().data, b"v1-head-err");
  assert_eq!(dst.get(&key).await.unwrap().data, b"v1-head-err");
  assert!(sw.lookup_commit(&key, m1.version).await.unwrap().is_some());
  assert_eq!(switch_record_count(&sw_meta).await, 1);
}
