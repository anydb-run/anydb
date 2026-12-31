//! Regression tests for `RL5_01`: version-conditional metadata cleanup prevents concurrent
//! cross-node overwrites from being lost and avoids low-version reuse across tombstoned keys.

use core::{
  future::poll_fn,
  task::{Poll, Waker},
};
use std::{
  cell::{Cell, RefCell},
  rc::Rc,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, PoolErr};
use anydb_spi_obj::{
  CodecKind, DeleteCond, DeleteMatch, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjResult, ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use ec_stripe::EcProfile;
use hio::{Runtime, spawn_local};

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
struct MetaGateStore {
  inner: MemObjStore,
  pause_armed: Rc<Cell<bool>>,
  fail_next_del_ver: Rc<Cell<bool>>,
  hit: Signal,
  resume: Signal,
  blind_delete_cnt: Rc<Cell<usize>>,
  del_ver_cnt: Rc<Cell<usize>>,
}

impl ObjStore for MetaGateStore {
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
    if key.as_str().starts_with("sys/pool/obj/") {
      match cond.match_cond {
        DeleteMatch::Any => {
          self.blind_delete_cnt.set(self.blind_delete_cnt.get() + 1);
        }
        DeleteMatch::IfVersion(ver) if ver > 0 => {
          self.del_ver_cnt.set(self.del_ver_cnt.get() + 1);
          if self.fail_next_del_ver.replace(false) {
            return Err(ObjErr::Backend("injected crash after tombstone".into()));
          }
          if self.pause_armed.replace(false) {
            self.hit.fire();
            self.resume.wait().await;
          }
        }
        DeleteMatch::IfVersion(_) => {}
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

fn make_pool(drives: &[MemObjStore]) -> PoolCfg<MemObjStore> {
  let specs = drives
    .iter()
    .enumerate()
    .map(|(idx, d)| DriveSpec {
      endpoint: format!("mem://rl5-01-d{idx}").into_boxed_str(),
      online: true,
      store: d.clone(),
    })
    .collect();
  PoolCfg::new(
    PoolId(1),
    EcProfile::new(4, 2, 4096).unwrap(),
    10,
    vec![ErasureSetCfg {
      set_id: SetId(1),
      drive_li: specs,
    }],
  )
}

#[test]
fn rl5_01_tombstone_delete_never_erases_concurrent_cross_node_overwrite() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let meta = MetaGateStore::default();
    let drives: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let node_a = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(&drives)],
    )
    .await
    .unwrap();
    let node_b = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(&drives)],
    )
    .await
    .unwrap();

    let key = ObjKey::parse("rl5_01/active-race").unwrap();
    let v1_data = vec![0x1A_u8; 8192];
    let v2_data = vec![0x2B_u8; 8192];
    let m_init = node_a
      .put_ec(
        &key,
        &v1_data,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();

    // Pause Node A right after tombstone put and right before conditional metadata cleanup.
    meta.pause_armed.set(true);
    let node_a_bg = node_a.clone();
    let key_bg = key.clone();
    let task_a = spawn_local(async move { node_a_bg.delete_ec(&key_bg).await });
    meta.hit.wait().await;

    // Node B overwrites the tombstoned key and commits a higher live generation.
    let m_new = node_b
      .put_ec(
        &key,
        &v2_data,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();
    assert!(
      m_new.version > m_init.version,
      "overwrite version {} must exceed initial version {}",
      m_new.version,
      m_init.version
    );

    meta.resume.fire();
    assert!(task_a.await.unwrap().unwrap());
    assert_eq!(meta.blind_delete_cnt.get(), 0);
    assert_eq!(meta.del_ver_cnt.get(), 1);
    assert_eq!(node_a.get_ec(&key).await.unwrap(), v2_data);
    assert_eq!(node_b.get_ec(&key).await.unwrap(), v2_data);
    assert_eq!(node_b.head_ec(&key).await.unwrap().version, m_new.version);
  }));
}

#[test]
fn rl5_01_lazy_tombstone_cleanup_never_erases_concurrent_overwrite() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let meta = MetaGateStore::default();
    let drives: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let node_a = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(&drives)],
    )
    .await
    .unwrap();
    let node_b = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(&drives)],
    )
    .await
    .unwrap();

    let key = ObjKey::parse("rl5_01/lazy-race").unwrap();
    let v1_data = vec![0x3C_u8; 8192];
    let v2_data = vec![0x4D_u8; 8192];
    node_a
      .put_ec(
        &key,
        &v1_data,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();

    // Fail after tombstone write to leave a persistent Tombstone in meta_store.
    meta.fail_next_del_ver.set(true);
    let del_err = node_a.delete_ec(&key).await.unwrap_err();
    assert!(matches!(
      del_err,
      PoolErr::Obj(ObjErr::Backend(ref msg)) if msg.contains("injected crash after tombstone")
    ));

    // Enter lazy tombstone cleanup and pause right before delete_if_version(cur_ver).
    meta.pause_armed.set(true);
    let node_a_bg = node_a.clone();
    let key_bg = key.clone();
    let task_a = spawn_local(async move { node_a_bg.delete_ec(&key_bg).await });
    meta.hit.wait().await;

    let m_new = node_b
      .put_ec(
        &key,
        &v2_data,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();

    meta.resume.fire();
    let lazy_deleted = task_a.await.unwrap().unwrap();
    assert!(!lazy_deleted);
    assert_eq!(meta.blind_delete_cnt.get(), 0);
    assert_eq!(node_b.get_ec(&key).await.unwrap(), v2_data);
    assert_eq!(node_b.head_ec(&key).await.unwrap().version, m_new.version);
  }));
}

#[test]
fn rl5_01_cross_node_and_delete_if_version_preserve_monotonic_versions_without_tombstones() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let meta = MetaGateStore::default();
    let drives: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let node_a = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(&drives)],
    )
    .await
    .unwrap();

    let key = ObjKey::parse("rl5_01/no-tomb-ver").unwrap();
    let m1 = node_a
      .put_ec(&key, &vec![0x11_u8; 4096], PutCond::if_absent())
      .await
      .unwrap();
    let m2 = node_a
      .put_ec(&key, &vec![0x22_u8; 4096], PutCond::overwrite())
      .await
      .unwrap();
    assert!(m2.version > m1.version);
    assert!(node_a.delete_ec(&key).await.unwrap());
    assert_eq!(meta.blind_delete_cnt.get(), 0);

    // Open a peer node over the same store after tombstone removal and re-create the same key.
    let node_b = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(&drives)],
    )
    .await
    .unwrap();
    let v3_data = vec![0x33_u8; 4096];
    let m3 = node_b
      .put_ec(
        &key,
        &v3_data,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();
    assert!(
      m3.version > m2.version,
      "peer node recreated version {} must exceed deleted version {}",
      m3.version,
      m2.version
    );
    assert_eq!(node_b.get_ec(&key).await.unwrap(), v3_data);

    // Verify ObjStore::delete with DeleteMatch::IfVersion semantics on PoolCluster directly.
    assert!(
      !node_b
        .delete(&key, DeleteCond::if_version(m3.version.saturating_add(1)))
        .await
        .unwrap()
    );
    assert_eq!(node_b.get_ec(&key).await.unwrap(), v3_data);
    assert!(
      node_b
        .delete(&key, DeleteCond::if_version(m3.version))
        .await
        .unwrap()
    );
    assert!(
      !node_b
        .delete(&key, DeleteCond::if_version(m3.version))
        .await
        .unwrap()
    );
  }));
}
