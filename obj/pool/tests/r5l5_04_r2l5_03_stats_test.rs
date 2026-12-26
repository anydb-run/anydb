//! Regression tests for `R5L5_04` and `R2L5_03` in `anydb_obj_pool`:
//! - Concurrent `put_ec` / `record_blob_ref_delta` / `record_pack_stat_delta` across
//!   paged reconciliation (`page_pause` and CAS `VersionConflict` retry windows).
//! - Unflushed delta preservation when paged reconciliation aborts on scan I/O error.
//! - `O(1)` `PoolCluster::open` recovery over 1,000 objects (`list_page=0`, `meta.get=0`)
//!   with strictly monotonic post-restart version allocation.

use std::{
  cell::{Cell, RefCell},
  error::Error,
  io::Error as IoError,
  rc::Rc,
  time::Duration,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_ec::EcProfile;
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, MIN_PACKED_ITEM_BYTES, PoolCfg, PoolCluster, PoolErr,
};
use anydb_spi_obj::{
  CodecKind, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond,
  RangeSpec,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use hio::{JoinHandle, Runtime, spawn_local, time::sleep};

type TestRes = Result<(), Box<dyn Error>>;

fn rt_new() -> Result<Runtime, Box<dyn Error>> {
  Runtime::new().map_err(|err| format!("runtime init failed: {err:?}").into())
}

async fn join_res<T: 'static>(handle: JoinHandle<T>) -> Result<T, Box<dyn Error>> {
  handle
    .await
    .map_err(|err| format!("task join failed: {err:?}").into())
}

fn make_ec_pool(
  drives: &[MemObjStore],
  prefix: &str,
) -> Result<PoolCfg<MemObjStore>, Box<dyn Error>> {
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(idx, store)| DriveSpec::new(format!("{prefix}-d{idx}"), store.clone()))
    .collect();
  Ok(PoolCfg::new(
    PoolId(1),
    EcProfile::new(2, 1, 512)?,
    10,
    vec![ErasureSetCfg {
      set_id: SetId(1),
      drive_li,
    }],
  ))
}

#[derive(Clone, Default)]
struct StatsHookMeta {
  inner: MemObjStore,
  obj_list_cnt: Rc<Cell<usize>>,
  obj_get_cnt: Rc<Cell<usize>>,
  aux_get_cnt: Rc<Cell<usize>>,
  list_obj_seen: Rc<Cell<bool>>,
  pause_on_reconcile_aux_put: Rc<Cell<bool>>,
  reconcile_cas_entered: Rc<Cell<bool>>,
  reconcile_cas_release: Rc<Cell<bool>>,
  fail_obj_list_after: Rc<Cell<Option<usize>>>,
  aux_put_events: Rc<RefCell<Vec<u64>>>,
}

impl StatsHookMeta {
  fn reset_counters(&self) {
    self.obj_list_cnt.set(0);
    self.obj_get_cnt.set(0);
    self.aux_get_cnt.set(0);
  }
}

impl ObjStore for StatsHookMeta {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str() == "sys/pool/stats/aux"
      && self.pause_on_reconcile_aux_put.get()
      && self.list_obj_seen.get()
    {
      self.pause_on_reconcile_aux_put.set(false);
      self.reconcile_cas_entered.set(true);
      while !self.reconcile_cas_release.get() {
        sleep(Duration::from_millis(1)).await;
      }
    }
    let meta = self.inner.put(key, data, cond).await?;
    if key.as_str() == "sys/pool/stats/aux" {
      self.aux_put_events.borrow_mut().push(meta.version);
    }
    Ok(meta)
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if key.as_str().starts_with("sys/pool/obj/") {
      self.obj_get_cnt.set(self.obj_get_cnt.get() + 1);
    } else if key.as_str() == "sys/pool/stats/aux" {
      self.aux_get_cnt.set(self.aux_get_cnt.get() + 1);
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn delete_if_version(&self, key: &ObjKey, expected_version: u64) -> ObjResult<bool> {
    self.inner.delete_if_version(key, expected_version).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    if req.prefix.as_ref().starts_with("sys/pool/obj/") {
      let idx = self.obj_list_cnt.get() + 1;
      self.obj_list_cnt.set(idx);
      self.list_obj_seen.set(true);
      if let Some(fail_at) = self.fail_obj_list_after.get()
        && idx >= fail_at
      {
        return Err(ObjErr::Io(Box::new(IoError::other(
          "injected list_page failure",
        ))));
      }
    }
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[test]
fn r5l5_04_reconcile_preserves_concurrent_deltas_across_pause_and_cas_retry() -> TestRes {
  let rt = rt_new()?;
  rt.block_on(async {
    let meta = StatsHookMeta::default();
    let drives: Vec<MemObjStore> = (0..3).map(|_| MemObjStore::new()).collect();
    let cfg = make_ec_pool(&drives, "r5l5-04-cas")?;

    let node_a = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg.clone()]).await?;
    let node_b = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg.clone()]).await?;

    // Leave pre-scan writes unflushed so reconcile must flush them before scanning.
    let cond = PutCond::if_absent().with_codec(CodecKind::Raw);
    node_a
      .put_ec(
        &ObjKey::parse("r5l5/b_pre_1")?,
        &vec![0x11_u8; 1024],
        cond.clone(),
      )
      .await?;
    node_a
      .put_ec(
        &ObjKey::parse("r5l5/m_pre_2")?,
        &vec![0x22_u8; 1024],
        cond.clone(),
      )
      .await?;
    let needle = vec![0x33_u8; MIN_PACKED_ITEM_BYTES];
    node_a
      .put_ec_packed_batch(
        &ObjKey::parse("r5l5/p_pack")?,
        1,
        &[(1, &needle)],
        PutCond::if_absent(),
      )
      .await?;
    node_a.record_blob_ref_delta(1500, 700);
    node_a.record_pack_stat_delta(0, -100);

    // Arm pause on reconcile's first `stats/aux` put so node_b forces a CAS retry.
    meta.list_obj_seen.set(false);
    meta.pause_on_reconcile_aux_put.set(true);

    let a_scan = node_a.clone();
    let scan_writer = spawn_local(async move {
      sleep(Duration::from_millis(2)).await;
      a_scan
        .put_ec(
          &ObjKey::parse("r5l5/z_during_pause")?,
          &vec![0x44_u8; 2048],
          PutCond::if_absent().with_codec(CodecKind::Raw),
        )
        .await?;
      Ok::<(), PoolErr>(())
    });

    let a_cas = node_a.clone();
    let b_cas = node_b.clone();
    let m_cas = meta.clone();
    let cas_racer = spawn_local(async move {
      while !m_cas.reconcile_cas_entered.get() {
        sleep(Duration::from_millis(1)).await;
      }
      // Node B flushes an aux-only delta to advance `stats/aux` version and force CAS retry.
      b_cas.record_blob_ref_delta(600, 300);
      b_cas.flush_storage_stats().await?;

      // Concurrently mutate node A inside its in-flight CAS await window.
      a_cas
        .put_ec(
          &ObjKey::parse("r5l5/a_during_cas")?,
          &vec![0x66_u8; 4096],
          PutCond::if_absent().with_codec(CodecKind::Raw),
        )
        .await?;
      a_cas.record_blob_ref_delta(4000, 2000);
      a_cas.record_pack_stat_delta(0, -300);

      m_cas.reconcile_cas_release.set(true);
      Ok::<(), PoolErr>(())
    });

    let reconciled = node_a
      .reconcile_storage_stats_paged(1, Duration::from_millis(4))
      .await?;
    join_res(scan_writer).await??;
    join_res(cas_racer).await??;

    // 4 live ordinary objects (1024 + 1024 + 2048 + 4096 = 8192B), zero lost deltas across retry.
    assert_eq!(reconciled.live_obj_cnt, 4);
    assert_eq!(reconciled.logical_bytes, 8192);
    assert_eq!(reconciled.dedup_logical_bytes, 1500 + 600 + 4000);
    assert_eq!(reconciled.dedup_unique_bytes, 700 + 300 + 2000);
    assert_eq!(
      reconciled.pack_live_bytes,
      (MIN_PACKED_ITEM_BYTES as u64) - 400
    );
    assert!(meta.aux_put_events.borrow().len() >= 3);
    assert_eq!(node_a.storage_stats(), reconciled);

    drop(node_b);
    drop(node_a);
    let reopened = PoolCluster::open(meta, ClusterCfg::default(), vec![cfg]).await?;
    assert_eq!(reopened.storage_stats(), reconciled);
    Ok(())
  })
}

#[test]
fn r5l5_04_reconcile_scan_error_keeps_concurrent_deltas_unwiped() -> TestRes {
  let rt = rt_new()?;
  rt.block_on(async {
    let meta = StatsHookMeta::default();
    let drives: Vec<MemObjStore> = (0..3).map(|_| MemObjStore::new()).collect();
    let cfg = make_ec_pool(&drives, "r5l5-04-err")?;
    let cluster = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg.clone()]).await?;

    let cond = PutCond::if_absent().with_codec(CodecKind::Raw);
    cluster
      .put_ec(
        &ObjKey::parse("err/k1")?,
        &vec![0x1A_u8; 1024],
        cond.clone(),
      )
      .await?;
    cluster
      .put_ec(&ObjKey::parse("err/k2")?, &vec![0x2B_u8; 1024], cond)
      .await?;
    cluster.flush_storage_stats().await?;

    // Inject failure on the 2nd `list_page` call while concurrent deltas land during page_pause.
    meta.reset_counters();
    meta.fail_obj_list_after.set(Some(2));

    let c_bg = cluster.clone();
    let writer = spawn_local(async move {
      sleep(Duration::from_millis(2)).await;
      c_bg
        .put_ec(
          &ObjKey::parse("err/k3_during_err")?,
          &vec![0x3C_u8; 2048],
          PutCond::if_absent().with_codec(CodecKind::Raw),
        )
        .await?;
      c_bg.record_blob_ref_delta(5000, 2500);
      Ok::<(), PoolErr>(())
    });

    let err_res = cluster
      .reconcile_storage_stats_paged(1, Duration::from_millis(5))
      .await;
    assert!(err_res.is_err());
    join_res(writer).await??;

    // In-memory stats and pending `stats_delta` must remain intact and flush cleanly.
    let expected = cluster.storage_stats();
    assert_eq!(expected.live_obj_cnt, 3);
    assert_eq!(expected.logical_bytes, 4096);
    assert_eq!(expected.dedup_logical_bytes, 5000);
    assert_eq!(expected.dedup_unique_bytes, 2500);

    cluster.flush_storage_stats().await?;
    drop(cluster);

    meta.fail_obj_list_after.set(None);
    let reopened = PoolCluster::open(meta, ClusterCfg::default(), vec![cfg]).await?;
    assert_eq!(reopened.storage_stats(), expected);
    Ok(())
  })
}

#[test]
fn r2l5_03_open_1000_objects_zero_scan_and_monotonic_version() -> TestRes {
  let rt = rt_new()?;
  rt.block_on(async {
    let meta = StatsHookMeta::default();
    let drives: Vec<MemObjStore> = (0..3).map(|_| MemObjStore::new()).collect();
    let cfg = make_ec_pool(&drives, "r2l5-03")?;
    let cluster = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg.clone()]).await?;

    let target_key = ObjKey::parse("r2l5/item-0888")?;
    let mut target_prev_ver = 0_u64;
    let mut max_pre_ver = 0_u64;
    let inline_buf = vec![0x7E_u8; 256];
    let ec_buf = vec![0x5D_u8; 1024];

    for idx in 0..1_000_usize {
      let key = ObjKey::parse(&format!("r2l5/item-{idx:04}"))?;
      let cond = PutCond::if_absent().with_codec(CodecKind::Raw);
      let wrote = if idx % 8 == 0 {
        cluster.put_ec(&key, &ec_buf, cond).await?
      } else {
        cluster.put_inline(&key, &inline_buf, cond).await?
      };
      max_pre_ver = max_pre_ver.max(wrote.version);
      if idx == 888 {
        target_prev_ver = wrote.version;
      }
    }

    cluster.record_blob_ref_delta(9000, 4500);
    cluster.flush_storage_stats().await?;
    let expected_stats = cluster.storage_stats();
    assert_eq!(expected_stats.live_obj_cnt, 1_000);
    drop(cluster);

    meta.reset_counters();
    let reopened = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg]).await?;
    assert_eq!(meta.obj_list_cnt.get(), 0);
    assert_eq!(meta.obj_get_cnt.get(), 0);
    assert_eq!(meta.aux_get_cnt.get(), 1);
    assert_eq!(reopened.storage_stats(), expected_stats);

    let updated = b"monotonic-post-restart-value".to_vec();
    let next_meta = reopened
      .put_ec(
        &target_key,
        &updated,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await?;
    assert!(next_meta.version > target_prev_ver);
    assert!(next_meta.version > max_pre_ver);
    assert_eq!(reopened.get_ec(&target_key).await?, updated);
    Ok(())
  })
}
