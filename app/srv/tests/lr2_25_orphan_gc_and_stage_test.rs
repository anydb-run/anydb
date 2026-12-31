//! Fault-injection regression tests for `LR2_25`: orphan GC persistence/retry across delete,
//! replace, and restart, plus immediate and scrub-driven `sys/heal/stage/` cleanup.

#![cfg(feature = "role-obj")]

use core::{
  cell::Cell,
  error::Error,
  future::{Future, pending},
  pin::Pin,
  time::Duration,
};
use std::{cell::RefCell, rc::Rc};

use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, single_drive_profile,
};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, ReadPage, ReadPageReq, StreamGetReq, StreamPutInit,
  UnsupportedPinned,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use anydb_srv::server::node_obj::{ObjHealLoopCfg, spawn_ec_heal_loop_with_cfg};
use hio::{Runtime, time::sleep};

type TestResult = Result<(), Box<dyn Error>>;
type StreamHookFn = Box<dyn FnOnce() -> Pin<Box<dyn Future<Output = ()>>>>;

const GC_PREFIX: &str = "sys/pool/gc/";
const HANDOFF_PREFIX: &str = "sys/pool/handoff/";
const STAGE_PREFIX: &str = "sys/heal/stage/";

#[derive(Clone)]
struct FaultMeta {
  inner: MemObjStore,
  fail_gc_writes: Rc<Cell<bool>>,
}

impl FaultMeta {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      fail_gc_writes: Rc::new(Cell::new(false)),
    }
  }
}

impl ObjStore for FaultMeta {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if self.fail_gc_writes.get()
      && (key.as_str().starts_with(GC_PREFIX) || key.as_str().starts_with(HANDOFF_PREFIX))
    {
      return Err(ObjErr::Backend("injected gc meta write fault".into()));
    }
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
    self.inner.list_page(req).await
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    self.inner.read_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[derive(Clone, Default)]
struct HookDrive {
  inner: MemObjStore,
  on_put_stream: Rc<RefCell<Option<StreamHookFn>>>,
  hide_stage_prefix_once: Rc<RefCell<Option<String>>>,
}

impl ObjStore for HookDrive {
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
    let hide = self
      .hide_stage_prefix_once
      .borrow()
      .as_ref()
      .is_some_and(|p| req.prefix.as_ref() == p.as_str());
    if hide {
      return Ok(ListPage {
        item_li: Vec::new(),
        next_cursor: None,
        truncated: false,
      });
    }
    self.inner.list_page(req).await
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    self.inner.read_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for HookDrive {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    let hook = self.on_put_stream.borrow_mut().take();
    if let Some(f) = hook {
      f().await;
    }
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

fn make_4_plus_2_pool() -> (PoolCfg<HookDrive>, Vec<HookDrive>) {
  let mut profile = single_drive_profile(1024);
  profile.data_cnt = 4;
  profile.parity_cnt = 2;
  let drives: Vec<HookDrive> = (0..profile.total_cnt())
    .map(|_| HookDrive::default())
    .collect();
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, s)| DriveSpec::new(format!("lr2-25-d{i}"), s.clone()))
    .collect();
  let cfg = PoolCfg::new(
    PoolId(1),
    profile,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  );
  (cfg, drives)
}

async fn list_keys_with_prefix<S: ObjStore>(
  store: &S,
  prefix: &str,
) -> Result<Vec<ObjKey>, ObjErr> {
  let mut out = Vec::new();
  let mut cursor = None;
  loop {
    let page = store
      .list_page(&ListPageReq {
        prefix: prefix.into(),
        start_after: cursor,
        limit: 256,
      })
      .await?;
    for item in page.item_li {
      out.push(item.key);
    }
    if !page.truncated || page.next_cursor.is_none() {
      break;
    }
    cursor = page.next_cursor;
  }
  Ok(out)
}

async fn clear_prefix(store: &MemObjStore, prefix: &str) -> Result<(), ObjErr> {
  for key in list_keys_with_prefix(store, prefix).await? {
    let _ = store.delete(&key, DeleteCond::any()).await?;
  }
  Ok(())
}

async fn shard_keys_containing(drives: &[HookDrive], needle: &str) -> Result<Vec<ObjKey>, ObjErr> {
  let mut out = Vec::new();
  for drive in drives {
    for key in list_keys_with_prefix(drive, "p").await? {
      if key.as_str().contains(needle) {
        out.push(key);
      }
    }
  }
  Ok(out)
}

#[test]
fn orphan_gc_enqueue_failure_preserves_old_version_across_delete_and_replace() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = FaultMeta::new();
    let (cfg, drives) = make_4_plus_2_pool();
    let cluster = PoolCluster::open(
      meta.clone(),
      ClusterCfg {
        gc_grace: Duration::ZERO,
        ..ClusterCfg::default()
      },
      vec![cfg],
    )
    .await?;

    let k_del = ObjKey::parse("lr2_25/k-del")?;
    let k_rep = ObjKey::parse("lr2_25/k-rep")?;
    let v1: Vec<u8> = (0..4096_usize).map(|i| (i % 251) as u8).collect();
    let v2: Vec<u8> = (0..4096_usize).map(|i| ((i * 3 + 7) % 251) as u8).collect();
    cluster
      .put_ec(&k_del, &v1, PutCond::if_absent().with_codec(CodecKind::Raw))
      .await?;
    cluster
      .put_ec(&k_rep, &v1, PutCond::if_absent().with_codec(CodecKind::Raw))
      .await?;

    // Delete shard 0 of k_del so the healer enters writeback and hits the delete hook.
    let del_s0 = shard_keys_containing(&drives[..1], "lr2_25/k-del").await?;
    assert_eq!(del_s0.len(), 1);
    drives[0].delete(&del_s0[0], DeleteCond::any()).await?;

    let (c_hook, m_hook, k_del_hook) = (cluster.clone(), meta.clone(), k_del.clone());
    *drives[0].on_put_stream.borrow_mut() = Some(Box::new(move || {
      Box::pin(async move {
        let _ = c_hook.delete_ec(&k_del_hook).await;
        let _ = clear_prefix(&m_hook.inner, GC_PREFIX).await;
        let _ = clear_prefix(&m_hook.inner, HANDOFF_PREFIX).await;
        m_hook.fail_gc_writes.set(true);
      })
    }));

    let stop = Shutdown::new();
    let loop_cfg = ObjHealLoopCfg {
      scrub_interval: Duration::from_millis(30),
      drain_batch: 32,
      scrub_batch: 32,
      ..ObjHealLoopCfg::default()
    };
    let handle = spawn_ec_heal_loop_with_cfg(cluster.clone(), &stop, loop_cfg.clone())?;
    sleep(Duration::from_millis(100)).await;
    assert!(meta.fail_gc_writes.get(), "delete hook must have fired");
    assert!(
      list_keys_with_prefix(&meta.inner, GC_PREFIX)
        .await?
        .is_empty()
    );

    // Recover meta writes and verify k_del's V1 intent is replayed and reclaimed.
    meta.fail_gc_writes.set(false);
    sleep(Duration::from_millis(150)).await;
    let _ = cluster.run_gc_pass(64).await?;
    assert!(
      shard_keys_containing(&drives, "lr2_25/k-del")
        .await?
        .is_empty(),
      "k_del V1 shards must be reclaimed after FaultMeta recovery"
    );

    // Repeat for overwrite/replace subcase: k_rep V1 replaced by V2 during writeback.
    let rep_s0 = shard_keys_containing(&drives[..1], "lr2_25/k-rep").await?;
    assert_eq!(rep_s0.len(), 1);
    let rep_v1_marker = rep_s0[0]
      .as_str()
      .split('/')
      .next()
      .unwrap_or("")
      .to_owned();
    drives[0].delete(&rep_s0[0], DeleteCond::any()).await?;
    let (c_rep, m_rep, k_rep_hook, v2_hook) =
      (cluster.clone(), meta.clone(), k_rep.clone(), v2.clone());
    *drives[0].on_put_stream.borrow_mut() = Some(Box::new(move || {
      Box::pin(async move {
        let _ = c_rep
          .put_ec(
            &k_rep_hook,
            &v2_hook,
            PutCond::overwrite().with_codec(CodecKind::Raw),
          )
          .await;
        let _ = clear_prefix(&m_rep.inner, GC_PREFIX).await;
        let _ = clear_prefix(&m_rep.inner, HANDOFF_PREFIX).await;
        m_rep.fail_gc_writes.set(true);
      })
    }));
    cluster.enqueue_repair_key_durable(&k_rep).await?;
    sleep(Duration::from_millis(100)).await;
    assert!(meta.fail_gc_writes.get(), "replace hook must have fired");
    assert!(
      list_keys_with_prefix(&meta.inner, GC_PREFIX)
        .await?
        .is_empty()
    );

    meta.fail_gc_writes.set(false);
    sleep(Duration::from_millis(150)).await;
    let _ = cluster.run_gc_pass(64).await?;
    let rep_left = shard_keys_containing(&drives, "lr2_25/k-rep").await?;
    assert!(
      rep_left
        .iter()
        .all(|k| !k.as_str().starts_with(&format!("{rep_v1_marker}/"))),
      "k_rep V1 shards must be reclaimed while keeping V2: {rep_left:?}"
    );
    assert_eq!(cluster.get_ec(&k_rep).await?, v2);

    stop.trigger();
    handle
      .await
      .map_err(|err| format!("heal loop join failed: {err}"))??;
    Ok(())
  }))
}

#[test]
fn shutdown_cancel_with_failed_orphan_enqueue_persists_and_reclaims_after_restart() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = FaultMeta::new();
    let (cfg, drives) = make_4_plus_2_pool();
    let cluster = PoolCluster::open(
      meta.clone(),
      ClusterCfg {
        gc_grace: Duration::ZERO,
        ..ClusterCfg::default()
      },
      vec![cfg.clone()],
    )
    .await?;

    let k_stop = ObjKey::parse("lr2_25/k-stop")?;
    let v1: Vec<u8> = (0..4096_usize).map(|i| ((i * 5 + 1) % 251) as u8).collect();
    cluster
      .put_ec(
        &k_stop,
        &v1,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await?;
    let stop_s0 = shard_keys_containing(&drives[..1], "lr2_25/k-stop").await?;
    assert_eq!(stop_s0.len(), 1);
    drives[0].delete(&stop_s0[0], DeleteCond::any()).await?;

    let stop1 = Shutdown::new();
    let (c_hook, m_hook, k_hook, s_hook) =
      (cluster.clone(), meta.clone(), k_stop.clone(), stop1.clone());
    *drives[0].on_put_stream.borrow_mut() = Some(Box::new(move || {
      Box::pin(async move {
        let _ = c_hook.delete_ec(&k_hook).await;
        let _ = clear_prefix(&m_hook.inner, GC_PREFIX).await;
        let _ = clear_prefix(&m_hook.inner, HANDOFF_PREFIX).await;
        m_hook.fail_gc_writes.set(true);
        s_hook.trigger();
        pending::<()>().await;
      })
    }));

    let loop_cfg = ObjHealLoopCfg {
      scrub_interval: Duration::from_millis(30),
      drain_batch: 32,
      scrub_batch: 32,
      ..ObjHealLoopCfg::default()
    };
    let h1 = spawn_ec_heal_loop_with_cfg(cluster.clone(), &stop1, loop_cfg.clone())?;
    h1.await
      .map_err(|err| format!("first heal loop join failed: {err}"))??;

    // Catalog has 0 live objects, 0 GC intents, and surviving V1 shards remain on drives.
    assert!(
      list_keys_with_prefix(&meta.inner, GC_PREFIX)
        .await?
        .is_empty()
    );
    assert!(
      !shard_keys_containing(&drives, "lr2_25/k-stop")
        .await?
        .is_empty()
    );

    // Clear FaultMeta and restart a fresh heal loop (requires `pool.ec_partition_drives()` hook
    // in `load_persisted_snapshots` to discover this 0-live-object partition across restart).
    meta.fail_gc_writes.set(false);
    let restarted = PoolCluster::open(
      meta.clone(),
      ClusterCfg {
        gc_grace: Duration::ZERO,
        ..ClusterCfg::default()
      },
      vec![cfg],
    )
    .await?;
    let stop2 = Shutdown::new();
    let h2 = spawn_ec_heal_loop_with_cfg(restarted.clone(), &stop2, loop_cfg)?;
    sleep(Duration::from_millis(150)).await;
    let _ = restarted.run_gc_pass(64).await?;
    assert!(
      shard_keys_containing(&drives, "lr2_25/k-stop")
        .await?
        .is_empty(),
      "restarted heal loop must recover persisted pending_orphans and reclaim all V1 shards"
    );

    stop2.trigger();
    h2.await
      .map_err(|err| format!("second heal loop join failed: {err}"))??;
    Ok(())
  }))
}

#[test]
fn stale_stage_keys_swept_after_inflight_delete_replace_and_scrub_round() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = FaultMeta::new();
    let (cfg, drives) = make_4_plus_2_pool();
    let cluster = PoolCluster::open(meta, ClusterCfg::default(), vec![cfg]).await?;

    let k_live = ObjKey::parse("lr2_25/live-stage")?;
    let payload: Vec<u8> = (0..2048_usize).map(|i| (i % 199) as u8).collect();
    cluster
      .put_ec(
        &k_live,
        &payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await?;
    let loc = cluster
      .locator_async(&k_live)
      .await?
      .ok_or("missing live object locator")?;
    let live_s0 = shard_keys_containing(&drives[..1], "lr2_25/live-stage").await?;
    assert_eq!(live_s0.len(), 1);

    let live_stage = ObjKey::parse(&format!(
      "sys/heal/stage/{:016x}/obj/{}/2/0000000000000000",
      loc.version,
      live_s0[0].as_str()
    ))?;
    let stale_stage = ObjKey::parse(&format!(
      "sys/heal/stage/{:016x}/obj/{}/2/0000000000000000",
      loc.version.saturating_add(99),
      live_s0[0].as_str()
    ))?;
    let malformed_stage = ObjKey::parse("sys/heal/stage/bad_gen/obj/x/state")?;
    // Hide the live chunk stage key from the object's own heal probe so it stays on disk
    // across scrub rounds, verifying `sweep_stale_stages` preserves it via `is_extent_live`.
    *drives[1].hide_stage_prefix_once.borrow_mut() = Some(format!(
      "sys/heal/stage/{:016x}/obj/{}/",
      loc.version,
      live_s0[0].as_str()
    ));
    drives[1]
      .put(&live_stage, b"live", PutCond::overwrite())
      .await?;
    drives[2]
      .put(&stale_stage, b"stale", PutCond::overwrite())
      .await?;
    drives[3]
      .put(&malformed_stage, b"bad", PutCond::overwrite())
      .await?;

    let stop = Shutdown::new();
    let loop_cfg = ObjHealLoopCfg {
      scrub_interval: Duration::from_millis(30),
      drain_batch: 32,
      scrub_batch: 32,
      ..ObjHealLoopCfg::default()
    };
    let handle = spawn_ec_heal_loop_with_cfg(cluster, &stop, loop_cfg)?;
    sleep(Duration::from_millis(160)).await;
    stop.trigger();
    handle
      .await
      .map_err(|err| format!("heal loop join failed: {err}"))??;

    let mut remaining = Vec::new();
    for drive in &drives {
      for key in list_keys_with_prefix(drive, STAGE_PREFIX).await? {
        remaining.push(key.as_str().to_owned());
      }
    }
    assert_eq!(
      remaining,
      vec![live_stage.as_str().to_owned()],
      "scrub sweep must delete stale/malformed stage keys while preserving live stage key"
    );
    Ok(())
  }))
}
