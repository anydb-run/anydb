//! Integration tests for EC scrub startup cooldown and `list_page_ec` budget/pressure pacing.

#![cfg(feature = "role-obj")]

use core::{
  cell::{Cell, RefCell},
  error::Error,
  future::Future,
  time::Duration,
};
use std::rc::Rc;

use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_heal::{HealBudgetCfg, SharedIoBudget};
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, single_drive_profile,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, ReadPage, ReadPageReq, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use anydb_srv::server::node_obj::{ObjHealLoopCfg, spawn_ec_heal_loop_with_cfg};
use hio::{Runtime, time::sleep};

type TestResult = Result<(), Box<dyn Error>>;
type TestOut<T> = Result<T, Box<dyn Error>>;
type HeadStopHook = Option<(String, Shutdown, Rc<Cell<bool>>)>;

const OBJ_ENTRY_PREFIX: &str = "sys/pool/obj/";
const HEAL_META_PREFIX: &str = "sys/heal/";

#[derive(Clone, Default)]
struct TrackMeta {
  inner: MemObjStore,
  obj_scan_cnt: Rc<Cell<usize>>,
  obj_scan_delay: Rc<Cell<Duration>>,
}

impl ObjStore for TrackMeta {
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
    self.inner.list_page(req).await
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    if let ReadPageReq::Scan(scan) = &req
      && scan.prefix.starts_with(OBJ_ENTRY_PREFIX)
    {
      self.obj_scan_cnt.set(self.obj_scan_cnt.get() + 1);
      let delay = self.obj_scan_delay.get();
      if !delay.is_zero() {
        sleep(delay).await;
      }
    }
    self.inner.read_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[derive(Clone, Default)]
struct TrackDrive {
  inner: MemObjStore,
  head_log: Rc<RefCell<Vec<String>>>,
  stop_on_head: Rc<RefCell<HeadStopHook>>,
}

impl ObjStore for TrackDrive {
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
    if !key.as_str().starts_with(HEAL_META_PREFIX) {
      self.head_log.borrow_mut().push(key.as_str().to_owned());
      if let Some((pat, stop, hit)) = self.stop_on_head.borrow().as_ref()
        && key.as_str().contains(pat.as_str())
      {
        hit.set(true);
        stop.trigger();
      }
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

impl ObjStreamStore for TrackDrive {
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

fn make_pool_cfg(prefix: &str) -> (PoolCfg<TrackDrive>, Vec<TrackDrive>) {
  let mut profile = single_drive_profile(4 * 4096);
  profile.data_cnt = 4;
  profile.parity_cnt = 2;
  let drives: Vec<TrackDrive> = (0..profile.total_cnt())
    .map(|_| TrackDrive::default())
    .collect();
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, s)| DriveSpec::new(format!("{prefix}-d{i}"), s.clone()))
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

async fn break_shard_0(
  pool: &PoolCluster<TrackDrive, TrackMeta>,
  drives: &[TrackDrive],
  key: &ObjKey,
) -> TestOut<(ObjKey, Vec<u8>)> {
  let plan = pool
    .inspect_ec_heal_plan(key)
    .await?
    .ok_or("missing heal plan")?;
  let skey = plan.chunks[0].shard_key_li[0].clone();
  let orig = drives[0].inner.get(&skey).await?.data;
  assert!(drives[0].inner.delete(&skey, DeleteCond::any()).await?);
  Ok((skey, orig))
}

#[test]
fn ec_scrub_startup_cooldown_blocks_restart_storm_and_allows_reactive_repair() -> TestResult {
  assert_eq!(ObjHealLoopCfg::default().startup_cooldown, Duration::ZERO);
  assert_eq!(
    ObjHealLoopCfg::production().startup_cooldown,
    Duration::from_secs(60)
  );

  Runtime::new()?.block_on(Box::pin(async {
    let meta = TrackMeta::default();
    let (cfg, drives) = make_pool_cfg("cd-restart");
    let pool = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg.clone()]).await?;
    let payload = vec![0x42_u8; 8 * 1024];
    let mut keys = Vec::new();
    for idx in 0..8_u32 {
      let key = ObjKey::parse(&format!("cd/item-{idx:02}"))?;
      pool.put_ec(&key, &payload, PutCond::if_absent()).await?;
      keys.push(key);
    }

    // Persist an active mid-round scrub cursor by stopping mid-scrub at item-03.
    let stop1 = Shutdown::new();
    let hit = Rc::new(Cell::new(false));
    *drives[0].stop_on_head.borrow_mut() =
      Some((String::from("item-03"), stop1.clone(), Rc::clone(&hit)));
    let warm_cfg = ObjHealLoopCfg {
      scrub_interval: Duration::from_millis(5),
      scrub_batch: 2,
      max_scrub_batch: 2,
      ..ObjHealLoopCfg::default()
    };
    spawn_ec_heal_loop_with_cfg(pool, &stop1, warm_cfg)?.await??;
    *drives[0].stop_on_head.borrow_mut() = None;
    assert!(hit.get(), "initial scrub must pause mid-round");

    // Reopen pool and corrupt one reactive repair key + one scrub key.
    let pool2 = PoolCluster::open_existing(meta.clone(), ClusterCfg::default(), vec![cfg]).await?;
    let (s_rep, s_rep_orig) = break_shard_0(&pool2, &drives, &keys[0]).await?;
    let (s_scrub, s_scrub_orig) = break_shard_0(&pool2, &drives, &keys[6]).await?;

    meta.obj_scan_cnt.set(0);
    let stop2 = Shutdown::new();
    let restart_cfg = ObjHealLoopCfg {
      scrub_interval: Duration::from_millis(10),
      startup_cooldown: Duration::from_millis(260),
      ..ObjHealLoopCfg::default()
    };
    let h2 = spawn_ec_heal_loop_with_cfg(pool2.clone(), &stop2, restart_cfg)?;

    // Even with active persisted cursor and recovery sweep, scrub must wait out startup_cooldown.
    pool2.notify_recovery_sweep();
    pool2.enqueue_repair_key(&keys[0]);
    sleep(Duration::from_millis(140)).await;
    assert_eq!(
      meta.obj_scan_cnt.get(),
      0,
      "startup_cooldown must prevent list_page_ec before startup_ready_at"
    );
    assert!(
      matches!(drives[0].inner.get(&s_rep).await, Ok(d) if d.data == s_rep_orig),
      "reactive repair must still complete promptly during startup_cooldown"
    );

    // After startup_cooldown elapses, scrub resumes and repairs the remaining object.
    let mut healed = false;
    for _ in 0..40 {
      sleep(Duration::from_millis(15)).await;
      if matches!(drives[0].inner.get(&s_scrub).await, Ok(d) if d.data == s_scrub_orig) {
        healed = true;
        break;
      }
    }
    stop2.trigger();
    h2.await??;
    assert!(
      meta.obj_scan_cnt.get() > 0 && healed,
      "scrub must resume and heal after startup_cooldown expires"
    );
    Ok(())
  }))
}

#[test]
fn ec_scrub_list_page_overrun_and_fg_pressure_trigger_pass_cooldown() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = TrackMeta::default();
    let (cfg, drives) = make_pool_cfg("cd-budget");
    let pool = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg]).await?;
    let payload = vec![0x31_u8; 4 * 1024];
    for idx in 0..12_u32 {
      let key = ObjKey::parse(&format!("cd_pace/item-{idx:02}"))?;
      pool.put_ec(&key, &payload, PutCond::if_absent()).await?;
    }

    // Subcase 1: slow list_page_ec exceeds max_dur_per_pass -> triggers pass_cooldown and skips resolve/head.
    for d in &drives {
      d.head_log.borrow_mut().clear();
    }
    meta.obj_scan_cnt.set(0);
    meta.obj_scan_delay.set(Duration::from_millis(35));
    let stop1 = Shutdown::new();
    let slow_cfg = ObjHealLoopCfg {
      scrub_interval: Duration::from_millis(5),
      startup_cooldown: Duration::ZERO,
      pass_cooldown: Duration::from_millis(120),
      scrub_batch: 4,
      max_scrub_batch: 16,
      budget: HealBudgetCfg {
        max_dur_per_pass: Some(Duration::from_millis(20)),
        ..HealBudgetCfg::default()
      },
      ..ObjHealLoopCfg::default()
    };
    let h1 = spawn_ec_heal_loop_with_cfg(pool.clone(), &stop1, slow_cfg)?;
    sleep(Duration::from_millis(220)).await;
    stop1.trigger();
    h1.await??;
    let slow_scans = meta.obj_scan_cnt.get();
    let slow_heads = drives[0].head_log.borrow().len();
    assert!(
      (1..=3).contains(&slow_scans),
      "over-duration list_page_ec must pace with pass_cooldown: slow_scans={slow_scans}"
    );
    assert_eq!(
      slow_heads, 0,
      "over-duration list_page_ec must skip resolve/head work in the exhausted pass"
    );

    // Subcase 2: foreground SharedIoBudget pressure paces list_page_ec via pass_cooldown,
    // and releasing pressure lets finish_scrub_round complete cleanly.
    meta.obj_scan_delay.set(Duration::ZERO);
    meta.obj_scan_cnt.set(0);
    let shared = SharedIoBudget::new(1_000);
    let fg_guard = shared.enter_foreground(800);
    let stop2 = Shutdown::new();
    let fg_cfg = ObjHealLoopCfg {
      scrub_interval: Duration::from_millis(5),
      startup_cooldown: Duration::ZERO,
      pass_cooldown: Duration::from_millis(120),
      scrub_batch: 4,
      max_scrub_batch: 16,
      ..ObjHealLoopCfg::default()
    }
    .with_io_budget(shared);
    let h2 = spawn_ec_heal_loop_with_cfg(pool, &stop2, fg_cfg)?;
    sleep(Duration::from_millis(220)).await;
    let fg_scans = meta.obj_scan_cnt.get();
    assert!(
      (1..=3).contains(&fg_scans),
      "foreground pressure during scrub must honor pass_cooldown: fg_scans={fg_scans}"
    );
    drop(fg_guard);
    sleep(Duration::from_millis(160)).await;
    stop2.trigger();
    h2.await??;
    assert!(
      meta.obj_scan_cnt.get() > fg_scans,
      "scrub must advance and complete rounds after foreground pressure clears"
    );
    Ok(())
  }))
}
