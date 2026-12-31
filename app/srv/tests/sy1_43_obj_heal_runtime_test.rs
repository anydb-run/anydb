//! Runtime integration tests for SY1_43 background EC healer wiring and SY1_44 structured `ObjErr`.

#![cfg(feature = "role-obj")]

use core::{
  cell::{Cell, RefCell},
  error::Error,
  future::Future,
  time::Duration,
};
use std::{env, fs, process, rc::Rc, time::Instant};

use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_obj_heal::{HealBudgetCfg, IoPressureHook, SharedIoBudget, WindowHealCfg};
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, single_drive_profile,
};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use anydb_srv::server::{
  ListenerHandle,
  node_obj::{ObjHealLoopCfg, spawn_ec_heal_loop_with_cfg},
  obj_adapter::{LocalDiskObj, NodeObjStore},
};
use hio::{JoinHandle, Runtime, spawn_local, time::sleep};

type TestResult = Result<(), Box<dyn Error>>;
type TestOut<T> = Result<T, Box<dyn Error>>;
type TestPool = PoolCluster<FaultDrive, MemObjStore>;
type HeadStopHook = Option<(String, Shutdown, Rc<Cell<bool>>)>;

const HEAL_META_PREFIX: &str = "sys/heal/";
const WATCHDOG_DEADLINE: Duration = Duration::from_secs(10);

#[derive(Clone, Default)]
struct FaultDrive {
  inner: MemObjStore,
  fail: Rc<Cell<bool>>,
  head_log: Rc<RefCell<Vec<String>>>,
  stop_on_head: Rc<RefCell<HeadStopHook>>,
  fail_on_head: Rc<RefCell<Option<String>>>,
  shard_put_cnt: Rc<Cell<usize>>,
  meta_put_cnt: Rc<Cell<usize>>,
}

impl FaultDrive {
  fn online(&self) -> ObjResult<()> {
    (!self.fail.get())
      .then_some(())
      .ok_or_else(|| ObjErr::Backend("drive offline".into()))
  }
}

macro_rules! drive_fwd {
  ($($name:ident($($arg:ident: $ty:ty),*) -> $out:ty),* $(,)?) => {
    $(async fn $name(&self, $($arg: $ty),*) -> $out {
      self.online()?;
      self.inner.$name($($arg),*).await
    })*
  };
}

impl ObjStore for FaultDrive {
  drive_fwd!(
    get(key: &ObjKey) -> ObjResult<ObjData>,
    range_read(key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>>,
    delete(key: &ObjKey, cond: DeleteCond) -> ObjResult<bool>,
    list_page(req: &ListPageReq) -> ObjResult<ListPage>,
    fence_epoch(scope: &str, epoch: Epoch) -> ObjResult<Epoch>,
  );

  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.online()?;
    let meta = self.inner.put(key, data, cond).await?;
    if key.as_str().starts_with(HEAL_META_PREFIX) {
      self.meta_put_cnt.set(self.meta_put_cnt.get() + 1);
    } else {
      self.shard_put_cnt.set(self.shard_put_cnt.get() + 1);
    }
    Ok(meta)
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    if let Some(pat) = self.fail_on_head.borrow().as_ref()
      && key.as_str().contains(pat.as_str())
    {
      self.fail.set(true);
    }
    self.online()?;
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
}

impl ObjStreamStore for FaultDrive {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.online()?;
    let is_meta = init.key.as_str().starts_with(HEAL_META_PREFIX);
    let meta = self.inner.put_stream(init, next_chunk).await?;
    if !is_meta {
      self.shard_put_cnt.set(self.shard_put_cnt.get() + 1);
    }
    Ok(meta)
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.online()?;
    self.inner.get_stream(req, on_chunk).await
  }
}

type ClusterSetup = (PoolCfg<FaultDrive>, Vec<FaultDrive>);

fn make_named_4_plus_2_pool(pool_id: u32, tier: &str, prefix: &str) -> TestOut<ClusterSetup> {
  let mut profile = single_drive_profile(4 * 4096);
  profile.data_cnt = 4;
  profile.parity_cnt = 2;
  let drives: Vec<FaultDrive> = (0..profile.total_cnt())
    .map(|_| FaultDrive::default())
    .collect();
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, s)| DriveSpec::new(format!("{prefix}-d{i}"), s.clone()))
    .collect();
  let cfg = PoolCfg::new(
    PoolId(pool_id),
    profile,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  )
  .with_tier(tier);
  Ok((cfg, drives))
}

async fn open_cluster() -> TestOut<(TestPool, Vec<FaultDrive>)> {
  let (cfg, drives) = make_named_4_plus_2_pool(1, "standard", "sy1-43")?;
  let pool = PoolCluster::open(MemObjStore::new(), ClusterCfg::default(), vec![cfg]).await?;
  Ok((pool, drives))
}

async fn break_shard(
  pool: &TestPool,
  drives: &[FaultDrive],
  key: &ObjKey,
  chunk_idx: usize,
  shard_idx: usize,
  corrupt: bool,
) -> TestOut<(ObjKey, Vec<u8>)> {
  let plan = pool
    .inspect_ec_heal_plan(key)
    .await?
    .ok_or("missing heal plan")?;
  let skey = plan.chunks[chunk_idx].shard_key_li[shard_idx].clone();
  let orig = drives[shard_idx].inner.get(&skey).await?.data;
  if corrupt {
    drives[shard_idx]
      .inner
      .put(&skey, b"corrupt", PutCond::overwrite())
      .await?;
  } else {
    assert!(
      drives[shard_idx]
        .inner
        .delete(&skey, DeleteCond::any())
        .await?
    );
  }
  Ok((skey, orig))
}

async fn shard_eq(drive: &FaultDrive, skey: &ObjKey, orig: &[u8]) -> bool {
  matches!(drive.inner.get(skey).await, Ok(d) if d.data == orig)
}

async fn wait_until<F, Fut>(iters: usize, step: Duration, mut f: F) -> bool
where
  F: FnMut() -> Fut,
  Fut: Future<Output = bool>,
{
  for _ in 0..iters {
    sleep(step).await;
    if f().await {
      return true;
    }
  }
  false
}

async fn wait_shard(drive: &FaultDrive, key: &ObjKey, raw: &[u8], n: usize, ms: u64) -> bool {
  wait_until(n, Duration::from_millis(ms), || shard_eq(drive, key, raw)).await
}

async fn join_heal(h: ListenerHandle) -> TestResult {
  h.await
    .map_err(|err| format!("heal loop join failed: {err}"))??;
  Ok(())
}

async fn finish_heal(stop: &Shutdown, h: ListenerHandle) -> TestResult {
  stop.trigger();
  join_heal(h).await
}

async fn put_ec_bytes(pool: &TestPool, key: &ObjKey, fill: u8, len: usize) -> TestResult {
  let cond = PutCond::if_absent();
  pool.put_ec(key, &vec![fill; len], cond).await?;
  Ok(())
}

async fn put_ec_raw(pool: &TestPool, key: &ObjKey, fill: u8, len: usize) -> TestResult {
  let cond = PutCond::if_absent().with_codec(CodecKind::Raw);
  pool.put_ec(key, &vec![fill; len], cond).await?;
  Ok(())
}

fn spawn_spam(
  stop: &Shutdown,
  pool: &TestPool,
  keys: Vec<ObjKey>,
  cnt: Rc<Cell<usize>>,
) -> JoinHandle<()> {
  let (sp_stop, sp_pool) = (stop.child(), pool.clone());
  spawn_local(async move {
    let mut idx = 0_usize;
    while !sp_stop.hit() {
      if sp_pool.enqueue_repair_key(&keys[idx % keys.len()]) {
        cnt.set(cnt.get().wrapping_add(1));
      }
      idx = idx.wrapping_add(1);
      sleep(Duration::from_millis(2)).await;
    }
  })
}

async fn run_stop_at(
  pool: TestPool,
  drv: &FaultDrive,
  pat: &str,
  cfg: ObjHealLoopCfg,
  spam: Option<Vec<ObjKey>>,
) -> TestOut<(bool, Rc<Cell<usize>>)> {
  let stop = Shutdown::new();
  let hit = Rc::new(Cell::new(false));
  *drv.stop_on_head.borrow_mut() = Some((pat.to_owned(), stop.clone(), Rc::clone(&hit)));
  let wd_stop = stop.clone();
  let watchdog = spawn_local(async move {
    sleep(WATCHDOG_DEADLINE).await;
    wd_stop.trigger();
  });
  let spam_cnt = Rc::new(Cell::new(0_usize));
  let spam_h = spam.map(|keys| spawn_spam(&stop, &pool, keys, Rc::clone(&spam_cnt)));
  let res = join_heal(spawn_ec_heal_loop_with_cfg(pool, &stop, cfg)?).await;
  stop.trigger();
  if let Some(h) = spam_h {
    let _ = h.await;
  }
  *drv.stop_on_head.borrow_mut() = None;
  watchdog.abort();
  res?;
  Ok((hit.get(), spam_cnt))
}

fn clear_logs(drives: &[FaultDrive]) {
  for d in drives {
    d.head_log.borrow_mut().clear();
  }
}

fn c128_cfg(scrub_interval: Duration, drain_batch: usize, scrub_batch: usize) -> ObjHealLoopCfg {
  let c128 = 128 * 1024_u64;
  ObjHealLoopCfg {
    scrub_interval,
    drain_batch,
    scrub_batch,
    window: WindowHealCfg {
      stripe_window_byte: c128 as usize,
      max_inflight: 2,
      max_byte_per_pass: c128,
    },
    budget: HealBudgetCfg {
      max_byte_per_pass: c128,
      ..HealBudgetCfg::default()
    },
    ..ObjHealLoopCfg::default()
  }
}

fn scrub_cfg(ms: u64) -> ObjHealLoopCfg {
  ObjHealLoopCfg {
    scrub_interval: Duration::from_millis(ms),
    ..ObjHealLoopCfg::default()
  }
}

#[test]
fn sy1_43_background_healer_repairs_corrupt_missing_and_recovered_shards_and_stops() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let (pool, drives) = open_cluster().await?;
    let stop = Shutdown::new();
    let handle = spawn_ec_heal_loop_with_cfg(pool.clone(), &stop, scrub_cfg(25))?;

    let k1 = ObjKey::parse("sy1_43/cold-missing")?;
    let k2 = ObjKey::parse("sy1_43/cold-corrupt")?;
    put_ec_bytes(&pool, &k1, 0x3A, 32 * 1024).await?;
    put_ec_bytes(&pool, &k2, 0x6B, 32 * 1024).await?;
    let (s1_key, s1_orig) = break_shard(&pool, &drives, &k1, 0, 0, false).await?;
    let (s2_key, s2_orig) = break_shard(&pool, &drives, &k2, 0, 1, true).await?;

    let repaired = wait_until(40, Duration::from_millis(25), || async {
      shard_eq(&drives[0], &s1_key, &s1_orig).await && shard_eq(&drives[1], &s2_key, &s2_orig).await
    })
    .await;
    assert!(repaired, "EC scrub must rebuild missing/corrupt shards");

    let k3 = ObjKey::parse("sy1_43/offline-write")?;
    let payload3 = vec![0x91_u8; 32 * 1024];
    drives[5].fail.set(true);
    pool.put_ec(&k3, &payload3, PutCond::if_absent()).await?;
    let s3_key = pool
      .inspect_ec_heal_plan(&k3)
      .await?
      .ok_or("missing k3 plan")?
      .chunks[0]
      .shard_key_li[5]
      .clone();
    assert!(matches!(
      drives[5].inner.get(&s3_key).await,
      Err(ObjErr::NotFound)
    ));
    drives[5].fail.set(false);
    pool.notify_recovery_sweep();
    let backfilled = wait_until(40, Duration::from_millis(25), || async {
      matches!(drives[5].inner.get(&s3_key).await, Ok(d) if !d.data.is_empty())
    })
    .await;
    assert!(backfilled, "recovered drive must backfill missing shard");
    assert_eq!(pool.get_ec(&k3).await?, payload3);

    finish_heal(&stop, handle).await
  }))
}

async fn run_fairness_arm(with_signals: bool) -> TestOut<(bool, bool, bool)> {
  let (meta, (cfg, drives)) = (
    MemObjStore::new(),
    make_named_4_plus_2_pool(1, "standard", "sy1-43")?,
  );
  let pool = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg.clone()]).await?;
  let k_bad = ObjKey::parse("sy1_43/fair/00-bad")?;
  let k_inf = ObjKey::parse("sy1_43/fair/01-inflight")?;
  let k_mid = ObjKey::parse("sy1_43/fair/05-mid")?;
  let k_anchor = ObjKey::parse("sy1_43/fair/06-anchor")?;
  let k_tail = ObjKey::parse("sy1_43/fair/08-tail")?;
  put_ec_bytes(&pool, &k_inf, 0x11, 384 * 1024).await?;
  let mut hot_keys = Vec::new();
  for idx in 2..=4 {
    let k = ObjKey::parse(&format!("sy1_43/fair/{idx:02}-hot"))?;
    put_ec_bytes(&pool, &k, 0x12, 32 * 1024).await?;
    hot_keys.push(k);
  }
  for k in [&k_bad, &k_mid, &k_anchor, &k_tail] {
    put_ec_bytes(&pool, k, 0x13, 32 * 1024).await?;
  }
  for shard_idx in 0..3 {
    let _ = break_shard(&pool, &drives, &k_bad, 0, shard_idx, false).await?;
  }
  let (s_inf, s_inf_orig) = break_shard(&pool, &drives, &k_inf, 0, 1, true).await?;
  let (s_mid, s_mid_orig) = break_shard(&pool, &drives, &k_mid, 0, 2, true).await?;
  let (s_tail, s_tail_orig) = break_shard(&pool, &drives, &k_tail, 0, 2, false).await?;
  let loop_cfg = c128_cfg(Duration::from_millis(10), 2, 3);
  let spam1 = with_signals.then(|| hot_keys.clone());
  let (anchor_hit, spam_cnt1) =
    run_stop_at(pool, &drives[0], "06-anchor", loop_cfg.clone(), spam1).await?;
  let mid_ready = shard_eq(&drives[1], &s_inf, &s_inf_orig).await
    && shard_eq(&drives[2], &s_mid, &s_mid_orig).await
    && !shard_eq(&drives[2], &s_tail, &s_tail_orig).await;
  clear_logs(&drives);
  let pool2 = PoolCluster::open_existing(meta, ClusterCfg::default(), vec![cfg]).await?;
  let stop2 = Shutdown::new();
  let h2 = spawn_ec_heal_loop_with_cfg(pool2.clone(), &stop2, loop_cfg)?;
  let spam_cnt2 = Rc::new(Cell::new(0_usize));
  let spam_h2 = with_signals.then(|| spawn_spam(&stop2, &pool2, hot_keys, Rc::clone(&spam_cnt2)));
  let tail_healed = wait_shard(&drives[2], &s_tail, &s_tail_orig, 80, 15).await;
  stop2.trigger();
  if let Some(h) = spam_h2 {
    let _ = h.await;
  }
  join_heal(h2).await?;

  let log = drives[0].head_log.borrow();
  let pos_tail = log.iter().position(|k| k.contains("08-tail"));
  let pos_inf = log.iter().position(|k| k.contains("01-inflight"));
  let sig_ok = (spam_cnt1.get() > 0 && spam_cnt2.get() > 0) == with_signals;
  Ok((
    mid_ready,
    tail_healed && pos_tail.is_some() && pos_inf.is_none_or(|p| pos_tail < Some(p)),
    anchor_hit && sig_ok,
  ))
}

#[test]
fn sy1_43_continuous_repair_signals_do_not_starve_periodic_scrub() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    for round in 0..3_usize {
      let (base_mid, base_resume, base_sig) = run_fairness_arm(false).await?;
      let (sig_mid, sig_resume, sig_sig) = run_fairness_arm(true).await?;
      assert!(
        base_mid && sig_mid && base_resume && sig_resume && base_sig && sig_sig,
        "round {round} fairness failed: base=({base_mid},{base_resume},{base_sig}) \
         sig=({sig_mid},{sig_resume},{sig_sig})"
      );
    }
    Ok(())
  }))
}

#[test]
fn sy1_43_persisted_cursor_survives_restart_and_recovery_sweep() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = MemObjStore::new();
    let (cfg, drives) = make_named_4_plus_2_pool(1, "standard", "sy1-43")?;
    let pool = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg.clone()]).await?;
    let mut keys = Vec::new();
    for idx in 0..8 {
      let key = ObjKey::parse(&format!("sy1_43/cursor/item-{idx:02}"))?;
      put_ec_bytes(&pool, &key, (idx as u8).wrapping_add(0x40), 32 * 1024).await?;
      keys.push(key);
    }
    let mut c4 = scrub_cfg(10);
    c4.scrub_batch = 4;
    let (anchor_hit, _) = run_stop_at(pool, &drives[0], "item-04", c4.clone(), None).await?;
    assert!(anchor_hit, "scrub must be cancelled mid-round at item-04");
    {
      let first_log = drives[0].head_log.borrow();
      assert!(
        first_log.iter().any(|k| k.contains("item-03"))
          && !first_log.iter().any(|k| k.contains("item-05")),
        "cursor must persist mid-round after item-03: {first_log:?}"
      );
    }
    let pool2 = PoolCluster::open_existing(meta, ClusterCfg::default(), vec![cfg]).await?;
    let (s0, s0_orig) = break_shard(&pool2, &drives, &keys[0], 0, 0, false).await?;
    let (s6, s6_orig) = break_shard(&pool2, &drives, &keys[6], 0, 1, true).await?;
    clear_logs(&drives);
    pool2.notify_recovery_sweep();
    let stop2 = Shutdown::new();
    let h2 = spawn_ec_heal_loop_with_cfg(pool2, &stop2, c4)?;
    let both_healed = wait_until(80, Duration::from_millis(15), || async {
      shard_eq(&drives[0], &s0, &s0_orig).await && shard_eq(&drives[1], &s6, &s6_orig).await
    })
    .await;
    finish_heal(&stop2, h2).await?;

    let log = drives[0].head_log.borrow();
    let pos6 = log.iter().position(|k| k.contains("item-06"));
    let pos0 = log.iter().position(|k| k.contains("item-00"));
    assert!(
      pos6.is_some() && pos0.is_some() && pos6 < pos0,
      "restart + recovery_sweep must resume at item-04..item-07 before wrapping to item-00: {log:?}"
    );
    assert!(both_healed, "both item-06 and item-00 must be repaired");
    Ok(())
  }))
}

#[test]
fn sy1_43_small_scrub_batch_advances_large_pool_and_persists_cursor_across_restart() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = MemObjStore::new();
    let (cfg, drives) = make_named_4_plus_2_pool(1, "standard", "sy1-43")?;
    let pool = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg.clone()]).await?;
    let mut keys = Vec::new();
    for idx in 0..96_u32 {
      let key = ObjKey::parse(&format!("sy1_43/large/item-{idx:03}"))?;
      put_ec_bytes(&pool, &key, (idx % 251) as u8 + 1, 32 * 1024).await?;
      keys.push(key);
    }
    let mut cfg_loop = scrub_cfg(10);
    cfg_loop.scrub_batch = 32;
    cfg_loop.drain_batch = 4;

    // A fixed 32-item page must keep advancing across many pages until the anchor stops mid-round.
    let (anchor_hit, _) = run_stop_at(pool, &drives[0], "item-040", cfg_loop.clone(), None).await?;
    assert!(
      anchor_hit,
      "small-batch scrub must reach item-040 past the first 32-item page"
    );
    {
      let log = drives[0].head_log.borrow();
      assert!(
        log.iter().any(|k| k.contains("item-039")) && !log.iter().any(|k| k.contains("item-041")),
        "cursor must progress past page 1 and stop at item-040: {log:?}"
      );
    }

    let pool2 = PoolCluster::open_existing(meta, ClusterCfg::default(), vec![cfg]).await?;
    let (s0, s0_orig) = break_shard(&pool2, &drives, &keys[0], 0, 0, false).await?;
    let (s88, s88_orig) = break_shard(&pool2, &drives, &keys[88], 0, 1, true).await?;
    clear_logs(&drives);
    let stop2 = Shutdown::new();
    let h2 = spawn_ec_heal_loop_with_cfg(pool2, &stop2, cfg_loop)?;
    let both_healed = wait_until(200, Duration::from_millis(15), || async {
      shard_eq(&drives[0], &s0, &s0_orig).await && shard_eq(&drives[1], &s88, &s88_orig).await
    })
    .await;
    finish_heal(&stop2, h2).await?;

    let log = drives[0].head_log.borrow();
    let pos88 = log.iter().position(|k| k.contains("item-088"));
    let pos0 = log.iter().position(|k| k.contains("item-000"));
    assert!(
      pos88.is_some() && pos0.is_some() && pos88 < pos0,
      "restart must resume past item-039 and heal item-088 before wrapping to item-000: {log:?}"
    );
    assert!(both_healed, "both item-088 and item-000 must be repaired");
    Ok(())
  }))
}

#[test]
fn sy1_43_shared_budget_throttles_under_pressure_and_meets_idle_throughput() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let run_paced = |pressure_cost: u64| async move {
      let (pool, drives) = open_cluster().await?;
      let shared = SharedIoBudget::new(1_000);
      let _guard = (pressure_cost > 0).then(|| shared.enter_foreground(pressure_cost));
      let key = ObjKey::parse("sy1_43/paced-obj")?;
      put_ec_raw(&pool, &key, 0x7C, 32 * 1024).await?;
      let (skey, orig) = break_shard(&pool, &drives, &key, 0, 0, false).await?;

      let stop = Shutdown::new();
      let heal_cfg = ObjHealLoopCfg {
        scrub_interval: Duration::from_secs(60),
        window: WindowHealCfg {
          stripe_window_byte: 16 * 1024,
          max_inflight: 2,
          max_byte_per_pass: 4 * 1024,
        },
        ..ObjHealLoopCfg::default()
      }
      .with_io_budget(shared)
      .with_budget(HealBudgetCfg {
        max_byte_per_pass: 4 * 1024,
        rate_byte_per_sec: Some(256 * 1024),
        burst_byte: Some(0),
        min_throttle_scale_bps: 2_000,
        max_pace_wait: Duration::from_secs(2),
        ..HealBudgetCfg::default()
      });

      let start = Instant::now();
      let handle = spawn_ec_heal_loop_with_cfg(pool.clone(), &stop, heal_cfg)?;
      pool.enqueue_repair_key(&key);
      let done = wait_shard(&drives[0], &skey, &orig, 300, 10).await;
      let elapsed = start.elapsed();
      finish_heal(&stop, handle).await?;
      assert!(done, "paced object must complete repair");
      Ok::<Duration, Box<dyn Error>>(elapsed)
    };

    let (idle_dur, busy_dur) = (run_paced(0).await?, run_paced(800).await?);
    assert!(
      busy_dur >= idle_dur.mul_f64(2.0),
      "foreground 80% pressure must throttle heal pace (idle={idle_dur:?}, busy={busy_dur:?})"
    );

    let (pool, drives) = open_cluster().await?;
    let payload = vec![0xA5_u8; 20 * 1024];
    for idx in 0..100 {
      let key = ObjKey::parse(&format!("sy1_43/tput/obj-{idx:03}"))?;
      pool.put_ec(&key, &payload, PutCond::if_absent()).await?;
    }
    clear_logs(&drives);
    let stop = Shutdown::new();
    let start = Instant::now();
    let handle = spawn_ec_heal_loop_with_cfg(pool, &stop, scrub_cfg(5))?;
    let completed = wait_until(100, Duration::from_millis(5), || async {
      drives[0].head_log.borrow().len() >= 100
    })
    .await;
    let elapsed = start.elapsed();
    finish_heal(&stop, handle).await?;
    assert!(completed, "100 EC objects must complete scrub pass");
    let items_per_sec = 100.0 / elapsed.as_secs_f64().max(0.000_1);
    assert!(
      items_per_sec >= 386.0,
      "idle scrub throughput {items_per_sec:.1} items/s fell below 386 items/s ({elapsed:?})"
    );

    // Production foreground wiring: NodeObjStore charges the core's installed shared budget.
    let root = env::temp_dir().join(format!("anydb-sy1-43-fg-{}", process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root)?;
    let fg_res: TestResult = async {
      let disk = DiskObjStore::open_dir(DiskCfg::new(root.clone())).await?;
      let shared = SharedIoBudget::new(2_048);
      let store = NodeObjStore::Local(LocalDiskObj::new(disk), Some(shared.clone()));
      assert_eq!(shared.max_cost(), 2_048);
      let fg_key = ObjKey::parse("sy1_43/fg-stream")?;
      let payload = vec![0x5A_u8; 32 * 1024];
      store.put(&fg_key, &payload, PutCond::if_absent()).await?;
      let (mut get_bps, mut seen) = (0_u16, 0_usize);
      store
        .get_stream(StreamGetReq::new(fg_key.clone()), |chunk| {
          get_bps = get_bps.max(shared.pressure_bps());
          seen += chunk.len();
          async move { Ok(()) }
        })
        .await?;
      assert_eq!(seen, payload.len());
      assert!(get_bps > 0, "foreground stream must charge");
      assert_eq!(shared.foreground_cost(), 0, "charge must release");
      Ok(())
    }
    .await;
    let _ = fs::remove_dir_all(&root);
    fg_res
  }))
}

#[path = "sy1_43_obj_heal_runtime_test/budget_wiring.rs"]
mod budget_wiring;
#[path = "sy1_43_obj_heal_runtime_test/recovery_and_err.rs"]
mod recovery_and_err;
