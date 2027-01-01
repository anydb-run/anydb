use core::{cell::Cell, error::Error as StdError, future::Future, time::Duration};
use std::{cell::RefCell, rc::Rc};

use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_heal::HealBudgetCfg;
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

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;
type HeadStopHook = Option<(String, Shutdown, Rc<Cell<bool>>)>;

const SCRUB_CURSOR_KEY: &str = "sys/heal/scrub_cursor/v1";
const PART_KEY_PREFIX: &str = "sys/heal/part/";
const HEAL_META_PREFIX: &str = "sys/heal/";

#[derive(Clone, Default)]
struct ScrubPutDrive {
  inner: MemObjStore,
  cursor_puts: Rc<Cell<usize>>,
  part_puts: Rc<Cell<usize>>,
  head_log: Rc<RefCell<Vec<String>>>,
  stop_on_head: Rc<RefCell<HeadStopHook>>,
}

impl ScrubPutDrive {
  fn reset_puts(&self) {
    self.cursor_puts.set(0);
    self.part_puts.set(0);
    self.head_log.borrow_mut().clear();
  }
}

impl ObjStore for ScrubPutDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str() == SCRUB_CURSOR_KEY {
      self.cursor_puts.set(self.cursor_puts.get() + 1);
    } else if key.as_str().starts_with(PART_KEY_PREFIX) {
      self.part_puts.set(self.part_puts.get() + 1);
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
    if !key.as_str().starts_with(HEAL_META_PREFIX) {
      self.head_log.borrow_mut().push(key.as_str().to_owned());
    }
    if let Some((pat, stop, hit)) = self.stop_on_head.borrow().as_ref()
      && key.as_str().contains(pat.as_str())
    {
      hit.set(true);
      stop.trigger();
    }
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

impl ObjStreamStore for ScrubPutDrive {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F: FnMut() -> Fut, Fut: Future<Output = ObjResult<Option<Vec<u8>>>>>(
    &self,
    init: StreamPutInit,
    next_chunk: F,
  ) -> ObjResult<ObjMeta> {
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F: FnMut(Vec<u8>) -> Fut, Fut: Future<Output = ObjResult<()>>>(
    &self,
    req: StreamGetReq,
    on_chunk: F,
  ) -> ObjResult<u64> {
    self.inner.get_stream(req, on_chunk).await
  }
}

fn make_pool_cfg() -> (PoolCfg<ScrubPutDrive>, Vec<ScrubPutDrive>) {
  let mut profile = single_drive_profile(4 * 4096);
  profile.data_cnt = 4;
  profile.parity_cnt = 2;
  let drives: Vec<ScrubPutDrive> = (0..profile.total_cnt())
    .map(|_| ScrubPutDrive::default())
    .collect();
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, s)| DriveSpec::new(format!("w1-scrub-d{i}"), s.clone()))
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

#[test]
fn wave1_ec_scrub_skips_none_to_none_and_clears_some_to_none() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = MemObjStore::new();
    let (cfg, drives) = make_pool_cfg();
    let pool = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg.clone()]).await?;

    // Empty cluster + recovery sweep + multiple scrub rounds must produce 0 cursor/part writes.
    let stop_empty = Shutdown::new();
    let idle_cfg = ObjHealLoopCfg {
      scrub_interval: Duration::from_millis(15),
      startup_cooldown: Duration::ZERO,
      scrub_batch: 16,
      max_scrub_batch: 16,
      ..ObjHealLoopCfg::default()
    };
    let h_empty = spawn_ec_heal_loop_with_cfg(pool.clone(), &stop_empty, idle_cfg.clone())?;
    pool.notify_recovery_sweep();
    sleep(Duration::from_millis(100)).await;
    stop_empty.trigger();
    h_empty.await??;

    let empty_cursor_puts: usize = drives.iter().map(|d| d.cursor_puts.get()).sum();
    let empty_part_puts: usize = drives.iter().map(|d| d.part_puts.get()).sum();
    assert_eq!(
      empty_cursor_puts, 0,
      "None -> None must skip scrub_cursor writes"
    );
    assert_eq!(empty_part_puts, 0, "empty cluster must skip part writes");

    // Single-page healthy scrub must also produce 0 cursor/part writes.
    let payload = vec![0x33_u8; 4 * 1024];
    for idx in 0..6_u32 {
      let key = ObjKey::parse(&format!("w1-scrub/item-{idx:02}"))?;
      pool.put_ec(&key, &payload, PutCond::if_absent()).await?;
    }
    for d in &drives {
      d.reset_puts();
    }
    let stop_one = Shutdown::new();
    let h_one = spawn_ec_heal_loop_with_cfg(pool.clone(), &stop_one, idle_cfg.clone())?;
    pool.notify_recovery_sweep();
    sleep(Duration::from_millis(100)).await;
    stop_one.trigger();
    h_one.await??;

    let one_cursor_puts: usize = drives.iter().map(|d| d.cursor_puts.get()).sum();
    let one_part_puts: usize = drives.iter().map(|d| d.part_puts.get()).sum();
    assert_eq!(
      one_cursor_puts, 0,
      "1-page healthy scrub (None -> None) must skip scrub_cursor writes"
    );
    assert_eq!(
      one_part_puts, 0,
      "1-page healthy scrub must skip part writes"
    );

    // Multi-page scrub paused mid-round persists Some(k), then clears Some(k) -> None on resume.
    let pool2 =
      PoolCluster::open_existing(meta.clone(), ClusterCfg::default(), vec![cfg.clone()]).await?;
    let stop_mid = Shutdown::new();
    let hit = Rc::new(Cell::new(false));
    *drives[0].stop_on_head.borrow_mut() =
      Some((String::from("item-02"), stop_mid.clone(), Rc::clone(&hit)));
    let paged_cfg = ObjHealLoopCfg {
      scrub_interval: Duration::from_millis(10),
      scrub_batch: 2,
      max_scrub_batch: 2,
      ..ObjHealLoopCfg::default()
    };
    spawn_ec_heal_loop_with_cfg(pool2, &stop_mid, paged_cfg)?.await??;
    *drives[0].stop_on_head.borrow_mut() = None;
    assert!(hit.get(), "mid-round scrub must persist Some(cursor)");
    let mid_cursor_puts: usize = drives.iter().map(|d| d.cursor_puts.get()).sum();
    assert!(mid_cursor_puts > 0);

    for d in &drives {
      d.reset_puts();
    }
    let pool3 = PoolCluster::open_existing(meta, ClusterCfg::default(), vec![cfg]).await?;
    let stop_done = Shutdown::new();
    let h_done = spawn_ec_heal_loop_with_cfg(pool3, &stop_done, idle_cfg)?;
    sleep(Duration::from_millis(120)).await;
    stop_done.trigger();
    h_done.await??;

    let clear_cursor_puts = drives[0].cursor_puts.get();
    assert_eq!(
      clear_cursor_puts, 1,
      "Some(k) -> None must persist exactly once to clear scrub_cursor, then stay zero while idle"
    );
    Ok(())
  }))
}

#[test]
fn wave1_ec_scrub_pass_cooldown_preserves_cursor_on_page2_budget_pause() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = MemObjStore::new();
    let (cfg, drives) = make_pool_cfg();
    let pool = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg.clone()]).await?;
    let payload = vec![0x44_u8; 4 * 1024];
    for idx in 0..6_u32 {
      let key = ObjKey::parse(&format!("w1-p2/item-{idx:02}"))?;
      pool.put_ec(&key, &payload, PutCond::if_absent()).await?;
    }
    let target_key = ObjKey::parse("w1-p2/item-04")?;
    let plan = pool
      .inspect_ec_heal_plan(&target_key)
      .await?
      .ok_or("missing heal plan for item-04")?;
    let broken_shard = plan.chunks[0].shard_key_li[0].clone();
    let orig_shard = drives[0].inner.get(&broken_shard).await?.data;
    assert!(
      drives[0]
        .inner
        .delete(&broken_shard, DeleteCond::any())
        .await?
    );

    // pass_cooldown > 0 triggers SCRUB_PERSIST_STRIDE = 4: page 1 stays unpersisted, then
    // page 2 hits PausedBudget and must persist the mid-round cursor before stopping.
    for d in &drives {
      d.reset_puts();
    }
    let stop1 = Shutdown::new();
    let budgeted_cfg = ObjHealLoopCfg {
      scrub_interval: Duration::from_millis(5),
      pass_cooldown: Duration::from_millis(80),
      scrub_batch: 2,
      max_scrub_batch: 2,
      budget: HealBudgetCfg {
        max_obj_per_pass: Some(2),
        ..HealBudgetCfg::default()
      },
      ..ObjHealLoopCfg::default()
    };
    let h1 = spawn_ec_heal_loop_with_cfg(pool, &stop1, budgeted_cfg)?;
    let mut persisted_mid = false;
    for _ in 0..60 {
      sleep(Duration::from_millis(5)).await;
      if drives[0].cursor_puts.get() >= 1 {
        persisted_mid = true;
        break;
      }
    }
    stop1.trigger();
    h1.await??;
    assert!(
      persisted_mid,
      "pass_cooldown budget pause on page 2 must persist mid-round scrub_cursor"
    );

    // Restart with fresh budget: resume must skip page 1 (item-00/01) and heal item-04.
    for d in &drives {
      d.reset_puts();
    }
    let pool2 = PoolCluster::open_existing(meta, ClusterCfg::default(), vec![cfg]).await?;
    let stop2 = Shutdown::new();
    let resume_cfg = ObjHealLoopCfg {
      scrub_interval: Duration::from_millis(10),
      scrub_batch: 2,
      max_scrub_batch: 2,
      ..ObjHealLoopCfg::default()
    };
    let h2 = spawn_ec_heal_loop_with_cfg(pool2, &stop2, resume_cfg)?;
    let mut healed = false;
    for _ in 0..60 {
      sleep(Duration::from_millis(10)).await;
      if matches!(drives[0].inner.get(&broken_shard).await, Ok(d) if d.data == orig_shard) {
        healed = true;
        break;
      }
    }
    stop2.trigger();
    h2.await??;
    assert!(healed, "resumed scrub must reach and heal item-04");
    assert!(
      !drives[0]
        .head_log
        .borrow()
        .iter()
        .any(|k| k.contains("item-00") || k.contains("item-01")),
      "resumed scrub must continue from persisted cursor without restarting at item-00"
    );
    Ok(())
  }))
}
