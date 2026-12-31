//! LR1_09 integration tests for production `heal_with_plan` orphan GC registration when an
//! object version becomes non-`Live` after writeback, on error, or on `stop` cancellation.

#![cfg(feature = "role-obj")]

use core::{
  cell::{Cell, RefCell},
  error::Error,
  future::{Future, poll_fn},
  task::Poll,
  time::Duration,
};
use std::rc::Rc;

use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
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
};
use hio::{Runtime, time::sleep};

type TestResult = Result<(), Box<dyn Error>>;
type TestOut<T> = Result<T, Box<dyn Error>>;
type RacePool = PoolCluster<RaceDrive, MemObjStore>;

const HEAL_META_PREFIX: &str = "sys/heal/";
const OBJ_ENTRY_PREFIX: &str = "sys/pool/obj/";
const GC_PREFIX: &str = "sys/pool/gc/";

#[derive(Clone, Copy)]
enum RaceMode {
  AfterPut,
  InjectErr,
  StopCancel,
}

struct RaceHook {
  meta: MemObjStore,
  entry_key: ObjKey,
  stop: Shutdown,
  mode: RaceMode,
  fired: Cell<bool>,
}

#[derive(Clone, Default)]
struct RaceDrive {
  inner: MemObjStore,
  hook: Rc<RefCell<Option<Rc<RaceHook>>>>,
}

impl ObjStore for RaceDrive {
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
  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for RaceDrive {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    let is_meta = init.key.as_str().starts_with(HEAL_META_PREFIX);
    let meta = self.inner.put_stream(init, next_chunk).await?;
    let hook = (!is_meta).then(|| self.hook.borrow().clone()).flatten();
    if let Some(hook) = hook
      && !hook.fired.replace(true)
    {
      // Delete catalog entry directly without creating a delete GC intent so any
      // intent observed in `sys/pool/gc/` must come from `heal_with_plan`.
      let _ = hook.meta.delete(&hook.entry_key, DeleteCond::any()).await?;
      match hook.mode {
        RaceMode::AfterPut => {}
        RaceMode::InjectErr => {
          return Err(ObjErr::Backend("injected writeback error".into()));
        }
        RaceMode::StopCancel => {
          hook.stop.trigger();
          return poll_fn(|_| Poll::Pending).await;
        }
      }
    }
    Ok(meta)
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

async fn open_race_pool() -> TestOut<(MemObjStore, RacePool, Vec<RaceDrive>)> {
  let meta = MemObjStore::new();
  let mut profile = single_drive_profile(4 * 4096);
  profile.data_cnt = 4;
  profile.parity_cnt = 2;
  let drives: Vec<RaceDrive> = (0..profile.total_cnt())
    .map(|_| RaceDrive::default())
    .collect();
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, s)| DriveSpec::new(format!("lr1-09-d{i}"), s.clone()))
    .collect();
  let pool_cfg = PoolCfg::new(
    PoolId(1),
    profile,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  );
  let cluster_cfg = ClusterCfg {
    gc_grace: Duration::ZERO,
    ..ClusterCfg::default()
  };
  let pool = PoolCluster::open(meta.clone(), cluster_cfg, vec![pool_cfg]).await?;
  Ok((meta, pool, drives))
}

async fn gc_intent_cnt(meta: &MemObjStore) -> TestOut<usize> {
  let page = meta.list_page(&ListPageReq::prefix(GC_PREFIX, 64)).await?;
  Ok(page.item_li.len())
}

async fn count_drive_shards(drive: &RaceDrive, frag: &str) -> TestOut<usize> {
  let page = drive
    .inner
    .list_page(&ListPageReq::prefix("", 1024))
    .await?;
  Ok(
    page
      .item_li
      .iter()
      .filter(|m| m.key.as_str().contains(frag))
      .count(),
  )
}

async fn wait_for_gc_intent(meta: &MemObjStore, hook: &RaceHook) -> TestResult {
  for _ in 0..500 {
    if hook.fired.get() && gc_intent_cnt(meta).await? >= 1 {
      return Ok(());
    }
    sleep(Duration::from_millis(2)).await;
  }
  Err("timed out waiting for orphan GC intent from heal_with_plan".into())
}

async fn run_race_case(name: &str, mode: RaceMode) -> TestResult {
  let (meta, pool, drives) = open_race_pool().await?;
  let key = ObjKey::parse(name)?;
  let entry_key = ObjKey::parse(&format!("{OBJ_ENTRY_PREFIX}{name}"))?;
  let payload = vec![0x6B_u8; 32 * 1024];
  pool
    .put_ec(
      &key,
      &payload,
      PutCond::if_absent().with_codec(CodecKind::Raw),
    )
    .await?;

  let plan = pool
    .inspect_ec_heal_plan(&key)
    .await?
    .ok_or("missing heal plan")?;
  assert!(
    drives[2]
      .inner
      .delete(&plan.chunks[0].shard_key_li[2], DeleteCond::any())
      .await?
  );

  let stop = Shutdown::new();
  let hook = Rc::new(RaceHook {
    meta: meta.clone(),
    entry_key,
    stop: stop.clone(),
    mode,
    fired: Cell::new(false),
  });
  *drives[2].hook.borrow_mut() = Some(Rc::clone(&hook));
  assert!(pool.enqueue_repair_key(&key));

  let cfg = ObjHealLoopCfg {
    scrub_interval: Duration::from_secs(3600),
    drain_batch: 16,
    scrub_batch: 16,
    ..ObjHealLoopCfg::default()
  };
  let handle: ListenerHandle = spawn_ec_heal_loop_with_cfg(pool.clone(), &stop, cfg)?;
  if matches!(mode, RaceMode::StopCancel) {
    handle.await??;
  } else {
    wait_for_gc_intent(&meta, &hook).await?;
    stop.trigger();
    handle.await??;
  }

  assert!(hook.fired.get(), "put_stream hook must fire for {name}");
  assert_eq!(gc_intent_cnt(&meta).await?, 1);

  let swept = pool.run_gc_pass(64).await?;
  assert_eq!(swept.reclaimed_intents, 1);
  assert_eq!(swept.deleted_shards, drives.len());
  assert_eq!(gc_intent_cnt(&meta).await?, 0);
  for drv in &drives {
    assert_eq!(count_drive_shards(drv, name).await?, 0);
  }
  Ok(())
}

#[test]
fn lr1_09_heal_with_plan_enqueues_orphan_gc_after_writeback_replace() -> TestResult {
  Runtime::new()?.block_on(Box::pin(run_race_case(
    "lr1_09/after-put",
    RaceMode::AfterPut,
  )))
}

#[test]
fn lr1_09_heal_with_plan_enqueues_orphan_gc_on_error_after_replace() -> TestResult {
  Runtime::new()?.block_on(Box::pin(run_race_case(
    "lr1_09/on-err",
    RaceMode::InjectErr,
  )))
}

#[test]
fn lr1_09_heal_with_plan_enqueues_orphan_gc_on_stop_cancel_after_replace() -> TestResult {
  Runtime::new()?.block_on(Box::pin(run_race_case(
    "lr1_09/on-stop",
    RaceMode::StopCancel,
  )))
}
