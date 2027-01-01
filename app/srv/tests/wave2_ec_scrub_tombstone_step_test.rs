//! Integration tests verifying `ec_scrub` bounded stepping across dense catalog
//! tombstones without monopolizing the reactor or losing cursor progress.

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

const OBJ_ENTRY_PREFIX: &str = "sys/pool/obj/";
const SCRUB_STATE_KEY: &str = "sys/heal/scrub_cursor/v1";

#[derive(Clone, Default)]
struct TombstoneMeta {
  inner: MemObjStore,
  obj_scan_cnt: Rc<Cell<usize>>,
  scan_burst_max: Rc<Cell<usize>>,
  cur_burst: Rc<Cell<usize>>,
}

impl ObjStore for TombstoneMeta {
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
    // Keep the Tombstone entry in `sys/pool/obj/` so scrub scans traverse real tombstones.
    if key.as_str().starts_with(OBJ_ENTRY_PREFIX) {
      return Ok(true);
    }
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    if let ReadPageReq::Scan(scan) = &req
      && scan.prefix.starts_with(OBJ_ENTRY_PREFIX)
    {
      self
        .obj_scan_cnt
        .set(self.obj_scan_cnt.get().saturating_add(1));
      let next_burst = self.cur_burst.get().saturating_add(1);
      self.cur_burst.set(next_burst);
      if next_burst > self.scan_burst_max.get() {
        self.scan_burst_max.set(next_burst);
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
  cursor_puts: Rc<Cell<usize>>,
  meta_cur_burst: Rc<Cell<usize>>,
  head_keys: Rc<RefCell<Vec<String>>>,
}

impl ObjStore for TrackDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str() == SCRUB_STATE_KEY {
      self.cursor_puts.set(self.cursor_puts.get().saturating_add(1));
      self.meta_cur_burst.set(0);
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
    if !key.as_str().starts_with("sys/heal/") {
      self.head_keys.borrow_mut().push(key.as_str().to_owned());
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

fn make_pool_cfg(prefix: &str, cur_burst: &Rc<Cell<usize>>) -> (PoolCfg<TrackDrive>, Vec<TrackDrive>) {
  let mut profile = single_drive_profile(4 * 4096);
  profile.data_cnt = 4;
  profile.parity_cnt = 2;
  let drives: Vec<TrackDrive> = (0..profile.total_cnt())
    .map(|_| TrackDrive {
      meta_cur_burst: Rc::clone(cur_burst),
      ..TrackDrive::default()
    })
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
  pool: &PoolCluster<TrackDrive, TombstoneMeta>,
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
fn ec_scrub_steps_boundedly_across_tombstones_persists_cursor_and_heals_tail() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = TombstoneMeta::default();
    let (cfg, drives) = make_pool_cfg("w2-scrub-tomb", &meta.cur_burst);
    let pool = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg]).await?;
    let payload = vec![0x7B_u8; 8 * 1024];

    let total = 320_u32;
    let deleted = 300_u32;
    let mut keys = Vec::new();
    for idx in 0..total {
      let key = ObjKey::parse(&format!("ts/item-{idx:04}"))?;
      pool.put_ec(&key, &payload, PutCond::if_absent()).await?;
      keys.push(key);
    }
    for key in keys.iter().take(deleted as usize) {
      assert!(pool.delete_ec(key).await?);
    }

    let tail_key = keys.last().ok_or("missing tail key")?;
    let (tail_shard, tail_orig) = break_shard_0(&pool, &drives, tail_key).await?;

    meta.obj_scan_cnt.set(0);
    meta.scan_burst_max.set(0);
    meta.cur_burst.set(0);
    drives[0].cursor_puts.set(0);
    drives[0].head_keys.borrow_mut().clear();

    let stop = Shutdown::new();
    let scrub_cfg = ObjHealLoopCfg {
      scrub_interval: Duration::from_millis(10),
      startup_cooldown: Duration::ZERO,
      pass_cooldown: Duration::from_millis(15),
      scrub_batch: 4,
      max_scrub_batch: 4,
      ..ObjHealLoopCfg::default()
    };
    let handle = spawn_ec_heal_loop_with_cfg(pool, &stop, scrub_cfg)?;

    let mut healed = false;
    for _ in 0..200_usize {
      sleep(Duration::from_millis(10)).await;
      if matches!(drives[0].inner.get(&tail_shard).await, Ok(d) if d.data == tail_orig) {
        healed = true;
        break;
      }
    }
    stop.trigger();
    handle.await??;

    assert!(healed, "bounded scrub must traverse tombstones and heal tail live object");
    assert!(
      meta.scan_burst_max.get() <= 16,
      "each scrub step must scan at most 16 raw catalog pages before persisting cursor, got {}",
      meta.scan_burst_max.get()
    );
    assert!(
      drives[0].cursor_puts.get() >= 3,
      "expected multiple persisted cursor checkpoints across tombstone steps, got {}",
      drives[0].cursor_puts.get()
    );
    Ok(())
  }))
}
