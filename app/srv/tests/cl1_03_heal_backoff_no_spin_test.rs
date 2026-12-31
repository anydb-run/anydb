//! Regression test for CL1_03: unresolved prepare scan failures must honor heal scrub
//! backoff instead of spinning, and repair ack conflicts must retry with delay.

#![cfg(feature = "role-obj")]

use core::{cell::Cell, error::Error, future::Future, time::Duration};
use std::rc::Rc;

use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, single_drive_profile,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, ReadPage, ReadPageReq, StreamGetReq, StreamPutInit,
  UnsupportedPinned,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use anydb_srv::server::node_obj::{ObjHealLoopCfg, spawn_ec_heal_loop_with_cfg};
use hio::{Runtime, time::sleep};

type TestResult = Result<(), Box<dyn Error>>;

const OBJ_ENTRY_PREFIX: &str = "sys/pool/obj/";
const REPAIR_PREFIX: &str = "sys/pool/repair/";
const HEAL_PREFIX: &str = "sys/heal/";

#[derive(Clone)]
struct FaultMeta {
  inner: MemObjStore,
  active: Rc<Cell<bool>>,
  scan_cnt: Rc<Cell<usize>>,
  ack_cnt: Rc<Cell<usize>>,
}

impl FaultMeta {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      active: Rc::new(Cell::new(false)),
      scan_cnt: Rc::new(Cell::new(0)),
      ack_cnt: Rc::new(Cell::new(0)),
    }
  }
}

impl ObjStore for FaultMeta {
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
    if self.active.get() && key.as_str().starts_with(REPAIR_PREFIX) {
      self.ack_cnt.set(self.ack_cnt.get() + 1);
      return Err(ObjErr::VersionConflict {
        expected: 1,
        actual: 2,
      });
    }
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    if self.active.get()
      && let ReadPageReq::Scan(scan) = &req
      && scan.prefix.starts_with(OBJ_ENTRY_PREFIX)
    {
      self.scan_cnt.set(self.scan_cnt.get() + 1);
      return Err(ObjErr::UnresolvedPrepare(
        "catalog prepare not resolved by available pages",
      ));
    }
    self.inner.read_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[derive(Clone, Default)]
struct HealPutDrive {
  inner: MemObjStore,
  heal_puts: Rc<Cell<usize>>,
}

impl ObjStore for HealPutDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().starts_with(HEAL_PREFIX) {
      self.heal_puts.set(self.heal_puts.get() + 1);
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

impl ObjStreamStore for HealPutDrive {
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

#[test]
fn cl1_03_unresolved_prepare_backoff_does_not_spin_or_spam_persist() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = FaultMeta::new();
    let mut profile = single_drive_profile(1024);
    profile.data_cnt = 4;
    profile.parity_cnt = 2;
    let drives: Vec<HealPutDrive> = (0..profile.total_cnt())
      .map(|_| HealPutDrive::default())
      .collect();
    let drive_li = drives
      .iter()
      .enumerate()
      .map(|(i, s)| DriveSpec::new(format!("cl1-03-d{i}"), s.clone()))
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
    let cluster = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg]).await?;
    let key = ObjKey::parse("cl1_03/ghost-repair")?;
    cluster.enqueue_repair_key_durable(&key).await?;

    meta.active.set(true);
    let scan_base = meta.scan_cnt.get();
    let put_base: usize = drives.iter().map(|d| d.heal_puts.get()).sum();
    let stop = Shutdown::new();
    let loop_cfg = ObjHealLoopCfg {
      scrub_interval: Duration::from_millis(40),
      drain_batch: 32,
      scrub_batch: 32,
      ..ObjHealLoopCfg::default()
    };
    let handle = spawn_ec_heal_loop_with_cfg(cluster.clone(), &stop, loop_cfg)?;
    sleep(Duration::from_millis(220)).await;
    stop.trigger();
    handle
      .await
      .map_err(|err| format!("heal loop join failed: {err}"))??;

    let scans = meta.scan_cnt.get().saturating_sub(scan_base);
    let puts: usize = drives.iter().map(|d| d.heal_puts.get()).sum::<usize>() - put_base;
    let ack = meta.ack_cnt.get();
    assert!(
      (2..=12).contains(&ack),
      "repair ack conflict must retry with backoff without spamming: ack={ack}"
    );
    assert!(
      (2..=6).contains(&scans),
      "list_page backoff must sleep between retries without spinning: scans={scans}"
    );
    assert_eq!(
      puts, 0,
      "failing repair backoff must not write scrub state: puts={puts}"
    );
    Ok(())
  }))
}
