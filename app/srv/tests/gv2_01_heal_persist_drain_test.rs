//! Integration test for GV2_01: node_obj background healer drains persisted
//! `sys/pool/repair/` markers across restart, acks repaired/moot keys, and zeros `mrf_cnt`.

#![cfg(feature = "role-obj")]

use core::{cell::Cell, error::Error, future::Future, time::Duration};
use std::rc::Rc;

use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_pool::{
  ClusterCfg, DEFAULT_REPAIR_QUEUE_CAP, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster,
  single_drive_profile,
};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use anydb_srv::server::node_obj::{ObjHealLoopCfg, spawn_ec_heal_loop_with_cfg};
use hio::{Runtime, time::sleep};

type TestResult = Result<(), Box<dyn Error>>;
type TestOut<T> = Result<T, Box<dyn Error>>;

const REPAIR_PREFIX: &str = "sys/pool/repair/";

#[derive(Clone, Default)]
struct FaultDrive {
  inner: MemObjStore,
  fail: Rc<Cell<bool>>,
}

impl FaultDrive {
  fn online(&self) -> ObjResult<()> {
    (!self.fail.get())
      .then_some(())
      .ok_or_else(|| ObjErr::Backend("drive offline".into()))
  }
}

impl ObjStore for FaultDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.online()?;
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.online()?;
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.online()?;
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.online()?;
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.online()?;
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.online()?;
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.online()?;
    self.inner.fence_epoch(scope, epoch).await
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
    self.inner.put_stream(init, next_chunk).await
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

fn make_4_plus_2_pool(pool_id: u32) -> TestOut<(PoolCfg<FaultDrive>, Vec<FaultDrive>)> {
  let mut profile = single_drive_profile(1024);
  profile.data_cnt = 4;
  profile.parity_cnt = 2;
  let drives: Vec<FaultDrive> = (0..profile.total_cnt())
    .map(|_| FaultDrive::default())
    .collect();
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, s)| DriveSpec::new(format!("gv2-01-d{i}"), s.clone()))
    .collect();
  let cfg = PoolCfg::new(
    PoolId(pool_id),
    profile,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  );
  Ok((cfg, drives))
}

#[test]
fn gv2_01_heal_loop_drains_persisted_repairs_across_restart_and_zeros_mrf() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let (cfg, drives) = make_4_plus_2_pool(1)?;
    let meta = MemObjStore::new();
    let cluster = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg.clone()]).await?;

    let total = DEFAULT_REPAIR_QUEUE_CAP + 250;
    let payload: Vec<u8> = (0..256_usize)
      .map(|i| (i.wrapping_mul(17) & 0xff) as u8)
      .collect();
    let mut keys = Vec::with_capacity(total);
    for idx in 0..total {
      let key = ObjKey::parse(&format!("gv2_01/heal-{idx:04}"))?;
      cluster
        .put_ec(
          &key,
          &payload,
          PutCond::if_absent().with_codec(CodecKind::Raw),
        )
        .await?;
      keys.push(key);
    }

    // Trigger durable repair markers on > DEFAULT_REPAIR_QUEUE_CAP objects via degraded reads.
    drives[0].fail.set(true);
    for key in &keys {
      let got = cluster.get_ec(key).await?;
      assert_eq!(got, payload);
    }
    assert_eq!(cluster.repair_mrf_cnt(), total);
    assert!(cluster.has_persisted_repair_backlog());

    // Delete 10 keys before restart so healer also proves ack on moot/tombstoned markers.
    let moot_cnt = 10_usize;
    for key in &keys[..moot_cnt] {
      assert!(cluster.delete_ec(key).await?);
    }

    // Simulate node restart with drive 0 back online.
    drives[0].fail.set(false);
    drop(cluster);
    let reopened = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg]).await?;
    assert_eq!(reopened.repair_mrf_cnt(), total);
    assert_eq!(reopened.pending_repair_cnt(), DEFAULT_REPAIR_QUEUE_CAP);
    assert!(reopened.has_persisted_repair_backlog());

    // Disable periodic scrub so only drain_persisted_repair_keys + ack_repair_key run.
    let cfg = ObjHealLoopCfg {
      scrub_interval: Duration::from_secs(3600),
      drain_batch: 128,
      ..ObjHealLoopCfg::default()
    };
    let stop = Shutdown::new();
    let handle = spawn_ec_heal_loop_with_cfg(reopened.clone(), &stop, cfg)?;

    let mut drained_zero = false;
    for _ in 0..400 {
      if reopened.repair_mrf_cnt() == 0
        && reopened.pending_repair_cnt() == 0
        && !reopened.has_persisted_repair_backlog()
      {
        drained_zero = true;
        break;
      }
      sleep(Duration::from_millis(25)).await;
    }

    stop.trigger();
    handle.await??;

    assert!(drained_zero, "persisted repair MRF did not drain to zero");
    assert_eq!(reopened.repair_mrf_cnt(), 0);
    assert!(
      meta
        .list_page(&ListPageReq::prefix(REPAIR_PREFIX, 16))
        .await?
        .item_li
        .is_empty()
    );

    // Verify drive 0 shards were repaired by taking two other drives offline (leaving 4 of 6).
    drives[1].fail.set(true);
    drives[2].fail.set(true);
    for key in &keys[moot_cnt..moot_cnt + 16] {
      assert_eq!(reopened.get_ec(key).await?, payload);
    }
    Ok(())
  }))
}
