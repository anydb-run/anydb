//! Runtime integration tests for SY1_43 background EC healer wiring and SY1_44 structured `ObjErr`.

#![cfg(feature = "role-obj")]

use core::{error::Error, future::Future, time::Duration};
use std::{cell::Cell, rc::Rc};

use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, single_drive_profile,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use anydb_srv::server::node_obj::{ObjHealLoopCfg, spawn_ec_heal_loop_with_cfg};
use hio::{Runtime, time::sleep};

type TestResult = Result<(), Box<dyn Error>>;

#[derive(Clone)]
struct FaultDrive {
  inner: MemObjStore,
  fail: Rc<Cell<bool>>,
}

impl FaultDrive {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      fail: Rc::new(Cell::new(false)),
    }
  }
}

impl ObjStore for FaultDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if self.fail.get() {
      return Err(ObjErr::Backend("drive offline".into()));
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if self.fail.get() {
      return Err(ObjErr::Backend("drive offline".into()));
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    if self.fail.get() {
      return Err(ObjErr::Backend("drive offline".into()));
    }
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    if self.fail.get() {
      return Err(ObjErr::Backend("drive offline".into()));
    }
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    if self.fail.get() {
      return Err(ObjErr::Backend("drive offline".into()));
    }
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    if self.fail.get() {
      return Err(ObjErr::Backend("drive offline".into()));
    }
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    if self.fail.get() {
      return Err(ObjErr::Backend("drive offline".into()));
    }
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for FaultDrive {
  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    if self.fail.get() {
      return Err(ObjErr::Backend("drive offline".into()));
    }
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    if self.fail.get() {
      return Err(ObjErr::Backend("drive offline".into()));
    }
    self.inner.get_stream(req, on_chunk).await
  }
}

type ClusterSetup = (PoolCfg<FaultDrive>, Vec<FaultDrive>);

fn make_4_plus_2_cluster() -> Result<ClusterSetup, Box<dyn Error>> {
  let mut profile = single_drive_profile(4 * 4096);
  profile.data_cnt = 4;
  profile.parity_cnt = 2;
  let drives: Vec<FaultDrive> = (0..profile.total_cnt())
    .map(|_| FaultDrive::new())
    .collect();
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, s)| DriveSpec::new(format!("sy1-43-d{i}"), s.clone()))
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
  Ok((cfg, drives))
}

#[test]
fn sy1_43_background_healer_repairs_corrupt_missing_and_recovered_shards_and_stops() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let meta = MemObjStore::new();
    let (cfg, drives) = make_4_plus_2_cluster()?;
    let pool = PoolCluster::open(meta, ClusterCfg::default(), vec![cfg]).await?;

    let stop = Shutdown::new();
    let heal_cfg = ObjHealLoopCfg {
      scrub_interval: Duration::from_millis(25),
      ..ObjHealLoopCfg::default()
    };
    let handle = spawn_ec_heal_loop_with_cfg(pool.clone(), &stop, heal_cfg)?;

    // 1. Write cold EC object k1 and remove shard 0 on drive 0; k2 and corrupt shard 1 on drive 1.
    let k1 = ObjKey::parse("sy1_43/cold-missing")?;
    let payload1 = vec![0x3A_u8; 32 * 1024];
    pool.put_ec(&k1, &payload1, PutCond::if_absent()).await?;
    let plan1 = pool
      .inspect_ec_heal_plan(&k1)
      .await?
      .ok_or("missing heal plan for k1")?;
    let s1_key = plan1.chunks[0].shard_key_li[0].clone();
    let s1_orig = drives[0].inner.get(&s1_key).await?.data;
    assert!(drives[0].inner.delete(&s1_key, DeleteCond::any()).await?);

    let k2 = ObjKey::parse("sy1_43/cold-corrupt")?;
    let payload2 = vec![0x6B_u8; 32 * 1024];
    pool.put_ec(&k2, &payload2, PutCond::if_absent()).await?;
    let plan2 = pool
      .inspect_ec_heal_plan(&k2)
      .await?
      .ok_or("missing heal plan for k2")?;
    let s2_key = plan2.chunks[0].shard_key_li[1].clone();
    let s2_orig = drives[1].inner.get(&s2_key).await?.data;
    drives[1]
      .inner
      .put(&s2_key, b"corrupt", PutCond::overwrite())
      .await?;

    // Background incremental scrub must repair both shards without foreground reads.
    let mut repaired = false;
    for _ in 0..40 {
      sleep(Duration::from_millis(25)).await;
      let ok1 = matches!(drives[0].inner.get(&s1_key).await, Ok(d) if d.data == s1_orig);
      let ok2 = matches!(drives[1].inner.get(&s2_key).await, Ok(d) if d.data == s2_orig);
      if ok1 && ok2 {
        repaired = true;
        break;
      }
    }
    assert!(
      repaired,
      "background EC scrub must rebuild missing and corrupt shards"
    );

    // 2. Write k3 while drive 5 is offline, then recover drive 5 and verify automatic backfill.
    let k3 = ObjKey::parse("sy1_43/offline-write")?;
    let payload3 = vec![0x91_u8; 32 * 1024];
    drives[5].fail.set(true);
    pool.put_ec(&k3, &payload3, PutCond::if_absent()).await?;
    let plan3 = pool
      .inspect_ec_heal_plan(&k3)
      .await?
      .ok_or("missing heal plan for k3")?;
    let s3_key = plan3.chunks[0].shard_key_li[5].clone();
    assert!(matches!(
      drives[5].inner.get(&s3_key).await,
      Err(ObjErr::NotFound)
    ));

    drives[5].fail.set(false);
    pool.notify_recovery_sweep();
    let mut backfilled = false;
    for _ in 0..40 {
      sleep(Duration::from_millis(25)).await;
      if let Ok(d) = drives[5].inner.get(&s3_key).await
        && !d.data.is_empty()
      {
        backfilled = true;
        break;
      }
    }
    assert!(
      backfilled,
      "recovered drive must receive backfilled EC shard"
    );
    assert_eq!(pool.get_ec(&k3).await?, payload3);

    // 3. Shutdown must stop the background heal loop cleanly.
    stop.trigger();
    handle
      .await
      .map_err(|err| format!("heal task join failed: {err}"))??;
    Ok(())
  })
}

#[test]
fn sy1_44_structured_obj_err_transient_classification() {
  assert!(ObjErr::QuorumUnavailable("wal quorum unreachable").is_transient_conflict());
  assert!(
    ObjErr::UnresolvedPrepare("wal unresolved prepare pending timeout").is_transient_conflict()
  );
  assert!(ObjErr::AlreadyExists.is_transient_conflict());
  assert!(
    ObjErr::VersionConflict {
      expected: 1,
      actual: 2
    }
    .is_transient_conflict()
  );
  assert!(!ObjErr::Backend("fatal disk failure".into()).is_transient_conflict());
  assert!(!ObjErr::NotFound.is_transient_conflict());
}
