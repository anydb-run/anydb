//! LR2_08 integration test: rebalance must locate and migrate tail objects beyond `scan_cap`
//! even when the metadata backend omits `next_cursor` on full catalog pages.

#![cfg(feature = "role-obj")]

use core::{error::Error, time::Duration};

use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_heal::{HealBudgetCfg, RebalanceCfg};
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, PoolState, single_drive_profile,
};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore,
  PutCond, RangeSpec, ReadPage, ReadPageReq,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use anydb_srv::server::node_obj::{
  EcRebalanceObs, ObjGcLoopCfg, ObjRebalanceLoopCfg, spawn_ec_gc_loop_with_cfg,
  spawn_ec_rebalance_loop_with_cfg,
};
use hio_exec::timeout;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const OBJ_ENTRY_PREFIX: &str = "sys/pool/obj/";

/// Wraps `MemObjStore` and returns all matching catalog rows with `next_cursor: None`.
#[derive(Clone)]
struct CursorDroppingMeta {
  inner: MemObjStore,
}

impl CursorDroppingMeta {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
    }
  }

  async fn collect_all_after(&self, scan: &ListPageReq) -> ObjResult<Vec<ObjData>> {
    let mut rows = Vec::new();
    let mut cursor = scan.start_after.clone();
    loop {
      let step = ListPageReq {
        prefix: scan.prefix.clone(),
        start_after: cursor,
        limit: ReadPageReq::MAX_ITEM,
      };
      let page = self.inner.read_page(ReadPageReq::Scan(&step)).await?;
      rows.extend(page.item_li);
      let Some(next) = page.next_cursor else {
        break;
      };
      cursor = Some(next);
    }
    Ok(rows)
  }
}

impl ObjStore for CursorDroppingMeta {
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
    if let ReadPageReq::Scan(scan) = req
      && scan.prefix.as_ref().starts_with(OBJ_ENTRY_PREFIX)
    {
      let item_li = self.collect_all_after(scan).await?;
      return Ok(ReadPage {
        item_li,
        next_cursor: None,
      });
    }
    self.inner.read_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

fn parse_key(raw: &str) -> TestResult<ObjKey> {
  Ok(ObjKey::parse(raw).map_err(|err| format!("invalid key `{raw}`: {err}"))?)
}

fn make_pool_cfg(pool_id: u32, prefix: &str, drive_cnt: usize) -> PoolCfg<MemObjStore> {
  let drive_li = (0..drive_cnt)
    .map(|i| DriveSpec::new(format!("{prefix}-d{i}"), MemObjStore::new()))
    .collect();
  let mut profile = single_drive_profile(2 * 4096);
  profile.data_cnt = 2;
  profile.parity_cnt = 1;
  PoolCfg::new(
    PoolId(pool_id),
    profile,
    100,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  )
}

#[hio::test]
async fn lr2_08_rebalance_migrates_tail_object_before_decommission() -> TestResult {
  let meta = CursorDroppingMeta::new();
  let p1_cfg = make_pool_cfg(1, "rb-p1", 3);
  let p2_cfg = make_pool_cfg(2, "rb-p2", 3);
  let cluster_cfg = ClusterCfg {
    gc_grace: Duration::ZERO,
    ..ClusterCfg::default()
  };

  let cluster = PoolCluster::open(meta.clone(), cluster_cfg, vec![p1_cfg]).await?;
  let ticket = cluster.preflight_expand(p2_cfg)?;
  cluster.commit_expand_persisted(ticket).await?;

  // Place 1050 inline objects in pool 2 so the survivor in pool 1 lies beyond scan_cap (1024).
  let cond = PutCond::if_absent().with_codec(CodecKind::Raw);
  cluster.set_pool_weight_persisted(PoolId(1), 0).await?;
  for i in 0..1050_u32 {
    let key = parse_key(&format!("tail/{i:04}"))?;
    cluster.put_ec(&key, b"p2", cond.clone()).await?;
  }

  // Place one EC survivor object in pool 1 past all 1050 pool-2 entries.
  cluster.set_pool_weight_persisted(PoolId(2), 0).await?;
  cluster.set_pool_weight_persisted(PoolId(1), 100).await?;
  let tail_key = parse_key("tail/zz-survivor")?;
  let tail_payload = vec![0xA7_u8; 20 * 1024];
  cluster.put_ec(&tail_key, &tail_payload, cond).await?;

  cluster.set_pool_weight_persisted(PoolId(2), 100).await?;
  cluster.drain_pool_persisted(PoolId(1)).await?;
  assert!(cluster.has_live_objects_in_pool(PoolId(1)).await?);

  let (stop, obs) = (Shutdown::new(), EcRebalanceObs::new());
  let cfg = ObjRebalanceLoopCfg {
    initial_delay: Duration::ZERO,
    idle_interval: Duration::from_millis(10),
    active_pause: Duration::from_millis(1),
    retry_backoff: Duration::from_millis(10),
    max_backoff: Duration::from_millis(40),
    rebalance: RebalanceCfg {
      max_obj_per_pass: 2,
      max_byte_per_pass: 4 * 1024 * 1024,
    },
    budget: HealBudgetCfg::default(),
    io_budget: None,
    obs: Some(obs.clone()),
    preferred_dst_pool: Some(PoolId(2)),
  };
  let gc_cfg = ObjGcLoopCfg {
    initial_delay: Duration::ZERO,
    idle_interval: Duration::from_millis(10),
    active_pause: Duration::from_millis(1),
    ..ObjGcLoopCfg::default()
  };
  let gc_handle = spawn_ec_gc_loop_with_cfg(cluster.clone(), &stop, gc_cfg)?;
  let handle = spawn_ec_rebalance_loop_with_cfg(cluster.clone(), meta, &stop, cfg)?;

  let snap = timeout(
    Duration::from_secs(10),
    obs.wait_until(|s| s.decommissioned_pools >= 1),
  )
  .await
  .map_err(|_| "rebalance decommission timed out")?;
  assert!(snap.completed);
  assert!(snap.migrated_objs >= 1);
  assert_eq!(
    cluster.pool_state(PoolId(1)),
    Some(PoolState::Decommissioned)
  );
  assert!(!cluster.has_live_objects_in_pool(PoolId(1)).await?);
  assert_eq!(cluster.get_ec(&tail_key).await?, tail_payload);
  let relocated = cluster.head_ec_in_pool(&tail_key, PoolId(2)).await?;
  assert_eq!(relocated.size_byte, tail_payload.len() as u64);

  stop.trigger();
  let _ = handle.await;
  let _ = gc_handle.await;
  Ok(())
}
