//! LR2_09 integration test: GC scheduler treats `advanced_intents > 0` as forward progress
//! and uses `active_pause` rather than `retry_backoff` even when `deleted_shards == 0`.

#![cfg(feature = "role-obj")]

use core::{error::Error, future::ready, time::Duration};
use std::time::Instant;

use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_pool::{
  ClusterCfg, DEFAULT_HOT_CHUNK_BYTE, DriveSpec, ErasureSetCfg, GcPassBudget, PoolCfg, PoolCluster,
  single_drive_profile,
};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListPageReq, ObjKey, ObjStore, ObjStreamStore, PutCond, StreamPutInit,
};
use anydb_spi_type::{PoolId, SetId};
use anydb_srv::server::node_obj::{EcGcObs, ObjGcLoopCfg, spawn_ec_gc_loop_with_cfg};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

fn parse_key(raw: &str) -> TestResult<ObjKey> {
  Ok(ObjKey::parse(raw).map_err(|err| format!("invalid key `{raw}`: {err}"))?)
}

fn make_pool_cfg(drives: &[MemObjStore]) -> PoolCfg<MemObjStore> {
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, d)| DriveSpec::new(format!("sched-cp-d{i}"), d.clone()))
    .collect();
  let mut profile = single_drive_profile(4 * 4096);
  profile.data_cnt = 4;
  profile.parity_cnt = 2;
  PoolCfg::new(
    PoolId(1),
    profile,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  )
}

async fn delete_early_chunks(drives: &[MemObjStore], obj_name: &str) -> TestResult<usize> {
  let markers = [
    format!("o/{obj_name}/"),
    format!("c0/{obj_name}/"),
    format!("c1/{obj_name}/"),
  ];
  let mut removed = 0_usize;
  for drv in drives {
    let page = drv.list_page(&ListPageReq::prefix("", 1024)).await?;
    for item in page.item_li {
      let s = item.key.as_str();
      if markers.iter().any(|m| s.contains(m)) && drv.delete(&item.key, DeleteCond::any()).await? {
        removed += 1;
      }
    }
  }
  Ok(removed)
}

async fn count_drive_shards(drives: &[MemObjStore], frag: &str) -> TestResult<usize> {
  let mut total = 0_usize;
  for drv in drives {
    let page = drv.list_page(&ListPageReq::prefix("", 1024)).await?;
    total += page
      .item_li
      .iter()
      .filter(|m| m.key.as_str().contains(frag))
      .count();
  }
  Ok(total)
}

async fn gc_intent_cnt(meta: &MemObjStore) -> TestResult<usize> {
  let page = meta
    .list_page(&ListPageReq::prefix("sys/pool/gc/", 64))
    .await?;
  Ok(page.item_li.len())
}

#[hio::test]
async fn lr2_09_scheduler_treats_checkpoint_advance_as_active_progress() -> TestResult {
  let meta = MemObjStore::new();
  let drives: Vec<_> = (0..6).map(|_| MemObjStore::new()).collect();
  let cfg = ClusterCfg {
    gc_grace: Duration::ZERO,
    ..ClusterCfg::default()
  };
  let cluster = PoolCluster::open(meta.clone(), cfg, vec![make_pool_cfg(&drives)]).await?;

  let obj_name = "lr2_09/sched-progress";
  let key = parse_key(obj_name)?;
  let mut init = StreamPutInit::new(key.clone(), PutCond::if_absent().with_codec(CodecKind::Raw));
  init.chunk_byte = DEFAULT_HOT_CHUNK_BYTE;
  let mut left = 10_usize;
  cluster
    .put_stream(init, || {
      ready(Ok((left > 0).then(|| {
        left -= 1;
        vec![0x5D_u8; DEFAULT_HOT_CHUNK_BYTE]
      })))
    })
    .await?;
  assert!(cluster.delete_ec(&key).await?);

  // Remove chunks 0..3 beforehand so pass 1 advances `next_chunk_idx` with `deleted_shards == 0`.
  assert_eq!(delete_early_chunks(&drives, obj_name).await?, 18);
  assert_eq!(count_drive_shards(&drives, obj_name).await?, 42);
  assert_eq!(gc_intent_cnt(&meta).await?, 1);

  let obs = EcGcObs::new();
  let stop = Shutdown::new();
  let loop_cfg = ObjGcLoopCfg {
    initial_delay: Duration::ZERO,
    idle_interval: Duration::from_millis(20),
    active_pause: Duration::from_millis(5),
    retry_backoff: Duration::from_millis(500),
    max_backoff: Duration::from_secs(2),
    budget: GcPassBudget {
      max_intents: 4,
      max_deleted_shards: Some(18),
      max_duration: None,
    },
    obs: Some(obs.clone()),
  };
  let start = Instant::now();
  let handle = spawn_ec_gc_loop_with_cfg(cluster, &stop, loop_cfg)?;

  let done = obs.wait_until(|s| s.reclaimed_intents >= 1).await;
  let elapsed = start.elapsed();
  // With `advanced_intents > 0` treated as active progress, pass 1 uses active_pause (5ms)
  // rather than retry_backoff (500ms).
  assert!(
    elapsed < Duration::from_millis(300),
    "checkpoint advance fell back to retry_backoff: elapsed={elapsed:?}, stats={done:?}"
  );
  assert_eq!(done.reclaimed_intents, 1);
  assert_eq!(done.deleted_shards, 42);
  assert_eq!(gc_intent_cnt(&meta).await?, 0);
  assert_eq!(count_drive_shards(&drives, obj_name).await?, 0);

  stop.trigger();
  handle
    .await
    .map_err(|err| format!("gc loop join failed: {err}"))??;
  assert!(obs.snapshot().stopped);
  Ok(())
}
