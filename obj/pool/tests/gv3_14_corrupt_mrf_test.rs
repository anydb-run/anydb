//! GV3_14 regression test: one corrupt persisted MRF marker must not block cluster open,
//! and must be dropped with accurate MRF accounting and a recovery sweep request.

use core::error::Error as StdError;

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_type::{PoolId, SetId};
use ec_stripe::EcProfile;

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

fn make_pool(profile: EcProfile) -> PoolCfg<MemObjStore> {
  let drive_li = (0..profile.total_cnt())
    .map(|i| DriveSpec::new(format!("gv3-14-d{i}"), MemObjStore::new()))
    .collect();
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

#[hio::test]
async fn gv3_14_corrupt_mrf_marker_does_not_block_open() -> TestResult {
  let profile = EcProfile::new(4, 2, 256)?;
  let meta = MemObjStore::new();
  let first = PoolCluster::open(
    meta.clone(),
    ClusterCfg::default(),
    vec![make_pool(profile)],
  )
  .await?;

  let healthy_a = ObjKey::parse("gv3_14/healthy-a")?;
  let healthy_b = ObjKey::parse("gv3_14/healthy-b")?;
  assert!(first.enqueue_repair_key_durable(&healthy_a).await?);
  assert!(first.enqueue_repair_key_durable(&healthy_b).await?);
  drop(first);

  // Marker key starting with `0-` sorts before every hex-digest marker key.
  let corrupt_key = ObjKey::parse("sys/pool/repair/0-corrupt-marker")?;
  meta
    .put(
      &corrupt_key,
      b"GV3_14-not-a-repair-record",
      PutCond::if_absent(),
    )
    .await?;

  let reopened = PoolCluster::open(
    meta.clone(),
    ClusterCfg::default(),
    vec![make_pool(profile)],
  )
  .await?;

  // The corrupt marker was deleted and its MRF slot released.
  assert!(matches!(
    meta.head(&corrupt_key).await,
    Err(ObjErr::NotFound)
  ));
  assert_eq!(reopened.repair_mrf_cnt(), 2);
  assert_eq!(reopened.repair_mrf_corrupt_cnt(), 1);
  assert!(reopened.take_recovery_sweep());

  // Both healthy markers still load after skipping the corrupt one.
  assert_eq!(reopened.pending_repair_cnt(), 2);
  assert!(!reopened.has_persisted_repair_backlog());
  let mut loaded = reopened.drain_repair_keys(8);
  loaded.sort();
  let mut expected = vec![healthy_a, healthy_b];
  expected.sort();
  assert_eq!(loaded, expected);
  Ok(())
}

#[hio::test]
async fn gv3_14_corrupt_mrf_marker_does_not_stall_drain() -> TestResult {
  let profile = EcProfile::new(4, 2, 256)?;
  let meta = MemObjStore::new();
  let first = PoolCluster::open(
    meta.clone(),
    ClusterCfg::default(),
    vec![make_pool(profile)],
  )
  .await?;

  let healthy = ObjKey::parse("gv3_14/drain-healthy")?;
  assert!(first.enqueue_repair_key_durable(&healthy).await?);
  drop(first);

  let corrupt_key = ObjKey::parse("sys/pool/repair/0-corrupt-marker")?;
  meta.put(&corrupt_key, b"bad", PutCond::if_absent()).await?;

  let reopened = PoolCluster::open(
    meta.clone(),
    ClusterCfg::default(),
    vec![make_pool(profile)],
  )
  .await?;
  let drained = reopened.drain_persisted_repair_keys(8).await?;
  assert_eq!(drained, vec![healthy]);
  assert_eq!(reopened.repair_mrf_cnt(), 1);
  assert_eq!(reopened.repair_mrf_corrupt_cnt(), 1);
  assert!(matches!(
    meta.head(&corrupt_key).await,
    Err(ObjErr::NotFound)
  ));
  Ok(())
}
