//! GV3_02 regression tests: persisted expansion preserves remote pools and topology conflicts.

use core::error::Error as StdError;

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, PoolErr, PoolState,
};
use anydb_spi_obj::{ObjKey, PutCond};
use anydb_spi_type::{PoolId, SetId};
use ec_stripe::EcProfile;

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

fn make_pool(pool_id: u32, prefix: &str, profile: EcProfile) -> PoolCfg<MemObjStore> {
  let drive_li = (0..profile.total_cnt())
    .map(|i| DriveSpec::new(format!("{prefix}-d{i}"), MemObjStore::new()))
    .collect();
  PoolCfg::new(
    PoolId(pool_id),
    profile,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  )
}

fn make_shared_pool(pool_id: u32, profile: EcProfile) -> PoolCfg<MemObjStore> {
  let drive_li = (0..profile.total_cnt())
    .map(|i| DriveSpec::new(format!("shared-d{i}"), MemObjStore::new()))
    .collect();
  PoolCfg::new(
    PoolId(pool_id),
    profile,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  )
}

#[hio::test]
async fn gv3_02_dual_instance_sequential_expand_preserves_remote_pools() -> TestResult {
  let meta = MemObjStore::new();
  let profile = EcProfile::new(4, 2, 256)?;
  let p1 = make_pool(1, "p1", profile);
  let p2 = make_pool(2, "p2", profile);
  let p3 = make_pool(3, "p3", profile);

  let a = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![p1.clone()]).await?;
  let b = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![p1.clone()]).await?;
  let stale_ticket = b.preflight_expand(p3.clone())?;
  let ticket_p2 = a.preflight_expand(p2)?;
  assert_eq!(a.commit_expand_persisted(ticket_p2).await?, 2);
  assert!(matches!(
    b.commit_expand_persisted(stale_ticket).await,
    Err(PoolErr::StaleTicket)
  ));

  // Reopen B at gen=2 while its local pool list still only contains P1.
  let b = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![p1.clone()]).await?;
  assert_eq!(b.generation(), 2);
  assert_eq!(b.pool_cnt(), 1);
  let ticket_p3 = b.preflight_expand(make_pool(3, "p3", profile))?;
  assert_eq!(b.commit_expand_persisted(ticket_p3).await?, 3);

  let reopened = PoolCluster::open(
    meta,
    ClusterCfg::default(),
    vec![p1, make_pool(2, "p2", profile), make_pool(3, "p3", profile)],
  )
  .await?;
  assert_eq!(reopened.generation(), 3);
  assert_eq!(reopened.pool_cnt(), 3);
  assert_eq!(reopened.pool_state(PoolId(1)), Some(PoolState::Active));
  assert_eq!(reopened.pool_state(PoolId(2)), Some(PoolState::Active));
  assert_eq!(reopened.pool_state(PoolId(3)), Some(PoolState::Active));
  Ok(())
}

#[hio::test]
async fn gv3_02_persisted_expand_rejects_remote_pool_and_endpoint_conflicts() -> TestResult {
  let meta = MemObjStore::new();
  let profile = EcProfile::new(4, 2, 256)?;
  let p1 = make_pool(1, "p1", profile);
  let a = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![p1.clone()]).await?;
  let ticket_p2 = a.preflight_expand(make_pool(2, "p2", profile))?;
  assert_eq!(a.commit_expand_persisted(ticket_p2).await?, 2);

  let b = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![p1.clone()]).await?;
  assert_eq!(b.generation(), 2);
  let dup_pool = b.preflight_expand(make_pool(2, "dup2", profile))?;
  assert!(matches!(
    b.commit_expand_persisted(dup_pool).await,
    Err(PoolErr::DuplicatePool(PoolId(2)))
  ));

  let dup_endpoint = b.preflight_expand(make_pool(3, "p2", profile))?;
  assert!(matches!(
    b.commit_expand_persisted(dup_endpoint).await,
    Err(PoolErr::DuplicateEndpoint(_))
  ));
  assert_eq!(b.generation(), 2);

  let reopened = PoolCluster::open(
    meta,
    ClusterCfg::default(),
    vec![p1, make_pool(2, "p2", profile)],
  )
  .await?;
  assert_eq!(reopened.generation(), 2);
  assert_eq!(reopened.pool_cnt(), 2);
  assert_eq!(reopened.pool_state(PoolId(2)), Some(PoolState::Active));
  Ok(())
}

#[hio::test]
async fn gv3_02_set_drive_online_toggles_every_pool_matching_endpoint() -> TestResult {
  let profile = EcProfile::new(4, 2, 256)?;
  let cluster = PoolCluster::open(
    MemObjStore::new(),
    ClusterCfg::default(),
    vec![make_shared_pool(1, profile), make_shared_pool(2, profile)],
  )
  .await?;
  let key_one = ObjKey::parse("gv3_02/one")?;
  let key_two = ObjKey::parse("gv3_02/two")?;
  let data = vec![0xA5_u8; 1024];
  cluster
    .put_ec(&key_one, &data, PutCond::if_absent())
    .await?;
  cluster
    .put_ec(&key_two, &data, PutCond::if_absent())
    .await?;
  assert_eq!(
    cluster
      .locator_async(&key_one)
      .await?
      .map(|locator| locator.pool_id),
    Some(PoolId(1))
  );
  assert_eq!(
    cluster
      .locator_async(&key_two)
      .await?
      .map(|locator| locator.pool_id),
    Some(PoolId(2))
  );
  for i in 0..profile.total_cnt() {
    assert!(cluster.set_drive_online(&format!("shared-d{i}"), false));
  }
  assert!(cluster.get_ec(&key_one).await.is_err());
  assert!(cluster.get_ec(&key_two).await.is_err());
  for i in 0..profile.total_cnt() {
    assert!(cluster.set_drive_online(&format!("shared-d{i}"), true));
  }
  assert_eq!(cluster.get_ec(&key_one).await?, data);
  assert_eq!(cluster.get_ec(&key_two).await?, data);
  Ok(())
}
