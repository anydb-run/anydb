use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, PoolErr};
use anydb_spi_obj::{ObjKey, PutCond, RangeSpec};
use anydb_spi_type::{PoolId, SetId};
use ec_stripe::EcProfile;
use hio::Runtime;

fn make_pool(pool_id: u32, prefix: &str, profile: EcProfile, weight: u32) -> PoolCfg<MemObjStore> {
  let drive_cnt = profile.total_cnt();
  let drive_li = (0..drive_cnt)
    .map(|i| DriveSpec::new(format!("{prefix}-d{i}"), MemObjStore::new()))
    .collect();
  PoolCfg::new(
    PoolId(pool_id),
    profile,
    weight,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  )
}

#[test]
fn hot_expansion_keeps_old_data_readable_and_routes_new_writes() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let profile = EcProfile::new(4, 2, 256).unwrap();
    let cluster = PoolCluster::with_meta_store(MemObjStore::new(), ClusterCfg::default());

    let t1 = cluster
      .preflight_expand(make_pool(1, "p1", profile, 1))
      .unwrap();
    assert_eq!(cluster.commit_expand_persisted(t1).await.unwrap(), 1);

    let k_old = ObjKey::parse("sst/old.bin").unwrap();
    let old_data: Vec<u8> = (0..1024).map(|i| (i % 251) as u8).collect();
    cluster
      .put_ec(&k_old, &old_data, PutCond::overwrite())
      .await
      .unwrap();
    assert_eq!(
      cluster
        .locator_async(&k_old)
        .await
        .unwrap()
        .unwrap()
        .pool_id,
      PoolId(1)
    );

    // Step 1 & 2: expand with pool 2 while draining pool 1 so new writes land on pool 2.
    let t2 = cluster
      .preflight_expand(make_pool(2, "p2", profile, 1))
      .unwrap();
    assert_eq!(cluster.commit_expand_persisted(t2).await.unwrap(), 2);
    cluster
      .set_pool_weight_persisted(PoolId(1), 0)
      .await
      .unwrap();

    let k_new = ObjKey::parse("sst/new.bin").unwrap();
    let new_data: Vec<u8> = (0..777).map(|i| ((i * 7) % 253) as u8).collect();
    cluster
      .put_ec(&k_new, &new_data, PutCond::overwrite())
      .await
      .unwrap();
    assert_eq!(
      cluster
        .locator_async(&k_new)
        .await
        .unwrap()
        .unwrap()
        .pool_id,
      PoolId(2)
    );

    // Old data remains readable in place even with two drives offline (4+2 tolerance).
    assert!(cluster.set_drive_online("p1-d0", false));
    assert!(cluster.set_drive_online("p1-d4", false));
    assert_eq!(cluster.get_ec(&k_old).await.unwrap(), old_data);
    assert_eq!(
      cluster
        .range_read_ec(&k_old, RangeSpec { off: 130, len: 300 })
        .await
        .unwrap(),
      old_data[130..430]
    );
    assert_eq!(cluster.get_ec(&k_new).await.unwrap(), new_data);
  }));
}

#[test]
fn preflight_rejects_mismatched_profile_duplicate_endpoint_and_offline_drive() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let profile = EcProfile::new(4, 2, 256).unwrap();
    let cluster = PoolCluster::with_meta_store(MemObjStore::new(), ClusterCfg::default());
    let t1 = cluster
      .preflight_expand(make_pool(1, "p1", profile, 1))
      .unwrap();
    cluster.commit_expand_persisted(t1).await.unwrap();

    let bad_profile = EcProfile {
      data_cnt: 2,
      parity_cnt: 0,
      stripe_byte: 512,
    };
    assert!(matches!(
      cluster.preflight_expand(make_pool(2, "p2", bad_profile, 1)),
      Err(PoolErr::InvalidProfile(_))
    ));

    // Heterogeneous 8+4 pool is now permitted alongside 4+2 pool 1.
    let hetero = EcProfile::new(8, 4, 512).unwrap();
    let _hetero_ticket = cluster
      .preflight_expand(make_pool(2, "p2", hetero, 1))
      .unwrap();

    let mut dup = make_pool(3, "p3", profile, 1);
    dup.set_li[0].drive_li[0].endpoint = "p1-d0".into();
    assert!(matches!(
      cluster.preflight_expand(dup),
      Err(PoolErr::DuplicateEndpoint(_))
    ));

    let mut offline = make_pool(4, "p4", profile, 1);
    offline.set_li[0].drive_li[2].online = false;
    assert!(matches!(
      cluster.preflight_expand(offline),
      Err(PoolErr::DriveOffline(_))
    ));

    // Stale ticket rejected if topology changed before commit.
    let stale_ticket = cluster
      .preflight_expand(make_pool(5, "p5", profile, 1))
      .unwrap();
    let fresh_ticket = cluster
      .preflight_expand(make_pool(6, "p6", profile, 1))
      .unwrap();
    cluster.commit_expand_persisted(fresh_ticket).await.unwrap();
    assert!(matches!(
      cluster.commit_expand_persisted(stale_ticket).await,
      Err(PoolErr::StaleTicket)
    ));

    // Verify persistent Draining -> Decommissioned transitions directly on PoolCluster.
    let meta = MemObjStore::new();
    let profile = EcProfile::new(4, 2, 256).unwrap();
    let drained_cluster = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![
        make_pool(1, "d1", profile, 1),
        make_pool(2, "d2", profile, 1),
      ],
    )
    .await
    .unwrap();
    drained_cluster
      .drain_pool_persisted(PoolId(1))
      .await
      .unwrap();
    drained_cluster
      .decommission_pool_persisted(PoolId(1))
      .await
      .unwrap();

    let reopened = PoolCluster::open(
      meta,
      ClusterCfg::default(),
      vec![
        make_pool(1, "d1", profile, 1),
        make_pool(2, "d2", profile, 1),
      ],
    )
    .await
    .unwrap();
    assert!(matches!(
      reopened.drain_pool_persisted(PoolId(1)).await,
      Err(PoolErr::InvalidStateTransition { .. })
    ));
  }));
}
