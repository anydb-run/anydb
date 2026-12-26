use anydb_mock_obj::{MemObjStore, conformance::verify_obj_store};
use anydb_obj_ec::EcProfile;
use anydb_obj_pool::{ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster};
use anydb_spi_obj::{DeleteCond, ListPageReq, ObjKey, ObjStore, PutCond};
use anydb_spi_type::{PoolId, SetId};

fn make_ec_pool(pool_id: u32, prefix: &str, profile: EcProfile) -> PoolCfg<MemObjStore> {
  let drive_cnt = profile.total_cnt();
  let drive_li = (0..drive_cnt)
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

#[hio::test]
async fn pool_cluster_ec_passes_obj_store_conformance() {
  let meta = MemObjStore::new();
  let profile = EcProfile::new(4, 2, 256).unwrap();
  let cluster = PoolCluster::open(
    meta,
    ClusterCfg::default(),
    vec![make_ec_pool(1, "conf-p1", profile)],
  )
  .await
  .unwrap();
  verify_obj_store(&cluster).await.unwrap();
}

#[hio::test]
async fn pool_cluster_list_page_skips_tombstones_accurately() {
  let meta = MemObjStore::new();
  let profile = EcProfile::new(4, 2, 256).unwrap();
  let cluster = PoolCluster::open(
    meta,
    ClusterCfg::default(),
    vec![make_ec_pool(1, "list-p1", profile)],
  )
  .await
  .unwrap();

  for name in ["p/01", "p/02", "p/03", "p/04", "p/05"] {
    let key = ObjKey::parse(name).unwrap();
    cluster
      .put(&key, name.as_bytes(), PutCond::if_absent())
      .await
      .unwrap();
  }
  assert!(
    cluster
      .delete(&ObjKey::parse("p/02").unwrap(), DeleteCond::any())
      .await
      .unwrap()
  );
  assert!(
    cluster
      .delete(&ObjKey::parse("p/04").unwrap(), DeleteCond::any())
      .await
      .unwrap()
  );
  assert!(
    cluster
      .delete(&ObjKey::parse("p/05").unwrap(), DeleteCond::any())
      .await
      .unwrap()
  );

  let page = cluster
    .list_page(&ListPageReq::prefix("p/", 2))
    .await
    .unwrap();
  let key_li: Vec<&str> = page.item_li.iter().map(|m| m.key.as_str()).collect();
  assert_eq!(key_li, ["p/01", "p/03"]);
  assert!(!page.truncated);
  assert!(page.next_cursor.is_none());
}
