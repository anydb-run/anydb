//! O09 pool tests: CRC32/CRC32C vectors, tag-swap rejection before shard write, and degraded reads.

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, PoolErr};
use anydb_spi_obj::{Checksum, ChecksumAlg, ListPageReq, ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_type::{PoolId, SetId};
use ec_stripe::EcProfile;
use hio::Runtime;

const STD_VEC: &[u8] = b"123456789";
const EXPECTED_CRC32: u32 = 0xcbf4_3926;
const EXPECTED_CRC32C: u32 = 0xe306_9283;

fn make_pool(pool_id: u32, profile: EcProfile) -> (PoolCfg<MemObjStore>, Vec<MemObjStore>) {
  let stores: Vec<MemObjStore> = (0..profile.total_cnt())
    .map(|_| MemObjStore::new())
    .collect();
  let drive_li = stores
    .iter()
    .enumerate()
    .map(|(i, s)| DriveSpec::new(format!("p{pool_id}-d{i}"), s.clone()))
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
  (cfg, stores)
}

#[test]
fn pool_verifies_both_algorithms_and_rejects_swapped_tags_before_writing() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let profile = EcProfile::new(4, 2, 256).unwrap();
    let (cfg, drives) = make_pool(1, profile);
    let cluster = PoolCluster::with_meta_store(
      MemObjStore::new(),
      ClusterCfg {
        checksum_alg: ChecksumAlg::Crc32c,
        ..ClusterCfg::default()
      },
    );
    let ticket = cluster.preflight_expand(cfg).unwrap();
    cluster.commit_expand_persisted(ticket).await.unwrap();

    // Swapped tag must reject before writing any shard or publishing locator.
    let bad_key = ObjKey::parse("ec/swapped").unwrap();
    assert!(matches!(
      cluster
        .put_ec_verified(
          &bad_key,
          STD_VEC,
          PutCond::if_absent(),
          Checksum::new(ChecksumAlg::Crc32c, EXPECTED_CRC32),
        )
        .await,
      Err(PoolErr::Obj(ObjErr::Corrupt {
        expected: EXPECTED_CRC32,
        actual: EXPECTED_CRC32C,
      }))
    ));
    assert!(cluster.locator_async(&bad_key).await.unwrap().is_none());
    for drive in &drives {
      assert!(
        drive
          .list_page(&ListPageReq::prefix("", 16))
          .await
          .unwrap()
          .item_li
          .is_empty()
      );
    }

    // Store with CRC32C and CRC32 and verify under degraded 4+2 reconstruction.
    let k32c = ObjKey::parse("ec/crc32c").unwrap();
    let m32c = cluster
      .put_ec(&k32c, STD_VEC, PutCond::if_absent())
      .await
      .unwrap();
    assert_eq!(
      m32c.checksum,
      Checksum::new(ChecksumAlg::Crc32c, EXPECTED_CRC32C)
    );
    assert_eq!(
      cluster
        .locator_async(&k32c)
        .await
        .unwrap()
        .unwrap()
        .checksum,
      Checksum::new(ChecksumAlg::Crc32c, EXPECTED_CRC32C)
    );

    let k32 = ObjKey::parse("ec/crc32").unwrap();
    let m32 = cluster
      .put_ec_verified(
        &k32,
        STD_VEC,
        PutCond::if_absent(),
        Checksum::crc32(STD_VEC),
      )
      .await
      .unwrap();
    assert_eq!(
      m32.checksum,
      Checksum::new(ChecksumAlg::Crc32, EXPECTED_CRC32)
    );
    assert_eq!(
      cluster.locator_async(&k32).await.unwrap().unwrap().checksum,
      Checksum::new(ChecksumAlg::Crc32, EXPECTED_CRC32)
    );

    assert!(cluster.set_drive_online("p1-d0", false));
    assert!(cluster.set_drive_online("p1-d5", false));
    assert_eq!(cluster.get_ec(&k32c).await.unwrap(), STD_VEC);
    assert_eq!(cluster.get_ec(&k32).await.unwrap(), STD_VEC);
  }));
}
