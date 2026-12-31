//! OS5_01 regression tests: shard length validation, silent corruption subset
//! isolation in `4+2` EC (`get_ec`, `get_stream`, `range_read_ec`), and bounded
//! failure when more than `M` shards are corrupt.

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DriveHealth, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, PoolErr,
};
use anydb_spi_obj::{
  ChecksumAlg, CodecKind, ListPageReq, ObjErr, ObjKey, ObjStore, ObjStreamStore, PutCond,
  RangeSpec, StreamGetReq,
};
use anydb_spi_type::{PoolId, SetId};
use ec_stripe::EcProfile;
use hio::Runtime;

fn make_4_plus_2_pool(pool_id: u32, stripe_byte: u32) -> (PoolCfg<MemObjStore>, Vec<MemObjStore>) {
  let profile = EcProfile::new(4, 2, stripe_byte).unwrap();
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

async fn sole_shard_key(drive: &MemObjStore) -> ObjKey {
  let page = drive.list_page(&ListPageReq::prefix("", 16)).await.unwrap();
  assert_eq!(page.item_li.len(), 1);
  page.item_li[0].key.clone()
}

#[test]
fn os5_01_4_plus_2_recovers_with_truncated_and_silently_corrupt_shards() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let (cfg, drives) = make_4_plus_2_pool(1, 256);
    let cluster = PoolCluster::with_meta_store(
      MemObjStore::new(),
      ClusterCfg {
        checksum_alg: ChecksumAlg::Crc32c,
        ..ClusterCfg::default()
      },
    );
    let ticket = cluster.preflight_expand(cfg).unwrap();
    cluster.commit_expand_persisted(ticket).await.unwrap();

    let key = ObjKey::parse("os5_01/mixed-faults").unwrap();
    let payload: Vec<u8> = (0..1024_usize)
      .map(|idx| ((idx * 41 + 7) & 0xff) as u8)
      .collect();
    cluster
      .put_ec(
        &key,
        &payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();

    // Inject truncated/wrong-length shard into drive[0].
    let k0 = sole_shard_key(&drives[0]).await;
    let orig0 = drives[0].get(&k0).await.unwrap().data;
    assert!(orig0.len() > 8);
    drives[0]
      .put(&k0, &orig0[..5], PutCond::overwrite())
      .await
      .unwrap();

    // Inject silent corruption (valid length & self-consistent store CRC, bad payload) into drive[1].
    let k1 = sole_shard_key(&drives[1]).await;
    let mut bad1 = drives[1].get(&k1).await.unwrap().data;
    bad1[0] ^= 0xff;
    let mid = bad1.len() / 2;
    bad1[mid] ^= 0x55;
    drives[1]
      .put(&k1, &bad1, PutCond::overwrite())
      .await
      .unwrap();

    // 1. `get_ec` must isolate bad shards and reconstruct exact payload.
    assert_eq!(cluster.get_ec(&key).await.unwrap(), payload);

    // 2. `get_stream` must yield exact original bytes.
    let mut streamed = Vec::new();
    let n = cluster
      .get_stream(
        StreamGetReq {
          chunk_byte: 128,
          ..StreamGetReq::new(key.clone())
        },
        |chunk| {
          streamed.extend_from_slice(&chunk);
          async { Ok(()) }
        },
      )
      .await
      .unwrap();
    assert_eq!(n, payload.len() as u64);
    assert_eq!(streamed, payload);

    // 3. `range_read_ec` across the stripe (including drive[0] and drive[1]) must recover.
    let sub = cluster
      .range_read_ec(&key, RangeSpec { off: 0, len: 512 })
      .await
      .unwrap();
    assert_eq!(sub, payload[..512]);

    // Both faulty drives must have tripped out of Healthy state.
    assert_ne!(cluster.drive_health("p1-d0"), DriveHealth::Healthy);
    assert_ne!(cluster.drive_health("p1-d1"), DriveHealth::Healthy);
  }));
}

#[test]
fn os5_01_4_plus_2_fails_bounded_when_three_shards_corrupt() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let (cfg, drives) = make_4_plus_2_pool(2, 256);
    let cluster = PoolCluster::with_meta_store(MemObjStore::new(), ClusterCfg::default());
    let ticket = cluster.preflight_expand(cfg).unwrap();
    cluster.commit_expand_persisted(ticket).await.unwrap();

    let key = ObjKey::parse("os5_01/three-bad").unwrap();
    let payload: Vec<u8> = (0..1024_usize)
      .map(|idx| ((idx * 17 + 3) & 0xff) as u8)
      .collect();
    cluster
      .put_ec(
        &key,
        &payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();

    // Truncate drive[0] and silently corrupt drive[1] + drive[2] (3 bad shards in 4+2).
    let k0 = sole_shard_key(&drives[0]).await;
    let orig0 = drives[0].get(&k0).await.unwrap().data;
    drives[0]
      .put(&k0, &orig0[..4], PutCond::overwrite())
      .await
      .unwrap();
    for drive in &drives[1..=2] {
      let k = sole_shard_key(drive).await;
      let mut bad = drive.get(&k).await.unwrap().data;
      bad[0] ^= 0xff;
      drive.put(&k, &bad, PutCond::overwrite()).await.unwrap();
    }

    let err = cluster
      .get_ec(&key)
      .await
      .expect_err("3 bad shards in 4+2 must fail deterministically");
    assert!(matches!(
      err,
      PoolErr::Obj(ObjErr::Corrupt { .. }) | PoolErr::Ec(_)
    ));
  }));
}

#[test]
fn os5_01_4_plus_2_isolates_two_silently_corrupt_data_and_parity_shards() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let (cfg, drives) = make_4_plus_2_pool(3, 256);
    let cluster = PoolCluster::with_meta_store(MemObjStore::new(), ClusterCfg::default());
    let ticket = cluster.preflight_expand(cfg).unwrap();
    cluster.commit_expand_persisted(ticket).await.unwrap();

    let key = ObjKey::parse("os5_01/two-silent").unwrap();
    let payload: Vec<u8> = (0..1024_usize)
      .map(|idx| ((idx * 29 + 11) & 0xff) as u8)
      .collect();
    cluster
      .put_ec(
        &key,
        &payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();

    // Silently corrupt 1 data shard (drive[1]) and 1 parity shard (drive[5]) while keeping valid lengths.
    for drive in [&drives[1], &drives[5]] {
      let k = sole_shard_key(drive).await;
      let mut bad = drive.get(&k).await.unwrap().data;
      bad[0] ^= 0xff;
      drive.put(&k, &bad, PutCond::overwrite()).await.unwrap();
    }

    assert_eq!(cluster.get_ec(&key).await.unwrap(), payload);
    assert_eq!(cluster.drive_health("p3-d0"), DriveHealth::Healthy);
    assert_ne!(cluster.drive_health("p3-d1"), DriveHealth::Healthy);
    assert_eq!(cluster.drive_health("p3-d2"), DriveHealth::Healthy);
    assert_eq!(cluster.drive_health("p3-d3"), DriveHealth::Healthy);
    assert_eq!(cluster.drive_health("p3-d4"), DriveHealth::Healthy);
    assert_ne!(cluster.drive_health("p3-d5"), DriveHealth::Healthy);
  }));
}
