//! Verifies O(1) dual-view logical-vs-physical, pack survival, and dedup storage telemetry (`S11`).

use std::error::Error;

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, ExtentKeyCodec, PoolCfg, PoolCluster, PoolStorageStats,
};
use anydb_spi_obj::{CodecKind, DeleteCond, ListPageReq, ObjKey, ObjStore, PutCond};
use anydb_spi_type::{PoolId, SetId};
use ec_stripe::EcProfile;
use hio::Runtime;
use ihash::hash64;

async fn sum_drive_shard_bytes(drives: &[MemObjStore], key_substr: &str) -> u64 {
  let target_hash = hash64(key_substr.as_bytes());
  let mut total = 0_u64;
  for d in drives {
    let page = d.list_page(&ListPageReq::prefix("", 1024)).await.unwrap();
    for item in page.item_li {
      if ExtentKeyCodec::decode_shard_key(item.key.as_str())
        .is_some_and(|(ext, ..)| ext.obj_hash == target_hash)
      {
        total = total.saturating_add(d.get(&item.key).await.unwrap().data.len() as u64);
      }
    }
  }
  total
}

fn make_4plus2_pool_cfg(drives: &[MemObjStore]) -> Result<PoolCfg<MemObjStore>, Box<dyn Error>> {
  let specs: Vec<DriveSpec<MemObjStore>> = drives
    .iter()
    .enumerate()
    .map(|(idx, d)| DriveSpec {
      endpoint: format!("mem://d{idx}").into_boxed_str(),
      online: true,
      store: d.clone(),
    })
    .collect();
  Ok(PoolCfg::new(
    PoolId(1),
    EcProfile::new(4, 2, 4096)?,
    10,
    vec![ErasureSetCfg {
      set_id: SetId(1),
      drive_li: specs,
    }],
  ))
}

async fn make_4plus2_cluster() -> (PoolCluster<MemObjStore, MemObjStore>, Vec<MemObjStore>) {
  let meta = MemObjStore::new();
  let cluster = PoolCluster::with_meta_store(meta, ClusterCfg::default());
  let drives: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
  let specs: Vec<DriveSpec<MemObjStore>> = drives
    .iter()
    .enumerate()
    .map(|(idx, d)| DriveSpec {
      endpoint: format!("mem://d{idx}").into_boxed_str(),
      online: true,
      store: d.clone(),
    })
    .collect();
  let pool = PoolCfg::new(
    PoolId(1),
    EcProfile::new(4, 2, 4096).unwrap(),
    10,
    vec![ErasureSetCfg {
      set_id: SetId(1),
      drive_li: specs,
    }],
  );
  let ticket = cluster.preflight_expand(pool).unwrap();
  cluster.commit_expand_persisted(ticket).await.unwrap();
  (cluster, drives)
}

#[test]
fn s11_incremental_storage_stats_match_physical_ec_shards_pack_and_dedup_views() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let (cluster, drives) = make_4plus2_cluster().await;

    assert_eq!(cluster.storage_stats(), PoolStorageStats::default());
    assert_eq!(cluster.storage_stats().erasure_amplification(), 1.0);

    // 1. Raw 4096B write under 4+2 EC -> 6 shards * 1024B = 6144 physical shard bytes (1.50x).
    let k_raw = ObjKey::parse("s11/raw-a").unwrap();
    cluster
      .put_ec(
        &k_raw,
        &vec![0xAB; 4096],
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();
    let disk_raw_bytes = sum_drive_shard_bytes(&drives, "s11/raw-a").await;
    assert_eq!(disk_raw_bytes, 6144);
    let st1 = cluster.storage_stats();
    assert_eq!(st1.live_obj_cnt, 1);
    assert_eq!(st1.logical_bytes, 4096);
    assert_eq!(st1.stored_bytes, 4096);
    assert_eq!(st1.physical_shard_bytes, disk_raw_bytes);
    assert_eq!(st1.compression_ratio(), 1.0);
    assert_eq!(st1.erasure_amplification(), 1.5);
    assert_eq!(st1.overall_space_amplification(), 1.5);

    // 2. Compressible 65536B Lz4Fast write reduces stored_bytes strictly below logical_bytes.
    let k_comp = ObjKey::parse("s11/comp-b").unwrap();
    cluster
      .put_ec(
        &k_comp,
        &vec![b'Z'; 65536],
        PutCond::if_absent().with_codec(CodecKind::Lz4Fast),
      )
      .await
      .unwrap();
    let disk_comp_bytes = sum_drive_shard_bytes(&drives, "s11/comp-b").await;
    let st2 = cluster.storage_stats();
    assert_eq!(st2.live_obj_cnt, 2);
    assert_eq!(st2.logical_bytes, 4096 + 65536);
    assert!(st2.stored_bytes < st2.logical_bytes);
    assert!(st2.compression_ratio() < 0.2);
    assert_eq!(st2.physical_shard_bytes, disk_raw_bytes + disk_comp_bytes);

    // 3. Overwrite raw-a with 8192B must subtract old version's 4096 logical / 6144 physical.
    cluster
      .put_ec(
        &k_raw,
        &vec![0xCD; 8192],
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();
    let st3 = cluster.storage_stats();
    assert_eq!(st3.live_obj_cnt, 2);
    assert_eq!(st3.logical_bytes, 8192 + 65536);
    assert_eq!(st3.physical_shard_bytes, 12288 + disk_comp_bytes);

    // 4. Deleting comp-b removes only comp-b's counters, leaving raw-a exact.
    assert!(cluster.delete_ec(&k_comp).await.unwrap());
    let st4 = cluster.storage_stats();
    assert_eq!(st4.live_obj_cnt, 1);
    assert_eq!(st4.logical_bytes, 8192);
    assert_eq!(st4.stored_bytes, 8192);
    assert_eq!(st4.physical_shard_bytes, 12288);

    // 5. Pack batch + logical unlink + compaction updates pack_survival_ratio cleanly.
    let p1 = ObjKey::parse("s11/pack-1").unwrap();
    let p2 = ObjKey::parse("s11/pack-2").unwrap();
    let n1 = vec![1_u8; 20_000];
    let n2 = vec![2_u8; 20_000];
    let m1 = cluster
      .put_ec_packed_batch(&p1, 1, &[(101, &n1), (102, &n2)], PutCond::if_absent())
      .await
      .unwrap();
    let st5 = cluster.storage_stats();
    assert_eq!(st5.pack_total_bytes, m1.size_byte);
    assert_eq!(st5.pack_live_bytes, 40_000);
    assert!(st5.pack_survival_ratio() > 0.95);

    cluster.record_pack_stat_delta(0, -20_000);
    assert!(cluster.storage_stats().pack_survival_ratio() < 0.5);

    let m2 = cluster
      .compact_packed_volume(&p1, &p2, 3, &[101], PutCond::if_absent())
      .await
      .unwrap()
      .unwrap();
    let st6 = cluster.storage_stats();
    assert_eq!(st6.pack_total_bytes, m2.size_byte);
    assert_eq!(st6.pack_live_bytes, 20_000);
    assert!(st6.pack_survival_ratio() > 0.95);

    // 6. Blob dedup refcount accounting computes 3.0x savings accurately.
    cluster.record_blob_ref_delta(10_000, 10_000);
    assert_eq!(cluster.storage_stats().blob_dedup_ratio(), 1.0);
    cluster.record_blob_ref_delta(20_000, 0);
    let st7 = cluster.storage_stats();
    assert_eq!(st7.dedup_logical_bytes, 30_000);
    assert_eq!(st7.dedup_unique_bytes, 10_000);
    assert_eq!(st7.blob_dedup_ratio(), 3.0);
  }));
}

#[test]
fn s11_delete_empty_pack_preserves_other_volume_dead_bytes() -> Result<(), Box<dyn Error>> {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let meta = MemObjStore::new();
    let drives: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let cluster = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_4plus2_pool_cfg(&drives)?],
    )
    .await?;

    let p1 = ObjKey::parse("s11/multi/empty-p1")?;
    let p2 = ObjKey::parse("s11/multi/active-p2")?;
    let p2_compacted = ObjKey::parse("s11/multi/compacted-p2")?;
    let p3 = ObjKey::parse("s11/multi/probe-p3")?;

    let b1 = [0x11_u8; 600];
    let b2_dead = [0x22_u8; 200];
    let b2_live = [0x33_u8; 200];
    cluster
      .put_ec_packed_batch(&p1, 1, &[(1, &b1)], PutCond::if_absent())
      .await?;
    cluster
      .put_ec_packed_batch(
        &p2,
        2,
        &[(2, &b2_dead), (3, &b2_live)],
        PutCond::if_absent(),
      )
      .await?;
    assert_eq!(cluster.storage_stats().pack_live_bytes, 1000);

    // P1 is 100% dead (600B); P2 is 50% dead (200B dead, 200B live).
    cluster.record_pack_stat_delta(0, -600);
    cluster.record_pack_stat_delta(0, -200);
    assert_eq!(cluster.storage_stats().pack_live_bytes, 200);

    // Deleting empty P1 must subtract P1's 600B dead atomically before clamping to P2's 400B raw needles,
    // leaving pack_dead_reported_bytes == 200 and pack_live_bytes == 200.
    assert!(
      cluster
        .delete_empty_pack(&p1, DeleteCond::default())
        .await?
    );
    assert_eq!(cluster.storage_stats().pack_live_bytes, 200);
    drop(cluster);

    let reopened = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_4plus2_pool_cfg(&drives)?],
    )
    .await?;
    assert_eq!(reopened.storage_stats().pack_live_bytes, 200);

    // Compacting P2 (400B -> 200B live) must absorb P2's preserved 200B dead bytes cleanly down to 0.
    let compacted = reopened
      .compact_packed_volume(&p2, &p2_compacted, 3, &[3], PutCond::if_absent())
      .await?;
    assert!(compacted.is_some());
    assert_eq!(reopened.storage_stats().pack_live_bytes, 200);
    assert!(reopened.delete_ec(&p2_compacted).await?);
    assert_eq!(reopened.storage_stats().pack_live_bytes, 0);

    reopened
      .put_ec_packed_batch(&p3, 4, &[(4, &[0x44_u8; 100])], PutCond::if_absent())
      .await?;
    assert_eq!(reopened.storage_stats().pack_live_bytes, 100);
    Ok(())
  }))
}

#[test]
fn s11_compact_packed_volume_preserves_other_volume_dead_bytes() -> Result<(), Box<dyn Error>> {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let meta = MemObjStore::new();
    let drives: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let cluster = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_4plus2_pool_cfg(&drives)?],
    )
    .await?;

    let p1 = ObjKey::parse("s11/compact/p1")?;
    let p2 = ObjKey::parse("s11/compact/p2")?;
    let p3 = ObjKey::parse("s11/compact/p3")?;
    let p3_empty = ObjKey::parse("s11/compact/p3-empty")?;
    let p4 = ObjKey::parse("s11/compact/p4")?;

    let b1_dead = [0xA1_u8; 500];
    let b1_live = [0xA2_u8; 100];
    let b2_dead = [0xB1_u8; 200];
    let b2_live = [0xB2_u8; 200];

    cluster
      .put_ec_packed_batch(
        &p1,
        1,
        &[(101, &b1_dead), (102, &b1_live)],
        PutCond::if_absent(),
      )
      .await?;
    cluster
      .put_ec_packed_batch(
        &p2,
        2,
        &[(201, &b2_dead), (202, &b2_live)],
        PutCond::if_absent(),
      )
      .await?;
    assert_eq!(cluster.storage_stats().pack_live_bytes, 1000);

    // P1: 600B raw (500B dead, 100B live); P2: 400B raw (200B dead, 200B live) -> 300B live.
    cluster.record_pack_stat_delta(0, -500);
    cluster.record_pack_stat_delta(0, -200);
    assert_eq!(cluster.storage_stats().pack_live_bytes, 300);

    // Compacting P1 -> P3 (100B live) must subtract P1's 500B dead before clamping, keeping P2's 200B dead.
    let sealed_p3 = cluster
      .compact_packed_volume(&p1, &p3, 3, &[102], PutCond::if_absent())
      .await?;
    assert!(sealed_p3.is_some());
    assert_eq!(cluster.storage_stats().pack_live_bytes, 300);
    drop(cluster);

    let reopened = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_4plus2_pool_cfg(&drives)?],
    )
    .await?;
    assert_eq!(reopened.storage_stats().pack_live_bytes, 300);

    // Unlink P3's remaining 100B needle and compact P3 with an empty live set; P2's 200B dead/live stay intact.
    reopened.record_pack_stat_delta(0, -100);
    assert_eq!(reopened.storage_stats().pack_live_bytes, 200);
    let empty_res = reopened
      .compact_packed_volume(&p3, &p3_empty, 4, &[], PutCond::if_absent())
      .await?;
    assert!(empty_res.is_none());
    assert_eq!(reopened.storage_stats().pack_live_bytes, 200);
    drop(reopened);

    let reopened2 = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_4plus2_pool_cfg(&drives)?],
    )
    .await?;
    assert_eq!(reopened2.storage_stats().pack_live_bytes, 200);

    let sealed_p4 = reopened2
      .compact_packed_volume(&p2, &p4, 5, &[202], PutCond::if_absent())
      .await?;
    assert!(sealed_p4.is_some());
    assert_eq!(reopened2.storage_stats().pack_live_bytes, 200);
    Ok(())
  }))
}
