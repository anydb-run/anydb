//! Verifies O(1) dual-view logical-vs-physical, pack survival, and dedup storage telemetry (`S11`).

use anydb_mock_obj::MemObjStore;
use anydb_obj_ec::EcProfile;
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, PackAccumulator, PoolCfg, PoolCluster, PoolStorageStats,
};
use anydb_spi_obj::{CodecKind, ListPageReq, ObjKey, ObjStore, PutCond};
use anydb_spi_type::{PoolId, SetId};
use hio::Runtime;

async fn sum_drive_shard_bytes(drives: &[MemObjStore], key_substr: &str) -> u64 {
  let mut total = 0_u64;
  for d in drives {
    let page = d.list_page(&ListPageReq::prefix("", 1024)).await.unwrap();
    for item in page.item_li {
      if item.key.as_str().contains(key_substr) {
        total = total.saturating_add(d.get(&item.key).await.unwrap().data.len() as u64);
      }
    }
  }
  total
}

fn make_4plus2_cluster() -> (PoolCluster<MemObjStore, MemObjStore>, Vec<MemObjStore>) {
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
  cluster.commit_expand(ticket).unwrap();
  (cluster, drives)
}

#[test]
fn s11_incremental_storage_stats_match_physical_ec_shards_pack_and_dedup_views() {
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    let (cluster, drives) = make_4plus2_cluster();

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

    // 5. Pack accumulation + logical unlink + compaction updates pack_survival_ratio cleanly.
    let p1 = ObjKey::parse("s11/pack-1").unwrap();
    let p2 = ObjKey::parse("s11/pack-2").unwrap();
    let mut acc = PackAccumulator::new(1, 2 * 1024 * 1024);
    assert!(!acc.push(101, &vec![1_u8; 20_000]).unwrap());
    assert!(!acc.push(102, &vec![2_u8; 20_000]).unwrap());
    let m1 = acc
      .seal_into_pool(&cluster, &p1, 2, PutCond::if_absent())
      .await
      .unwrap()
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
  });
}
