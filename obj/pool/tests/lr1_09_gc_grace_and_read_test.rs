//! LR1_09 acceptance tests: leader-local monotonic GC grace, cross-instance peer isolation,
//! heal-plan identity fields, orphan shard registration, and long stream read revalidation.

use std::{
  cell::Cell,
  error::Error as StdError,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DEFAULT_HOT_CHUNK_BYTE, DriveSpec, ErasureSetCfg, ExtentKeyCodec, PoolCfg,
  PoolCluster,
};
use anydb_spi_obj::{
  CodecKind, ListPageReq, ObjErr, ObjKey, ObjStore, ObjStreamStore, PutCond, RangeSpec,
  StreamGetReq,
};
use anydb_spi_type::{PoolId, SetId};
use ec_stripe::EcProfile;
use hio::{Runtime, time::sleep};
use ihash::hash64;

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

fn k(raw: &str) -> ObjKey {
  ObjKey::parse(raw).expect("valid key")
}

fn drives6() -> Vec<MemObjStore> {
  (0..6).map(|_| MemObjStore::new()).collect()
}

fn make_4p2_pool(drives: &[MemObjStore]) -> PoolCfg<MemObjStore> {
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, d)| DriveSpec::new(format!("lr1-09-d{i}"), d.clone()))
    .collect();
  PoolCfg::new(
    PoolId(7),
    EcProfile::new(4, 2, 4096).expect("valid profile"),
    1,
    vec![ErasureSetCfg {
      set_id: SetId(3),
      drive_li,
    }],
  )
}

async fn open_peer(
  meta: &MemObjStore,
  drives: &[MemObjStore],
  gc_grace: Duration,
) -> TestResult<PoolCluster<MemObjStore, MemObjStore>> {
  let cfg = ClusterCfg {
    gc_grace,
    ..ClusterCfg::default()
  };
  Ok(PoolCluster::open(meta.clone(), cfg, vec![make_4p2_pool(drives)]).await?)
}

async fn count_drive_shards(drive: &MemObjStore, frag: &str) -> TestResult<usize> {
  let target_hash = hash64(frag.as_bytes());
  let page = drive.list_page(&ListPageReq::prefix("", 1024)).await?;
  Ok(
    page
      .item_li
      .iter()
      .filter(|m| {
        ExtentKeyCodec::decode_shard_key(m.key.as_str())
          .is_some_and(|(ext, ..)| ext.obj_hash == target_hash)
      })
      .count(),
  )
}

async fn gc_intent_cnt(meta: &MemObjStore) -> TestResult<usize> {
  let page = meta
    .list_page(&ListPageReq::prefix("sys/pool/gc/", 128))
    .await?;
  Ok(page.item_li.len())
}

#[test]
fn lr1_09_monotonic_grace_peer_isolation_and_orphan_enqueue() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = MemObjStore::new();
    let drives = drives6();
    let grace = Duration::from_secs(30);
    let node_a = open_peer(&meta, &drives, grace).await?;
    let node_b = open_peer(&meta, &drives, grace).await?;
    let raw_absent = PutCond::if_absent().with_codec(CodecKind::Raw);
    let raw_over = PutCond::overwrite().with_codec(CodecKind::Raw);

    let key = k("lr1_09/grace");
    let v1 = vec![0x11_u8; 24 * 1024];
    let v2 = vec![0x22_u8; 24 * 1024];
    let m1 = node_a.put_ec(&key, &v1, raw_absent).await?;

    let plan = node_a
      .inspect_ec_heal_plan(&key)
      .await?
      .ok_or("missing heal plan")?;
    assert_eq!(plan.pool_id, PoolId(7));
    assert_eq!(plan.set_id, SetId(3));
    assert_eq!(plan.version, m1.version);

    // Hold a node-local pin on node A; node B (GC leader) cannot see it.
    let _peer_pin = node_a.pin_extent(&key, plan.pool_id, plan.set_id, plan.version);
    let m2 = node_a.put_ec(&key, &v2, raw_over).await?;
    assert!(
      !node_b
        .is_extent_live(&key, PoolId(7), SetId(3), m1.version)
        .await?
    );
    assert!(
      node_b
        .is_extent_live(&key, PoolId(7), SetId(3), m2.version)
        .await?
    );
    assert!(
      !node_b
        .is_extent_live(&key, PoolId(8), SetId(3), m2.version)
        .await?
    );
    assert!(
      !node_b
        .is_extent_live(&key, PoolId(7), SetId(4), m2.version)
        .await?
    );

    // Even when node B first observes the intent, its monotonic grace protects v1.
    let t0 = Instant::now();
    let first = node_b.run_gc_pass_at(t0, 64).await?;
    assert_eq!((first.deferred_grace, first.reclaimed_intents), (1, 0));
    let still_early = node_b
      .run_gc_pass_at(t0 + Duration::from_secs(29), 64)
      .await?;
    assert_eq!(
      (still_early.deferred_grace, still_early.reclaimed_intents),
      (1, 0)
    );
    // An earlier clock reading must never shorten the remaining grace window.
    let backwards = node_b
      .run_gc_pass_at(t0 - Duration::from_secs(5), 64)
      .await?;
    assert_eq!(
      (backwards.deferred_grace, backwards.reclaimed_intents),
      (1, 0)
    );
    for drv in &drives {
      assert_eq!(count_drive_shards(drv, "lr1_09/grace").await?, 2);
    }

    let reclaimed = node_b.run_gc_pass_at(t0 + grace, 64).await?;
    assert_eq!(
      (reclaimed.reclaimed_intents, reclaimed.deleted_shards),
      (1, 6)
    );
    assert_eq!(gc_intent_cnt(&meta).await?, 0);

    // Simulate a stale healer writing back a shard of deleted v1 and registering orphan GC.
    let stale_shard = plan.chunks[0].shard_key_li[0].clone();
    drives[0]
      .put(
        &stale_shard,
        b"orphan",
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await?;
    node_b
      .enqueue_orphan_shards(&key, plan.pool_id, plan.set_id, plan.version, 1)
      .await?;
    let t1 = t0 + Duration::from_secs(60);
    assert_eq!(node_b.run_gc_pass_at(t1, 64).await?.deferred_grace, 1);
    let cleaned = node_b.run_gc_pass_at(t1 + grace, 64).await?;
    assert_eq!((cleaned.reclaimed_intents, cleaned.deleted_shards), (1, 1));
    assert_eq!(gc_intent_cnt(&meta).await?, 0);
    for drv in &drives {
      assert_eq!(count_drive_shards(drv, "lr1_09/grace").await?, 1);
    }
    Ok(())
  }))
}

#[test]
fn lr1_09_deferred_intent_does_not_block_matured_peer_intent() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = MemObjStore::new();
    let drives = drives6();
    let grace = Duration::from_secs(30);
    let cluster = open_peer(&meta, &drives, grace).await?;
    let cond = PutCond::if_absent().with_codec(CodecKind::Raw);
    let data = vec![0x42_u8; 24 * 1024];
    let key_a = k("lr1_09/order-a");
    let key_b = k("lr1_09/order-b");
    cluster.put_ec(&key_a, &data, cond.clone()).await?;
    cluster.put_ec(&key_b, &data, cond).await?;

    let t0 = Instant::now();
    assert!(cluster.delete_ec(&key_b).await?);
    assert_eq!(cluster.run_gc_pass_at(t0, 64).await?.deferred_grace, 1);

    let t1 = t0 + Duration::from_secs(20);
    assert!(cluster.delete_ec(&key_a).await?);
    let mid = cluster.run_gc_pass_at(t1, 64).await?;
    assert_eq!((mid.deferred_grace, mid.reclaimed_intents), (2, 0));

    // At t0 + 30s, key_b has matured while key_a still has 20s left; key_b must be reclaimed.
    let partial = cluster.run_gc_pass_at(t0 + grace, 64).await?;
    assert_eq!(
      (
        partial.reclaimed_intents,
        partial.deferred_grace,
        partial.deleted_shards
      ),
      (1, 1, 6)
    );
    for drv in &drives {
      assert_eq!(count_drive_shards(drv, "lr1_09/order-b").await?, 0);
      assert_eq!(count_drive_shards(drv, "lr1_09/order-a").await?, 1);
    }

    let final_pass = cluster.run_gc_pass_at(t1 + grace, 64).await?;
    assert_eq!(
      (final_pass.reclaimed_intents, final_pass.deleted_shards),
      (1, 6)
    );
    assert_eq!(gc_intent_cnt(&meta).await?, 0);
    Ok(())
  }))
}

#[test]
fn lr1_09_long_stream_read_revalidates_full_and_range_reads() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = MemObjStore::new();
    let drives = drives6();
    let grace = Duration::from_millis(40);
    let cluster = open_peer(&meta, &drives, grace).await?;
    let key = k("lr1_09/long-read");
    let total = DEFAULT_HOT_CHUNK_BYTE * 2;
    let v1 = vec![0x5A_u8; total];
    let v2 = vec![0xA5_u8; total];
    cluster
      .put_ec(&key, &v1, PutCond::if_absent().with_codec(CodecKind::Raw))
      .await?;

    // Full multi-chunk stream read: overwrite during chunk 0 and wait past grace/2.
    let replaced = Rc::new(Cell::new(false));
    let mut full_req = StreamGetReq::new(key.clone());
    full_req.chunk_byte = DEFAULT_HOT_CHUNK_BYTE;
    let (c, k_ref, flag, v2_ref) = (
      cluster.clone(),
      key.clone(),
      Rc::clone(&replaced),
      v2.clone(),
    );
    let full_err = cluster
      .get_stream(full_req, move |_| {
        let (c, k_ref, flag, v2_ref) = (c.clone(), k_ref.clone(), Rc::clone(&flag), v2_ref.clone());
        async move {
          if !flag.replace(true) {
            c.put_ec(
              &k_ref,
              &v2_ref,
              PutCond::overwrite().with_codec(CodecKind::Raw),
            )
            .await
            .map_err(|e| ObjErr::Backend(e.to_string().into()))?;
            sleep(Duration::from_millis(35)).await;
          }
          Ok(())
        }
      })
      .await
      .expect_err("overwritten long full stream read must fail revalidation");
    assert!(matches!(full_err, ObjErr::NotFound), "got {full_err:?}");

    // Multi-window raw range stream read: delete during window 0 and wait past grace/2.
    let deleted = Rc::new(Cell::new(false));
    let mut range_req = StreamGetReq::new(key.clone());
    range_req.chunk_byte = DEFAULT_HOT_CHUNK_BYTE;
    range_req.range = Some(RangeSpec {
      off: 0,
      len: total as u32,
    });
    let (c, k_ref, flag) = (cluster.clone(), key.clone(), Rc::clone(&deleted));
    let range_err = cluster
      .get_stream(range_req, move |_| {
        let (c, k_ref, flag) = (c.clone(), k_ref.clone(), Rc::clone(&flag));
        async move {
          if !flag.replace(true) {
            c.delete_ec(&k_ref)
              .await
              .map_err(|e| ObjErr::Backend(e.to_string().into()))?;
            sleep(Duration::from_millis(35)).await;
          }
          Ok(())
        }
      })
      .await
      .expect_err("deleted long range stream read must fail revalidation");
    assert!(matches!(range_err, ObjErr::NotFound), "got {range_err:?}");
    Ok(())
  }))
}
