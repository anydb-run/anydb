//! Acceptance tests for OS5_04: persistent `sys/pool/gc/` EC shard reclamation across
//! overwrites, deletes, pack compaction, CAS failure orphans, and offline-drive retries.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anydb_mock_obj::MemObjStore;
use anydb_obj_ec::EcProfile;
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, MIN_PACKED_ITEM_BYTES, PoolCfg, PoolCluster, PoolErr,
};
use anydb_spi_obj::{CodecKind, ListPageReq, ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_type::{PoolId, SetId};
use hio::{Runtime, join, spawn_local, time::sleep, yield_now};

fn now_ms_plus(delta_ms: u64) -> u64 {
  let base = match SystemTime::now().duration_since(UNIX_EPOCH) {
    Ok(d) => u64::try_from(d.as_millis()).unwrap_or(u64::MAX),
    Err(_) => 0,
  };
  base.saturating_add(delta_ms)
}

fn make_4_plus_2_pool(drives: &[MemObjStore], stripe_byte: u32) -> PoolCfg<MemObjStore> {
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, d)| DriveSpec::new(format!("gc-d{i}"), d.clone()))
    .collect();
  PoolCfg::new(
    PoolId(1),
    EcProfile::new(4, 2, stripe_byte).unwrap(),
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  )
}

async fn count_drive_shards_for_key(drive: &MemObjStore, key_fragment: &str) -> usize {
  let page = drive
    .list_page(&ListPageReq::prefix("", 1024))
    .await
    .unwrap();
  page
    .item_li
    .iter()
    .filter(|m| m.key.as_str().contains(key_fragment))
    .count()
}

#[test]
fn os5_04_gc_reclaims_overwrite_delete_and_compacted_pack_shards_across_4_plus_2() {
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    let meta = MemObjStore::new();
    let drives: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let cfg = ClusterCfg {
      gc_grace: Duration::from_millis(30),
      ..ClusterCfg::default()
    };
    let cluster = PoolCluster::open(meta.clone(), cfg, vec![make_4_plus_2_pool(&drives, 4096)])
      .await
      .unwrap();

    // Surviving control object that must remain untouched across all GC passes.
    let live_key = ObjKey::parse("os5_04/live").unwrap();
    let live_data = vec![0x7C_u8; 24 * 1024];
    cluster
      .put_ec(
        &live_key,
        &live_data,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();

    // 1. Write V1, overwrite with V2, then delete V2.
    let doomed_key = ObjKey::parse("os5_04/doomed").unwrap();
    let v1_data = vec![0x11_u8; 20 * 1024];
    let v2_data = vec![0x22_u8; 20 * 1024];
    cluster
      .put_ec(
        &doomed_key,
        &v1_data,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();
    cluster
      .put_ec(
        &doomed_key,
        &v2_data,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();
    assert!(cluster.delete_ec(&doomed_key).await.unwrap());

    // 2. Seal old pack volume, compact live subset into new pack volume (deleting old pack).
    let old_pack_key = ObjKey::parse("os5_04/pack_old").unwrap();
    let new_pack_key = ObjKey::parse("os5_04/pack_new").unwrap();
    let needle_1 = vec![0xA1_u8; MIN_PACKED_ITEM_BYTES];
    let needle_2 = vec![0xB2_u8; MIN_PACKED_ITEM_BYTES];
    cluster
      .put_ec_packed_batch(
        &old_pack_key,
        1,
        &[(10, &needle_1), (20, &needle_2)],
        PutCond::if_absent(),
      )
      .await
      .unwrap();
    let compacted = cluster
      .compact_packed_volume(&old_pack_key, &new_pack_key, 2, &[20], PutCond::if_absent())
      .await
      .unwrap();
    assert!(compacted.is_some());

    // Before grace period elapses, shards must remain protected.
    let early = cluster.run_gc_pass(64).await.unwrap();
    assert_eq!(early.reclaimed_intents, 0);
    assert!(early.deferred_grace >= 1);
    for drv in &drives {
      assert_eq!(count_drive_shards_for_key(drv, "os5_04/doomed").await, 2);
      assert_eq!(count_drive_shards_for_key(drv, "os5_04/pack_old").await, 1);
    }

    // Advance past grace window and execute `run_gc_pass`.
    sleep(Duration::from_millis(120)).await;
    let swept = cluster.run_gc_pass(64).await.unwrap();
    assert_eq!(swept.reclaimed_intents, 3);
    assert_eq!(swept.deleted_shards, 18);
    assert_eq!(swept.retry_later, 0);

    // All 6 drives must hold zero shards for V1, V2, and compacted old pack.
    for drv in &drives {
      assert_eq!(count_drive_shards_for_key(drv, "os5_04/doomed").await, 0);
      assert_eq!(count_drive_shards_for_key(drv, "os5_04/pack_old").await, 0);
      assert_eq!(count_drive_shards_for_key(drv, "os5_04/live").await, 1);
      assert_eq!(count_drive_shards_for_key(drv, "os5_04/pack_new").await, 1);
    }

    // `sys/pool/gc/` queue must be completely empty.
    let gc_left = meta
      .list_page(&ListPageReq::prefix("sys/pool/gc/", 64))
      .await
      .unwrap();
    assert!(gc_left.item_li.is_empty());

    // Surviving objects remain 100% readable.
    assert_eq!(cluster.get_ec(&live_key).await.unwrap(), live_data);
    assert_eq!(
      cluster
        .get_ec_packed_needle(&new_pack_key, 20)
        .await
        .unwrap(),
      needle_2
    );
  });
}

#[test]
fn os5_04_gc_reclaims_cas_conflict_orphans_and_retries_offline_drive() {
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    // Concurrent IfAbsent writers both pass preflight, write shards, and race catalog CAS:
    // winner commits live entry; loser fails AlreadyExists and records immediate GC orphan intent.
    #[derive(Clone)]
    struct YieldFirstPutDrive {
      inner: MemObjStore,
    }

    impl ObjStore for YieldFirstPutDrive {
      async fn put(
        &self,
        key: &ObjKey,
        data: &[u8],
        cond: PutCond,
      ) -> anydb_spi_obj::ObjResult<anydb_spi_obj::ObjMeta> {
        yield_now().await;
        self.inner.put(key, data, cond).await
      }

      async fn get(&self, key: &ObjKey) -> anydb_spi_obj::ObjResult<anydb_spi_obj::ObjData> {
        self.inner.get(key).await
      }

      async fn range_read(
        &self,
        key: &ObjKey,
        range: anydb_spi_obj::RangeSpec,
      ) -> anydb_spi_obj::ObjResult<Vec<u8>> {
        self.inner.range_read(key, range).await
      }

      async fn head(&self, key: &ObjKey) -> anydb_spi_obj::ObjResult<anydb_spi_obj::ObjMeta> {
        self.inner.head(key).await
      }

      async fn delete(&self, key: &ObjKey) -> anydb_spi_obj::ObjResult<bool> {
        self.inner.delete(key).await
      }

      async fn delete_if_version(
        &self,
        key: &ObjKey,
        expected_version: u64,
      ) -> anydb_spi_obj::ObjResult<bool> {
        self.inner.delete_if_version(key, expected_version).await
      }

      async fn list_page(
        &self,
        req: &ListPageReq,
      ) -> anydb_spi_obj::ObjResult<anydb_spi_obj::ListPage> {
        self.inner.list_page(req).await
      }

      async fn fence_epoch(
        &self,
        scope: &str,
        epoch: anydb_spi_type::Epoch,
      ) -> anydb_spi_obj::ObjResult<anydb_spi_type::Epoch> {
        self.inner.fence_epoch(scope, epoch).await
      }
    }

    let meta = MemObjStore::new();
    let drives: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let race_drives: Vec<YieldFirstPutDrive> = drives
      .iter()
      .map(|d| YieldFirstPutDrive { inner: d.clone() })
      .collect();
    let drive_li = race_drives
      .iter()
      .enumerate()
      .map(|(i, d)| DriveSpec::new(format!("gc-d{i}"), d.clone()))
      .collect();
    let cfg = PoolCfg::new(
      PoolId(1),
      EcProfile::new(4, 2, 4096).unwrap(),
      1,
      vec![ErasureSetCfg {
        set_id: SetId(0),
        drive_li,
      }],
    );
    let cluster = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg])
      .await
      .unwrap();

    let key = ObjKey::parse("os5_04/cas-orphan").unwrap();
    let data_a = vec![0x33_u8; 20 * 1024];
    let data_b = vec![0x44_u8; 20 * 1024];
    let ca = cluster.clone();
    let cb = cluster.clone();
    let ka = key.clone();
    let kb = key.clone();
    let ta = {
      let data_a = data_a.clone();
      spawn_local(async move {
        ca.put_ec(
          &ka,
          &data_a,
          PutCond::if_absent().with_codec(CodecKind::Raw),
        )
        .await
      })
    };
    let tb = {
      let data_b = data_b.clone();
      spawn_local(async move {
        cb.put_ec(
          &kb,
          &data_b,
          PutCond::if_absent().with_codec(CodecKind::Raw),
        )
        .await
      })
    };
    let (ra, rb) = join(ta, tb).await;
    let orig_data = match (ra.unwrap(), rb.unwrap()) {
      (Ok(_), Err(PoolErr::Obj(ObjErr::AlreadyExists))) => data_a,
      (Err(PoolErr::Obj(ObjErr::AlreadyExists)), Ok(_)) => data_b,
      other => panic!("expected one winner and one AlreadyExists loser, got {other:?}"),
    };

    // Each drive now holds 2 shard copies (original live + failed CAS orphan).
    for drv in &drives {
      assert_eq!(
        count_drive_shards_for_key(drv, "os5_04/cas-orphan").await,
        2
      );
    }

    // Never-published CAS orphans have `not_before_ms = 0` and reclaim immediately.
    let cas_gc = cluster.run_gc_pass(64).await.unwrap();
    assert_eq!(cas_gc.reclaimed_intents, 1);
    assert_eq!(cas_gc.deleted_shards, 6);
    for drv in &drives {
      assert_eq!(
        count_drive_shards_for_key(drv, "os5_04/cas-orphan").await,
        1
      );
    }
    assert_eq!(cluster.get_ec(&key).await.unwrap(), orig_data);

    // Delete live object while drive 5 is offline -> online drives clean up, intent stays for retry.
    assert!(cluster.delete_ec(&key).await.unwrap());
    assert!(cluster.set_drive_online("gc-d5", false));

    let future_ms = now_ms_plus(60_000);
    let degraded = cluster.run_gc_pass_at(future_ms, 64).await.unwrap();
    assert_eq!(degraded.reclaimed_intents, 0);
    assert_eq!(degraded.retry_later, 1);
    assert_eq!(degraded.deleted_shards, 5);
    for drv in &drives[..5] {
      assert_eq!(
        count_drive_shards_for_key(drv, "os5_04/cas-orphan").await,
        0
      );
    }
    assert_eq!(
      count_drive_shards_for_key(&drives[5], "os5_04/cas-orphan").await,
      1
    );

    // Once drive 5 returns online, a follow-up GC sweep finishes cleanup and empties `sys/pool/gc/`.
    assert!(cluster.set_drive_online("gc-d5", true));
    let finished = cluster.run_gc_pass_at(future_ms, 64).await.unwrap();
    assert_eq!(finished.reclaimed_intents, 1);
    assert_eq!(finished.deleted_shards, 1);
    assert_eq!(finished.retry_later, 0);
    assert_eq!(
      count_drive_shards_for_key(&drives[5], "os5_04/cas-orphan").await,
      0
    );
    let gc_left = meta
      .list_page(&ListPageReq::prefix("sys/pool/gc/", 64))
      .await
      .unwrap();
    assert!(gc_left.item_li.is_empty());
  });
}
