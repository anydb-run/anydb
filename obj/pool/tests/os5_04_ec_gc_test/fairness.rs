//! A retry-deferred intent must not monopolize a one-item sweep budget.

use std::time::{Duration, Instant};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{ClusterCfg, ExtentId, ExtentKeyCodec, GcPassStats, PoolCluster};
use anydb_spi_obj::{CodecKind, DeleteCond, ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_type::{PoolId, SetId};
use hio::Runtime;

use super::make_4_plus_2_pool;

#[test]
fn if223_pinned_intent_yields_then_rechecks_on_wrap() {
  Runtime::new().unwrap().block_on(Box::pin(async {
    let meta = MemObjStore::new();
    let drives: Vec<_> = (0..6).map(|_| MemObjStore::new()).collect();
    let immediate_pool = PoolCluster::open(
      meta.clone(),
      ClusterCfg {
        gc_grace: Duration::ZERO,
        ..ClusterCfg::default()
      },
      vec![make_4_plus_2_pool(&drives, 4096)],
    )
    .await
    .unwrap();
    let pool = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_4_plus_2_pool(&drives, 4096)],
    )
    .await
    .unwrap();
    let cond = PutCond::if_absent().with_codec(CodecKind::Raw);
    let pending = ObjKey::parse("if223/pending-first").unwrap();
    let data = vec![0x61; 24 * 1024];
    let version = immediate_pool
      .put_ec(&pending, &data, cond.clone())
      .await
      .unwrap()
      .version;
    assert!(immediate_pool.delete_ec(&pending).await.unwrap());
    let intent = ExtentKeyCodec::encode_gc_intent_key(
      true,
      ExtentId::new(PoolId(1), SetId(0), version, &pending),
    )
    .unwrap();
    meta.head(&intent).await.unwrap();
    let pin = pool.pin_extent(&pending, PoolId(1), SetId(0), version);

    let obsolete = ObjKey::parse("if223/obsolete-next").unwrap();
    pool.put_ec(&obsolete, &data, cond).await.unwrap();
    assert!(pool.delete_ec(&obsolete).await.unwrap());

    let t0 = Instant::now();
    let future = t0 + Duration::from_secs(86_400);
    // First pass on each obsolete intent records leader-local monotonic observation time.
    let g1 = pool.run_gc_pass_at(t0, 1).await.unwrap();
    assert_eq!(
      (g1.scanned, g1.deferred_grace, g1.deleted_shards),
      (1, 1, 0)
    );
    let g2 = pool.run_gc_pass_at(t0, 1).await.unwrap();
    assert_eq!(
      (g2.scanned, g2.deferred_grace, g2.deleted_shards),
      (1, 1, 0)
    );
    let retry = GcPassStats {
      scanned: 1,
      retry_later: 1,
      ..Default::default()
    };
    assert_eq!(pool.run_gc_pass_at(future, 1).await.unwrap(), retry);
    assert_eq!(
      pool.run_gc_pass_at(future, 0).await.unwrap(),
      GcPassStats::default()
    );
    let swept = pool.clone().run_gc_pass_at(future, 1).await.unwrap();
    assert_eq!(
      (swept.scanned, swept.reclaimed_intents, swept.deleted_shards),
      (1, 1, 6)
    );
    meta.head(&intent).await.unwrap();

    drop(pin);
    let unpinned = pool.run_gc_pass_at(future, 1).await.unwrap();
    assert_eq!(
      (
        unpinned.scanned,
        unpinned.reclaimed_intents,
        unpinned.deleted_shards
      ),
      (1, 1, 6)
    );
    assert!(matches!(meta.head(&intent).await, Err(ObjErr::NotFound)));
  }));
}

#[test]
fn if223_gc_wraps_when_a_peer_removed_the_suffix() {
  Runtime::new().unwrap().block_on(Box::pin(async {
    let meta = MemObjStore::new();
    let drives: Vec<_> = (0..6).map(|_| MemObjStore::new()).collect();
    let pool = PoolCluster::open(
      meta.clone(),
      ClusterCfg {
        gc_grace: Duration::ZERO,
        ..ClusterCfg::default()
      },
      vec![make_4_plus_2_pool(&drives, 4096)],
    )
    .await
    .unwrap();
    let cond = PutCond::if_absent().with_codec(CodecKind::Raw);
    let data = vec![0x61; 24 * 1024];
    let first = ObjKey::parse("if223/first").unwrap();
    let v1 = pool
      .put_ec(&first, &data, cond.clone())
      .await
      .unwrap()
      .version;
    assert!(pool.delete_ec(&first).await.unwrap());
    let pending =
      ExtentKeyCodec::encode_gc_intent_key(true, ExtentId::new(PoolId(1), SetId(0), v1, &first))
        .unwrap();
    let _pin = pool.pin_extent(&first, PoolId(1), SetId(0), v1);

    let last = ObjKey::parse("if223/last").unwrap();
    let v2 = pool.put_ec(&last, &data, cond).await.unwrap().version;
    assert!(pool.delete_ec(&last).await.unwrap());
    let suffix =
      ExtentKeyCodec::encode_gc_intent_key(true, ExtentId::new(PoolId(1), SetId(0), v2, &last))
        .unwrap();
    assert!(v1 < v2);

    let now = Instant::now();
    let retry = GcPassStats {
      scanned: 1,
      retry_later: 1,
      ..Default::default()
    };
    assert_eq!(pool.run_gc_pass_at(now, 1).await.unwrap(), retry);
    assert!(meta.delete(&suffix, DeleteCond::any()).await.unwrap());
    assert_eq!(pool.run_gc_pass_at(now, 1).await.unwrap(), retry);
    meta.head(&pending).await.unwrap();
  }));
}
