//! Race compaction against concurrent updates to the source and destination.

use core::{
  future::{Future, poll_fn},
  pin::Pin,
  task::Poll,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{ClusterCfg, PoolCluster, PoolErr};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_type::Epoch;

use super::{HookMetaStore, make_pool};

async fn poll_until_paused(mut task: Pin<&mut impl Future>, store: &HookMetaStore) {
  poll_fn(|cx| {
    assert!(task.as_mut().poll(cx).is_pending(), "missed put pause");
    if store.pause_put.get().is_none() {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  })
  .await;
}

#[hio::test]
async fn ur7_03_overwrite_during_destination_shard_write() {
  let drives: Vec<_> = (0..6).map(|_| HookMetaStore::new()).collect();
  let cluster = PoolCluster::open(
    MemObjStore::new(),
    ClusterCfg::default(),
    vec![make_pool(&drives)],
  )
  .await
  .unwrap();
  let src = ObjKey::parse("ur7/source").unwrap();
  let dst = ObjKey::parse("ur7/output").unwrap();
  let old = vec![1; 32 * 1024];
  let new = vec![2; old.len()];
  let pinned = cluster
    .put_ec_packed_batch(&src, 1, &[(1, &old)], PutCond::if_absent())
    .await
    .unwrap();

  drives[0].pause_put.set(Some("/ur7/output/"));
  let mut compact =
    Box::pin(cluster.compact_packed_volume(&src, &dst, 2, &[1], PutCond::if_absent()));
  poll_until_paused(compact.as_mut(), &drives[0]).await;

  let latest = cluster
    .put_ec_packed_batch(&src, 3, &[(1, &new)], PutCond::overwrite())
    .await
    .unwrap();
  assert_eq!(cluster.get_ec_packed_needle(&src, 1).await.unwrap(), new);
  let before = cluster.storage_stats();
  assert!(matches!(
    compact.await,
    Err(PoolErr::VersionConflict { expected, actual })
      if expected == pinned.version && actual == latest.version
  ));
  assert_eq!(cluster.head_ec(&src).await.unwrap().version, latest.version);
  assert_eq!(cluster.get_ec_packed_needle(&src, 1).await.unwrap(), new);
  assert!(matches!(cluster.head(&dst).await, Err(ObjErr::NotFound)));
  let after = cluster.storage_stats();
  assert_eq!(after.pack_total_bytes, before.pack_total_bytes);
  assert_eq!(after.pack_live_bytes, before.pack_live_bytes);
}

#[hio::test]
async fn ur7_03_overwrite_during_source_cas_preserves_both_successors() {
  let one: &[u64] = &[1];
  for (live, race_cleanup) in [(one, false), (one, true), (&[][..], false)] {
    let meta = HookMetaStore::new();
    let drives: Vec<_> = (0..6).map(|_| MemObjStore::new()).collect();
    let cluster = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(&drives)],
    )
    .await
    .unwrap();
    // Separate nodes share durable state but have independent per-key locks.
    let peer = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(&drives)],
    )
    .await
    .unwrap();
    let src = ObjKey::parse("ur7/source").unwrap();
    let dst = ObjKey::parse("ur7/output").unwrap();
    let pinned = cluster
      .put_ec_packed_batch(&src, 1, &[(1, b"old"), (2, b"dead")], PutCond::if_absent())
      .await
      .unwrap();
    cluster.record_pack_stat_delta(0, -4);
    meta.pause_put.set(Some("sys/pool/obj/ur7/source"));
    let mut compact =
      Box::pin(cluster.compact_packed_volume(&src, &dst, 2, live, PutCond::if_absent()));
    poll_until_paused(compact.as_mut(), &meta).await;
    let before = cluster.storage_stats();

    let latest = peer
      .put_ec_packed_batch(&src, 3, &[(1, b"new")], PutCond::overwrite())
      .await
      .unwrap();
    if !live.is_empty() {
      let output = peer.head_ec(&dst).await.unwrap();
      if race_cleanup {
        // Let cleanup read our output, then replace it just before its tombstone CAS.
        meta.pause_put.set(Some("sys/pool/obj/ur7/output"));
        poll_until_paused(compact.as_mut(), &meta).await;
      }
      peer
        .put_ec_packed_batch(
          &dst,
          4,
          &[(1, b"other")],
          PutCond::if_version(output.version),
        )
        .await
        .unwrap();
    }
    assert!(matches!(
      compact.await,
      Err(PoolErr::VersionConflict { expected, actual })
        if expected == pinned.version && actual == latest.version
    ));
    assert_eq!(cluster.get_ec_packed_needle(&src, 1).await.unwrap(), b"new");
    if live.is_empty() {
      assert!(matches!(cluster.head(&dst).await, Err(ObjErr::NotFound)));
    } else {
      assert_eq!(
        cluster.get_ec_packed_needle(&dst, 1).await.unwrap(),
        b"other"
      );
    }
    assert_eq!(
      cluster.storage_stats().pack_live_bytes,
      before.pack_live_bytes
    );
  }
}

#[hio::test]
async fn ur7_03_empty_compaction_checks_source_fence() {
  let drives: Vec<_> = (0..6).map(|_| MemObjStore::new()).collect();
  let cluster = PoolCluster::open(
    MemObjStore::new(),
    ClusterCfg::default(),
    vec![make_pool(&drives)],
  )
  .await
  .unwrap();
  let src = ObjKey::parse("ur7/source").unwrap();
  let dst = ObjKey::parse("ur7/output").unwrap();
  cluster
    .put_ec_packed_batch(&src, 1, &[(1, b"old")], PutCond::if_absent())
    .await
    .unwrap();
  cluster.fence_epoch_async("ur7", Epoch(2)).await.unwrap();
  let cond = PutCond::if_absent().with_fence("ur7", Epoch(1));
  assert!(matches!(
    cluster
      .compact_packed_volume(&src, &dst, 2, &[], cond)
      .await,
    Err(PoolErr::Obj(ObjErr::StaleEpoch { .. }))
  ));
  assert_eq!(cluster.get_ec_packed_needle(&src, 1).await.unwrap(), b"old");
  assert!(matches!(cluster.head(&dst).await, Err(ObjErr::NotFound)));
}

#[hio::test]
async fn ur7_03_source_tombstone_cleanup_failure_keeps_output() {
  let meta = HookMetaStore::new();
  let drives: Vec<_> = (0..6).map(|_| MemObjStore::new()).collect();
  let cluster = PoolCluster::open(
    meta.clone(),
    ClusterCfg::default(),
    vec![make_pool(&drives)],
  )
  .await
  .unwrap();
  let src = ObjKey::parse("ur7/source").unwrap();
  let dst = ObjKey::parse("ur7/output").unwrap();
  let payload = vec![1_u8; 32 * 1024];
  cluster
    .put_ec_packed_batch(&src, 1, &[(1, &payload)], PutCond::if_absent())
    .await
    .unwrap();
  cluster.fence_epoch_async("ur7", Epoch(1)).await.unwrap();
  let cond = PutCond::if_absent().with_fence("ur7", Epoch(1));
  // The source tombstone is durable before the GC intent is enqueued.
  meta.pause_put.set(Some("sys/pool/gc/"));
  let mut compact = Box::pin(cluster.compact_packed_volume(&src, &dst, 2, &[1], cond));
  poll_until_paused(compact.as_mut(), &meta).await;
  assert!(matches!(cluster.head(&src).await, Err(ObjErr::NotFound)));
  cluster.fence_epoch_async("ur7", Epoch(2)).await.unwrap();
  assert!(matches!(
    compact.await,
    Err(PoolErr::Obj(ObjErr::StaleEpoch { .. }))
  ));
  assert!(matches!(cluster.head(&src).await, Err(ObjErr::NotFound)));
  assert_eq!(
    cluster.get_ec_packed_needle(&dst, 1).await.unwrap(),
    payload
  );
}
