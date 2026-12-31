use core::cell::Cell;
use std::{rc::Rc, time::Duration};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{TopoView, single_endpoint_set};
use anydb_kv_rpc::KvRpcClient;
use anydb_mock_kv::conformance::{
  verify_cdc_source_with_writes, verify_kv_scan_into_reuse, verify_kv_store,
};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_kv::{
  CdcCursor, CdcSource, KeyRange, KvBatch, KvErr, KvStore, KvTxn, ScanStatus, ScanStop, ShardFence,
  WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask};
use anydb_srv::server::kv_adapter::{NodeKvBackend, NodeLocalKv, RemoteKvStore};
use hio::{PlatPlatform, spawn_local, time::sleep};
use hio_exec::{Executor, try_now_ms};
use hio_trait::{DriverCfg, Platform};

use super::support::{RemoteCluster, SimClockPlatDriver, all_fences, loopback};

#[hio::test]
async fn if17_if107_mock_kv_conformance_and_remote_crud() {
  let cluster = RemoteCluster::start("conf").await;
  let backend = cluster
    .new_remote_backend(NodeId(1), Duration::from_secs(3))
    .await;

  verify_kv_store(&backend).await.unwrap();
  verify_kv_scan_into_reuse(&backend).await.unwrap();
  verify_cdc_source_with_writes(&backend).await.unwrap();

  let fences = [backend.shard_fence(b"iso:k").unwrap()];
  let put_iso = |val: &[u8]| WriteItem {
    key: b"iso:k".to_vec(),
    op: WriteOp::Put(val.to_vec()),
    cond: WriteCond::None,
  };
  backend
    .write_batch(&fences, &[put_iso(b"init")], None)
    .await
    .unwrap();

  let mut tx_a = backend.begin(None).await.unwrap();
  assert_eq!(
    tx_a.get(b"iso:k", None).await.unwrap(),
    Some(b"init".to_vec())
  );
  let mut tx_b = backend.begin(None).await.unwrap();
  tx_b.put(b"iso:k".to_vec(), b"b20".to_vec()).unwrap();
  tx_b.commit(&fences, None).await.unwrap();

  tx_a.put(b"iso:k".to_vec(), b"a30".to_vec()).unwrap();
  assert_eq!(
    tx_a.commit(&fences, None).await.unwrap_err(),
    KvErr::Conflict
  );
  assert_eq!(
    backend.get(b"iso:k", None, None).await.unwrap(),
    Some(b"b20".to_vec())
  );

  let mut tx_cond = backend.begin(None).await.unwrap();
  tx_cond
    .put_cond(b"iso:k".to_vec(), b"x1".to_vec(), WriteCond::IfAbsent)
    .unwrap();
  tx_cond.put(b"iso:k".to_vec(), b"x2".to_vec()).unwrap();
  assert_eq!(
    tx_cond.commit(&fences, None).await.unwrap_err(),
    KvErr::AlreadyExists
  );

  let mut tx_bad_merge = backend.begin(None).await.unwrap();
  tx_bad_merge
    .put_cond(b"iso:k".to_vec(), b"y1".to_vec(), WriteCond::IfAbsent)
    .unwrap();
  assert_eq!(
    tx_bad_merge.delete_cond(b"iso:k".to_vec(), WriteCond::IfPresent),
    Err(KvErr::Conflict)
  );
  tx_bad_merge.rollback().await.unwrap();
}

#[test]
fn if17_monotonic_deadline_clock_isolation_and_remaining_budget() {
  let (plat, _wake) = <PlatPlatform as Platform>::new_driver(&DriverCfg::new()).unwrap();
  let sim = Rc::new(SimClockPlatDriver::new(Rc::clone(&plat), 100));
  let exec = Executor::with_driver_clock(Rc::clone(&sim));
  exec.block_on(Box::pin(async move {
    assert_eq!(try_now_ms(), Ok(100));
    let mut topo = TopoView::default();
    topo
      .join_member(
        NodeId(2),
        1,
        single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL).unwrap(),
        NodeRoleMask::DATA,
        DeadlineMs(1),
      )
      .unwrap();
    topo
      .activate_member(NodeId(2), 1, NodeRoleMask::DATA, DeadlineMs(2))
      .unwrap();
    let router = ClusterRouter::new(NodeId(1), 4, topo).unwrap();
    let rpc = Rc::new(KvRpcClient::new(
      router,
      NodeLocalKv::default(),
      Duration::from_secs(2),
      1,
    ));
    let remote = RemoteKvStore::new(rpc).unwrap();
    let backend = NodeKvBackend::remote(remote);

    let deadline = DeadlineMs::new(120);
    sleep(Duration::from_millis(15)).await;
    assert_eq!(try_now_ms(), Ok(115));
    assert!(deadline.0.saturating_sub(try_now_ms().unwrap()) <= 5);
    let err_115 = backend.get(b"k", None, Some(deadline)).await.unwrap_err();
    assert!(!matches!(err_115, KvErr::LockTimeout));

    sleep(Duration::from_millis(5)).await;
    assert_eq!(try_now_ms(), Ok(120));
    assert_eq!(
      backend.get(b"k", None, Some(deadline)).await.unwrap_err(),
      KvErr::LockTimeout
    );
    let Err(err_begin) = backend.begin(Some(deadline)).await else {
      panic!("expected LockTimeout from expired begin");
    };
    assert_eq!(err_begin, KvErr::LockTimeout);
    assert_eq!(
      backend
        .poll_cdc(CdcCursor::default(), 8, Some(deadline))
        .await
        .unwrap_err(),
      KvErr::LockTimeout
    );
  }));
}

#[hio::test]
async fn if107_paged_logical_scan_get_versioned_and_delete_range() {
  let cluster = RemoteCluster::start("if107").await;
  let backend = cluster
    .new_remote_backend(NodeId(1), Duration::from_secs(5))
    .await;
  let fences = all_fences(&backend);

  let put_item = |k: &[u8], v: &[u8]| WriteItem {
    key: k.to_vec(),
    op: WriteOp::Put(v.to_vec()),
    cond: WriteCond::None,
  };
  let ts1 = backend
    .write_batch(
      &fences,
      &[
        put_item(b"r:1", b"v1"),
        put_item(b"r:2", b"v2"),
        put_item(b"r:3", b"v3"),
        put_item(b"r:4", b"v4"),
      ],
      None,
    )
    .await
    .unwrap();
  let v_r1 = backend
    .get_versioned(b"r:1", None, None)
    .await
    .unwrap()
    .unwrap();
  assert_eq!(v_r1.val, b"v1");
  assert_eq!(v_r1.version.get(), ts1);

  let mut tx_hist = backend.begin(None).await.unwrap();
  let _ts2 = backend
    .write_batch(
      &fences,
      &[
        WriteItem {
          key: b"r:2".to_vec(),
          op: WriteOp::Delete,
          cond: WriteCond::None,
        },
        put_item(b"r:3", b"v3-new"),
      ],
      None,
    )
    .await
    .unwrap();
  assert!(
    backend
      .get_versioned(b"r:2", None, None)
      .await
      .unwrap()
      .is_none()
  );
  assert_eq!(
    backend
      .get_versioned(b"r:2", Some(ts1), None)
      .await
      .unwrap()
      .unwrap()
      .val,
    b"v2"
  );

  tx_hist.put(b"r:0".to_vec(), b"staged-0".to_vec()).unwrap();
  tx_hist.delete(b"r:4".to_vec()).unwrap();
  let mut batch = KvBatch::new();
  let st1 = tx_hist
    .scan_into(&KeyRange::forward(b"r:", b"r:~", 2), &mut batch, None)
    .await
    .unwrap();
  assert_eq!(st1, ScanStatus::More(ScanStop::Limit));
  let p1: Vec<_> = batch
    .iter()
    .map(|(k, v)| (k.to_vec(), v.to_vec()))
    .collect();
  assert_eq!(
    p1,
    vec![
      (b"r:0".to_vec(), b"staged-0".to_vec()),
      (b"r:1".to_vec(), b"v1".to_vec())
    ]
  );
  let st2 = tx_hist
    .scan_into(&KeyRange::forward(b"r:2", b"r:~", 2), &mut batch, None)
    .await
    .unwrap();
  assert_eq!(st2, ScanStatus::Exhausted);
  let p2: Vec<_> = batch
    .iter()
    .map(|(k, v)| (k.to_vec(), v.to_vec()))
    .collect();
  assert_eq!(
    p2,
    vec![
      (b"r:2".to_vec(), b"v2".to_vec()),
      (b"r:3".to_vec(), b"v3".to_vec())
    ]
  );
  tx_hist.rollback().await.unwrap();

  let rev_p1 = backend
    .scan(&KeyRange::reverse(b"r:", b"r:~", 2), None, None)
    .await
    .unwrap();
  assert_eq!(
    rev_p1
      .iter()
      .map(|p| (p.key.clone(), p.val.clone()))
      .collect::<Vec<_>>(),
    vec![
      (b"r:4".to_vec(), b"v4".to_vec()),
      (b"r:3".to_vec(), b"v3-new".to_vec())
    ]
  );
  let mut tiny_batch = KvBatch::with_max_byte(12);
  let st_bf = backend
    .scan_into(
      &KeyRange::forward(b"r:", b"r:~", 10),
      None,
      &mut tiny_batch,
      None,
    )
    .await
    .unwrap();
  assert_eq!(st_bf, ScanStatus::More(ScanStop::BatchFull));

  let stale_fences: Vec<_> = fences
    .iter()
    .map(|f| ShardFence::new(f.shard, f.owner, Epoch(0)))
    .collect();
  assert!(matches!(
    backend
      .delete_range(&stale_fences, b"empty:", b"empty:~", None)
      .await,
    Err(KvErr::StaleEpoch { .. })
  ));

  for cnt in [0_usize, 4095, 4096, 4097, 8193] {
    let prefix = format!("dr_{cnt:04}:");
    let start = format!("{prefix}00000").into_bytes();
    let end = format!("{prefix}zzzzz").into_bytes();
    let sent_before = format!("dr_{cnt:04}0_before").into_bytes();
    let sent_after = format!("dr_{cnt:04}~_after").into_bytes();

    let mut batch_items = vec![
      put_item(&sent_before, b"keep-before"),
      put_item(&sent_after, b"keep-after"),
    ];
    for idx in 0..cnt {
      batch_items.push(put_item(format!("{prefix}{idx:05}").as_bytes(), b"v"));
    }
    for chunk in batch_items.chunks(512) {
      backend.write_batch(&fences, chunk, None).await.unwrap();
    }

    let deleted = backend
      .delete_range(&fences, &start, &end, None)
      .await
      .unwrap();
    assert_eq!(deleted, cnt as u64, "delete_range count mismatch for {cnt}");
    assert!(
      backend
        .scan(
          &KeyRange::forward(start.as_slice(), end.as_slice(), 16),
          None,
          None
        )
        .await
        .unwrap()
        .is_empty()
    );
    assert_eq!(
      backend.get(&sent_before, None, None).await.unwrap(),
      Some(b"keep-before".to_vec())
    );
    assert_eq!(
      backend.get(&sent_after, None, None).await.unwrap(),
      Some(b"keep-after".to_vec())
    );
  }
}

#[hio::test]
async fn if151_batch_get_pins_single_snapshot_across_concurrent_commits() {
  let cluster = RemoteCluster::start("if151").await;
  let backend_r = cluster
    .new_remote_backend(NodeId(1), Duration::from_secs(3))
    .await;
  let backend_w = cluster
    .new_remote_backend(NodeId(4), Duration::from_secs(3))
    .await;
  let fences = all_fences(&backend_w);
  let k_a = b"if151:a".to_vec();
  let k_b = b"if151:b".to_vec();
  let k_miss = b"if151:missing".to_vec();
  let put = |k: &[u8], v: &[u8]| WriteItem {
    key: k.to_vec(),
    op: WriteOp::Put(v.to_vec()),
    cond: WriteCond::None,
  };

  assert!(
    backend_r
      .batch_get(&[], None, None)
      .await
      .unwrap()
      .is_empty()
  );
  assert_eq!(
    backend_r
      .batch_get(&[], None, Some(DeadlineMs::new(0)))
      .await,
    Err(KvErr::LockTimeout)
  );
  let ts0 = backend_w
    .write_batch(&fences, &[put(&k_a, b"v000"), put(&k_b, b"v000")], None)
    .await
    .unwrap();

  let done = Rc::new(Cell::new(false));
  let done_w = Rc::clone(&done);
  let (ka_w, kb_w) = (k_a.clone(), k_b.clone());
  let writer = spawn_local(async move {
    let mut seq = 1_u32;
    while !done_w.get() {
      let val = format!("v{seq:03}").into_bytes();
      let _ = backend_w
        .write_batch(&fences, &[put(&ka_w, &val), put(&kb_w, &val)], None)
        .await;
      seq = seq.wrapping_add(1);
    }
  });

  for _ in 0..100 {
    let keys: [&[u8]; 4] = [&k_a, &k_b, &k_a, &k_miss];
    let mut attempts = 0_u32;
    let latest = loop {
      match backend_r.batch_get(&keys, None, None).await {
        Ok(vals) => break vals,
        Err(KvErr::KeyLocked) => {
          // Transient 2PC locks may reject reads; retry with a bounded backoff.
          attempts += 1;
          if attempts >= 200 {
            panic!("batch_get still KeyLocked after 200 attempts");
          }
          sleep(Duration::from_millis(2)).await;
        }
        Err(err) => panic!("batch_get failed: {err:?}"),
      }
    };
    assert_eq!(latest.len(), 4);
    assert_eq!(
      latest[0], latest[2],
      "duplicate keys in one batch_get must match"
    );
    assert_eq!(
      latest[0], latest[1],
      "batch_get must read A and B at one snapshot"
    );
    assert!(latest[3].is_none());
    let hist = backend_r
      .batch_get(&[&k_a, &k_b, &k_a, &k_miss], Some(ts0), None)
      .await
      .unwrap();
    assert_eq!(
      hist,
      vec![
        Some(b"v000".to_vec()),
        Some(b"v000".to_vec()),
        Some(b"v000".to_vec()),
        None
      ]
    );
  }
  done.set(true);
  writer.await.unwrap();
}
