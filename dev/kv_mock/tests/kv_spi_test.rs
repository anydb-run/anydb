use std::{
  mem::size_of,
  time::{Duration, Instant},
};

use anydb_kv_mock::spi::MemKvStore;
use anydb_kv_spi::{
  CdcOp, CdcSource, CommitMode, HlcTs, KeyRange, KvErr, KvPair, KvStore, KvTxn, TenantUsage,
  UsageSink, WriteCond, WriteItem, WriteOp,
};
use hio::Runtime;

#[test]
fn kv_err_size_and_hlc_ordering() {
  assert!(size_of::<KvErr>() <= 96);

  let mut ts = HlcTs::new(100, 0);
  let t1 = ts.tick(100);
  let t2 = ts.tick(90);
  let t3 = ts.merge(HlcTs::new(120, 5), 110);
  assert!(t1 < t2);
  assert_eq!(t1, HlcTs::new(100, 1));
  assert_eq!(t2, HlcTs::new(100, 2));
  assert_eq!(t3, HlcTs::new(120, 6));
  assert!(t2 < t3);
}

#[test]
fn point_batch_scan_and_snapshot_isolation() {
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    let store = MemKvStore::new().with_max_key_len(16);

    // Seed initial keys via write_batch.
    let ts1 = store
      .write_batch(
        &[
          WriteItem {
            key: b"a1".to_vec(),
            op: WriteOp::Put(b"v1".to_vec()),
            cond: WriteCond::IfAbsent,
          },
          WriteItem {
            key: b"a2".to_vec(),
            op: WriteOp::Put(b"v2".to_vec()),
            cond: WriteCond::None,
          },
          WriteItem {
            key: b"a3".to_vec(),
            op: WriteOp::Put(b"v3".to_vec()),
            cond: WriteCond::None,
          },
        ],
        None,
      )
      .await
      .unwrap();

    // Point and batch reads.
    assert_eq!(
      store.get(b"a1", None, None).await.unwrap(),
      Some(b"v1".to_vec())
    );
    assert_eq!(
      store
        .batch_get(
          &[b"a1".as_slice(), b"missing".as_slice(), b"a3".as_slice()],
          None,
          None
        )
        .await
        .unwrap(),
      vec![Some(b"v1".to_vec()), None, Some(b"v3".to_vec())]
    );

    // Forward and reverse bounded scans.
    let fwd = store
      .scan(&KeyRange::forward(b"a1", b"a9", 2), None, None)
      .await
      .unwrap();
    assert_eq!(
      fwd,
      vec![
        KvPair {
          key: b"a1".to_vec(),
          val: b"v1".to_vec()
        },
        KvPair {
          key: b"a2".to_vec(),
          val: b"v2".to_vec()
        },
      ]
    );
    let rev = store
      .scan(&KeyRange::reverse(b"a1", b"a9", 2), None, None)
      .await
      .unwrap();
    assert_eq!(
      rev,
      vec![
        KvPair {
          key: b"a3".to_vec(),
          val: b"v3".to_vec()
        },
        KvPair {
          key: b"a2".to_vec(),
          val: b"v2".to_vec()
        },
      ]
    );

    // Invalid range and oversized key errors.
    assert_eq!(
      store
        .scan(&KeyRange::forward(b"z", b"a", 10), None, None)
        .await,
      Err(KvErr::InvalidRange)
    );
    assert_eq!(
      store
        .write_batch(
          &[WriteItem {
            key: vec![b'x'; 32],
            op: WriteOp::Put(b"v".to_vec()),
            cond: WriteCond::None,
          }],
          None
        )
        .await,
      Err(KvErr::KeyTooLarge)
    );

    // Snapshot isolation across concurrent transactions + conflict detection.
    let mut tx_old = store.begin(None).await.unwrap();
    let mut tx_new = store.begin(None).await.unwrap();
    tx_new.put(b"a1".to_vec(), b"v1-new".to_vec()).unwrap();
    let res_new = tx_new.commit(None).await.unwrap();
    assert_eq!(res_new.mode, CommitMode::SingleShard);

    // tx_old still observes the old snapshot.
    assert_eq!(tx_old.get(b"a1", None).await.unwrap(), Some(b"v1".to_vec()));
    // Read-your-own-writes inside tx_old scan.
    tx_old.put(b"a4".to_vec(), b"v4".to_vec()).unwrap();
    let own = tx_old
      .scan(&KeyRange::forward(b"a3", b"a9", 5), None)
      .await
      .unwrap();
    assert_eq!(own.len(), 2);
    assert_eq!(own[1].key, b"a4");
    // Writing the same key touched by tx_new triggers KvErr::Conflict.
    tx_old.put(b"a1".to_vec(), b"v1-stale".to_vec()).unwrap();
    assert_eq!(tx_old.commit(None).await, Err(KvErr::Conflict));

    // Historical snapshot read at ts1 sees original value.
    assert_eq!(
      store.get(b"a1", Some(ts1), None).await.unwrap(),
      Some(b"v1".to_vec())
    );
  });
}

#[test]
fn conditional_epoch_2pc_deadline_cdc_and_usage() {
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    let store = MemKvStore::new().with_shard_prefix_len(1);
    store.set_epoch(3);

    // Stale epoch rejected with structured fields.
    assert_eq!(
      store
        .write_batch(
          &[WriteItem {
            key: b"a1".to_vec(),
            op: WriteOp::Put(b"1".to_vec()),
            cond: WriteCond::EpochAtLeast(5),
          }],
          None
        )
        .await,
      Err(KvErr::StaleEpoch {
        expected: 5,
        actual: 3
      })
    );

    // Cross-shard 2PC detection when leading shard bytes differ.
    let mut tx = store.begin(None).await.unwrap();
    tx.put_cond(b"a1".to_vec(), b"1".to_vec(), WriteCond::EpochAtLeast(3))
      .unwrap();
    tx.put(b"b1".to_vec(), b"2".to_vec()).unwrap();
    let res = tx.commit(None).await.unwrap();
    assert_eq!(res.mode, CommitMode::CrossShard2pc);

    // IfAbsent rejects duplicate key.
    assert_eq!(
      store
        .write_batch(
          &[WriteItem {
            key: b"a1".to_vec(),
            op: WriteOp::Put(b"dup".to_vec()),
            cond: WriteCond::IfAbsent,
          }],
          None
        )
        .await,
      Err(KvErr::AlreadyExists)
    );

    // Delete emits tombstone CDC event.
    let mut tx_del = store.begin(None).await.unwrap();
    tx_del.delete(b"b1".to_vec()).unwrap();
    let del_res = tx_del.commit(None).await.unwrap();

    // Expired explicit deadline returns LockTimeout.
    let expired = Instant::now() - Duration::from_secs(1);
    assert_eq!(
      store.get(b"a1", None, Some(expired)).await,
      Err(KvErr::LockTimeout)
    );

    // Poll CDC events ordered after HlcTs::ZERO.
    let ev_li = store.poll_cdc(HlcTs::ZERO, 10, None).await.unwrap();
    assert_eq!(ev_li.len(), 3);
    assert_eq!(ev_li[2].commit_ts, del_res.commit_ts);
    assert_eq!(ev_li[2].op, CdcOp::Delete);
    assert_eq!(ev_li[2].key, b"b1");
    assert_eq!(ev_li[2].val, None);

    // Usage reporting.
    let sample = TenantUsage {
      tenant_id: 42,
      read_byte: 1024,
      write_byte: 256,
      op_count: 7,
    };
    store.report_usage(sample, None).await.unwrap();
    assert_eq!(store.usage_log(), vec![sample]);
  });
}
