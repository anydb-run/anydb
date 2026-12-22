use anydb_mock_obj::MemObjStore;
use anydb_obj_wal_rep::{ReplicaNode, WalRepStore};
use anydb_spi_obj::{Epoch, ObjErr, ObjKey, ObjStore, PutMode, RangeSpec};

fn make_group() -> WalRepStore<MemObjStore> {
  WalRepStore::new(vec![
    ReplicaNode::new("r0", MemObjStore::new()),
    ReplicaNode::new("r1", MemObjStore::new()),
    ReplicaNode::new("r2", MemObjStore::new()),
  ])
  .unwrap()
}

#[test]
fn rejects_invalid_replica_topology() {
  assert!(
    WalRepStore::new(vec![
      ReplicaNode::new("r0", MemObjStore::new()),
      ReplicaNode::new("r1", MemObjStore::new()),
    ])
    .is_err()
  );
  assert!(
    WalRepStore::new(vec![
      ReplicaNode::new("r0", MemObjStore::new()),
      ReplicaNode::new("r0", MemObjStore::new()),
      ReplicaNode::new("r2", MemObjStore::new()),
    ])
    .is_err()
  );
}

#[test]
fn quorum_survives_single_replica_fault_and_enforces_epoch_fence() {
  let rt = hio::Runtime::new().unwrap();
  rt.block_on(async {
    let wal = make_group();
    assert_eq!(wal.quorum(), 2);

    let key = ObjKey::parse("wal/shard-7/0001.wal").unwrap();
    let payload = b"manifest-epoch-5-payload";
    assert_eq!(
      wal.fence_epoch("shard-7", Epoch(5)).await.unwrap(),
      Epoch(5)
    );

    // Stale epoch is hard-rejected by quorum fencing.
    assert!(matches!(
      wal.fence_epoch("shard-7", Epoch(5)).await,
      Err(ObjErr::StaleEpoch { .. })
    ));
    assert!(matches!(
      wal
        .put(
          &key,
          b"stale",
          PutMode::Fence {
            scope: "shard-7".into(),
            epoch: Epoch(4),
          },
        )
        .await,
      Err(ObjErr::StaleEpoch { .. })
    ));

    // Single replica outage still permits quorum writes, reads, and range reads.
    assert!(wal.set_online("r2", false));
    wal
      .put(
        &key,
        payload,
        PutMode::Fence {
          scope: "shard-7".into(),
          epoch: Epoch(5),
        },
      )
      .await
      .unwrap();
    assert_eq!(wal.get(&key).await.unwrap(), payload);
    assert_eq!(
      wal
        .range_read(&key, RangeSpec { off: 9, len: 7 })
        .await
        .unwrap(),
      b"epoch-5"
    );

    // A second replica failure breaks quorum and rejects writes cleanly.
    assert!(wal.set_online("r1", false));
    assert!(
      wal
        .put(&key, b"no-quorum", PutMode::Overwrite)
        .await
        .is_err()
    );

    // Bringing r2 back restores quorum (r0 + r2); fence advances to epoch 6.
    assert!(wal.set_online("r2", true));
    assert_eq!(
      wal.fence_epoch("shard-7", Epoch(6)).await.unwrap(),
      Epoch(6)
    );
    assert!(matches!(
      wal
        .put(
          &key,
          b"old-5",
          PutMode::Fence {
            scope: "shard-7".into(),
            epoch: Epoch(5),
          },
        )
        .await,
      Err(ObjErr::StaleEpoch { .. })
    ));
  });
}
