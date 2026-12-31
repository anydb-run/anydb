//! OS5_21 regression tests for fenced deletes and precondition rejection in [`WalRepStore`].

use anydb_mock_obj::MemObjStore;
use anydb_obj_wal_rep::{ReplicaNode, WalRepStore};
use anydb_spi_obj::{DeleteCond, ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_type::Epoch;
use hio::Runtime;

fn make_pair() -> (
  WalRepStore<MemObjStore>,
  WalRepStore<MemObjStore>,
  Vec<MemObjStore>,
) {
  let reps = vec![MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
  let make_nodes = |stores: &[MemObjStore]| {
    stores
      .iter()
      .enumerate()
      .map(|(i, s)| ReplicaNode::new(format!("r{i}"), s.clone()))
      .collect()
  };
  let stale = WalRepStore::with_writer_id(make_nodes(&reps), 1).unwrap();
  let active = WalRepStore::with_writer_id(make_nodes(&reps), 2).unwrap();
  (stale, active, reps)
}

#[test]
fn stale_epoch_delete_never_returns_false_on_noop_or_mismatch() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let (stale, active, _reps) = make_pair();
    let scope = "os5-21-wal-rep";
    let k_live = ObjKey::parse("wal/shard-1/live.wal").unwrap();
    let k_tomb = ObjKey::parse("wal/shard-1/tomb.wal").unwrap();
    let k_absent = ObjKey::parse("wal/shard-1/absent.wal").unwrap();

    active.fence_epoch(scope, Epoch(1)).await.unwrap();
    let live_meta = active
      .put(&k_live, b"live-v1", PutCond::fence(scope, Epoch(1)))
      .await
      .unwrap();
    active
      .put(&k_tomb, b"tomb-v1", PutCond::fence(scope, Epoch(1)))
      .await
      .unwrap();
    assert!(
      active
        .delete(&k_tomb, DeleteCond::fence(scope, Epoch(1)))
        .await
        .unwrap()
    );

    assert_eq!(active.fence_epoch(scope, Epoch(3)).await.unwrap(), Epoch(3));

    // Every fenced delete variant at Epoch(1) must return StaleEpoch instead of Ok(false).
    for cond in [
      DeleteCond::if_version(0).with_fence(scope, Epoch(1)),
      DeleteCond::fence(scope, Epoch(1)),
      DeleteCond::if_version(live_meta.version + 99).with_fence(scope, Epoch(1)),
      DeleteCond::if_version(live_meta.version).with_fence(scope, Epoch(1)),
    ] {
      for key in [&k_live, &k_tomb, &k_absent] {
        let err = stale.delete(key, cond.clone()).await.unwrap_err();
        assert!(
          matches!(
            err,
            ObjErr::StaleEpoch {
              expected: Epoch(3),
              actual: Epoch(1),
            }
          ),
          "expected StaleEpoch for key={}, cond={cond:?}, got {err:?}",
          key.as_str()
        );
      }
    }

    // Stale Put preconditions must also surface StaleEpoch before AlreadyExists / VersionConflict.
    let err_absent = stale
      .put(
        &k_live,
        b"overwrite",
        PutCond::if_absent().with_fence(scope, Epoch(2)),
      )
      .await
      .unwrap_err();
    assert!(matches!(
      err_absent,
      ObjErr::StaleEpoch {
        expected: Epoch(3),
        actual: Epoch(2),
      }
    ));
    let err_ver = stale
      .put(
        &k_live,
        b"overwrite",
        PutCond::if_version(live_meta.version + 10).with_fence(scope, Epoch(2)),
      )
      .await
      .unwrap_err();
    assert!(matches!(
      err_ver,
      ObjErr::StaleEpoch {
        expected: Epoch(3),
        actual: Epoch(2),
      }
    ));

    // Current-epoch IfVersion(0), absent, tombstone, and mismatch probes return Ok(false) cleanly.
    assert!(
      !active
        .delete(
          &k_live,
          DeleteCond::if_version(0).with_fence(scope, Epoch(3)),
        )
        .await
        .unwrap()
    );
    assert!(
      !active
        .delete(&k_absent, DeleteCond::fence(scope, Epoch(3)))
        .await
        .unwrap()
    );
    assert!(
      !active
        .delete(&k_tomb, DeleteCond::fence(scope, Epoch(3)))
        .await
        .unwrap()
    );
    assert!(
      !active
        .delete(
          &k_live,
          DeleteCond::if_version(live_meta.version + 1).with_fence(scope, Epoch(3)),
        )
        .await
        .unwrap()
    );
    assert_eq!(active.get(&k_live).await.unwrap().data, b"live-v1");

    // Current-epoch matching delete still succeeds.
    assert!(
      active
        .delete(
          &k_live,
          DeleteCond::if_version(live_meta.version).with_fence(scope, Epoch(3)),
        )
        .await
        .unwrap()
    );
    assert!(matches!(active.get(&k_live).await, Err(ObjErr::NotFound)));
  }));
}

#[test]
fn partial_quorum_fence_blocks_stale_noop_delete_across_rejoin() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let (stale, active, _reps) = make_pair();
    let scope = "os5-21-rejoin";
    let key = ObjKey::parse("wal/shard-2/seg.wal").unwrap();

    active.fence_epoch(scope, Epoch(1)).await.unwrap();
    active
      .put(&key, b"v1", PutCond::fence(scope, Epoch(1)))
      .await
      .unwrap();

    // Fence advances to Epoch(3) while r2 is unreachable; r0 and r1 record Epoch(3).
    assert!(active.set_online("r2", false));
    assert_eq!(active.fence_epoch(scope, Epoch(3)).await.unwrap(), Epoch(3));

    // Later r2 rejoins (still at Epoch(1)) while r0 goes offline.
    // A stale writer probing r1 + r2 must still fail with StaleEpoch on any delete variant.
    assert!(stale.set_online("r0", false));
    for cond in [
      DeleteCond::if_version(0).with_fence(scope, Epoch(2)),
      DeleteCond::fence(scope, Epoch(2)),
    ] {
      let err = stale.delete(&key, cond.clone()).await.unwrap_err();
      assert!(
        matches!(
          err,
          ObjErr::StaleEpoch {
            expected: Epoch(3),
            actual: Epoch(2),
          }
        ),
        "expected StaleEpoch across partial-fence quorum for {cond:?}, got {err:?}"
      );
    }
    assert_eq!(active.get(&key).await.unwrap().data, b"v1");
  }));
}
