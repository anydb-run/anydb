//! IF18/IF103/IF190/IF191/IF192 acceptance suite: slot-version CAS, recovery,
//! tombstone quorum safety, bounded pending probe, and cancel-safe KeyGate handoff.

mod common;

use std::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
  time::{Duration, Instant},
};

use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  ListPageReq, ObjErr, ObjKey, ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq,
};
use anydb_spi_type::Epoch;
use common::{
  AsyncBarrier, AsyncGate, WriterHooks, cancel_on_gate_entered, make_pair, make_writer,
  run_gate_op, stream_put_bytes, verify_all_majorities_read,
};
use hio::{spawn_local, yield_now};

#[hio::test]
async fn if18_two_writers_100_rounds_if_absent_and_if_version_small_and_stream() {
  for use_stream in [false, true] {
    for round in 0..100_u32 {
      let backing = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
      let scope = "if18-scope";
      for r in &backing {
        r.fence_epoch(scope, Epoch(3)).await.unwrap();
      }

      // Case 1: IfAbsent from empty slot with read + prepare barriers.
      let rb1 = AsyncBarrier::new(2);
      let pb1 = AsyncBarrier::new(2);
      let mut h1 = WriterHooks::none();
      h1.read_barrier = Some(rb1.clone());
      h1.prep_barrier = Some(pb1.clone());
      let mut h2 = WriterHooks::none();
      h2.read_barrier = Some(rb1);
      h2.prep_barrier = Some(pb1);
      let (w1, w2) = make_pair(&backing, h1, h2);

      let k_abs = ObjKey::parse(&format!("if18/abs/{use_stream}/{round}")).unwrap();
      let v_a = format!("abs-a-{round}").into_bytes();
      let v_b = format!("abs-b-{round}").into_bytes();
      let cond_abs = PutCond::if_absent().with_fence(scope, Epoch(3));

      let w1_c = w1.clone();
      let w2_c = w2.clone();
      let ka = k_abs.clone();
      let kb = k_abs.clone();
      let ca = cond_abs.clone();
      let cb = cond_abs.clone();
      let va = v_a.clone();
      let vb = v_b.clone();
      let t1 = spawn_local(async move {
        if use_stream {
          stream_put_bytes(&w1_c, ka, ca, va).await
        } else {
          w1_c.put(&ka, &va, ca).await
        }
      });
      let t2 = spawn_local(async move {
        if use_stream {
          stream_put_bytes(&w2_c, kb, cb, vb).await
        } else {
          w2_c.put(&kb, &vb, cb).await
        }
      });
      let (r1, r2) = (t1.await.unwrap(), t2.await.unwrap());
      let (winner_meta, winner_bytes) = match (r1, r2) {
        (Ok(m), Err(_)) => (m, v_a.as_slice()),
        (Err(_), Ok(m)) => (m, v_b.as_slice()),
        other => {
          panic!("round {round} IfAbsent stream={use_stream} expected 1 winner, got {other:?}")
        }
      };
      verify_all_majorities_read(&backing, &k_abs, winner_bytes, winner_meta.version).await;

      // Case 2: IfVersion(winner_meta.version) from same committed version with barriers.
      let rb2 = AsyncBarrier::new(2);
      let pb2 = AsyncBarrier::new(2);
      let mut h3 = WriterHooks::none();
      h3.read_barrier = Some(rb2.clone());
      h3.prep_barrier = Some(pb2.clone());
      let mut h4 = WriterHooks::none();
      h4.read_barrier = Some(rb2);
      h4.prep_barrier = Some(pb2);
      let (w3, w4) = make_pair(&backing, h3, h4);

      let v_c = format!("cas-c-{round}").into_bytes();
      let v_d = format!("cas-d-{round}").into_bytes();
      let cond_cas = PutCond::if_version(winner_meta.version).with_fence(scope, Epoch(3));

      let w3_c = w3.clone();
      let w4_c = w4.clone();
      let kc = k_abs.clone();
      let kd = k_abs.clone();
      let cc = cond_cas.clone();
      let cd = cond_cas;
      let vc = v_c.clone();
      let vd = v_d.clone();
      let t3 = spawn_local(async move {
        if use_stream {
          stream_put_bytes(&w3_c, kc, cc, vc).await
        } else {
          w3_c.put(&kc, &vc, cc).await
        }
      });
      let t4 = spawn_local(async move {
        if use_stream {
          stream_put_bytes(&w4_c, kd, cd, vd).await
        } else {
          w4_c.put(&kd, &vd, cd).await
        }
      });
      let (r3, r4) = (t3.await.unwrap(), t4.await.unwrap());
      let (cas_meta, cas_bytes) = match (r3, r4) {
        (Ok(m), Err(_)) => (m, v_c.as_slice()),
        (Err(_), Ok(m)) => (m, v_d.as_slice()),
        other => {
          panic!("round {round} IfVersion stream={use_stream} expected 1 winner, got {other:?}")
        }
      };
      assert!(cas_meta.version > winner_meta.version);
      verify_all_majorities_read(&backing, &k_abs, cas_bytes, cas_meta.version).await;
    }
  }
}

#[hio::test]
async fn if18_delayed_clear_post_prepare_fence_idempotent_replay_and_uninstalled_target() {
  // 1. Delayed clear_prepared_on until after a new commit must never regress committed content.
  let backing = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
  let key = ObjKey::parse("if18/delay-clear").unwrap();
  let clear_gate = AsyncGate::closed();
  let mut h1 = WriterHooks::none();
  h1.hold_clear_gate = Some(clear_gate.clone());
  // Fail replica 1 and 2 for w1 so w1 prepares only on replica 0, fails quorum, and runs clear_prepared_on.
  h1.fail_slot_put_on_rep.set(Some(1));
  let (w1, w2) = make_pair(&backing, h1, WriterHooks::none());
  assert!(w1.set_online("r2", false));

  let k1 = key.clone();
  let t1 = spawn_local(async move { w1.put(&k1, b"aborted-v1", PutCond::if_absent()).await });
  clear_gate.wait_entered().await;

  // Before clear_prepared_on executes, w2 wins and commits a new value via PutCond::overwrite().
  let m_win = w2
    .put(&key, b"committed-winner", PutCond::overwrite())
    .await
    .unwrap();
  clear_gate.open();
  assert!(t1.await.unwrap().is_err());
  verify_all_majorities_read(&backing, &key, b"committed-winner", m_win.version).await;

  // 2. Fence elevated after prepare must reject commit with StaleEpoch and 0 regressions (both put & put_stream).
  for use_stream in [false, true] {
    let b2 = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
    let fkey = ObjKey::parse("if18/fence-after-prep").unwrap();
    let (plain_w, _) = make_pair(&b2, WriterHooks::none(), WriterHooks::none());
    plain_w.fence_epoch("fscope", Epoch(5)).await.unwrap();
    let base = plain_w
      .put(
        &fkey,
        b"base-epoch5",
        PutCond::if_absent().with_fence("fscope", Epoch(5)),
      )
      .await
      .unwrap();

    let commit_gate = AsyncGate::closed();
    let mut h_stale = WriterHooks::none();
    h_stale.hold_commit_gate = Some(commit_gate.clone());
    let (stale_w, admin_w) = make_pair(&b2, h_stale, WriterHooks::none());

    let fk = fkey.clone();
    let stale_task = spawn_local(async move {
      let cond = PutCond::if_version(base.version).with_fence("fscope", Epoch(5));
      if use_stream {
        stream_put_bytes(&stale_w, fk, cond, b"stale-stream".to_vec()).await
      } else {
        stale_w.put(&fk, b"stale-small", cond).await
      }
    });
    commit_gate.wait_entered().await;
    assert_eq!(
      admin_w.fence_epoch("fscope", Epoch(6)).await.unwrap(),
      Epoch(6)
    );
    commit_gate.open();

    let err = stale_task.await.unwrap().unwrap_err();
    assert!(matches!(err, ObjErr::StaleEpoch { .. }), "got {err:?}");
    verify_all_majorities_read(&b2, &fkey, b"base-epoch5", base.version).await;
  }

  // 3. Uninstalled target (slot put fails on 1 of 2 prepared replicas) must NOT count toward quorum.
  let b3 = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
  let ukey = ObjKey::parse("if18/uninstalled").unwrap();
  let commit_gate3 = AsyncGate::closed();
  let mut h_fail = WriterHooks::none();
  h_fail.hold_commit_gate = Some(commit_gate3.clone());
  let (w_fail, _) = make_pair(&b3, h_fail.clone(), WriterHooks::none());
  assert!(w_fail.set_online("r2", false));

  let uk = ukey.clone();
  let fail_task = spawn_local(async move {
    w_fail
      .put(&uk, b"must-not-commit", PutCond::if_absent())
      .await
  });
  commit_gate3.wait_entered().await;
  // Reject commit slot write on replica 1 so only replica 0 installs commit (< quorum 2).
  h_fail.fail_slot_put_on_rep.set(Some(1));
  commit_gate3.open();
  assert!(fail_task.await.unwrap().is_err());

  // 4. Idempotent slot replay check: reading committed slot does not bump underlying m/{key} version.
  let b4 = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
  let ikey = ObjKey::parse("if18/idem-slot").unwrap();
  let (wi, _) = make_pair(&b4, WriterHooks::none(), WriterHooks::none());
  wi.put(&ikey, b"stable", PutCond::if_absent())
    .await
    .unwrap();
  let mkey = ObjKey::parse("m/if18/idem-slot").unwrap();
  let ver_before = b4[0].head(&mkey).await.unwrap().version;
  assert_eq!(wi.get(&ikey).await.unwrap().data, b"stable");
  assert_eq!(wi.head(&ikey).await.unwrap().size_byte, 6);
  let ver_after = b4[0].head(&mkey).await.unwrap().version;
  assert_eq!(
    ver_before, ver_after,
    "reads must not mutate committed slot version"
  );
}

#[hio::test]
async fn if103_quorum_prepare_cancel_recovers_same_epoch_small_and_stream() {
  let scope = "if103-cancel-scope";
  for first_stream in [false, true] {
    for recover_stream in [false, true] {
      for from_empty in [false, true] {
        let backing = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
        for r in &backing {
          r.fence_epoch(scope, Epoch(3)).await.unwrap();
        }
        let key = ObjKey::parse(&format!(
          "if103/cancel/{first_stream}/{recover_stream}/{from_empty}"
        ))
        .unwrap();
        let mkey = ObjKey::parse(&format!("m/{}", key.as_str())).unwrap();

        let (visible_ver, base_mver) = if from_empty {
          (0_u64, 0_u64)
        } else {
          let seeder = make_writer(&backing, WriterHooks::none(), 100);
          let base = seeder
            .put(
              &key,
              b"base-v1",
              PutCond::if_absent().with_fence(scope, Epoch(3)),
            )
            .await
            .unwrap();
          let mver = backing[0].head(&mkey).await.unwrap().version;
          (base.version, mver)
        };

        let commit_gate = AsyncGate::closed();
        let mut h1 = WriterHooks::none();
        h1.hold_commit_gate = Some(commit_gate.clone());
        let w1 = make_writer(&backing, h1, 101);
        let cond1 = if from_empty {
          PutCond::if_absent().with_fence(scope, Epoch(3))
        } else {
          PutCond::if_version(visible_ver).with_fence(scope, Epoch(3))
        };

        let k1 = key.clone();
        let c1 = cond1.clone();
        cancel_on_gate_entered(
          async move {
            if first_stream {
              stream_put_bytes(&w1, k1, c1, b"cancelled-stream-v2".to_vec()).await
            } else {
              w1.put(&k1, b"cancelled-small-v2", c1).await
            }
          },
          &commit_gate,
        )
        .await;
        assert!(commit_gate.is_entered());

        // Confirm 2 of 3 replicas hold prepared slots and 1 replica was untouched.
        let mut prepared_cnt = 0_usize;
        for r in &backing {
          let mver = r.head(&mkey).await.map_or(0, |m| m.version);
          if mver > base_mver {
            prepared_cnt += 1;
          }
        }
        assert_eq!(prepared_cnt, 2, "expected exactly quorum=2 prepared slots");

        // Rebuild writer and write at the current visible version in the same epoch.
        let w2 = make_writer(&backing, WriterHooks::none(), 303);
        let want_data =
          format!("recovered-{first_stream}-{recover_stream}-{from_empty}").into_bytes();
        let meta = if recover_stream {
          stream_put_bytes(&w2, key.clone(), cond1, want_data.clone())
            .await
            .unwrap()
        } else {
          w2.put(&key, &want_data, cond1).await.unwrap()
        };
        assert_eq!(meta.epoch, Epoch(3), "epoch must not bump during recovery");
        assert!(meta.version > visible_ver);
        verify_all_majorities_read(&backing, &key, &want_data, meta.version).await;
      }
    }
  }
}

#[hio::test]
async fn if103_one_slot_committed_recovery_small_and_stream() {
  let scope = "if103-partial-scope";
  for use_stream in [false, true] {
    for direct_overwrite in [false, true] {
      let backing = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
      for r in &backing {
        r.fence_epoch(scope, Epoch(3)).await.unwrap();
      }
      let key =
        ObjKey::parse(&format!("if103/one-commit/{use_stream}/{direct_overwrite}")).unwrap();
      let seeder = make_writer(&backing, WriterHooks::none(), 100);
      let base = seeder
        .put(
          &key,
          b"base-v1",
          PutCond::if_absent().with_fence(scope, Epoch(3)),
        )
        .await
        .unwrap();

      let commit_gate = AsyncGate::closed();
      let mut h1 = WriterHooks::none();
      h1.hold_commit_gate = Some(commit_gate.clone());
      let w1 = make_writer(&backing, h1.clone(), 101);
      // Force quorum prepare onto r0 and r1; r2 stays offline on w1.
      assert!(w1.set_online("r2", false));

      let k1 = key.clone();
      let cond1 = PutCond::if_version(base.version).with_fence(scope, Epoch(3));
      let t1 = spawn_local(async move {
        if use_stream {
          stream_put_bytes(&w1, k1, cond1, b"partial-committed-v2".to_vec()).await
        } else {
          w1.put(&k1, b"partial-committed-v2", cond1).await
        }
      });
      commit_gate.wait_entered().await;
      // Only replica 0 installs commit; replica 1 rejects commit leaving prepared=partial.
      h1.fail_slot_put_on_rep.set(Some(1));
      commit_gate.open();
      assert!(t1.await.unwrap().is_err());

      // Delay replica 0 metadata reads so discover_quorum first sees (r1=prepared, r2=base).
      let h2 = WriterHooks::none();
      h2.yield_meta_get_on_rep.set(Some(0));
      let w2 = make_writer(&backing, h2, 303);

      if direct_overwrite {
        let cond_ov = PutCond::overwrite().with_fence(scope, Epoch(3));
        let payload = b"overwrite-after-1-commit".to_vec();
        let m2 = if use_stream {
          stream_put_bytes(&w2, key.clone(), cond_ov, payload.clone())
            .await
            .unwrap()
        } else {
          w2.put(&key, &payload, cond_ov).await.unwrap()
        };
        assert_eq!(m2.epoch, Epoch(3));
        verify_all_majorities_read(&backing, &key, &payload, m2.version).await;
      } else {
        // Stale IfVersion(base) must finish committing the partial decision and reject with actual version.
        let stale_cond = PutCond::if_version(base.version).with_fence(scope, Epoch(3));
        let err = if use_stream {
          stream_put_bytes(&w2, key.clone(), stale_cond, b"should-conflict".to_vec())
            .await
            .unwrap_err()
        } else {
          w2.put(&key, b"should-conflict", stale_cond)
            .await
            .unwrap_err()
        };
        let actual_ver = match err {
          ObjErr::VersionConflict { expected, actual } => {
            assert_eq!(expected, base.version);
            assert!(actual > base.version);
            actual
          }
          other => panic!("expected VersionConflict, got {other:?}"),
        };
        verify_all_majorities_read(&backing, &key, b"partial-committed-v2", actual_ver).await;

        // Follow-up CAS write at the recovered visible version completes at Epoch(3).
        let next_cond = PutCond::if_version(actual_ver).with_fence(scope, Epoch(3));
        let payload = b"cas-after-1-commit".to_vec();
        let m3 = if use_stream {
          stream_put_bytes(&w2, key.clone(), next_cond, payload.clone())
            .await
            .unwrap()
        } else {
          w2.put(&key, &payload, next_cond).await.unwrap()
        };
        assert_eq!(m3.epoch, Epoch(3));
        assert!(m3.version > actual_ver);
        verify_all_majorities_read(&backing, &key, &payload, m3.version).await;
      }
    }
  }
}

#[hio::test]
async fn if103_delayed_old_request_overwrite_rejected_small_and_stream() {
  let scope = "if103-delay-scope";
  for use_stream in [false, true] {
    // 1. Delayed old commit after newer writer recovered and committed.
    let backing = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
    for r in &backing {
      r.fence_epoch(scope, Epoch(3)).await.unwrap();
    }
    let key = ObjKey::parse(&format!("if103/delayed-commit/{use_stream}")).unwrap();
    let seeder = make_writer(&backing, WriterHooks::none(), 100);
    let base = seeder
      .put(
        &key,
        b"base-v1",
        PutCond::if_absent().with_fence(scope, Epoch(3)),
      )
      .await
      .unwrap();

    let commit_gate = AsyncGate::closed();
    let mut h_old = WriterHooks::none();
    h_old.hold_commit_gate = Some(commit_gate.clone());
    let w_old = make_writer(&backing, h_old, 101);
    let k_old = key.clone();
    let cond_old = PutCond::if_version(base.version).with_fence(scope, Epoch(3));
    let old_task = spawn_local(async move {
      if use_stream {
        stream_put_bytes(&w_old, k_old, cond_old, b"stale-old-commit".to_vec()).await
      } else {
        w_old.put(&k_old, b"stale-old-commit", cond_old).await
      }
    });
    commit_gate.wait_entered().await;

    let w_new = make_writer(&backing, WriterHooks::none(), 303);
    let win_payload = b"recovered-winner".to_vec();
    let cond_new = PutCond::if_version(base.version).with_fence(scope, Epoch(3));
    let m_win = if use_stream {
      stream_put_bytes(&w_new, key.clone(), cond_new, win_payload.clone())
        .await
        .unwrap()
    } else {
      w_new.put(&key, &win_payload, cond_new).await.unwrap()
    };
    assert_eq!(m_win.epoch, Epoch(3));

    // Unblock delayed old commit: must fail and never overwrite m_win.
    commit_gate.open();
    assert!(old_task.await.unwrap().is_err());
    verify_all_majorities_read(&backing, &key, &win_payload, m_win.version).await;

    // 2. Delayed old prepare arriving after newer write committed.
    let backing2 = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
    for r in &backing2 {
      r.fence_epoch(scope, Epoch(3)).await.unwrap();
    }
    let key2 = ObjKey::parse(&format!("if103/delayed-prepare/{use_stream}")).unwrap();
    let seeder2 = make_writer(&backing2, WriterHooks::none(), 100);
    let base2 = seeder2
      .put(
        &key2,
        b"base2-v1",
        PutCond::if_absent().with_fence(scope, Epoch(3)),
      )
      .await
      .unwrap();

    let prep_gate = AsyncGate::closed();
    let mut h_old2 = WriterHooks::none();
    h_old2.hold_prep_gate = Some(prep_gate.clone());
    let w_old2 = make_writer(&backing2, h_old2, 102);
    let k_old2 = key2.clone();
    let cond_old2 = PutCond::if_version(base2.version).with_fence(scope, Epoch(3));
    let old_task2 = spawn_local(async move {
      if use_stream {
        stream_put_bytes(&w_old2, k_old2, cond_old2, b"stale-old-prepare".to_vec()).await
      } else {
        w_old2.put(&k_old2, b"stale-old-prepare", cond_old2).await
      }
    });
    prep_gate.wait_entered().await;

    let w_new2 = make_writer(&backing2, WriterHooks::none(), 404);
    let win_payload2 = b"newer-committed".to_vec();
    let cond_new2 = PutCond::if_version(base2.version).with_fence(scope, Epoch(3));
    let m_win2 = if use_stream {
      stream_put_bytes(&w_new2, key2.clone(), cond_new2, win_payload2.clone())
        .await
        .unwrap()
    } else {
      w_new2.put(&key2, &win_payload2, cond_new2).await.unwrap()
    };
    assert_eq!(m_win2.epoch, Epoch(3));

    prep_gate.open();
    assert!(old_task2.await.unwrap().is_err());
    verify_all_majorities_read(&backing2, &key2, &win_payload2, m_win2.version).await;
  }
}

#[hio::test]
async fn if191_single_committed_tombstone_write_fail_never_reports_absent() {
  let backing = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
  let key = ObjKey::parse("if191/k1").unwrap();
  let seeder = make_writer(&backing, WriterHooks::none(), 100);
  seeder
    .put(&key, b"live-old-v1", PutCond::if_absent())
    .await
    .unwrap();

  // Delete prepares on r0/r1 (r2 offline) and commits ONLY on r0.
  let commit_gate = AsyncGate::closed();
  let mut h_del = WriterHooks::none();
  h_del.hold_commit_gate = Some(commit_gate.clone());
  let w_del = make_writer(&backing, h_del.clone(), 101);
  assert!(w_del.set_online("r2", false));

  let kd = key.clone();
  let t_del = spawn_local(async move { w_del.delete(&kd).await });
  commit_gate.wait_entered().await;
  h_del.fail_slot_put_on_rep.set(Some(1));
  commit_gate.open();
  assert!(t_del.await.unwrap().is_err());

  // Reader sees (r0=tombstone, r2=live) first, and writes fail on r1 & r2.
  let h_read = WriterHooks::none();
  h_read.yield_meta_get_on_rep.set(Some(1));
  h_read.fail_put_mask.set((1 << 1) | (1 << 2));
  let w_read = make_writer(&backing, h_read.clone(), 202);

  assert!(!matches!(
    w_read.get(&key).await,
    Ok(_) | Err(ObjErr::NotFound)
  ));
  assert!(!matches!(
    w_read.range_read(&key, RangeSpec { off: 0, len: 4 }).await,
    Ok(_) | Err(ObjErr::NotFound)
  ));
  assert!(!matches!(
    w_read
      .get_stream(StreamGetReq::new(key.clone()), |_| async { Ok(()) })
      .await,
    Ok(_) | Err(ObjErr::NotFound)
  ));
  assert!(!matches!(
    w_read.head(&key).await,
    Ok(_) | Err(ObjErr::NotFound)
  ));
  assert!(
    w_read
      .list_page(&ListPageReq::prefix("if191/", 10))
      .await
      .is_err()
  );
  assert!(w_read.delete(&key).await.is_err());

  // Unblock writes and finish tombstone repair to quorum.
  h_read.fail_put_mask.set(0);
  assert!(matches!(w_read.head(&key).await, Err(ObjErr::NotFound)));

  // Isolate each replica in turn: old value must resurrect 0 times.
  for offline_id in ["r0", "r1", "r2"] {
    let checker = make_writer(&backing, WriterHooks::none(), 303);
    assert!(checker.set_online(offline_id, false));
    assert!(matches!(checker.get(&key).await, Err(ObjErr::NotFound)));
    assert!(matches!(checker.head(&key).await, Err(ObjErr::NotFound)));
    assert!(matches!(
      checker.range_read(&key, RangeSpec { off: 0, len: 4 }).await,
      Err(ObjErr::NotFound)
    ));
    assert!(matches!(
      checker
        .get_stream(StreamGetReq::new(key.clone()), |_| async { Ok(()) })
        .await,
      Err(ObjErr::NotFound)
    ));
    assert!(
      checker
        .list_page(&ListPageReq::prefix("if191/", 10))
        .await
        .unwrap()
        .item_li
        .is_empty()
    );
  }
}

#[hio::test]
async fn if192_unresolved_prepare_bounded_100ms_and_slow_replica_recovery() {
  let budget = Duration::from_millis(100);

  // 1. Third replica hangs continuously -> returns bounded pending error within ~100ms;
  //    once third replica recovers, retry succeeds cleanly.
  let b1 = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
  let k1 = ObjKey::parse("if192/hang").unwrap();
  let seeder1 = make_writer(&b1, WriterHooks::none(), 100);
  let base1 = seeder1
    .put(&k1, b"base-v1", PutCond::if_absent())
    .await
    .unwrap();

  let gate1 = AsyncGate::closed();
  let mut h_prep1 = WriterHooks::none();
  h_prep1.hold_commit_gate = Some(gate1.clone());
  let w_prep1 = make_writer(&b1, h_prep1, 101);
  let k1_c = k1.clone();
  cancel_on_gate_entered(
    async move {
      w_prep1
        .put(&k1_c, b"cancelled-v2", PutCond::if_version(base1.version))
        .await
    },
    &gate1,
  )
  .await;

  let h_hang = WriterHooks::none();
  h_hang.hang_meta_get_on_rep.set(Some(2));
  let w_hang = make_writer(&b1, h_hang.clone(), 202).with_resolve_budget(budget);
  let t0 = Instant::now();
  let err1 = w_hang
    .put(&k1, b"blocked-v3", PutCond::if_version(base1.version))
    .await
    .unwrap_err();
  let elapsed1 = t0.elapsed();
  assert!(matches!(err1, ObjErr::Backend(_)), "got {err1:?}");
  assert!(
    elapsed1 < Duration::from_millis(180),
    "elapsed={elapsed1:?}"
  );

  h_hang.hang_meta_get_on_rep.set(None);
  let win1 = w_hang
    .put(&k1, b"recovered-v3", PutCond::if_version(base1.version))
    .await
    .unwrap();
  verify_all_majorities_read(&b1, &k1, b"recovered-v3", win1.version).await;

  // 2. Third replica late-returns a single commit (within budget vs past budget).
  for delay_ms in [35_u64, 160_u64] {
    let b2 = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
    let k2 = ObjKey::parse(&format!("if192/late/{delay_ms}")).unwrap();
    let seeder2 = make_writer(&b2, WriterHooks::none(), 100);
    let base2 = seeder2
      .put(&k2, b"base-v1", PutCond::if_absent())
      .await
      .unwrap();
    assert!(seeder2.set_online("r1", false));
    seeder2.head(&k2).await.unwrap();

    let gate2 = AsyncGate::closed();
    let mut h_p2 = WriterHooks::none();
    h_p2.hold_commit_gate = Some(gate2.clone());
    let w_p2 = make_writer(&b2, h_p2.clone(), 101);
    assert!(w_p2.set_online("r2", false));
    let k2_c = k2.clone();
    let t_p2 = spawn_local(async move {
      w_p2
        .put(
          &k2_c,
          b"late-committed-v2",
          PutCond::if_version(base2.version),
        )
        .await
    });
    gate2.wait_entered().await;
    // Only r0 installs commit; r1 keeps prepared and r2 stays at base-v1.
    h_p2.fail_slot_put_on_rep.set(Some(1));
    gate2.open();
    assert!(t_p2.await.unwrap().is_err());

    let h_late = WriterHooks::none();
    h_late
      .meta_get_delay_on_rep
      .set(Some((0, Duration::from_millis(delay_ms))));
    let w_late = make_writer(&b2, h_late.clone(), 202).with_resolve_budget(budget);
    let t_start = Instant::now();
    let res = w_late
      .put(
        &k2,
        b"must-conflict-or-pending",
        PutCond::if_version(base2.version),
      )
      .await;
    let elapsed = t_start.elapsed();
    assert!(
      elapsed < Duration::from_millis(180),
      "delay_ms={delay_ms}, elapsed={elapsed:?}"
    );
    if delay_ms < 100 {
      assert!(
        matches!(res, Err(ObjErr::VersionConflict { .. })),
        "got {res:?}"
      );
    } else {
      assert!(matches!(res, Err(ObjErr::Backend(_))), "got {res:?}");
      h_late.meta_get_delay_on_rep.set(None);
    }
    let got = w_late.get(&k2).await.unwrap();
    assert_eq!(got.data, b"late-committed-v2");
    verify_all_majorities_read(&b2, &k2, b"late-committed-v2", got.meta.version).await;
  }

  // 3. Peer prepared-slot clear write failure must error instead of reporting cleared.
  let b3 = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
  let k3 = ObjKey::parse("if192/clear-fail").unwrap();
  let seeder3 = make_writer(&b3, WriterHooks::none(), 100);
  let base3 = seeder3
    .put(&k3, b"base-v1", PutCond::if_absent())
    .await
    .unwrap();

  let gate3 = AsyncGate::closed();
  let mut h_p3 = WriterHooks::none();
  h_p3.hold_commit_gate = Some(gate3.clone());
  let w_p3 = make_writer(&b3, h_p3, 101);
  let k3_c = k3.clone();
  cancel_on_gate_entered(
    async move {
      w_p3
        .put(&k3_c, b"aborted-v2", PutCond::if_version(base3.version))
        .await
    },
    &gate3,
  )
  .await;

  let h_cf = WriterHooks::none();
  h_cf.fail_slot_put_on_rep.set(Some(1));
  let w_cf = make_writer(&b3, h_cf.clone(), 202).with_resolve_budget(budget);
  assert!(
    w_cf
      .put(
        &k3,
        b"should-fail-clear",
        PutCond::if_version(base3.version)
      )
      .await
      .is_err()
  );
  h_cf.fail_slot_put_on_rep.set(None);
  let win3 = w_cf
    .put(&k3, b"after-clear-ok", PutCond::if_version(base3.version))
    .await
    .unwrap();
  verify_all_majorities_read(&b3, &k3, b"after-clear-ok", win3.version).await;
}

#[hio::test]
async fn if190_key_gate_cancel_handoff_10000_rounds_and_independent_key() {
  let backing = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
  let key = ObjKey::parse("if190/hot").unwrap();
  let other_key = ObjKey::parse("if190/other").unwrap();
  let noop = Waker::noop();

  for round in 0..10_000_usize {
    let cancel_after_wake = (round & 1) == 1;
    let payload = format!("r-{round}").into_bytes();
    let gate_round = AsyncGate::closed();
    let mut hr = WriterHooks::none();
    hr.hold_prep_gate = Some(gate_round.clone());
    hr.hold_prep_key_suffix = Some("if190/hot");
    let wal = make_writer(&backing, hr, 100 + round as u64);
    if round % 3 == 2 {
      let seeder = make_writer(&backing, WriterHooks::none(), 50);
      seeder
        .put(&key, &payload, PutCond::overwrite())
        .await
        .unwrap();
    }

    let mut fut_a = pin!(run_gate_op(
      wal.clone(),
      key.clone(),
      round,
      payload.clone()
    ));
    assert!(
      fut_a
        .as_mut()
        .poll(&mut Context::from_waker(noop))
        .is_pending()
    );
    assert!(gate_round.is_entered());
    assert_eq!(wal.key_gate_stats(), (1, 0));

    if round < 30 {
      wal
        .put(&other_key, &payload, PutCond::overwrite())
        .await
        .unwrap();
    }

    let mut fut_b = Some(Box::pin(run_gate_op(
      wal.clone(),
      key.clone(),
      round + 1,
      payload.clone(),
    )));
    assert!(
      fut_b
        .as_mut()
        .unwrap()
        .as_mut()
        .poll(&mut Context::from_waker(noop))
        .is_pending()
    );

    // Use a real spawned task for C on representative rounds to prove hio waker handoff
    // without manual polling, and fast inline polling across all 10,000 rounds.
    let use_spawn_c = round < 60;
    let task_c = if use_spawn_c {
      let wc = wal.clone();
      let kc = key.clone();
      let pc = payload.clone();
      let h = spawn_local(async move { run_gate_op(wc, kc, round + 2, pc).await });
      for _ in 0..16 {
        if wal.key_gate_stats().1 >= 2 {
          break;
        }
        yield_now().await;
      }
      Some(h)
    } else {
      None
    };
    let fut_c = if use_spawn_c {
      None
    } else {
      let mut fc = Box::pin(run_gate_op(
        wal.clone(),
        key.clone(),
        round + 2,
        payload.clone(),
      ));
      assert!(
        fc.as_mut()
          .poll(&mut Context::from_waker(noop))
          .is_pending()
      );
      Some(fc)
    };
    assert_eq!(wal.key_gate_stats(), (1, 2));

    if cancel_after_wake {
      gate_round.open();
      assert!(matches!(
        fut_a.as_mut().poll(&mut Context::from_waker(noop)),
        Poll::Ready(Ok(()))
      ));

      let mut fut_d = pin!(run_gate_op(
        wal.clone(),
        key.clone(),
        round,
        payload.clone()
      ));
      assert!(
        fut_d
          .as_mut()
          .poll(&mut Context::from_waker(noop))
          .is_pending()
      );

      drop(fut_b.take());
      if let Some(tc) = task_c {
        tc.await.unwrap().unwrap();
      } else if let Some(mut fc) = fut_c {
        assert!(matches!(
          fc.as_mut().poll(&mut Context::from_waker(noop)),
          Poll::Ready(Ok(()))
        ));
      }
      assert!(matches!(
        fut_d.as_mut().poll(&mut Context::from_waker(noop)),
        Poll::Ready(Ok(()))
      ));
    } else {
      drop(fut_b.take());
      assert_eq!(wal.key_gate_stats(), (1, 1));
      gate_round.open();
      assert!(matches!(
        fut_a.as_mut().poll(&mut Context::from_waker(noop)),
        Poll::Ready(Ok(()))
      ));
      if let Some(tc) = task_c {
        tc.await.unwrap().unwrap();
      } else if let Some(mut fc) = fut_c {
        assert!(matches!(
          fc.as_mut().poll(&mut Context::from_waker(noop)),
          Poll::Ready(Ok(()))
        ));
      }
    }

    assert_eq!(
      wal.key_gate_stats(),
      (0, 0),
      "round={round} leaked gate state"
    );
  }
}
