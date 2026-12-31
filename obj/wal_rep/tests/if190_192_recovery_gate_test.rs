//! IF190/IF191/IF192 recovery, tombstone quorum, bounded resolve, and KeyGate handoff tests.

mod common;
#[path = "if190_192_recovery_gate_test/if220.rs"]
mod if220;

use std::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
  time::{Duration, Instant},
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_wal_rep::WalRepStore;
use anydb_spi_obj::{
  DeleteCond, ListPageReq, ObjErr, ObjKey, ObjResult, ObjStore, ObjStreamStore, PutCond, RangeSpec,
  StreamGetReq,
};
use common::{
  AsyncGate, HookReplica, WriterHooks, cancel_on_gate_entered, make_writer, stream_put_bytes,
  verify_all_majorities_read,
};
use hio::{spawn_local, yield_now};

async fn run_gate_op(
  wal: WalRepStore<HookReplica>,
  key: ObjKey,
  op_idx: usize,
  payload: Vec<u8>,
) -> ObjResult<()> {
  match op_idx % 3 {
    0 => wal
      .put(&key, &payload, PutCond::overwrite())
      .await
      .map(|_| ()),
    1 => stream_put_bytes(&wal, key, PutCond::overwrite(), payload)
      .await
      .map(|_| ()),
    _ => wal.delete(&key, DeleteCond::any()).await.map(|_| ()),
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
  let t_del = spawn_local(async move { w_del.delete(&kd, DeleteCond::any()).await });
  commit_gate.wait_entered().await;
  h_del.fail_slot_put_on_rep.set(Some(1));
  commit_gate.open();
  let del_err = t_del.await.unwrap().unwrap_err();
  assert!(
    matches!(del_err, ObjErr::QuorumUnavailable(_)),
    "got {del_err:?}"
  );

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
  let list_err = w_read
    .list_page(&ListPageReq::prefix("if191/", 10))
    .await
    .unwrap_err();
  assert!(
    matches!(list_err, ObjErr::QuorumUnavailable(_)),
    "got {list_err:?}"
  );
  let del2_err = w_read.delete(&key, DeleteCond::any()).await.unwrap_err();
  assert!(
    matches!(del2_err, ObjErr::QuorumUnavailable(_)),
    "got {del2_err:?}"
  );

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
  assert!(
    matches!(err1, ObjErr::UnresolvedPrepare(_)) && err1.is_transient_conflict(),
    "got {err1:?}"
  );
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
    let p2_err = t_p2.await.unwrap().unwrap_err();
    assert!(
      matches!(p2_err, ObjErr::QuorumUnavailable(_)),
      "got {p2_err:?}"
    );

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
      assert!(
        matches!(res, Err(ObjErr::UnresolvedPrepare(_))),
        "got {res:?}"
      );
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
  let clear_err = w_cf
    .put(
      &k3,
      b"should-fail-clear",
      PutCond::if_version(base3.version),
    )
    .await
    .unwrap_err();
  assert!(matches!(clear_err, ObjErr::Backend(_)), "got {clear_err:?}");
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
