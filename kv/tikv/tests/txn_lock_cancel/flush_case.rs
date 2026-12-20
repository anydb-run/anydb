use super::*;

#[test]
fn force_lock_advances_for_update_ts_to_conflict_ts() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = RecordingBackend::new(None);
    {
      let mut result_li = backend.pessimistic_result_li.borrow_mut();
      result_li.push_back(Ok(PessimisticResp {
        value_li: vec![Some(b"v".to_vec())],
        force_li: vec![ForceLockResult {
          key: b"a".to_vec(),
          value: Some(b"v".to_vec()),
          conflict_ts: 105,
        }],
        ..PessimisticResp::default()
      }));
      // A concurrent writer committed at 106, one tick after the forced lock.
      result_li.push_back(Err(KvError::WriteConflict { conflict_ts: 106 }));
    }
    let mut txn = txn_with(backend.clone()).await?;
    txn.put(b"a", b"1")?;
    txn.lock(&[b"a".to_vec()], false).await?;
    assert_eq!(
      txn.state().for_update_ts(),
      105,
      "force lock must advance for_update_ts to the conflict timestamp itself"
    );
    // The next request uses 105, so a commit at 106 is still a conflict and
    // must trigger a retry instead of passing a strict `106 > 106` comparison.
    txn.lock(&[b"a".to_vec()], false).await?;
    assert_eq!(txn.state().for_update_ts(), 106);
    let req_li = backend.pessimistic_req_li.borrow();
    assert_eq!(req_li.len(), 3);
    assert_eq!(req_li[1].for_update_ts, 105);
    assert_eq!(req_li[2].for_update_ts, 106);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn uncertain_pessimistic_lock_rolls_back_only_new_keys() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let case_li = [
      ("timeout", KvError::Timeout(TimeoutKind::Lock)),
      ("disconnect", KvError::Grpc(GrpcError::Closed)),
      (
        "undetermined",
        KvError::RegionError("pessimistic lock result is undetermined"),
      ),
    ];
    for (label, err) in case_li {
      let backend = RecordingBackend::new(None);
      let mut txn = txn_with(backend.clone()).await?;
      let held_li = vec![b"held".to_vec(), b"held2".to_vec()];
      txn.ensure_primary(b"held");
      txn.lock(&held_li, false).await?;
      backend
        .pessimistic_result_li
        .borrow_mut()
        .push_back(Err(err));
      let request_li = vec![b"new".to_vec(), b"held".to_vec()];
      let result = txn.lock(&request_li, false).await;
      assert!(result.is_err(), "{label}: uncertain lock must fail");
      for _ in 0..64 {
        if !backend.pessimistic_rollback_li.borrow().is_empty() {
          break;
        }
        hio::yield_now().await;
      }
      let rollback_li = backend.pessimistic_rollback_li.borrow();
      let first = rollback_li
        .first()
        .unwrap_or_else(|| panic!("{label}: uncertain lock must roll back new keys"));
      assert_eq!(
        first,
        &vec![b"new".to_vec()],
        "{label}: rollback must contain only the new request key"
      );
      assert!(
        !first.iter().any(|key| key == b"held"),
        "{label}: held keys must never be released"
      );
      assert!(
        txn.state().has_lock(b"held"),
        "{label}: held lock stays recorded"
      );
      assert!(
        !txn.state().has_lock(b"new"),
        "{label}: failed key stays unrecorded"
      );
    }
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn pipelined_flush_keeps_four_generations_in_flight() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = RecordingBackend::new(None);
    backend.flush_gate.set(false);
    let mut txn = txn_with(backend.clone()).await?;
    for idx in 0..4_u8 {
      txn.put(format!("k{idx}").as_bytes(), b"v")?;
      txn.flush_chunk().await?;
    }
    // Let every spawned flush task reach its first poll.
    for _ in 0..8 {
      hio::yield_now().await;
    }
    assert_eq!(backend.flush_max.get(), 4);
    assert_eq!(backend.flush_started.get(), 4);
    backend.flush_gate.set(true);
    txn.commit().await?;
    assert_eq!(backend.flush_started.get(), 0);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn same_region_read_only_lock_is_fused_into_one_pc() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = RecordingBackend::new(None);
    backend.one_pc_commit.set(true);
    let mut txn = txn_with(backend.clone()).await?;
    txn.put(b"a", b"1")?;
    // A read-only pessimistic lock in the write region must not force 2PC.
    txn.lock(&[b"b".to_vec()], false).await?;
    let outcome = txn.commit().await?;
    assert_eq!(outcome.kind, CommitKind::OnePc);
    let prewrite_li = backend.prewrite_li.borrow();
    assert!(
      prewrite_li
        .iter()
        .any(|entry| entry.key == b"b" && entry.op == MutOp::Lock),
      "the read-only lock must be prewritten as Op::Lock"
    );
    assert!(
      backend.pessimistic_rollback_li.borrow().is_empty(),
      "a fused lock needs no phase-two rollback"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn failed_older_flush_chunk_keeps_a_newer_chunk_flushed() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = RecordingBackend::new(None);
    backend
      .flush_result_li
      .borrow_mut()
      .push_back(Err(KvError::Timeout(TimeoutKind::Lock)));
    let mut txn = txn_with(backend).await?;
    for (key, value) in [
      (b"a".as_slice(), b"1".as_slice()),
      (b"b".as_slice(), b"2".as_slice()),
      (b"c".as_slice(), b"3".as_slice()),
      (b"d".as_slice(), b"4".as_slice()),
    ] {
      txn.put(key, value)?;
      assert_eq!(txn.flush_chunk().await?, 1);
    }
    // The fifth chunk joins the oldest one, whose failure must not revoke the
    // keys already persisted by the newer chunks.
    txn.put(b"e", b"5")?;
    let error = txn
      .flush_chunk()
      .await
      .expect_err("the oldest chunk failed");
    assert!(matches!(error, KvError::Timeout(TimeoutKind::Lock)));
    let state = txn.state();
    assert!(state.is_flushed(), "a successful newer chunk stays flushed");
    let flushed_li = state.flushed_key_li();
    assert!(
      !flushed_li.iter().any(|key| key.as_slice() == b"a"),
      "the failed chunk key is revoked"
    );
    assert!(
      flushed_li.iter().any(|key| key.as_slice() == b"b"),
      "a key of a successful chunk survives"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn cancelled_finish_oldest_keeps_the_in_flight_generation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = RecordingBackend::new(None);
    backend.flush_gate.set(false);
    backend
      .flush_gen_result_li
      .borrow_mut()
      .push((1, Err(KvError::Timeout(TimeoutKind::Lock))));
    let mut txn = txn_with(backend.clone()).await?;
    for idx in 0..4_u8 {
      txn.put(format!("k{idx}").as_bytes(), b"v")?;
      assert_eq!(txn.flush_chunk().await?, 1);
    }
    let started = Rc::clone(&backend.flush_started);
    let ready = async move {
      while started.get() < 4 {
        hio::yield_now().await;
      }
    };
    // The fifth chunk must join the oldest generation, which is still blocked.
    txn.put(b"k4", b"v")?;
    let outcome = hio::select(txn.flush_chunk(), ready).await;
    assert!(
      matches!(outcome, Either::Right(())),
      "the fifth chunk must wait on the oldest generation"
    );
    // Release the backend: the transaction still owns the cancelled generation.
    backend.flush_gate.set(true);
    let error = txn
      .get(b"k0")
      .await
      .expect_err("a reader observes the cancelled generation failure");
    assert!(
      matches!(error, KvError::Timeout(TimeoutKind::Lock)),
      "the original failure class survives the cancellation"
    );
    let error = txn
      .commit_in_place()
      .await
      .expect_err("commit observes the cancelled generation failure");
    assert!(matches!(error, KvError::Timeout(TimeoutKind::Lock)));
    let rollback_li = Rc::clone(&backend.rollback_li);
    txn.rollback().await?;
    let mut keys = rollback_li.borrow()[0].clone();
    keys.sort();
    assert_eq!(
      keys,
      [
        b"k0".to_vec(),
        b"k1".to_vec(),
        b"k2".to_vec(),
        b"k3".to_vec(),
        b"k4".to_vec(),
      ],
      "rollback covers every flushed and buffered key exactly once"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn cancelled_finish_flush_keeps_the_first_failure() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = RecordingBackend::new(None);
    backend.flush_gate.set(false);
    backend.flush_block_from.set(2);
    backend
      .flush_gen_result_li
      .borrow_mut()
      .push((1, Err(KvError::Timeout(TimeoutKind::Lock))));
    let mut txn = txn_with(backend.clone()).await?;
    txn.put(b"a", b"1")?;
    txn.flush_chunk().await?;
    while backend.flush_done_cnt.get() < 1 {
      hio::yield_now().await;
    }
    txn.put(b"b", b"2")?;
    txn.flush_chunk().await?;
    let wait_gen = Rc::clone(&backend.flush_wait_gen);
    let blocked = async move {
      while wait_gen.get() < 2 {
        hio::yield_now().await;
      }
    };
    // The first generation already failed; the commit hangs on the second.
    let outcome = hio::select(txn.commit_in_place(), blocked).await;
    assert!(
      matches!(outcome, Either::Right(())),
      "commit must wait on the second generation"
    );
    backend.flush_gate.set(true);
    // The cancelled commit must not drop the failure or the hanging generation.
    let error = txn
      .commit_in_place()
      .await
      .expect_err("the first generation failure is not lost");
    assert!(matches!(error, KvError::Timeout(TimeoutKind::Lock)));
    let rollback_li = Rc::clone(&backend.rollback_li);
    txn.rollback().await?;
    let mut keys = rollback_li.borrow()[0].clone();
    keys.sort();
    assert_eq!(
      keys,
      [b"a".to_vec(), b"b".to_vec()],
      "rollback covers the failed and the hanging generation"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn settle_flush_restores_the_original_failure_sqlstate() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = RecordingBackend::new(None);
    backend
      .flush_result_li
      .borrow_mut()
      .push_back(Err(KvError::Timeout(TimeoutKind::Lock)));
    let mut txn = txn_with(backend).await?;
    txn.put(b"k", b"v")?;
    txn.flush_chunk().await?;
    let error = txn
      .get(b"k")
      .await
      .expect_err("a reader observes the failed chunk");
    assert!(
      matches!(error, KvError::Timeout(TimeoutKind::Lock)),
      "the original failure class is restored"
    );
    assert_eq!(error.sqlstate(), "55P03");
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
