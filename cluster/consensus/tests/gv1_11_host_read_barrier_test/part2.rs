use super::*;

#[test]
fn gv1_11_read_barrier_future_drop_cancels_pending_barrier() {
  let rt = new_mock_runtime();
  rt.block_on(Box::pin(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let members = [NodeId(1), NodeId(2), NodeId(3)];
    let w1 = start_quorum_witness(NodeId(1), &members, mock_core).await;
    let abort = AbortSource::new();
    let tok = abort.token();
    let deadline = Deadline::Instant(Instant::now() + Duration::from_secs(5));

    let res = timeout(Duration::from_millis(20), w1.read_barrier(deadline, &tok)).await;
    assert!(res.is_err(), "barrier without quorum must remain pending");
    assert_eq!(
      w1.pending_read_barrier_count(),
      0,
      "dropping the read barrier future must cancel its pending slotless barrier"
    );
    w1.shutdown().await;
  }));
}

#[test]
fn gv4_34_read_barrier_wakes_on_quorum_reply_without_poll() {
  let rt = new_mock_runtime();
  rt.block_on(Box::pin(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let members = [NodeId(1), NodeId(2), NodeId(3)];
    let w1 = start_quorum_witness(NodeId(1), &members, mock_core.clone()).await;
    let w2 = start_quorum_witness(NodeId(2), &members, mock_core).await;
    let addr1 = w1.local_addr();
    let addr2 = w2.local_addr();
    w1.try_set_peer_addr(NodeId(2), addr2).unwrap();
    w2.try_set_peer_addr(NodeId(1), addr1).unwrap();
    w1.set_peer_blocked(NodeId(3), true);
    w2.set_peer_blocked(NodeId(3), true);

    let abort = AbortSource::new();
    let tok = abort.token();
    let deadline = Deadline::Instant(Instant::now() + Duration::from_secs(5));
    let res = timeout(Duration::from_secs(2), w1.read_barrier(deadline, &tok))
      .await
      .expect("quorum reply must wake read barrier without timer polling");
    assert!(res.is_ok(), "{res:?}");
    w1.shutdown().await;
    w2.shutdown().await;
  }));
}

#[test]
fn gv4_34_read_barrier_wakes_on_catchup_persist_frontier_without_poll() {
  let rt = new_mock_runtime();
  rt.block_on(Box::pin(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let members = [NodeId(1), NodeId(2), NodeId(3)];
    let log1 = CrashableMemLog::new();
    let w1 =
      start_quorum_witness_with_log(NodeId(1), &members, log1.clone(), mock_core.clone()).await;
    let w2 = start_quorum_witness(NodeId(2), &members, mock_core.clone()).await;
    let w3 = start_quorum_witness(NodeId(3), &members, mock_core).await;
    let addr1 = w1.local_addr();
    let addr2 = w2.local_addr();
    let addr3 = w3.local_addr();
    w1.try_set_peer_addr(NodeId(2), addr2).unwrap();
    w1.try_set_peer_addr(NodeId(3), addr3).unwrap();
    w2.try_set_peer_addr(NodeId(1), addr1).unwrap();
    w2.try_set_peer_addr(NodeId(3), addr3).unwrap();
    w3.try_set_peer_addr(NodeId(1), addr1).unwrap();
    w3.try_set_peer_addr(NodeId(2), addr2).unwrap();

    w1.set_peer_blocked(NodeId(2), true);
    w1.set_peer_blocked(NodeId(3), true);
    w2.set_peer_blocked(NodeId(1), true);
    w3.set_peer_blocked(NodeId(1), true);

    w2.propose(b"leader-commit".to_vec()).await.unwrap();
    let dl = Instant::now() + Duration::from_secs(10);
    while w2.committed_slot() < Some(Slot(0)) || w3.committed_slot() < Some(Slot(0)) {
      assert!(
        Instant::now() < dl,
        "leader quorum must commit while node 1 is isolated"
      );
      sleep(Duration::from_millis(10)).await;
    }

    log1.pause_persist();
    w1.set_peer_blocked(NodeId(2), false);
    w1.set_peer_blocked(NodeId(3), false);
    w2.set_peer_blocked(NodeId(1), false);
    w3.set_peer_blocked(NodeId(1), false);
    timeout(Duration::from_secs(5), log1.wait_persist_paused())
      .await
      .expect("catch-up persistence must reach the paused log");

    let abort = AbortSource::new();
    let tok = abort.token();
    let deadline = Deadline::Instant(Instant::now() + Duration::from_secs(10));
    let w1_bar = Rc::clone(&w1);
    let tok_bar = tok.clone();
    let barrier = spawn_local(async move { w1_bar.read_barrier(deadline, &tok_bar).await });
    let dl = Instant::now() + Duration::from_secs(2);
    while w1.pending_read_barrier_count() == 0 {
      assert!(
        Instant::now() < dl,
        "read barrier must remain pending while persistence is paused"
      );
      sleep(Duration::from_millis(5)).await;
    }
    sleep(Duration::from_millis(100)).await;
    assert_eq!(
      w1.pending_read_barrier_count(),
      1,
      "quorum replies must not complete the barrier before the durable frontier catches up"
    );

    log1.resume_persist();
    let res = timeout(Duration::from_secs(5), barrier)
      .await
      .expect("durable frontier advance must wake read barrier without timer polling")
      .unwrap();
    assert!(res.is_ok(), "{res:?}");
    w1.shutdown().await;
    w2.shutdown().await;
    w3.shutdown().await;
  }));
}

#[test]
fn gv4_34_read_barrier_wakes_on_abort_and_fence_without_poll() {
  let rt = new_mock_runtime();
  rt.block_on(Box::pin(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let members = [NodeId(1), NodeId(2), NodeId(3)];
    let w1 = start_quorum_witness(NodeId(1), &members, mock_core.clone()).await;
    let w2 = start_quorum_witness(NodeId(2), &members, mock_core).await;
    let addr1 = w1.local_addr();
    let addr2 = w2.local_addr();
    w1.try_set_peer_addr(NodeId(2), addr2).unwrap();
    w2.try_set_peer_addr(NodeId(1), addr1).unwrap();
    w1.set_peer_blocked(NodeId(2), true);
    w1.set_peer_blocked(NodeId(3), true);
    w2.set_peer_blocked(NodeId(1), true);

    let abort = AbortSource::new();
    let tok = abort.token();
    let deadline = Deadline::Instant(Instant::now() + Duration::from_secs(5));
    let w1_abort = Rc::clone(&w1);
    let tok_abort = tok.clone();
    let barrier = spawn_local(async move { w1_abort.read_barrier(deadline, &tok_abort).await });
    let dl = Instant::now() + Duration::from_secs(2);
    while w1.pending_read_barrier_count() == 0 {
      assert!(Instant::now() < dl, "isolated read barrier must be pending");
      sleep(Duration::from_millis(5)).await;
    }
    abort.abort();
    let res = timeout(Duration::from_secs(2), barrier)
      .await
      .expect("abort token must wake read barrier without timer polling")
      .unwrap();
    assert!(
      matches!(
        res,
        Err(ConsensusDriverErr::Consensus(ConsensusErr::Fenced))
      ),
      "{res:?}"
    );

    let abort2 = AbortSource::new();
    let tok2 = abort2.token();
    let deadline2 = Deadline::Instant(Instant::now() + Duration::from_secs(5));
    let w1_fence = Rc::clone(&w1);
    let tok_fence = tok2.clone();
    let barrier = spawn_local(async move { w1_fence.read_barrier(deadline2, &tok_fence).await });
    let dl = Instant::now() + Duration::from_secs(2);
    while w1.pending_read_barrier_count() == 0 {
      assert!(
        Instant::now() < dl,
        "second isolated read barrier must be pending"
      );
      sleep(Duration::from_millis(5)).await;
    }
    w1.fence();
    let res = timeout(Duration::from_secs(2), barrier)
      .await
      .expect("fence must wake read barrier without timer polling")
      .unwrap();
    assert!(
      matches!(
        res,
        Err(ConsensusDriverErr::Consensus(ConsensusErr::Fenced))
      ),
      "{res:?}"
    );
    w1.shutdown().await;
    w2.shutdown().await;
  }));
}

#[test]
fn gv4_34_read_barrier_wakes_on_shutdown_without_poll() {
  let rt = new_mock_runtime();
  rt.block_on(Box::pin(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let members = [NodeId(1), NodeId(2), NodeId(3)];
    let w1 = start_quorum_witness(NodeId(1), &members, mock_core.clone()).await;
    let w2 = start_quorum_witness(NodeId(2), &members, mock_core).await;
    let addr1 = w1.local_addr();
    let addr2 = w2.local_addr();
    w1.try_set_peer_addr(NodeId(2), addr2).unwrap();
    w2.try_set_peer_addr(NodeId(1), addr1).unwrap();
    w1.set_peer_blocked(NodeId(2), true);
    w1.set_peer_blocked(NodeId(3), true);
    w2.set_peer_blocked(NodeId(1), true);

    let abort = AbortSource::new();
    let tok = abort.token();
    let deadline = Deadline::Instant(Instant::now() + Duration::from_secs(5));
    let w1_bar = Rc::clone(&w1);
    let tok_bar = tok.clone();
    let barrier = spawn_local(async move { w1_bar.read_barrier(deadline, &tok_bar).await });
    let dl = Instant::now() + Duration::from_secs(2);
    while w1.pending_read_barrier_count() == 0 {
      assert!(
        Instant::now() < dl,
        "isolated read barrier must be pending before shutdown"
      );
      sleep(Duration::from_millis(5)).await;
    }
    let w1_shut = Rc::clone(&w1);
    let shutdown = spawn_local(async move { w1_shut.shutdown().await });
    let res = timeout(Duration::from_secs(2), barrier)
      .await
      .expect("shutdown must wake read barrier without timer polling")
      .unwrap();
    assert!(matches!(res, Err(ConsensusDriverErr::Closed)), "{res:?}");
    shutdown.await.unwrap();
    w2.shutdown().await;
  }));
}

#[test]
fn gv1_11_verify_read_barrier_survives_two_read_only_restarts_and_requires_quorum() {
  let rt = new_mock_runtime();
  rt.block_on(Box::pin(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let members = [NodeId(1), NodeId(2), NodeId(3)];
    let log1 = CrashableMemLog::new();
    let log2 = CrashableMemLog::new();
    let log3 = CrashableMemLog::new();
    let w1 =
      start_quorum_witness_with_log(NodeId(1), &members, log1.clone(), mock_core.clone()).await;
    let w2 =
      start_quorum_witness_with_log(NodeId(2), &members, log2.clone(), mock_core.clone()).await;
    let w3 = start_quorum_witness_with_log(NodeId(3), &members, log3, mock_core.clone()).await;
    let (addr1, addr2, addr3) = (w1.local_addr(), w2.local_addr(), w3.local_addr());
    w1.try_set_peer_addr(NodeId(2), addr2).unwrap();
    w1.try_set_peer_addr(NodeId(3), addr3).unwrap();
    w2.try_set_peer_addr(NodeId(1), addr1).unwrap();
    w2.try_set_peer_addr(NodeId(3), addr3).unwrap();
    w3.try_set_peer_addr(NodeId(1), addr1).unwrap();
    w3.try_set_peer_addr(NodeId(2), addr2).unwrap();

    let host1 = Rc::new(RefCell::new(WitnessLeaseHost::new(
      Rc::clone(&w1),
      NoopTopoSink,
    )));
    let abort1 = AbortSource::new();
    let tok1 = abort1.token();
    let notify1 = w1.event_notify();
    let pump_host1 = Rc::clone(&host1);
    let pump_tok1 = tok1.clone();
    let pump1 = spawn_local(async move {
      loop {
        match select(pump_tok1.aborted(), notify1.notified()).await {
          Either::Left(()) => break,
          Either::Right(()) => pump_host1.borrow_mut().drain_events(),
        }
      }
    });

    assert!(matches!(
      WitnessLeaseHost::execute_op(
        &host1,
        WitnessLeaseOp::BeginHandoff {
          shard: 21,
          owner: 8,
        },
        &tok1,
      )
      .await,
      LeaseRpcResp::Grant {
        owner: 8,
        epoch: 1,
        ..
      }
    ));
    assert!(matches!(
      WitnessLeaseHost::execute_op(
        &host1,
        WitnessLeaseOp::Publish {
          shard: 21,
          owner: 8,
          epoch: 1,
          ttl_ms: 5_000,
        },
        &tok1,
      )
      .await,
      LeaseRpcResp::Grant {
        owner: 8,
        epoch: 1,
        seq: 1,
        ..
      }
    ));
    assert_eq!(w1.committed_slot(), Some(Slot(1)));

    abort1.abort();
    let _ = pump1.await;
    w1.shutdown().await;
    drop(host1);

    // First read-only restart: recover the lease state and persist a new incarnation.
    let w1b =
      start_quorum_witness_with_log(NodeId(1), &members, log1.reboot(), mock_core.clone()).await;
    let addr1b = w1b.local_addr();
    w1b.try_set_peer_addr(NodeId(2), addr2).unwrap();
    w1b.try_set_peer_addr(NodeId(3), addr3).unwrap();
    w2.try_set_peer_addr(NodeId(1), addr1b).unwrap();
    w3.try_set_peer_addr(NodeId(1), addr1b).unwrap();
    let host1b = Rc::new(RefCell::new(WitnessLeaseHost::new(
      Rc::clone(&w1b),
      NoopTopoSink,
    )));
    host1b.borrow_mut().drain_events();
    assert_eq!(w1b.committed_slot(), Some(Slot(1)));
    assert_eq!(
      host1b.borrow().view_resp(anydb_spi_type::ShardId(21)),
      LeaseRpcResp::View(Some(WireLeaseView {
        fenced_epoch: 1,
        owner: Some(8),
        epoch: 1,
        seq: 1,
        ttl_ms: 5_000,
      }))
    );

    // Without a fresh majority every read barrier times out after restart.
    w1b.set_peer_blocked(NodeId(2), true);
    w1b.set_peer_blocked(NodeId(3), true);
    let abort_timeout = AbortSource::new();
    let tok_timeout = abort_timeout.token();
    let deadline = Deadline::Instant(Instant::now() + Duration::from_millis(50));
    let res = timeout(
      Duration::from_secs(1),
      w1b.read_barrier(deadline, &tok_timeout),
    )
    .await
    .expect("isolated post-restart barrier cannot hang past its deadline");
    assert!(matches!(res, Err(ConsensusDriverErr::NoQuorum)), "{res:?}");
    w1b.set_peer_blocked(NodeId(2), false);
    w1b.set_peer_blocked(NodeId(3), false);

    let abort_b = AbortSource::new();
    let tok_b = abort_b.token();
    let notify_b = w1b.event_notify();
    let pump_host_b = Rc::clone(&host1b);
    let pump_tok_b = tok_b.clone();
    let pump_b = spawn_local(async move {
      loop {
        match select(pump_tok_b.aborted(), notify_b.notified()).await {
          Either::Left(()) => break,
          Either::Right(()) => pump_host_b.borrow_mut().drain_events(),
        }
      }
    });
    let verified = WitnessLeaseHost::execute_op(
      &host1b,
      WitnessLeaseOp::Verify {
        shard: 21,
        owner: 8,
        epoch: 1,
        expected_gen: 1,
      },
      &tok_b,
    )
    .await;
    assert_eq!(verified, LeaseRpcResp::Unit);
    assert_eq!(w1b.committed_slot(), Some(Slot(1)));

    abort_b.abort();
    let _ = pump_b.await;
    w1b.shutdown().await;
    drop(host1b);

    // Second read-only restart from the same log must advance incarnation again.
    let w1c = start_quorum_witness_with_log(NodeId(1), &members, log1.reboot(), mock_core).await;
    let addr1c = w1c.local_addr();
    w1c.try_set_peer_addr(NodeId(2), addr2).unwrap();
    w1c.try_set_peer_addr(NodeId(3), addr3).unwrap();
    w2.try_set_peer_addr(NodeId(1), addr1c).unwrap();
    w3.try_set_peer_addr(NodeId(1), addr1c).unwrap();
    let host1c = Rc::new(RefCell::new(WitnessLeaseHost::new(
      Rc::clone(&w1c),
      NoopTopoSink,
    )));
    host1c.borrow_mut().drain_events();
    assert_eq!(w1c.committed_slot(), Some(Slot(1)));
    let abort_c = AbortSource::new();
    let tok_c = abort_c.token();
    let notify_c = w1c.event_notify();
    let pump_host_c = Rc::clone(&host1c);
    let pump_tok_c = tok_c.clone();
    let pump_c = spawn_local(async move {
      loop {
        match select(pump_tok_c.aborted(), notify_c.notified()).await {
          Either::Left(()) => break,
          Either::Right(()) => pump_host_c.borrow_mut().drain_events(),
        }
      }
    });
    let verified = WitnessLeaseHost::execute_op(
      &host1c,
      WitnessLeaseOp::Verify {
        shard: 21,
        owner: 8,
        epoch: 1,
        expected_gen: 1,
      },
      &tok_c,
    )
    .await;
    assert_eq!(verified, LeaseRpcResp::Unit);
    let (slotless, wal_slots) = host1c.borrow().read_barrier_stats();
    assert_eq!(slotless, 1);
    assert_eq!(wal_slots, 0);
    assert_eq!(w1c.committed_slot(), Some(Slot(1)));

    abort_c.abort();
    let _ = pump_c.await;

    let mut recovered_log = log1.reboot();
    let records = recovered_log.load().await.unwrap();
    let inc_li: Vec<u64> = records
      .iter()
      .filter_map(|rec| match rec {
        PersistRecord::Incarnation(inc) => Some(*inc),
        _ => None,
      })
      .collect();
    assert_eq!(inc_li, vec![1, 2, 3]);

    w1c.shutdown().await;
    w2.shutdown().await;
    w3.shutdown().await;
  }));
}
