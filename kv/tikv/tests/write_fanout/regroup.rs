//! Regroup, cancellation, and spawn-failure acceptance tests for bounded fan-out.

use std::{
  cell::{Cell, RefCell},
  error::Error,
  future::Future,
  pin::pin,
  rc::Rc,
  task::{Context, Poll, Waker},
  time::{Duration, Instant},
};

use anydb_base::TimeoutBudget;
use anydb_kv::{
  KvError, LocalRegionCache, TiKvClient,
  rpc::{
    CheckSecondaryReq, CommitReq, FlushReq, KvTxnRpc, PessimisticReq, PrewriteReq, RollbackReq,
  },
};
use anydb_kv_proto::{
  errorpb::{EpochNotMatch, Error as RegionError, UndeterminedResult},
  kvrpcpb::{
    CheckSecondaryLocksResponse, CommitResponse, FlushResponse, PessimisticLockResponse,
    PrewriteResponse,
  },
  tikvpb::{BatchReq, BatchResp, batch_req, batch_resp},
};
use hio::{
  Either, Runtime, select,
  sync::{AbortSource, Notify},
  time::sleep,
  try_spawn_local, yield_now,
};

use super::{
  FanoutHarness,
  batch_h2::{PollCountFut, TestResult, inspect_batch_req, ok_batch_resp},
  make_key_li, make_mutation_li, pd_region, rollback_err_batch_resp, test_codec,
};

fn region_err_batch_resp(req: &BatchReq, region_error: RegionError) -> BatchResp {
  if matches!(
    req.cmd.as_ref(),
    Some(batch_req::Cmd::BatchRollback(_) | batch_req::Cmd::PessimisticRollback(_))
  ) {
    return rollback_err_batch_resp(req, region_error);
  }
  let err = Some(Box::new(region_error));
  let cmd = match req.cmd.as_ref() {
    Some(batch_req::Cmd::Prewrite(_)) => batch_resp::Cmd::Prewrite(PrewriteResponse {
      region_error: err,
      ..PrewriteResponse::default()
    }),
    Some(batch_req::Cmd::Flush(_)) => batch_resp::Cmd::Flush(FlushResponse {
      region_error: err,
      ..FlushResponse::default()
    }),
    Some(batch_req::Cmd::Commit(_)) => batch_resp::Cmd::Commit(CommitResponse {
      region_error: err,
      ..CommitResponse::default()
    }),
    Some(batch_req::Cmd::PessimisticLock(_)) => {
      batch_resp::Cmd::PessimisticLock(PessimisticLockResponse {
        region_error: err,
        ..PessimisticLockResponse::default()
      })
    }
    Some(batch_req::Cmd::CheckSecondaryLocks(_)) => {
      batch_resp::Cmd::CheckSecondaryLocks(CheckSecondaryLocksResponse {
        region_error: err,
        ..CheckSecondaryLocksResponse::default()
      })
    }
    _ => batch_resp::Cmd::Empty(Default::default()),
  };
  BatchResp { cmd: Some(cmd) }
}

#[test]
fn error_before_success_regroup_skips_succeeded_keys() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let key_li = make_key_li('k', 4);
    let codec = test_codec();
    let phys_li: Vec<Vec<u8>> = key_li.iter().map(|k| codec.pack_key(k)).collect();

    let split_epoch = RegionError {
      epoch_not_match: Some(Box::new(EpochNotMatch {
        current_region_li: vec![
          pd_region(10, &phys_li[0], &phys_li[2], 1, 2)
            .region
            .expect("split region 10"),
          pd_region(2, &phys_li[2], &phys_li[3], 1, 1)
            .region
            .expect("region 2"),
        ],
      })),
      ..RegionError::default()
    };

    let harness = FanoutHarness::start(Rc::new(move |_, req| {
      let region_id = inspect_batch_req(&req).region_id;
      if region_id == 2 {
        // Region 2 must fail before regions 3 and 4 report success.
        let resp = region_err_batch_resp(&req, split_epoch.clone());
        return Box::pin(async move { resp });
      }
      Box::pin(async move {
        sleep(Duration::from_millis(8)).await;
        ok_batch_resp(&req)
      })
    }))
    .await?;

    *harness.pd_region_li.borrow_mut() = vec![
      pd_region(1, &[], &phys_li[1], 1, 1),
      pd_region(10, &phys_li[1], &phys_li[2], 1, 2),
      pd_region(3, &phys_li[2], &phys_li[3], 1, 1),
      pd_region(4, &phys_li[3], &[], 1, 1),
    ];

    let reset = || {
      *harness.client.cache().borrow_mut() = LocalRegionCache::new(64);
      harness.seed_cache(&key_li);
      harness.store.stat.reset();
    };

    let check_no_duplicate = |label: &str| {
      let sent = harness.store.stat.key_li.borrow();
      let cnt_k2 = sent.iter().filter(|k| *k == &phys_li[2]).count();
      let cnt_k3 = sent.iter().filter(|k| *k == &phys_li[3]).count();
      assert_eq!(
        cnt_k2, 1,
        "{label}: succeeded sibling key k2 must not be resent"
      );
      assert_eq!(
        cnt_k3, 1,
        "{label}: succeeded sibling key k3 must not be resent"
      );
      let cnt_k1 = sent.iter().filter(|k| *k == &phys_li[1]).count();
      assert_eq!(
        cnt_k1, 2,
        "{label}: failed region key k1 must retry once after split"
      );
    };

    // 1. Commit (k0 primary commits first; k1/k2/k3 are secondaries).
    reset();
    harness
      .client
      .commit(CommitReq {
        key_li: key_li.clone(),
        start_ts: 400,
        commit_ts: 405,
        primary: key_li[0].clone(),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await?;
    check_no_duplicate("commit");

    // 2. Rollback.
    reset();
    harness
      .client
      .rollback(RollbackReq {
        key_li: key_li.clone(),
        start_ts: 400,
        for_update_ts: 0,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await?;
    check_no_duplicate("rollback");

    // 3. Pessimistic rollback.
    reset();
    harness
      .client
      .pessimistic_rollback(RollbackReq {
        key_li: key_li.clone(),
        start_ts: 400,
        for_update_ts: 400,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await?;
    check_no_duplicate("pessimistic_rollback");

    // 4. Prewrite.
    reset();
    let mutation_li = Rc::new(make_mutation_li(&key_li, &[b'v'; 16]));
    let prewrite_poll = Rc::new(Cell::new(0_usize));
    let pw = PollCountFut::new(
      Box::pin(harness.client.prewrite(PrewriteReq {
        mutation_li: Rc::clone(&mutation_li),
        primary: key_li[0].clone(),
        secondary_li: Vec::new(),
        start_ts: 410,
        lock_ttl: 3_000,
        txn_size: 4,
        min_commit_ts: 0,
        try_one_pc: false,
        use_async_commit: false,
        max_commit_ts: 0,
        for_update_ts: 0,
        txn_source: 0,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })),
      Rc::clone(&prewrite_poll),
    )
    .await?;
    assert_eq!(pw.region_cnt, 4);
    assert!(prewrite_poll.get() > 0 && prewrite_poll.get() < 64);
    check_no_duplicate("prewrite");

    // 5. Flush.
    reset();
    harness
      .client
      .flush(FlushReq {
        mutation_li,
        primary: key_li[0].clone(),
        start_ts: 410,
        generation: 1,
        min_commit_ts: 411,
        lock_ttl: 3_000,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await?;
    check_no_duplicate("flush");

    // 6. CheckSecondaryLocks.
    reset();
    harness
      .client
      .check_secondary_lock(CheckSecondaryReq {
        key_li: phys_li.clone(),
        start_ts: 410,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await?;
    check_no_duplicate("check_secondary_lock");

    // 7. PessimisticLock.
    reset();
    harness
      .client
      .pessimistic_lock(PessimisticReq {
        key_li: key_li.clone(),
        held_key_li: Vec::new(),
        primary: key_li[0].clone(),
        start_ts: 420,
        lock_ttl: 3_000,
        for_update_ts: 420,
        wait_timeout: 1_000,
        force_single: false,
        return_value: false,
        first_lock: true,
        is_shared: false,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await?;
    check_no_duplicate("pessimistic_lock");

    harness.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn uncertain_pessimistic_region_rolls_back_new_keys_only() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let key_li = make_key_li('k', 2);
    let codec = test_codec();
    let phys_li: Vec<Vec<u8>> = key_li.iter().map(|k| codec.pack_key(k)).collect();
    let rollback_key_li = Rc::new(RefCell::new(Vec::<Vec<u8>>::new()));
    let rollback_h = Rc::clone(&rollback_key_li);
    let undetermined = RegionError {
      undetermined_result: Some(Box::new(UndeterminedResult {
        message: String::from("pessimistic lock reply lost"),
      })),
      ..RegionError::default()
    };
    let harness = FanoutHarness::start(Rc::new(move |_, req| {
      let rollback_h = Rc::clone(&rollback_h);
      let undetermined = undetermined.clone();
      let info = inspect_batch_req(&req);
      Box::pin(async move {
        if info.cmd_name == "pessimistic_lock" {
          return region_err_batch_resp(&req, undetermined);
        }
        if info.cmd_name == "pessimistic_rollback" {
          rollback_h.borrow_mut().extend(info.key_li);
        }
        ok_batch_resp(&req)
      })
    }))
    .await?;
    *harness.pd_region_li.borrow_mut() = vec![
      pd_region(1, &[], &phys_li[1], 1, 1),
      pd_region(2, &phys_li[1], &[], 1, 1),
    ];
    harness.seed_cache(&key_li);
    let err = harness
      .client
      .pessimistic_lock(PessimisticReq {
        key_li: key_li.clone(),
        held_key_li: vec![key_li[1].clone()],
        primary: key_li[0].clone(),
        start_ts: 700,
        lock_ttl: 3_000,
        for_update_ts: 700,
        wait_timeout: 1_000,
        force_single: false,
        return_value: false,
        first_lock: true,
        is_shared: false,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await
      .expect_err("undetermined pessimistic lock must fail");
    assert!(matches!(err, KvError::RegionError(_)));
    for _ in 0..64 {
      if !rollback_key_li.borrow().is_empty() {
        break;
      }
      yield_now().await;
    }
    {
      let rolled = rollback_key_li.borrow();
      assert!(
        rolled.contains(&phys_li[0]),
        "the new region key must be rolled back"
      );
      assert!(
        !rolled.contains(&phys_li[1]),
        "the held key must not be rolled back"
      );
    }
    harness.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })?;
  Ok(())
}

#[test]
fn timed_out_pessimistic_region_rolls_back_new_keys_only() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let key_li = make_key_li('m', 2);
    let codec = test_codec();
    let phys_li: Vec<Vec<u8>> = key_li.iter().map(|k| codec.pack_key(k)).collect();
    let rollback_key_li = Rc::new(RefCell::new(Vec::<Vec<u8>>::new()));
    let rollback_h = Rc::clone(&rollback_key_li);
    let harness = FanoutHarness::start(Rc::new(move |_, req| {
      let rollback_h = Rc::clone(&rollback_h);
      let info = inspect_batch_req(&req);
      Box::pin(async move {
        if info.cmd_name == "pessimistic_lock" {
          sleep(Duration::from_millis(200)).await;
        }
        if info.cmd_name == "pessimistic_rollback" {
          rollback_h.borrow_mut().extend(info.key_li);
        }
        ok_batch_resp(&req)
      })
    }))
    .await?;
    *harness.pd_region_li.borrow_mut() = vec![
      pd_region(1, &[], &phys_li[1], 1, 1),
      pd_region(2, &phys_li[1], &[], 1, 1),
    ];
    harness.seed_cache(&key_li);
    let err = harness
      .client
      .pessimistic_lock(PessimisticReq {
        key_li: key_li.clone(),
        held_key_li: vec![key_li[1].clone()],
        primary: key_li[0].clone(),
        start_ts: 710,
        lock_ttl: 3_000,
        for_update_ts: 710,
        wait_timeout: 1_000,
        force_single: false,
        return_value: false,
        first_lock: true,
        is_shared: false,
        budget: TimeoutBudget::new(
          Some(Instant::now() + Duration::from_millis(30)),
          None,
          None,
        ),
        now: Instant::now(),
        request_source: None,
      })
      .await
      .expect_err("timed out pessimistic lock must fail");
    assert!(matches!(err, KvError::Timeout(_)));
    for _ in 0..64 {
      if !rollback_key_li.borrow().is_empty() {
        break;
      }
      yield_now().await;
    }
    {
      let rolled = rollback_key_li.borrow();
      assert!(
        rolled.contains(&phys_li[0]),
        "the timed out region key must be rolled back"
      );
      assert!(
        !rolled.contains(&phys_li[1]),
        "the held key must not be rolled back"
      );
    }
    harness.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })?;
  Ok(())
}

#[test]
fn cancel_spawn_failure_and_split_regroup_leave_no_orphan_tasks() -> TestResult {
  // 1. Outside runtime (NoExecutor): multi-region spawn fails cleanly without panic.
  {
    let rt = Runtime::new()?;
    let client = rt.block_on(async {
      let harness = FanoutHarness::start(Rc::new(|_, req| {
        Box::pin(async move { ok_batch_resp(&req) })
      }))
      .await?;
      let key_li = make_key_li('k', 4);
      harness.seed_cache(&key_li);
      let client = harness.client.clone();
      harness.shutdown().await;
      Ok::<TiKvClient, Box<dyn Error>>(client)
    })?;
    let key_li = make_key_li('k', 4);
    let mut fut = pin!(client.rollback(RollbackReq {
      key_li,
      start_ts: 500,
      for_update_ts: 0,
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
    }));
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    match fut.as_mut().poll(&mut cx) {
      Poll::Ready(Err(KvError::RegionError(msg))) => {
        assert!(
          msg.contains("spawn failed"),
          "got unexpected message: {msg}"
        );
      }
      other => return Err(format!("expected spawn failure outside runtime, got {other:?}").into()),
    }
  }

  // 2. Cancellation (AbortSource + Future Drop) and partial spawn failure inside runtime.
  let rt = Runtime::new()?;
  rt.block_on(async {
    let gate = Rc::new(Notify::new());
    let gate_open = Rc::new(Cell::new(false));
    let block_first = Rc::new(Cell::new(true));
    let gate_h = Rc::clone(&gate);
    let open_h = Rc::clone(&gate_open);
    let block_first_h = Rc::clone(&block_first);
    let rollback_seen = Rc::new(Notify::new());
    let rollback_seen_h = Rc::clone(&rollback_seen);

    let harness = FanoutHarness::start(Rc::new(move |_, req| {
      let info = inspect_batch_req(&req);
      let region_id = info.region_id;
      let cmd_name = info.cmd_name;
      let gate_h = Rc::clone(&gate_h);
      let open_h = Rc::clone(&open_h);
      let block_first_h = Rc::clone(&block_first_h);
      let rollback_seen_h = Rc::clone(&rollback_seen_h);
      Box::pin(async move {
        if cmd_name == "pessimistic_rollback" {
          rollback_seen_h.notify_one();
          return ok_batch_resp(&req);
        }
        let should_block = block_first_h.get() || region_id > 1;
        if should_block && !open_h.get() {
          gate_h.notified().await;
        }
        ok_batch_resp(&req)
      })
    }))
    .await?;

    let w = TiKvClient::WRITE_REGION_CONCURRENCY;
    let key_li = make_key_li('k', w + 4);
    harness.seed_cache(&key_li);

    // 2a. AbortSource cancellation mid-fanout.
    let abort_src = AbortSource::new();
    let abort_client = harness.client.clone().with_abort(Some(abort_src.token()));
    let rollback_task = try_spawn_local({
      let key_li = key_li.clone();
      async move {
        abort_client
          .rollback(RollbackReq {
            key_li,
            start_ts: 600,
            for_update_ts: 0,
            budget: TimeoutBudget::empty(),
            now: Instant::now(),
          })
          .await
      }
    })
    .map_err(|_| KvError::RegionError("spawn rollback failed"))?;
    while harness.store.stat.req_cnt.get() < w {
      yield_now().await;
    }
    abort_src.abort();
    let cancel_res = rollback_task
      .await
      .map_err(|_| KvError::RegionError("join"))?;
    assert!(cancel_res.is_err());
    // Pending W..W+4 must never have been admitted.
    assert_eq!(harness.store.stat.req_cnt.get(), w);
    gate_open.set(true);
    gate.notify_waiter_li();
    for _ in 0..8 {
      yield_now().await;
    }
    assert_eq!(harness.store.stat.active_cnt.get(), 0);
    assert_eq!(harness.store.stat.req_cnt.get(), w);

    // 2b. Future drop via select on pessimistic_lock: acquired region 1 lock must roll back.
    block_first.set(false);
    gate_open.set(false);
    harness.store.stat.reset();
    let lock_fut = harness.client.pessimistic_lock(PessimisticReq {
      key_li: key_li[..4].to_vec(),
      held_key_li: Vec::new(),
      primary: key_li[0].clone(),
      start_ts: 610,
      lock_ttl: 3_000,
      for_update_ts: 610,
      wait_timeout: 1_000,
      force_single: false,
      return_value: false,
      first_lock: true,
      is_shared: false,
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
      request_source: None,
    });
    let usage_before = harness.client.usage().write_byte_cnt;
    let wait_inflight = async {
      while harness.store.stat.req_cnt.get() < 4 || harness.store.stat.active_cnt.get() > 3 {
        yield_now().await;
      }
      // Region 1 records the write byte count after registering its locked key,
      // so this observes both reply delivery and registration before cancellation.
      while harness.client.usage().write_byte_cnt <= usage_before {
        yield_now().await;
      }
    };
    assert!(matches!(
      select(lock_fut, wait_inflight).await,
      Either::Right(())
    ));
    rollback_seen.notified().await;
    assert!(
      harness
        .store
        .stat
        .cmd_li
        .borrow()
        .contains(&"pessimistic_rollback"),
      "cancelled pessimistic_lock must roll back acquired locks"
    );
    assert_eq!(
      harness.client.lock_cleanup_fail_cnt(),
      0,
      "cancellation cleanup must not record a cleanup failure"
    );
    gate_open.set(true);
    gate.notify_waiter_li();
    for _ in 0..8 {
      yield_now().await;
    }
    assert_eq!(harness.store.stat.active_cnt.get(), 0);

    // 2c. Partial spawn failure on refill after region 1 succeeded: abort in-flight region 2 & rollback region 1!
    gate_open.set(false);
    harness.store.stat.reset();
    let capped_client = harness
      .client
      .clone()
      .with_write_fanout(2, 1024 * 1024)
      .with_write_spawn_cap(2);
    let err = capped_client
      .pessimistic_lock(PessimisticReq {
        key_li: key_li[..4].to_vec(),
        held_key_li: Vec::new(),
        primary: key_li[0].clone(),
        start_ts: 620,
        lock_ttl: 3_000,
        for_update_ts: 620,
        wait_timeout: 1_000,
        force_single: false,
        return_value: false,
        first_lock: true,
        is_shared: false,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await
      .expect_err("spawn cap 2 over 4 regions must fail");
    assert!(matches!(err, KvError::RegionError(_)));
    assert!(
      harness
        .store
        .stat
        .cmd_li
        .borrow()
        .contains(&"pessimistic_rollback"),
      "spawn failure must roll back keys locked by earlier region"
    );
    gate_open.set(true);
    gate.notify_waiter_li();
    for _ in 0..8 {
      yield_now().await;
    }
    assert_eq!(harness.store.stat.active_cnt.get(), 0);

    harness.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}
