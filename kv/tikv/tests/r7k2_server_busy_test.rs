//! H2 mock-store tests for TiKV overload rejection.
//!
//! A `ServerIsBusy` reply must keep the cached route, stay bounded by the retry
//! policy, never be amplified by outer regroup loops, and respect the caller's
//! deadline and abort token.

#[path = "support/batch_h2.rs"]
mod batch_h2;
#[path = "support/r7k2_fixture.rs"]
mod fixture;
pub mod support;

use std::{
  cell::{Cell, RefCell},
  error::Error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{FlowError, TimeoutBudget, TimeoutKind};
use anydb_kv::{
  GetReq, KvClient, KvError, LocalRegionCache, MutationEntry, ReadMode, RegionRecovery, TxnCfg,
  recover_region_error,
  rpc::{
    CheckSecondaryReq, CommitReq, FlushReq, KvTxnRpc, PessimisticReq, PrewriteReq, ResolveLockReq,
    RollbackReq,
  },
};
use anydb_kv_proto::{
  errorpb::{
    DiskFull, Error as RegionError, MaxTimestampNotSynced, NotLeader, ReadIndexNotReady,
    ServerIsBusy,
  },
  kvrpcpb::{CheckTxnStatusResponse, CommitResponse, GetResponse, PrewriteResponse},
  metapb::Peer,
  tikvpb::{BatchResp, batch_req, batch_resp},
};
use batch_h2::{PollCountFut, StoreHandler, TestResult, inspect_batch_req};
use fixture::{
  Harness, MAX_ATTEMPT, assert_busy_exhausted, busy_backoff_cfg, busy_batch_resp, get_req,
  retry_cfg, test_codec, undetermined_err,
};
use hio::{Runtime, sync::AbortSource, time::sleep, try_spawn_local};
use ihash::HashMap;
use support::seed_region_cache;

#[test]
fn recover_overload_preserves_route_but_stale_topology_evicts() {
  let codec = test_codec();
  let key_li = vec![b"k1".to_vec(), b"k2".to_vec()];
  let mut cache = LocalRegionCache::new(64);
  seed_region_cache(&mut cache, &codec, &key_li, 1);
  let meta = cache.by_id(1).expect("seeded region");

  let overload_li = [
    RegionError {
      server_is_busy: Some(Box::new(ServerIsBusy {
        reason: String::from("busy"),
        backoff_ms: 5,
        estimated_wait_ms: 10,
        applied_index: 1,
      })),
      ..RegionError::default()
    },
    RegionError {
      max_timestamp_not_synced: Some(Box::new(MaxTimestampNotSynced {})),
      ..RegionError::default()
    },
    RegionError {
      read_index_not_ready: Some(Box::new(ReadIndexNotReady {
        reason: String::from("not ready"),
        region_id: 1,
      })),
      ..RegionError::default()
    },
    RegionError {
      disk_full: Some(Box::new(DiskFull {
        store_id_li: vec![1],
        reason: String::from("full"),
      })),
      ..RegionError::default()
    },
  ];
  for error in &overload_li {
    assert_eq!(
      recover_region_error(&mut cache, &meta, error).expect("overload recovery"),
      RegionRecovery::Overloaded
    );
    assert!(
      cache.by_id(1).is_some(),
      "overload rejection evicted the cached route"
    );
  }

  // Contrast: a topology error without a replacement leader must still evict
  // the stale mapping so the next attempt resolves it from PD.
  let stale = RegionError {
    not_leader: Some(Box::new(NotLeader {
      region_id: 1,
      leader: None,
    })),
    ..RegionError::default()
  };
  assert_eq!(
    recover_region_error(&mut cache, &meta, &stale).expect("stale recovery"),
    RegionRecovery::Invalidated
  );
  assert!(cache.by_id(1).is_none());

  // A leader-bearing `NotLeader` updates inline instead of evicting.
  let mut fresh = LocalRegionCache::new(64);
  seed_region_cache(&mut fresh, &codec, &key_li, 1);
  let fresh_meta = fresh.by_id(1).expect("seeded region");
  let peer = Peer {
    id: 2,
    store_id: 2,
    role: 0,
    is_witness: false,
  };
  let moved = RegionError {
    not_leader: Some(Box::new(NotLeader {
      region_id: 1,
      leader: Some(peer),
    })),
    ..RegionError::default()
  };
  assert_eq!(
    recover_region_error(&mut fresh, &fresh_meta, &moved).expect("leader recovery"),
    RegionRecovery::LeaderChanged
  );
  let cached = fresh.by_id(1).expect("route still cached");
  assert_eq!(cached.store_id, 2);
  assert_eq!(cached.leader.map(|leader| leader.store_id), Some(2));
}

#[test]
fn server_busy_keeps_route_and_never_regroups() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let key_li = vec![b"k1".to_vec(), b"k2".to_vec()];
    let harness = Harness::start(
      Rc::new(|_, req| Box::pin(async move { busy_batch_resp(&req, 0) })),
      &key_li,
      retry_cfg(MAX_ATTEMPT),
    )
    .await?;
    let client = harness.client.clone();
    let k1 = key_li[0].clone();
    let phys_k1 = harness.codec.pack_key(&k1);

    // Point read through the regroup-capable `get_one` path.
    let err = client
      .get(get_req(&k1))
      .await
      .expect_err("busy read must fail after retry exhaustion");
    assert_busy_exhausted(&err);
    assert_eq!(harness.store.stat.req_cnt.get(), MAX_ATTEMPT as usize);
    assert!(harness.cache_has(&key_li), "busy read evicted the route");

    // Pessimistic lock must not multiply its inner attempts through regroup.
    harness.store.stat.reset();
    let err = client
      .pessimistic_lock(PessimisticReq {
        key_li: vec![k1.clone()],
        held_key_li: Vec::new(),
        primary: k1.clone(),
        start_ts: 100,
        lock_ttl: 3_000,
        for_update_ts: 100,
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
      .expect_err("busy lock must fail after retry exhaustion");
    assert_busy_exhausted(&err);
    assert_eq!(harness.store.stat.req_cnt.get(), MAX_ATTEMPT as usize);
    assert!(harness.cache_has(&key_li), "busy lock evicted the route");

    // Ordinary two-phase prewrite.
    harness.store.stat.reset();
    let err = client
      .prewrite(PrewriteReq {
        mutation_li: Rc::new(vec![MutationEntry::put(&k1, b"v1")]),
        primary: k1.clone(),
        secondary_li: Vec::new(),
        start_ts: 110,
        lock_ttl: 3_000,
        txn_size: 1,
        min_commit_ts: 0,
        try_one_pc: false,
        use_async_commit: false,
        max_commit_ts: 0,
        for_update_ts: 0,
        txn_source: 0,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await
      .expect_err("busy prewrite must fail after retry exhaustion");
    assert_busy_exhausted(&err);
    assert_eq!(harness.store.stat.req_cnt.get(), MAX_ATTEMPT as usize);
    assert!(
      harness.cache_has(&key_li),
      "busy prewrite evicted the route"
    );

    // Pipelined flush.
    harness.store.stat.reset();
    let err = client
      .flush(FlushReq {
        mutation_li: Rc::new(vec![MutationEntry::put(&k1, b"v1")]),
        primary: k1.clone(),
        start_ts: 120,
        generation: 1,
        min_commit_ts: 121,
        lock_ttl: 3_000,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await
      .expect_err("busy flush must fail after retry exhaustion");
    assert_busy_exhausted(&err);
    assert_eq!(harness.store.stat.req_cnt.get(), MAX_ATTEMPT as usize);
    assert!(harness.cache_has(&key_li), "busy flush evicted the route");

    // Secondary cleanup paths: rollback, pessimistic rollback, resolve lock
    // and secondary lock probes.
    for label in [
      "rollback",
      "pessimistic_rollback",
      "resolve",
      "check_secondary",
    ] {
      harness.store.stat.reset();
      harness.reseed(&key_li);
      let err = match label {
        "rollback" => client
          .rollback(RollbackReq {
            key_li: vec![k1.clone()],
            start_ts: 130,
            for_update_ts: 0,
            budget: TimeoutBudget::empty(),
            now: Instant::now(),
          })
          .await
          .expect_err("busy rollback must fail"),
        "pessimistic_rollback" => client
          .pessimistic_rollback(RollbackReq {
            key_li: vec![k1.clone()],
            start_ts: 130,
            for_update_ts: 131,
            budget: TimeoutBudget::empty(),
            now: Instant::now(),
          })
          .await
          .expect_err("busy pessimistic rollback must fail"),
        "resolve" => client
          .resolve_lock(ResolveLockReq {
            primary: k1.clone(),
            blocking_key: k1.clone(),
            key_li: vec![k1.clone()],
            start_ts: 130,
            commit_ts: 0,
            budget: TimeoutBudget::empty(),
            now: Instant::now(),
          })
          .await
          .expect_err("busy resolve lock must fail"),
        _ => client
          .check_secondary_lock(CheckSecondaryReq {
            key_li: vec![phys_k1.clone()],
            start_ts: 130,
            budget: TimeoutBudget::empty(),
            now: Instant::now(),
          })
          .await
          .expect_err("busy secondary probe must fail"),
      };
      assert_busy_exhausted(&err);
      assert_eq!(
        harness.store.stat.req_cnt.get(),
        MAX_ATTEMPT as usize,
        "{label}: overload must not trigger outer regroup rounds"
      );
      assert!(
        harness.cache_has(&key_li),
        "{label}: busy evicted the route"
      );
    }

    harness.reseed(&key_li);
    harness.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn server_busy_commit_shapes_do_not_regroup() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let key_li = vec![b"k1".to_vec(), b"k2".to_vec()];
    let k1 = key_li[0].clone();
    let k2 = key_li[1].clone();
    let saw_async = Rc::new(Cell::new(false));
    let saw_secondary = Rc::new(Cell::new(false));
    let busy_region = Rc::new(Cell::new(1_u64));
    let ok_prewrite = Rc::new(Cell::new(false));

    let handler: StoreHandler = {
      let saw_async = Rc::clone(&saw_async);
      let saw_secondary = Rc::clone(&saw_secondary);
      let busy_region = Rc::clone(&busy_region);
      let ok_prewrite = Rc::clone(&ok_prewrite);
      Rc::new(move |_, req| {
        let saw_async = Rc::clone(&saw_async);
        let saw_secondary = Rc::clone(&saw_secondary);
        let busy_region = Rc::clone(&busy_region);
        let ok_prewrite = Rc::clone(&ok_prewrite);
        Box::pin(async move {
          let region_id = inspect_batch_req(&req).region_id;
          if let Some(batch_req::Cmd::Prewrite(call)) = req.cmd.as_ref() {
            saw_async.set(saw_async.get() || call.use_async_commit);
            saw_secondary.set(saw_secondary.get() || !call.secondary_li.is_empty());
          }
          if region_id == busy_region.get() {
            return busy_batch_resp(&req, 0);
          }
          if ok_prewrite.get() {
            return match req.cmd.as_ref() {
              Some(batch_req::Cmd::Prewrite(_)) => BatchResp {
                cmd: Some(batch_resp::Cmd::Prewrite(PrewriteResponse {
                  min_commit_ts: 501,
                  ..PrewriteResponse::default()
                })),
              },
              Some(batch_req::Cmd::Commit(_)) => BatchResp {
                cmd: Some(batch_resp::Cmd::Commit(CommitResponse {
                  commit_version: 501,
                  ..CommitResponse::default()
                })),
              },
              _ => batch_h2::ok_batch_resp(&req),
            };
          }
          batch_h2::ok_batch_resp(&req)
        })
      })
    };

    let harness = Harness::start(handler, &key_li, retry_cfg(MAX_ATTEMPT)).await?;
    let client = harness.client.clone();

    // 1. Normal two-phase commit: primary region commits, secondary region is
    //    busy. The committed primary must not be replayed and the secondary
    //    must not multiply through outer regroup rounds.
    busy_region.set(2);
    ok_prewrite.set(true);
    harness.store.stat.reset();
    let err = client
      .commit(CommitReq {
        key_li: vec![k1.clone(), k2.clone()],
        start_ts: 140,
        commit_ts: 141,
        primary: k1.clone(),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await
      .expect_err("busy secondary commit must fail");
    assert_busy_exhausted(&err);
    assert_eq!(
      harness.region_cnt(1),
      1,
      "primary commit must not be replayed"
    );
    assert_eq!(
      harness.region_cnt(2),
      MAX_ATTEMPT as usize,
      "secondary commit must stay bounded"
    );
    assert!(harness.cache_has(&key_li));

    // 2. Async-commit prewrite: the primary region is busy while the secondary
    //    region succeeds. The request must carry the async-commit marker and
    //    must not regroup or send a phase-two commit.
    harness.reseed(&key_li);
    busy_region.set(1);
    ok_prewrite.set(true);
    saw_async.set(false);
    saw_secondary.set(false);
    harness.store.stat.reset();
    let mut txn = client
      .begin_txn_at(TxnCfg::optimistic(), TimeoutBudget::empty(), 150)
      .await?;
    txn.put(&k1, b"v1")?;
    txn.put(&k2, b"v2")?;
    let err = txn
      .commit_in_place()
      .await
      .expect_err("busy async prewrite must fail");
    assert_busy_exhausted(&err);
    assert!(saw_async.get(), "transaction must attempt async commit");
    assert!(
      saw_secondary.get(),
      "async-commit primary request must carry secondary keys"
    );
    assert_eq!(
      harness.region_cnt(1),
      MAX_ATTEMPT as usize,
      "busy async primary must stay bounded"
    );
    assert!(harness.region_cnt(2) <= 1);
    assert_eq!(
      harness
        .store
        .stat
        .cmd_li
        .borrow()
        .iter()
        .filter(|cmd| **cmd == "commit")
        .count(),
      0,
      "failed async prewrite must not enter phase two"
    );
    assert!(harness.cache_has(&key_li));

    // 3. One-phase commit: prewrite is busy, so the transaction probes the
    //    primary instead of replaying or regrouping.
    harness.reseed(&key_li);
    let single = vec![k1.clone()];
    harness.reseed(&single);
    busy_region.set(1);
    ok_prewrite.set(false);
    harness.store.stat.reset();
    let mut txn = client
      .begin_txn_at(TxnCfg::optimistic(), TimeoutBudget::empty(), 160)
      .await?;
    txn.put(&k1, b"v1")?;
    let err = txn
      .commit_in_place()
      .await
      .expect_err("busy one-phase prewrite must fail");
    assert_busy_exhausted(&err);
    assert_eq!(
      harness.region_cnt(1),
      MAX_ATTEMPT as usize,
      "busy one-phase prewrite must stay bounded"
    );
    assert_eq!(
      harness
        .store
        .stat
        .cmd_li
        .borrow()
        .iter()
        .filter(|cmd| **cmd == "commit")
        .count(),
      0,
      "failed one-phase prewrite must not send commit"
    );
    assert!(harness.cache_has(&single));

    harness.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn server_busy_honors_deadline_and_abort() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let key_li = vec![b"k1".to_vec()];
    let k1 = key_li[0].clone();
    let backoff = Rc::new(Cell::new(1_000_u64));
    let slow_ms = Rc::new(Cell::new(0_u64));
    let warm = Rc::new(Cell::new(true));
    let handler: StoreHandler = {
      let backoff = Rc::clone(&backoff);
      let slow_ms = Rc::clone(&slow_ms);
      let warm = Rc::clone(&warm);
      Rc::new(move |_, req| {
        let backoff = backoff.get();
        let slow_ms = slow_ms.get();
        let warm = warm.replace(false);
        Box::pin(async move {
          if warm {
            return BatchResp {
              cmd: Some(batch_resp::Cmd::Get(GetResponse {
                value: b"warm".to_vec(),
                ..GetResponse::default()
              })),
            };
          }
          if slow_ms != 0 {
            sleep(Duration::from_millis(slow_ms)).await;
          }
          busy_batch_resp(&req, backoff)
        })
      })
    };
    let harness = Harness::start(handler, &key_li, busy_backoff_cfg(10, 1_000)).await?;
    let client = harness.client.clone();
    let phys_k1 = harness.codec.pack_key(&k1);

    // Warm the store connection and multiplexed stream outside the measured
    // retry windows so connection setup never eats the deadline under test.
    let warm_li = client.get(get_req(&k1)).await?;
    assert_eq!(warm_li, vec![Some(b"warm".to_vec())]);

    // 1. Cooperative abort must cut the server-provided wait short.
    harness.store.stat.reset();
    let abort_src = Rc::new(AbortSource::new());
    let abort_client = client.clone().with_abort(Some(abort_src.token()));
    let abort_h = Rc::clone(&abort_src);
    let abort_key = k1.clone();
    let task = try_spawn_local(async move { abort_client.get(get_req(&abort_key)).await })?;
    for _ in 0..200 {
      if harness.store.stat.req_cnt.get() > 0 {
        break;
      }
      sleep(Duration::from_millis(1)).await;
    }
    assert_eq!(harness.store.stat.req_cnt.get(), 1);
    let abort_at = Instant::now();
    abort_h.abort();
    let err = task
      .await
      .expect("join")
      .expect_err("abort must cancel the busy retry");
    assert!(
      matches!(err, KvError::Flow(FlowError::Canceled)),
      "expected cancellation, got {err:?}"
    );
    assert!(
      abort_at.elapsed() < Duration::from_millis(150),
      "abort waited for the full server backoff"
    );
    assert!(
      client
        .cache()
        .borrow()
        .by_id(1)
        .is_some_and(|meta| meta.contains(&phys_k1)),
      "cancelled busy retry evicted the route"
    );

    // 2. A server wait longer than the remaining budget must not sleep past the
    //    deadline; the last busy failure surfaces immediately.
    harness.store.stat.reset();
    let poll_cnt = Rc::new(Cell::new(0_usize));
    let budget = TimeoutBudget::new(
      Some(Instant::now() + Duration::from_millis(200)),
      None,
      None,
    );
    let start = Instant::now();
    let err = PollCountFut::new(
      Box::pin(client.get(GetReq {
        key_li: vec![k1.clone()],
        ts: 101,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: None,
      })),
      Rc::clone(&poll_cnt),
    )
    .await
    .expect_err("tight budget must stop busy retries");
    assert_busy_exhausted(&err);
    assert_eq!(harness.store.stat.req_cnt.get(), 1);
    assert!(
      poll_cnt.get() < 64,
      "busy retry busy-spun the executor: {} polls",
      poll_cnt.get()
    );
    assert!(
      start.elapsed() < Duration::from_millis(100),
      "retry slept past the statement deadline"
    );

    // 3. A busy RPC that itself outlives the deadline reports a timeout.
    harness.store.stat.reset();
    slow_ms.set(150);
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(20)), None, None);
    let start = Instant::now();
    let err = client
      .get(GetReq {
        key_li: vec![k1.clone()],
        ts: 102,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: None,
      })
      .await
      .expect_err("slow busy RPC must time out");
    assert!(
      matches!(err, KvError::Timeout(TimeoutKind::Statement)),
      "expected statement timeout, got {err:?}"
    );
    assert!(start.elapsed() < Duration::from_millis(150));

    slow_ms.set(0);
    harness.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn lost_commit_reply_verifies_primary_and_reads_back() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let key_li = vec![b"k1".to_vec(), b"k2".to_vec()];
    let k1 = key_li[0].clone();
    let k2 = key_li[1].clone();
    let committed = Rc::new(RefCell::new(HashMap::<Vec<u8>, Vec<u8>>::default()));
    let commit_cnt = Rc::new(Cell::new(0_u32));
    let secondary_cnt = Rc::new(Cell::new(0_u32));
    let handler: StoreHandler = {
      let committed = Rc::clone(&committed);
      let commit_cnt = Rc::clone(&commit_cnt);
      let secondary_cnt = Rc::clone(&secondary_cnt);
      Rc::new(move |_, req| {
        let committed = Rc::clone(&committed);
        let commit_cnt = Rc::clone(&commit_cnt);
        let secondary_cnt = Rc::clone(&secondary_cnt);
        Box::pin(async move {
          match req.cmd.as_ref() {
            Some(batch_req::Cmd::Commit(call)) => {
              commit_cnt.set(commit_cnt.get().saturating_add(1));
              {
                let mut map = committed.borrow_mut();
                for key in &call.key_li {
                  map.insert(
                    key.clone(),
                    format!("v:{}", call.commit_version).into_bytes(),
                  );
                }
              }
              let region_id = call.context.as_ref().map_or(0, |ctx| ctx.region_id);
              if region_id == 1 {
                BatchResp {
                  cmd: Some(batch_resp::Cmd::Commit(CommitResponse {
                    commit_version: call.commit_version,
                    ..CommitResponse::default()
                  })),
                }
              } else {
                // The secondary applied the commit but its reply was lost.
                secondary_cnt.set(secondary_cnt.get().saturating_add(1));
                BatchResp {
                  cmd: Some(batch_resp::Cmd::Commit(CommitResponse {
                    region_error: undetermined_err(),
                    ..CommitResponse::default()
                  })),
                }
              }
            }
            Some(batch_req::Cmd::CheckTxnStatus(call)) => {
              let map = committed.borrow();
              let commit_version = if map.contains_key(&call.primary_key) {
                501
              } else {
                0
              };
              BatchResp {
                cmd: Some(batch_resp::Cmd::CheckTxnStatus(CheckTxnStatusResponse {
                  commit_version,
                  ..CheckTxnStatusResponse::default()
                })),
              }
            }
            Some(batch_req::Cmd::Get(call)) => {
              let map = committed.borrow();
              let value = map.get(&call.key);
              BatchResp {
                cmd: Some(batch_resp::Cmd::Get(GetResponse {
                  value: match value {
                    Some(value) => value.clone(),
                    None => Vec::new(),
                  },
                  not_found: value.is_none(),
                  ..GetResponse::default()
                })),
              }
            }
            _ => batch_h2::ok_batch_resp(&req),
          }
        })
      })
    };

    let harness = Harness::start(handler, &key_li, retry_cfg(MAX_ATTEMPT)).await?;
    let client = harness.client.clone();

    let resp = client
      .commit(CommitReq {
        key_li: vec![k1.clone(), k2.clone()],
        start_ts: 500,
        commit_ts: 501,
        primary: k1.clone(),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await?;
    assert_eq!(resp.commit_ts, 501);
    // Primary commit was sent once; the lost secondary reply was verified via
    // `CheckTxnStatus` instead of replaying the write.
    assert_eq!(commit_cnt.get(), 2, "secondary commit must not be replayed");
    assert_eq!(secondary_cnt.get(), 1);

    // Cross-region read-back still observes the durable commit.
    let value_li = client.get(get_req(&k2)).await?;
    let expected = b"v:501".to_vec();
    assert_eq!(value_li, vec![Some(expected)]);
    assert!(harness.cache_has(&key_li));

    harness.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}
