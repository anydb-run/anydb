//! H2Server fault-injection tests for `retry_mode` refresh-backoff convergence,
//! cooperative cancellation, budget exhaustion, and `TxnResultUndetermined` safety.

use std::{
  cell::{Cell, RefCell},
  error::Error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{FlowError, KeyspaceId, TimeoutBudget, TimeoutKind};
use anydb_kv::{
  KeyspaceCodec, KvError, LocalRegionCache, MutationEntry, TiKvClient, TxnCfg,
  rpc::{CommitReq, FlushReq, KvTxnRpc, PessimisticReq, PrewriteReq},
};
use anydb_kv_proto::{
  errorpb::{Error as RegionError, NotLeader, RegionNotFound, UndeterminedResult},
  kvrpcpb::{
    Action, CheckTxnStatusResponse, CommitResponse, FlushResponse, GetResponse, KeyError,
    PessimisticLockResponse, PrewriteResponse, TxnNotFound,
  },
  tikvpb::{BatchReq, BatchResp, batch_req, batch_resp},
};
use hio::{Runtime, sync::AbortSource, time::sleep, try_spawn_local};

use super::script::{
  TestResult, fast_retry_cfg, make_pd_region, ready_pd_region, spawn_batch_store, spawn_scripted_pd,
};
use crate::support::seed_region_cache;

fn test_codec() -> KeyspaceCodec {
  KeyspaceCodec::new(KeyspaceId::new(8).expect("valid keyspace"), "ks_r7k5_u")
}

fn ok_batch_resp(req: &BatchReq) -> BatchResp {
  let cmd = match req.cmd.as_ref() {
    Some(batch_req::Cmd::Prewrite(_)) => batch_resp::Cmd::Prewrite(PrewriteResponse::default()),
    Some(batch_req::Cmd::Commit(_)) => batch_resp::Cmd::Commit(CommitResponse::default()),
    _ => batch_resp::Cmd::Empty(Default::default()),
  };
  BatchResp { cmd: Some(cmd) }
}

fn region_not_found_err(region_id: u64) -> Option<Box<RegionError>> {
  Some(Box::new(RegionError {
    region_not_found: Some(Box::new(RegionNotFound { region_id })),
    ..RegionError::default()
  }))
}

fn undetermined_err() -> Option<Box<RegionError>> {
  Some(Box::new(RegionError {
    undetermined_result: Some(Box::new(UndeterminedResult {
      message: String::from("undetermined"),
    })),
    ..RegionError::default()
  }))
}

#[test]
fn retry_mode_refresh_backoff_converges_and_respects_budget_and_abort() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec();
    let get_cnt = Rc::new(Cell::new(0_usize));
    let get_cnt_h = Rc::clone(&get_cnt);
    let store = spawn_batch_store(Rc::new(move |_, req| {
      let get_cnt_h = Rc::clone(&get_cnt_h);
      Box::pin(async move {
        match req.cmd {
          Some(batch_req::Cmd::Get(call)) => {
            get_cnt_h.set(get_cnt_h.get().saturating_add(1));
            let region_id = call.context.map_or(0, |c| c.region_id);
            if region_id == 1 {
              // Stale route without inline recovery forces PD refresh.
              BatchResp {
                cmd: Some(batch_resp::Cmd::Get(GetResponse {
                  region_error: region_not_found_err(1),
                  ..GetResponse::default()
                })),
              }
            } else {
              BatchResp {
                cmd: Some(batch_resp::Cmd::Get(GetResponse {
                  value: b"recovered_ok".to_vec(),
                  ..GetResponse::default()
                })),
              }
            }
          }
          _ => ok_batch_resp(&req),
        }
      })
    }))?;

    let pd = spawn_scripted_pd(
      store,
      Rc::new(move |seq, _| {
        Box::pin(async move {
          match seq {
            1 | 2 => vec![make_pd_region(2, &[], &[], 2, None)],
            _ => vec![ready_pd_region(2, &[], &[], 2)],
          }
        })
      }),
    )
    .await?;

    let diag_li = Rc::new(RefCell::new(Vec::new()));
    let client = pd
      .transport
      .client_for(codec.clone())
      .with_retry_cfg(fast_retry_cfg(6, 8))
      .with_route_diag(Rc::clone(&diag_li));

    let secret_key = b"retry_mode_secret_key";
    seed_region_cache(
      &mut client.cache().borrow_mut(),
      &codec,
      &[secret_key.to_vec()],
      1,
    );

    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(2)), None, None);
    let txn = client
      .begin_txn_at(TxnCfg::optimistic(), budget, 700)
      .await?;
    let val = txn.get(secret_key).await?;
    assert_eq!(val, Some(b"recovered_ok".to_vec()));
    assert_eq!(pd.scan_cnt.get(), 3);
    // Store only saw 1 stale RPC (region 1) and 1 converged RPC (region 2):
    // `needs_refresh` prevented blind RPCs while PD was leaderless!
    assert_eq!(get_cnt.get(), 2);
    assert!(
      diag_li
        .borrow()
        .iter()
        .any(|line| line.contains("retry_refresh_leaderless"))
    );

    // Part B: AbortSource cancels `retry_mode` during refresh backoff.
    let abort_src = AbortSource::new();
    let abort_client = client.clone().with_abort(Some(abort_src.token()));
    seed_region_cache(
      &mut abort_client.cache().borrow_mut(),
      &codec,
      &[secret_key.to_vec()],
      1,
    );
    let abort_h = Rc::new(abort_src);
    let abort_trigger = Rc::clone(&abort_h);
    let get_fut = try_spawn_local(async move {
      let txn = abort_client
        .begin_txn_at(TxnCfg::optimistic(), TimeoutBudget::empty(), 710)
        .await?;
      txn.get(secret_key).await
    })?;
    sleep(Duration::from_millis(1)).await;
    abort_trigger.abort();
    let cancel_err = get_fut
      .await
      .expect("join")
      .expect_err("abort must stop retry_mode");
    assert!(matches!(cancel_err, KvError::Flow(FlowError::Canceled)));

    // Part C: Tight TimeoutBudget expires during `retry_mode` refresh backoff.
    let expired_client = client.clone().with_retry_cfg(fast_retry_cfg(10, 8));
    seed_region_cache(
      &mut expired_client.cache().borrow_mut(),
      &codec,
      &[secret_key.to_vec()],
      1,
    );
    let tight = TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(2)), None, None);
    let txn_tight = expired_client
      .begin_txn_at(TxnCfg::optimistic(), tight, 720)
      .await?;
    sleep(Duration::from_millis(3)).await;
    let timeout_err = txn_tight
      .get(secret_key)
      .await
      .expect_err("expired budget must surface statement timeout");
    assert!(matches!(
      timeout_err,
      KvError::Timeout(TimeoutKind::Statement)
    ));

    pd.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn undetermined_prewrite_commit_flush_and_lock_never_regroup_or_replay() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec();
    let prewrite_cnt = Rc::new(Cell::new(0_usize));
    let commit_sec_cnt = Rc::new(Cell::new(0_usize));
    let flush_cnt = Rc::new(Cell::new(0_usize));
    let lock_cnt = Rc::new(Cell::new(0_usize));
    let allow_reroute_prewrite = Rc::new(Cell::new(false));

    let pw_h = Rc::clone(&prewrite_cnt);
    let cm_h = Rc::clone(&commit_sec_cnt);
    let fl_h = Rc::clone(&flush_cnt);
    let lk_h = Rc::clone(&lock_cnt);
    let rr_h = Rc::clone(&allow_reroute_prewrite);

    let store = spawn_batch_store(Rc::new(move |_, req| {
      let pw_h = Rc::clone(&pw_h);
      let cm_h = Rc::clone(&cm_h);
      let fl_h = Rc::clone(&fl_h);
      let lk_h = Rc::clone(&lk_h);
      let rr_h = Rc::clone(&rr_h);
      Box::pin(async move {
        match req.cmd {
          Some(batch_req::Cmd::Prewrite(call)) => {
            pw_h.set(pw_h.get().saturating_add(1));
            let region_id = call.context.map_or(0, |c| c.region_id);
            if rr_h.get() {
              if region_id == 1 {
                return BatchResp {
                  cmd: Some(batch_resp::Cmd::Prewrite(PrewriteResponse {
                    region_error: Some(Box::new(RegionError {
                      not_leader: Some(Box::new(NotLeader::default())),
                      ..RegionError::default()
                    })),
                    ..PrewriteResponse::default()
                  })),
                };
              }
              return BatchResp {
                cmd: Some(batch_resp::Cmd::Prewrite(PrewriteResponse::default())),
              };
            }
            BatchResp {
              cmd: Some(batch_resp::Cmd::Prewrite(PrewriteResponse {
                region_error: undetermined_err(),
                ..PrewriteResponse::default()
              })),
            }
          }
          Some(batch_req::Cmd::Commit(call)) => {
            let region_id = call.context.map_or(0, |c| c.region_id);
            if region_id == 1 {
              BatchResp {
                cmd: Some(batch_resp::Cmd::Commit(CommitResponse::default())),
              }
            } else {
              cm_h.set(cm_h.get().saturating_add(1));
              BatchResp {
                cmd: Some(batch_resp::Cmd::Commit(CommitResponse {
                  region_error: undetermined_err(),
                  ..CommitResponse::default()
                })),
              }
            }
          }
          Some(batch_req::Cmd::Flush(_)) => {
            fl_h.set(fl_h.get().saturating_add(1));
            BatchResp {
              cmd: Some(batch_resp::Cmd::Flush(FlushResponse {
                region_error: undetermined_err(),
                ..FlushResponse::default()
              })),
            }
          }
          Some(batch_req::Cmd::PessimisticLock(_)) => {
            lk_h.set(lk_h.get().saturating_add(1));
            BatchResp {
              cmd: Some(batch_resp::Cmd::PessimisticLock(PessimisticLockResponse {
                region_error: undetermined_err(),
                ..PessimisticLockResponse::default()
              })),
            }
          }
          Some(batch_req::Cmd::CheckTxnStatus(_)) => BatchResp {
            cmd: Some(batch_resp::Cmd::CheckTxnStatus(CheckTxnStatusResponse {
              region_error: region_not_found_err(1),
              ..CheckTxnStatusResponse::default()
            })),
          },
          _ => ok_batch_resp(&req),
        }
      })
    }))?;

    let k1 = b"u_k1".to_vec();
    let k2 = b"u_k2".to_vec();
    let phys_k1 = codec.pack_key(&k1);
    let phys_k2 = codec.pack_key(&k2);
    let p_k2 = phys_k2.clone();
    let reroute_mode = Rc::new(Cell::new(false));
    let reroute_pd_h = Rc::clone(&reroute_mode);

    let pd = spawn_scripted_pd(
      store,
      Rc::new(move |seq, _| {
        let mid = p_k2.clone();
        let reroute_pd_h = Rc::clone(&reroute_pd_h);
        Box::pin(async move {
          if reroute_pd_h.get() {
            // Leaderless once, then new region 10 ready.
            if seq == 1 {
              return vec![make_pd_region(10, &[], &[], 3, None)];
            }
            return vec![ready_pd_region(10, &[], &[], 3)];
          }
          vec![
            ready_pd_region(1, &[], &mid, 1),
            ready_pd_region(2, &mid, &[], 1),
          ]
        })
      }),
    )
    .await?;

    let client = pd
      .transport
      .client_for(codec.clone())
      .with_retry_cfg(fast_retry_cfg(2, 8));

    let reset_cache = |c: &TiKvClient| {
      let mut cache = c.cache().borrow_mut();
      *cache = LocalRegionCache::new(64);
      seed_region_cache(&mut cache, &codec, &[k1.clone(), k2.clone()], 1);
    };

    // 1. Prewrite undetermined + CheckTxnStatus failing with RegionError:
    //    must NEVER regroup or replay `Prewrite`!
    reset_cache(&client);
    let mut txn = client
      .begin_txn_at(TxnCfg::optimistic(), TimeoutBudget::empty(), 800)
      .await?;
    txn.put(&k1, b"v1")?;
    let pw_err = txn
      .commit_in_place()
      .await
      .expect_err("undetermined 1PC prewrite with failed primary probe must fail");
    assert!(matches!(pw_err, KvError::Undetermined));
    assert_eq!(
      prewrite_cnt.get(),
      1,
      "undetermined prewrite must never regroup or replay"
    );
    // Subsequent commit on the same transaction must report undetermined, never replay.
    let again_err = txn
      .commit_in_place()
      .await
      .expect_err("undetermined state must persist");
    assert!(matches!(again_err, KvError::RegionError(_)));
    assert_eq!(prewrite_cnt.get(), 1);

    // 2. Commit secondary undetermined + CheckTxnStatus failing with RegionError:
    //    must NEVER regroup or replay secondary `Commit`!
    reset_cache(&client);
    let cm_err = client
      .commit(CommitReq {
        key_li: vec![k1.clone(), k2.clone()],
        start_ts: 810,
        commit_ts: 811,
        primary: k1.clone(),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await
      .expect_err("undetermined secondary commit must surface error");
    assert!(matches!(cm_err, KvError::Undetermined));
    assert_eq!(
      commit_sec_cnt.get(),
      1,
      "undetermined commit must never regroup or replay"
    );

    // 3. Flush & PessimisticLock undetermined: must NEVER regroup or replay!
    reset_cache(&client);
    let mutation_li = Rc::new(vec![MutationEntry::put(&k1, b"v1")]);
    let fl_err = client
      .flush(FlushReq {
        mutation_li,
        primary: k1.clone(),
        start_ts: 820,
        generation: 1,
        min_commit_ts: 821,
        lock_ttl: 3_000,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await
      .expect_err("undetermined flush must fail");
    assert!(matches!(fl_err, KvError::RegionError(_)));
    assert_eq!(flush_cnt.get(), 1);

    reset_cache(&client);
    let lk_err = client
      .pessimistic_lock(PessimisticReq {
        key_li: vec![k1.clone()],
        held_key_li: Vec::new(),
        primary: k1.clone(),
        start_ts: 830,
        lock_ttl: 3_000,
        for_update_ts: 830,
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
    assert!(matches!(lk_err, KvError::RegionError(_)));
    assert_eq!(lock_cnt.get(), 1);

    // 4. Reroutable `NotLeader` + transient PD `Leaderless` during `Prewrite`:
    //    must recover cleanly and commit!
    allow_reroute_prewrite.set(true);
    reroute_mode.set(true);
    prewrite_cnt.set(0);
    let client_rr = client.with_retry_cfg(fast_retry_cfg(6, 8));
    reset_cache(&client_rr);
    let resp = client_rr
      .prewrite(PrewriteReq {
        mutation_li: Rc::new(vec![MutationEntry::put(&k1, b"v1")]),
        primary: k1.clone(),
        secondary_li: Vec::new(),
        start_ts: 840,
        lock_ttl: 3_000,
        txn_size: 1,
        min_commit_ts: 0,
        try_one_pc: true,
        use_async_commit: false,
        max_commit_ts: 0,
        for_update_ts: 0,
        txn_source: 0,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await?;
    assert_eq!(resp.region_cnt, 1);
    assert_eq!(prewrite_cnt.get(), 2);

    let _ = phys_k1;
    let _ = phys_k2;
    pd.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn undetermined_reply_with_uncommitted_probe_is_never_conflict() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec();
    let prewrite_cnt = Rc::new(Cell::new(0_usize));
    let commit_cnt = Rc::new(Cell::new(0_usize));
    let status_mode = Rc::new(Cell::new(0_u8));

    let pw_h = Rc::clone(&prewrite_cnt);
    let cm_h = Rc::clone(&commit_cnt);
    let sm_h = Rc::clone(&status_mode);
    let store = spawn_batch_store(Rc::new(move |_, req| {
      let pw_h = Rc::clone(&pw_h);
      let cm_h = Rc::clone(&cm_h);
      let sm_h = Rc::clone(&sm_h);
      Box::pin(async move {
        match req.cmd {
          Some(batch_req::Cmd::Prewrite(_)) => {
            pw_h.set(pw_h.get().saturating_add(1));
            BatchResp {
              cmd: Some(batch_resp::Cmd::Prewrite(PrewriteResponse {
                region_error: undetermined_err(),
                ..PrewriteResponse::default()
              })),
            }
          }
          Some(batch_req::Cmd::Commit(_)) => {
            cm_h.set(cm_h.get().saturating_add(1));
            BatchResp {
              cmd: Some(batch_resp::Cmd::Commit(CommitResponse {
                region_error: undetermined_err(),
                ..CommitResponse::default()
              })),
            }
          }
          Some(batch_req::Cmd::CheckTxnStatus(_)) => {
            let response = if sm_h.get() == 0 {
              CheckTxnStatusResponse {
                action: Action::LockNotExistDoNothing as i32,
                ..CheckTxnStatusResponse::default()
              }
            } else {
              CheckTxnStatusResponse {
                error: Some(Box::new(KeyError {
                  txn_not_found: Some(Box::new(TxnNotFound::default())),
                  ..KeyError::default()
                })),
                ..CheckTxnStatusResponse::default()
              }
            };
            BatchResp {
              cmd: Some(batch_resp::Cmd::CheckTxnStatus(response)),
            }
          }
          _ => ok_batch_resp(&req),
        }
      })
    }))?;

    let pd = spawn_scripted_pd(
      store,
      Rc::new(|_, _| Box::pin(async { vec![ready_pd_region(1, &[], &[], 1)] })),
    )
    .await?;

    let client = pd
      .transport
      .client_for(codec.clone())
      .with_retry_cfg(fast_retry_cfg(4, 8));
    let key = b"u_single".to_vec();
    let key_li = [key.clone()];
    let reset_cache = |c: &TiKvClient| {
      let mut cache = c.cache().borrow_mut();
      *cache = LocalRegionCache::new(64);
      seed_region_cache(&mut cache, &codec, &key_li, 1);
    };
    reset_cache(&client);

    let mutation_li = Rc::new(vec![MutationEntry::put(&key, b"v")]);
    let prewrite_req = ||
      PrewriteReq {
        mutation_li: Rc::clone(&mutation_li),
        primary: key.clone(),
        secondary_li: Vec::new(),
        start_ts: 900,
        lock_ttl: 3_000,
        txn_size: 1,
        min_commit_ts: 0,
        try_one_pc: true,
        use_async_commit: false,
        max_commit_ts: 0,
        for_update_ts: 0,
        txn_source: 0,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      };
    let commit_req = || CommitReq {
      key_li: vec![key.clone()],
      start_ts: 900,
      commit_ts: 901,
      primary: key.clone(),
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
      request_source: None,
    };

    for mode in [0_u8, 1_u8] {
      status_mode.set(mode);
      prewrite_cnt.set(0);
      commit_cnt.set(0);
      let pw_err = client
        .prewrite(prewrite_req())
        .await
        .expect_err("uncommitted undetermined prewrite must fail");
      assert!(
        matches!(pw_err, KvError::Undetermined),
        "mode {mode}: expected undetermined, got {pw_err:?}"
      );
      assert!(!pw_err.is_retryable());
      assert_eq!(prewrite_cnt.get(), 1, "prewrite must never be replayed");

      let cm_err = client
        .commit(commit_req())
        .await
        .expect_err("uncommitted undetermined commit must fail");
      assert!(
        matches!(cm_err, KvError::Undetermined),
        "mode {mode}: expected undetermined, got {cm_err:?}"
      );
      assert!(!cm_err.is_retryable());
      assert_eq!(commit_cnt.get(), 1, "commit must never be replayed");
    }

    pd.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}
