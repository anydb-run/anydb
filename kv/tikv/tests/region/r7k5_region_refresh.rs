//! H2Server fault-injection tests for PD region refresh, leaderless gaps,
//! stale-epoch snapshot interception, single-flight relay, and log redaction.

use std::{
  cell::{Cell, RefCell},
  error::Error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{FlowError, KeyspaceId, TimeoutBudget, TimeoutKind};
use anydb_kv::{
  KeyspaceCodec, KvError, LocalRegionCache, MutationEntry, RegionMeta, TxnCfg,
  rpc::{KvTxnRpc, PrewriteReq},
};
use anydb_kv_proto::{
  kvrpcpb::PrewriteResponse,
  metapb::Peer,
  tikvpb::{BatchReq, BatchResp, batch_req, batch_resp},
};
use hio::{
  Runtime,
  sync::{AbortSource, Notify},
  time::sleep,
  try_spawn_local, yield_now,
};

use super::script::{
  TestResult, fast_retry_cfg, make_pd_region, ready_pd_region, spawn_batch_store, spawn_scripted_pd,
};

fn test_codec() -> KeyspaceCodec {
  KeyspaceCodec::new(KeyspaceId::new(7).expect("valid keyspace"), "ks_r7k5")
}

fn hex_lower(raw: &[u8]) -> String {
  const HEX: &[u8; 16] = b"0123456789abcdef";
  let mut out = String::with_capacity(raw.len() * 2);
  for &byte in raw {
    out.push(HEX[usize::from(byte >> 4)] as char);
    out.push(HEX[usize::from(byte & 0x0f)] as char);
  }
  out
}

fn assert_diag_redacted(diag_li: &[String], secret_li: &[&[u8]], expected_event: &str) {
  assert!(
    diag_li.iter().any(|line| line.contains(expected_event)),
    "expected diagnostic event `{expected_event}` in {diag_li:?}"
  );
  for line in diag_li {
    assert!(line.contains("ks="), "missing keyspace id in {line}");
    assert!(line.contains("key_hash="), "missing key hash in {line}");
    assert!(line.contains("key_len="), "missing key len in {line}");
    assert!(line.contains("region_id="), "missing region id in {line}");
    assert!(line.contains("version="), "missing version in {line}");
    assert!(line.contains("has_leader="), "missing has_leader in {line}");
    for secret in secret_li {
      let ascii = String::from_utf8_lossy(secret);
      let hex = hex_lower(secret);
      assert!(
        !line.contains(ascii.as_ref()),
        "diagnostic line leaked raw user bytes `{ascii}`: {line}"
      );
      assert!(
        !line.contains(&hex),
        "diagnostic line leaked hex user bytes `{hex}`: {line}"
      );
    }
  }
}

fn ok_batch_resp(req: &BatchReq) -> BatchResp {
  let cmd = match req.cmd.as_ref() {
    Some(batch_req::Cmd::Prewrite(_)) => batch_resp::Cmd::Prewrite(PrewriteResponse::default()),
    _ => batch_resp::Cmd::Empty(Default::default()),
  };
  BatchResp { cmd: Some(cmd) }
}

#[test]
fn batch_scan_leaderless_and_gap_converge_with_sanitized_diag() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec();
    let store = spawn_batch_store(Rc::new(|_, req| {
      Box::pin(async move { ok_batch_resp(&req) })
    }))?;
    let secret_prefix = b"equal_secret_user_key_";
    let key_li: Vec<Vec<u8>> = (0..64_u32)
      .map(|idx| format!("equal_secret_user_key_{idx:08}").into_bytes())
      .collect();
    let p_mid_a = codec.pack_key(&key_li[20]);
    let p_mid_b = codec.pack_key(&key_li[42]);

    let pd = spawn_scripted_pd(
      store,
      Rc::new(move |seq, req| {
        let mid_a = p_mid_a.clone();
        let mid_b = p_mid_b.clone();
        Box::pin(async move {
          match seq {
            // Round 1: region 1 ready, region 2 has store_id == 0 (transient leaderless),
            // region 3 omitted completely (coverage gap).
            1 => {
              assert_eq!(req.range_li.len(), 64);
              vec![
                ready_pd_region(11, &[], &mid_a, 2),
                make_pd_region(
                  12,
                  &mid_a,
                  &mid_b,
                  2,
                  Some(Peer {
                    id: 12,
                    store_id: 0,
                    role: 0,
                    is_witness: false,
                  }),
                ),
              ]
            }
            // Round 2: region 2 still leader: None, while region 3 appears ready.
            2 => {
              assert_eq!(req.range_li.len(), 44);
              vec![
                make_pd_region(12, &mid_a, &mid_b, 2, None),
                ready_pd_region(13, &mid_b, &[], 2),
              ]
            }
            // Round 3: only the uncovered middle keys remain; region 2 now has a leader.
            _ => {
              assert_eq!(req.range_li.len(), 22);
              vec![ready_pd_region(12, &mid_a, &mid_b, 2)]
            }
          }
        })
      }),
    )
    .await?;

    let diag_li = Rc::new(RefCell::new(Vec::new()));
    let client = pd
      .transport
      .client_for(codec)
      .with_retry_cfg(fast_retry_cfg(6, 6))
      .with_route_diag(Rc::clone(&diag_li));

    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(2)), None, None);
    let key_ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
    let region_cnt = client.warm_region_cnt(&key_ref_li).await?;
    assert_eq!(region_cnt, 3);
    assert_eq!(pd.scan_cnt.get(), 3);

    // Also verify multi-region batch write (`prewrite` over `group_mutation_li_with`)
    // succeeds across all 3 split regions without leaking user bytes.
    let mutation_li: Vec<MutationEntry> = key_li
      .iter()
      .enumerate()
      .map(|(idx, key)| MutationEntry::put(key, format!("secret_val_{idx:04}").as_bytes()))
      .collect();
    let pw_resp = client
      .prewrite(PrewriteReq {
        mutation_li: Rc::new(mutation_li),
        primary: key_li[0].clone(),
        secondary_li: Vec::new(),
        start_ts: 500,
        lock_ttl: 3_000,
        txn_size: 64,
        min_commit_ts: 0,
        try_one_pc: false,
        use_async_commit: false,
        max_commit_ts: 0,
        for_update_ts: 0,
        txn_source: 0,
        budget,
        now: Instant::now(),
        request_source: None,
      })
      .await?;
    assert_eq!(pw_resp.region_cnt, 3);

    {
      let captured = diag_li.borrow();
      assert_diag_redacted(
        &captured,
        &[
          secret_prefix,
          b"equal_secret_user_key_00000020",
          b"secret_val_",
        ],
        "batch_leaderless",
      );
      assert!(
        captured
          .iter()
          .any(|line| line.contains("batch_gap_leaderless_retry"))
      );
    }

    pd.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn stale_snapshot_interception_secondary_cache_check_and_retry() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec();
    let store = spawn_batch_store(Rc::new(|_, req| {
      Box::pin(async move { ok_batch_resp(&req) })
    }))?;
    let key_left = b"secret_alpha_left";
    let key_right = b"secret_zeta_right";
    let phys_right = codec.pack_key(key_right);
    let boundary = phys_right.clone();

    let pd = spawn_scripted_pd(
      store,
      Rc::new(move |seq, _| {
        let mid = boundary.clone();
        Box::pin(async move {
          match seq {
            // Delayed stale snapshot (version 1 < cached version 2) covering whole range.
            1 => vec![ready_pd_region(21, &[], &[], 1)],
            // Recovery round supplies the newer split sibling (version 2).
            2 => vec![ready_pd_region(22, &mid, &[], 2)],
            // Next check: batch scan receives stale R21(v1), retries, then gets R22(v2).
            3 => vec![ready_pd_region(21, &[], &[], 1)],
            _ => vec![ready_pd_region(22, &mid, &[], 2)],
          }
        })
      }),
    )
    .await?;

    let diag_li = Rc::new(RefCell::new(Vec::new()));
    let client = pd
      .transport
      .client_for(codec)
      .with_retry_cfg(fast_retry_cfg(4, 6))
      .with_route_diag(Rc::clone(&diag_li));

    // Part A: cache already holds R21(v2) on left AND R22(v2) is missing.
    // PD returns stale R21(v1) on round 1 -> intercepted by `insert_route` ->
    // secondary cache check finds R22 missing -> retries -> converges on round 2.
    {
      let mut cache = client.cache().borrow_mut();
      *cache = LocalRegionCache::new(64);
      let r21_entry = ready_pd_region(21, &[], &phys_right, 2);
      let mut r21 = RegionMeta::from_pd(
        r21_entry.region.as_ref().expect("region"),
        r21_entry.leader.as_ref(),
      );
      r21.start_key = Vec::new();
      r21.end_key = phys_right.clone();
      cache.insert(r21);
    }
    let cnt = client.warm_region_cnt(&[key_right]).await?;
    assert_eq!(cnt, 1);
    assert_eq!(pd.scan_cnt.get(), 2);
    assert_eq!(
      client
        .cache()
        .borrow()
        .by_id(21)
        .expect("r21")
        .epoch
        .version,
      2,
      "stale snapshot must never regress cached epoch"
    );

    // Part B: multi-key batch where R21(v2) hits cache, key_right misses,
    // PD returns stale R21(v1) first, then R22(v2) on retry.
    client.cache().borrow_mut().invalidate(22);
    let cnt_batch = client.warm_region_cnt(&[key_left, key_right]).await?;
    assert_eq!(cnt_batch, 2);
    assert_eq!(pd.scan_cnt.get(), 4);

    // Part C: when R22(v2) IS already cached concurrently before `apply_refresh_entries`
    // completes, a stale R21(v1) snapshot resolves via secondary cache check with 0 retries!
    {
      let mut cache = client.cache().borrow_mut();
      let r22_entry = ready_pd_region(22, &phys_right, &[], 2);
      let mut r22 = RegionMeta::from_pd(
        r22_entry.region.as_ref().expect("r22"),
        r22_entry.leader.as_ref(),
      );
      r22.start_key = phys_right.clone();
      r22.end_key = Vec::new();
      cache.insert(r22);
    }
    assert_eq!(client.region_cnt(&[key_left, key_right]), Some(2));

    assert_diag_redacted(
      &diag_li.borrow(),
      &[key_left, key_right],
      "refresh_stale_snapshot",
    );

    pd.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn single_flight_waiter_relay_and_cancellation() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec();
    let store = spawn_batch_store(Rc::new(|_, req| {
      Box::pin(async move { ok_batch_resp(&req) })
    }))?;
    let gate = Rc::new(Notify::new());
    let first_entered = Rc::new(Cell::new(false));
    let gate_h = Rc::clone(&gate);
    let entered_h = Rc::clone(&first_entered);

    let pd = spawn_scripted_pd(
      store,
      Rc::new(move |seq, _| {
        let gate_h = Rc::clone(&gate_h);
        let entered_h = Rc::clone(&entered_h);
        Box::pin(async move {
          match seq {
            // Leader 1 stalls on PD until test cancels it.
            1 => {
              entered_h.set(true);
              gate_h.notified().await;
              vec![make_pd_region(31, &[], &[], 1, None)]
            }
            // Takeover leader gets leaderless once, retries in-flight, and recovers on seq 3.
            2 => vec![make_pd_region(31, &[], &[], 1, None)],
            _ => vec![ready_pd_region(31, &[], &[], 1)],
          }
        })
      }),
    )
    .await?;

    let diag_li = Rc::new(RefCell::new(Vec::new()));
    let client = pd
      .transport
      .client_for(codec)
      .with_retry_cfg(fast_retry_cfg(5, 6))
      .with_route_diag(Rc::clone(&diag_li));

    let secret_key = b"single_flight_secret_key";
    // Part A: Leader 1 starts `warm_region_cnt` on one cold key and blocks on PD.
    let c1 = client.clone();
    let leader_fut = try_spawn_local(async move { c1.warm_region_cnt(&[secret_key]).await })?;
    while !first_entered.get() {
      yield_now().await;
    }

    // Followers 2 and 3 join the same single-flight key and park on `wait()`.
    let c2 = client.clone();
    let c3 = client.clone();
    let f2_entered = Rc::new(Cell::new(false));
    let f3_entered = Rc::new(Cell::new(false));
    let f2_flag = Rc::clone(&f2_entered);
    let f3_flag = Rc::clone(&f3_entered);
    let f2 = try_spawn_local(async move {
      f2_flag.set(true);
      c2.warm_region_cnt(&[secret_key]).await
    })?;
    let f3 = try_spawn_local(async move {
      f3_flag.set(true);
      c3.warm_region_cnt(&[secret_key]).await
    })?;
    while !f2_entered.get() || !f3_entered.get() {
      yield_now().await;
    }
    yield_now().await;

    // Cancel Leader 1 (abort consumes and drops leader task).
    leader_fut.abort();
    yield_now().await;
    gate.notify_waiter_li();

    let r2 = f2.await.expect("f2 join")?;
    let r3 = f3.await.expect("f3 join")?;
    assert_eq!((r2, r3), (1, 1));
    assert_eq!(
      pd.scan_cnt.get(),
      3,
      "cancelled leader + 1 takeover retry + 1 recovery"
    );

    // Part B: Cooperative AbortSource cancels a waiting follower / retry loop immediately.
    client.cache().borrow_mut().invalidate(31);
    let abort_src = AbortSource::new();
    let aborted_client = client.clone().with_abort(Some(abort_src.token()));
    abort_src.abort();
    let cancel_err = aborted_client
      .warm_region_cnt(&[secret_key])
      .await
      .expect_err("aborted client must fail immediately");
    assert!(matches!(cancel_err, KvError::Flow(FlowError::Canceled)));

    {
      let captured = diag_li.borrow();
      assert_diag_redacted(&captured, &[secret_key], "single_flight_takeover");
      assert!(
        captured
          .iter()
          .any(|line| line.contains("refresh_leaderless_retry"))
      );
    }

    pd.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn resolve_batch_respects_timeout_budget() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec();
    let store = spawn_batch_store(Rc::new(|_, req| {
      Box::pin(async move { ok_batch_resp(&req) })
    }))?;
    let pd = spawn_scripted_pd(
      store,
      Rc::new(move |_, _| {
        Box::pin(async move {
          sleep(Duration::from_millis(12)).await;
          vec![make_pd_region(41, &[], &[], 1, None)]
        })
      }),
    )
    .await?;

    let client = pd
      .transport
      .client_for(codec)
      .with_retry_cfg(fast_retry_cfg(20, 6));

    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(25)), None, None);
    let mut txn = client
      .begin_txn_at(TxnCfg::optimistic(), budget, 900)
      .await?;
    txn.put(b"budget_k1", b"v1")?;
    txn.put(b"budget_k2", b"v2")?;
    let err = txn
      .commit_in_place()
      .await
      .expect_err("tight budget must expire");
    assert!(
      matches!(
        err,
        KvError::Timeout(TimeoutKind::Statement) | KvError::RegionError(_)
      ),
      "unexpected error: {err:?}"
    );

    pd.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}
