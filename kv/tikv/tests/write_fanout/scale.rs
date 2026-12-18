//! Ten-thousand-region scale and reverse-completion tests for bounded fan-out.

use std::{
  cell::Cell,
  error::Error,
  io::{Write, stdout},
  rc::Rc,
  time::Instant,
};

use anydb_base::TimeoutBudget;
use anydb_kv::{
  LocalRegionCache, TiKvClient,
  rpc::{CommitReq, KvTxnRpc, PrewriteReq, RollbackReq},
};
use hio::{Runtime, yield_now};

use super::{
  FanoutHarness,
  batch_h2::{PollCountFut, StoreHandler, TestResult, inspect_batch_req, ok_batch_resp},
  make_key_li, make_mutation_li,
};

const TEN_THOUSAND_REGION: usize = 10_000;

#[test]
fn ten_thousand_region_fanout_with_reverse_completion() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let w = TiKvClient::WRITE_REGION_CONCURRENCY;
    let active = Rc::new(Cell::new(0_usize));
    let handler: StoreHandler = Rc::new(move |_, req| {
      let region_id = inspect_batch_req(&req).region_id;
      let active = Rc::clone(&active);
      Box::pin(async move {
        // Keep a full wave active before answering so concurrency is measured
        // from admitted work, not from scheduler timing.
        active.set(active.get().saturating_add(1));
        let mut spin_cnt = 0_usize;
        while active.get() < w && spin_cnt < 1024 {
          spin_cnt = spin_cnt.saturating_add(1);
          yield_now().await;
        }
        // Region 1 yields longest and each slot finishes in reverse wave order.
        let slot = usize::try_from(region_id).unwrap_or(1) % w;
        let yield_cnt = if region_id == 1 {
          w + 2
        } else {
          w.saturating_sub(slot)
        };
        for _ in 0..yield_cnt {
          yield_now().await;
        }
        active.set(active.get().saturating_sub(1));
        ok_batch_resp(&req)
      })
    });
    let harness = FanoutHarness::start(handler).await?;
    let client = &harness.client;
    let stat = &harness.store.stat;
    let key_li = make_key_li('r', TEN_THOUSAND_REGION);
    *client.cache().borrow_mut() = LocalRegionCache::new(32_768);
    harness.seed_cache(&key_li);
    let mutation_li = Rc::new(make_mutation_li(&key_li, b"val_10k"));

    let check_scale = |label: &str, poll_cnt: usize| {
      let _ = writeln!(
        stdout(),
        "[10k_{label}] peak_active_cnt={} peak_active_byte={} poll_cnt={poll_cnt} req_cnt={}",
        stat.peak_active_cnt.get(),
        stat.peak_active_byte.get(),
        stat.req_cnt.get()
      );
      assert_eq!(stat.req_cnt.get(), TEN_THOUSAND_REGION, "{label}");
      assert_eq!(stat.peak_active_cnt.get(), w, "{label}");
      assert!(
        stat.peak_active_byte.get() <= TiKvClient::WRITE_INFLIGHT_BYTE_LIMIT,
        "{label}"
      );
      assert!(
        poll_cnt <= TEN_THOUSAND_REGION * 4,
        "{label}: poll count must remain O(R), got {poll_cnt}"
      );
    };

    // 1. Prewrite across 10,000 regions.
    stat.reset();
    let prewrite_poll = Rc::new(Cell::new(0_usize));
    let pw_resp = PollCountFut::new(
      Box::pin(client.prewrite(PrewriteReq {
        mutation_li,
        primary: key_li[0].clone(),
        secondary_li: Vec::new(),
        start_ts: 1_000,
        lock_ttl: 3_000,
        txn_size: TEN_THOUSAND_REGION as u64,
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
    assert_eq!(pw_resp.region_cnt, TEN_THOUSAND_REGION);
    check_scale("prewrite", prewrite_poll.get());

    // 2. Commit across 10,000 regions (1 primary + 9,999 secondaries).
    stat.reset();
    let commit_poll = Rc::new(Cell::new(0_usize));
    let commit_resp = PollCountFut::new(
      Box::pin(client.commit(CommitReq {
        key_li: key_li.clone(),
        start_ts: 1_000,
        commit_ts: 1_005,
        primary: key_li[0].clone(),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })),
      Rc::clone(&commit_poll),
    )
    .await?;
    assert_eq!(commit_resp.commit_ts, 1_005);
    check_scale("commit", commit_poll.get());

    // 3. Rollback across 10,000 regions.
    stat.reset();
    let rollback_poll = Rc::new(Cell::new(0_usize));
    PollCountFut::new(
      Box::pin(client.rollback(RollbackReq {
        key_li: key_li.clone(),
        start_ts: 1_001,
        for_update_ts: 0,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })),
      Rc::clone(&rollback_poll),
    )
    .await?;
    check_scale("rollback", rollback_poll.get());

    // 4. Pessimistic rollback across 10,000 regions.
    stat.reset();
    let p_rollback_poll = Rc::new(Cell::new(0_usize));
    PollCountFut::new(
      Box::pin(client.pessimistic_rollback(RollbackReq {
        key_li,
        start_ts: 1_002,
        for_update_ts: 1_002,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })),
      Rc::clone(&p_rollback_poll),
    )
    .await?;
    check_scale("pessimistic_rollback", p_rollback_poll.get());

    harness.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}
