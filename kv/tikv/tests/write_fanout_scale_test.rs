//! Ten-thousand-region scale and reverse-completion tests for bounded fan-out.

#[path = "support/batch_h2.rs"]
mod batch_h2;
pub mod support;

use std::{
  cell::{Cell, RefCell},
  error::Error,
  io::{Write, stdout},
  rc::Rc,
  time::Instant,
};

use anydb_base::{KeyspaceId, TimeoutBudget};
use anydb_kv::{
  KeyspaceCodec, LocalRegionCache, MutationEntry, TiKvClient, TiKvTransport,
  rpc::{CommitReq, KvTxnRpc, PrewriteReq, RollbackReq},
};
use batch_h2::{
  PollCountFut, StoreHandler, TestResult, inspect_batch_req, ok_batch_resp, seed_region_cache,
  spawn_batch_pd, spawn_batch_store,
};
use hio::{Runtime, yield_now};
use support::bootstrap_channel;

const TEN_THOUSAND_REGION: usize = 10_000;

fn test_codec() -> KeyspaceCodec {
  KeyspaceCodec::new(KeyspaceId::new(7).expect("valid keyspace"), "ks_7")
}

fn make_key_li(count: usize) -> Vec<Vec<u8>> {
  (0..count)
    .map(|idx| format!("r{idx:05}").into_bytes())
    .collect()
}

#[test]
fn ten_thousand_region_fanout_with_reverse_completion() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let w = TiKvClient::WRITE_REGION_CONCURRENCY;
    let codec = test_codec();
    let handler: StoreHandler = Rc::new(move |_, req| {
      let region_id = inspect_batch_req(&req).region_id;
      Box::pin(async move {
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
        ok_batch_resp(&req)
      })
    });
    let store = spawn_batch_store(handler)?;
    let pd = spawn_batch_pd(store.addr.clone(), Rc::new(RefCell::new(Vec::new()))).await?;
    let (boot_ch, boot_stop, boot_task) = bootstrap_channel().await?;
    let transport = TiKvTransport::from_pd(Rc::clone(&pd.pd), Rc::new(boot_ch), None);
    let client = transport.client_for(codec.clone());

    let key_li = make_key_li(TEN_THOUSAND_REGION);
    *client.cache().borrow_mut() = LocalRegionCache::new(32_768);
    seed_region_cache(&mut client.cache().borrow_mut(), &codec, &key_li, 1);

    let mutation_li: Rc<Vec<MutationEntry>> = Rc::new(
      key_li
        .iter()
        .map(|key| MutationEntry::put(key, b"val_10k"))
        .collect(),
    );

    // 1. Prewrite across 10,000 regions.
    store.stat.reset();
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
    let _ = writeln!(
      stdout(),
      "[10k_prewrite] peak_active_cnt={} peak_active_byte={} poll_cnt={} req_cnt={}",
      store.stat.peak_active_cnt.get(),
      store.stat.peak_active_byte.get(),
      prewrite_poll.get(),
      store.stat.req_cnt.get()
    );
    assert_eq!(pw_resp.region_cnt, TEN_THOUSAND_REGION);
    assert_eq!(store.stat.req_cnt.get(), TEN_THOUSAND_REGION);
    assert_eq!(store.stat.peak_active_cnt.get(), w);
    assert!(store.stat.peak_active_byte.get() <= TiKvClient::WRITE_INFLIGHT_BYTE_LIMIT);
    assert!(
      prewrite_poll.get() <= TEN_THOUSAND_REGION * 4,
      "poll count must remain O(R), got {}",
      prewrite_poll.get()
    );

    // 2. Commit across 10,000 regions (1 primary + 9,999 secondaries).
    store.stat.reset();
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
    let _ = writeln!(
      stdout(),
      "[10k_commit] peak_active_cnt={} peak_active_byte={} poll_cnt={} req_cnt={}",
      store.stat.peak_active_cnt.get(),
      store.stat.peak_active_byte.get(),
      commit_poll.get(),
      store.stat.req_cnt.get()
    );
    assert_eq!(commit_resp.commit_ts, 1_005);
    assert_eq!(store.stat.req_cnt.get(), TEN_THOUSAND_REGION);
    assert_eq!(store.stat.peak_active_cnt.get(), w);
    assert!(store.stat.peak_active_byte.get() <= TiKvClient::WRITE_INFLIGHT_BYTE_LIMIT);
    assert!(commit_poll.get() <= TEN_THOUSAND_REGION * 4);

    // 3. Rollback across 10,000 regions.
    store.stat.reset();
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
    let _ = writeln!(
      stdout(),
      "[10k_rollback] peak_active_cnt={} peak_active_byte={} poll_cnt={} req_cnt={}",
      store.stat.peak_active_cnt.get(),
      store.stat.peak_active_byte.get(),
      rollback_poll.get(),
      store.stat.req_cnt.get()
    );
    assert_eq!(store.stat.req_cnt.get(), TEN_THOUSAND_REGION);
    assert_eq!(store.stat.peak_active_cnt.get(), w);
    assert!(store.stat.peak_active_byte.get() <= TiKvClient::WRITE_INFLIGHT_BYTE_LIMIT);
    assert!(rollback_poll.get() <= TEN_THOUSAND_REGION * 4);

    // 4. Pessimistic rollback across 10,000 regions.
    store.stat.reset();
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
    let _ = writeln!(
      stdout(),
      "[10k_pessimistic_rollback] peak_active_cnt={} peak_active_byte={} poll_cnt={} req_cnt={}",
      store.stat.peak_active_cnt.get(),
      store.stat.peak_active_byte.get(),
      p_rollback_poll.get(),
      store.stat.req_cnt.get()
    );
    assert_eq!(store.stat.req_cnt.get(), TEN_THOUSAND_REGION);
    assert_eq!(store.stat.peak_active_cnt.get(), w);
    assert!(store.stat.peak_active_byte.get() <= TiKvClient::WRITE_INFLIGHT_BYTE_LIMIT);
    assert!(p_rollback_poll.get() <= TEN_THOUSAND_REGION * 4);

    let _ = boot_stop.send(());
    let _ = boot_task.await;
    pd.shutdown().await;
    store.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}
