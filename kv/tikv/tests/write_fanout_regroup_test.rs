//! Regroup, cancellation, and spawn-failure acceptance tests for bounded fan-out.

#[path = "support/batch_h2.rs"]
mod batch_h2;
pub mod support;

use std::{
  cell::{Cell, RefCell},
  error::Error,
  future::Future,
  pin::pin,
  rc::Rc,
  task::{Context, Poll, Waker},
  time::{Duration, Instant},
};

use anydb_base::{KeyspaceId, TimeoutBudget};
use anydb_kv::{
  KeyspaceCodec, KvError, LocalRegionCache, MutationEntry, TiKvClient, TiKvTransport,
  rpc::{
    CheckSecondaryReq, CommitReq, FlushReq, KvTxnRpc, PessimisticReq, PrewriteReq, RollbackReq,
  },
};
use anydb_kv_proto::{
  errorpb::{EpochNotMatch, Error as RegionError},
  kvrpcpb::{
    BatchRollbackResponse, CheckSecondaryLocksResponse, CommitResponse, FlushResponse,
    PessimisticLockResponse, PessimisticRollbackResponse, PrewriteResponse,
  },
  metapb::{Peer, Region, RegionEpoch},
  pdpb::PdRegion,
  tikvpb::{BatchReq, BatchResp, batch_req, batch_resp},
};
use anydb_tuple::encode_memcmp;
use batch_h2::{
  BatchStoreStat, MockBatchPd, MockBatchStore, PollCountFut, TestResult, inspect_batch_req,
  ok_batch_resp, seed_region_cache, spawn_batch_pd, spawn_batch_store,
};
use hio::{
  Either, IoResult, JoinHandle, Runtime,
  chan::oneshot::OneshotTx,
  select,
  sync::{AbortSource, Notify},
  time::sleep,
  try_spawn_local, yield_now,
};
use support::bootstrap_channel;

fn test_codec() -> KeyspaceCodec {
  KeyspaceCodec::new(KeyspaceId::new(7).expect("valid keyspace"), "ks_7")
}

fn make_key_li(count: usize) -> Vec<Vec<u8>> {
  (0..count)
    .map(|idx| format!("k{idx:05}").into_bytes())
    .collect()
}

fn make_mutation_li(key_li: &[Vec<u8>], val_len: usize) -> Vec<MutationEntry> {
  key_li
    .iter()
    .map(|key| MutationEntry::put(key, &vec![b'v'; val_len]))
    .collect()
}

fn region_err_batch_resp(req: &BatchReq, region_error: RegionError) -> BatchResp {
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
    Some(batch_req::Cmd::BatchRollback(_)) => {
      batch_resp::Cmd::BatchRollback(BatchRollbackResponse {
        region_error: err,
        ..BatchRollbackResponse::default()
      })
    }
    Some(batch_req::Cmd::PessimisticRollback(_)) => {
      batch_resp::Cmd::PessimisticRollback(PessimisticRollbackResponse {
        region_error: err,
        ..PessimisticRollbackResponse::default()
      })
    }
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

fn pd_region(id: u64, start_phys: &[u8], end_phys: &[u8], store_id: u64, version: u64) -> PdRegion {
  let mut start_key = Vec::new();
  if !start_phys.is_empty() {
    encode_memcmp(start_phys, &mut start_key);
  }
  let mut end_key = Vec::new();
  if !end_phys.is_empty() {
    encode_memcmp(end_phys, &mut end_key);
  }
  let peer = Peer {
    id: store_id,
    store_id,
    role: 0,
    is_witness: false,
  };
  PdRegion {
    region: Some(Region {
      id,
      start_key,
      end_key,
      region_epoch: Some(RegionEpoch {
        conf_ver: 1,
        version,
      }),
      peer_li: vec![peer],
      ..Default::default()
    }),
    leader: Some(peer),
    ..Default::default()
  }
}

struct RegroupHarness {
  store: MockBatchStore,
  pd: MockBatchPd,
  pd_region_li: Rc<RefCell<Vec<PdRegion>>>,
  boot_stop: OneshotTx<()>,
  boot_task: JoinHandle<IoResult<()>>,
  client: TiKvClient,
  codec: KeyspaceCodec,
}

impl RegroupHarness {
  async fn start(handler: batch_h2::StoreHandler) -> Result<Self, Box<dyn Error>> {
    let codec = test_codec();
    let store = spawn_batch_store(handler)?;
    let pd_region_li = Rc::new(RefCell::new(Vec::new()));
    let pd = spawn_batch_pd(store.addr.clone(), Rc::clone(&pd_region_li)).await?;
    let (boot_ch, boot_stop, boot_task) = bootstrap_channel().await?;
    let transport = TiKvTransport::from_pd(Rc::clone(&pd.pd), Rc::new(boot_ch), None);
    let client = transport.client_for(codec.clone());
    Ok(Self {
      store,
      pd,
      pd_region_li,
      boot_stop,
      boot_task,
      client,
      codec,
    })
  }

  fn seed(&self, key_li: &[Vec<u8>]) {
    seed_region_cache(
      &mut self.client.cache().borrow_mut(),
      &self.codec,
      key_li,
      1,
    );
  }

  async fn shutdown(self) {
    let _ = self.boot_stop.send(());
    let _ = self.boot_task.await;
    self.pd.shutdown().await;
    self.store.shutdown().await;
  }
}

#[test]
fn error_before_success_regroup_skips_succeeded_keys() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let key_li = make_key_li(4);
    let codec = test_codec();
    let phys_li: Vec<Vec<u8>> = key_li.iter().map(|k| codec.pack_key(k)).collect();
    let split_done = Rc::new(Cell::new(false));
    let split_h = Rc::clone(&split_done);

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

    let harness = RegroupHarness::start(Rc::new(move |_, req| {
      let region_id = inspect_batch_req(&req).region_id;
      let split_h = Rc::clone(&split_h);
      let err_proto = split_epoch.clone();
      Box::pin(async move {
        if region_id == 2 && !split_h.get() {
          // Region 2 fails IMMEDIATELY while regions 3 and 4 succeed AFTERWARD.
          return region_err_batch_resp(&req, err_proto);
        }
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

    let reset_regions = |client: &TiKvClient| {
      let mut cache = client.cache().borrow_mut();
      *cache = LocalRegionCache::new(64);
      seed_region_cache(&mut cache, &codec, &key_li, 1);
    };

    let check_no_duplicate = |stat: &BatchStoreStat, label: &str| {
      let sent = stat.key_li.borrow();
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
    reset_regions(&harness.client);
    split_done.set(false);
    harness.store.stat.reset();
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
    check_no_duplicate(&harness.store.stat, "commit");

    // 2. Rollback.
    reset_regions(&harness.client);
    harness.store.stat.reset();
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
    check_no_duplicate(&harness.store.stat, "rollback");

    // 3. Pessimistic rollback.
    reset_regions(&harness.client);
    harness.store.stat.reset();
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
    check_no_duplicate(&harness.store.stat, "pessimistic_rollback");

    // 4. Prewrite.
    reset_regions(&harness.client);
    harness.store.stat.reset();
    let mutation_li = Rc::new(make_mutation_li(&key_li, 16));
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
    check_no_duplicate(&harness.store.stat, "prewrite");

    // 5. Flush.
    reset_regions(&harness.client);
    harness.store.stat.reset();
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
    check_no_duplicate(&harness.store.stat, "flush");

    // 6. CheckSecondaryLocks.
    reset_regions(&harness.client);
    harness.store.stat.reset();
    harness
      .client
      .check_secondary_lock(CheckSecondaryReq {
        key_li: phys_li.clone(),
        start_ts: 410,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await?;
    check_no_duplicate(&harness.store.stat, "check_secondary_lock");

    // 7. PessimisticLock.
    reset_regions(&harness.client);
    harness.store.stat.reset();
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
    check_no_duplicate(&harness.store.stat, "pessimistic_lock");

    harness.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn cancel_spawn_failure_and_split_regroup_leave_no_orphan_tasks() -> TestResult {
  // 1. Outside runtime (NoExecutor): multi-region spawn fails cleanly without panic.
  {
    let rt = Runtime::new()?;
    let client = rt.block_on(async {
      let harness = RegroupHarness::start(Rc::new(|_, req| {
        Box::pin(async move { ok_batch_resp(&req) })
      }))
      .await?;
      let key_li = make_key_li(4);
      harness.seed(&key_li);
      let client = harness.client.clone();
      harness.shutdown().await;
      Ok::<TiKvClient, Box<dyn Error>>(client)
    })?;
    let key_li = make_key_li(4);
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

    let harness = RegroupHarness::start(Rc::new(move |_, req| {
      let info = inspect_batch_req(&req);
      let region_id = info.region_id;
      let cmd_name = info.cmd_name;
      let gate_h = Rc::clone(&gate_h);
      let open_h = Rc::clone(&open_h);
      let block_first_h = Rc::clone(&block_first_h);
      Box::pin(async move {
        if cmd_name == "pessimistic_rollback" {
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
    let key_li = make_key_li(w + 4);
    harness.seed(&key_li);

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
    let wait_inflight = async {
      while harness.store.stat.req_cnt.get() < 4 || harness.store.stat.active_cnt.get() > 3 {
        yield_now().await;
      }
      // Give the client mux pump time to deliver region 1's reply to `pessimistic_region`
      // so region 1 registers `k0` in `locked_li` before cancellation drops `lock_fut`.
      sleep(Duration::from_millis(5)).await;
    };
    assert!(matches!(
      select(lock_fut, wait_inflight).await,
      Either::Right(())
    ));
    let mut rolled_back = false;
    for _ in 0..64 {
      if harness
        .store
        .stat
        .cmd_li
        .borrow()
        .contains(&"pessimistic_rollback")
      {
        rolled_back = true;
        break;
      }
      yield_now().await;
    }
    assert!(
      rolled_back,
      "cancelled pessimistic_lock must roll back acquired locks"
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
