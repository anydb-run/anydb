//! Bounded write/cleanup fan-out acceptance tests for `TiKvClient`.

#[path = "support/batch_h2.rs"]
mod batch_h2;
pub mod support;

use std::{
  cell::{Cell, RefCell},
  error::Error,
  io::{Write, stdout},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{KeyspaceId, TimeoutBudget};
use anydb_kv::{
  KeyspaceCodec, MutationEntry, TiKvClient, TiKvTransport,
  rpc::{
    CheckSecondaryReq, CommitReq, FlushReq, KvTxnRpc, PessimisticReq, PrewriteReq, RollbackReq,
  },
};
use anydb_kv_proto::{
  errorpb::{DiskFull, Error as RegionError},
  kvrpcpb::{
    BatchRollbackResponse, CheckSecondaryLocksResponse, DiskFullOpt, PessimisticRollbackResponse,
  },
  metapb::{Peer, Region, RegionEpoch},
  pdpb::PdRegion,
  tikvpb::{BatchReq, BatchResp, batch_req, batch_resp},
};
use anydb_tuple::encode_memcmp;
use batch_h2::{
  MockBatchPd, MockBatchStore, PollCountFut, TestResult, inspect_batch_req, ok_batch_resp,
  seed_region_cache, spawn_batch_pd, spawn_batch_store,
};
use hio::{IoResult, JoinHandle, Runtime, chan::oneshot::OneshotTx, time::sleep};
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

fn rollback_err_batch_resp(req: &BatchReq, region_error: RegionError) -> BatchResp {
  let err = Some(Box::new(region_error));
  let cmd = match req.cmd.as_ref() {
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
    _ => batch_resp::Cmd::Empty(Default::default()),
  };
  BatchResp { cmd: Some(cmd) }
}

fn make_pd_region(id: u64, start_phys: &[u8], end_phys: &[u8], store_id: u64) -> PdRegion {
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
        version: 1,
      }),
      peer_li: vec![peer],
      ..Default::default()
    }),
    leader: Some(peer),
    ..Default::default()
  }
}

struct FanoutHarness {
  store: MockBatchStore,
  pd: MockBatchPd,
  pd_region_li: Rc<RefCell<Vec<PdRegion>>>,
  boot_stop: OneshotTx<()>,
  boot_task: JoinHandle<IoResult<()>>,
  client: TiKvClient,
  codec: KeyspaceCodec,
}

impl FanoutHarness {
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
    let mut pd_li = Vec::with_capacity(key_li.len());
    for (idx, logical_key) in key_li.iter().enumerate() {
      let region_id = u64::try_from(idx + 1).unwrap_or(1);
      let start = if idx == 0 {
        Vec::new()
      } else {
        self.codec.pack_key(logical_key)
      };
      let end = match key_li.get(idx + 1) {
        Some(next) => self.codec.pack_key(next),
        None => Vec::new(),
      };
      pd_li.push(make_pd_region(region_id, &start, &end, 1));
    }
    *self.pd_region_li.borrow_mut() = pd_li;
  }

  async fn shutdown(self) {
    let _ = self.boot_stop.send(());
    let _ = self.boot_task.await;
    self.pd.shutdown().await;
    self.store.shutdown().await;
  }
}

#[test]
fn fanout_concurrency_1_w_w_plus_1_reverse_order_and_refill() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let w = TiKvClient::WRITE_REGION_CONCURRENCY;
    assert_eq!(w, 8);
    let first_done = Rc::new(Cell::new(false));
    let tail_before_first = Rc::new(Cell::new(false));
    let total_cell = Rc::new(Cell::new(0_usize));

    let first_done_h = Rc::clone(&first_done);
    let tail_before_h = Rc::clone(&tail_before_first);
    let total_h = Rc::clone(&total_cell);

    let harness = FanoutHarness::start(Rc::new(move |_, req| {
      let region_id = inspect_batch_req(&req).region_id;
      let total = total_h.get();
      let first_done_h = Rc::clone(&first_done_h);
      let tail_before_h = Rc::clone(&tail_before_h);
      Box::pin(async move {
        if region_id == 1 && total > 1 {
          sleep(Duration::from_millis(60)).await;
          first_done_h.set(true);
        } else if total > 1 {
          let rev = total
            .saturating_add(1)
            .saturating_sub(usize::try_from(region_id).unwrap_or(1));
          let delay_ms = u64::try_from(rev.saturating_mul(5)).unwrap_or(5);
          sleep(Duration::from_millis(delay_ms)).await;
          if usize::try_from(region_id).unwrap_or(0) == total && !first_done_h.get() {
            tail_before_h.set(true);
          }
        }
        ok_batch_resp(&req)
      })
    }))
    .await?;

    for count in [1_usize, w, w + 1] {
      let key_li = make_key_li(count);
      harness.seed(&key_li);
      let mutation_li = Rc::new(make_mutation_li(&key_li, 32));

      total_cell.set(count);
      first_done.set(false);
      tail_before_first.set(false);
      harness.store.stat.reset();

      let poll_cnt = Rc::new(Cell::new(0_usize));
      let resp = PollCountFut::new(
        Box::pin(harness.client.prewrite(PrewriteReq {
          mutation_li,
          primary: key_li[0].clone(),
          secondary_li: Vec::new(),
          start_ts: 100,
          lock_ttl: 3_000,
          txn_size: u64::try_from(count).unwrap_or(0),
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
        Rc::clone(&poll_cnt),
      )
      .await?;

      let _ = writeln!(
        stdout(),
        "[fanout_matrix R={count}] peak_active_cnt={} peak_active_byte={} poll_cnt={} req_cnt={}",
        harness.store.stat.peak_active_cnt.get(),
        harness.store.stat.peak_active_byte.get(),
        poll_cnt.get(),
        harness.store.stat.req_cnt.get()
      );
      assert_eq!(resp.region_cnt, count);
      assert_eq!(harness.store.stat.req_cnt.get(), count);
      assert_eq!(
        harness.store.stat.peak_active_cnt.get(),
        count.min(w),
        "peak concurrency for R={count} must be capped at W={w}"
      );
      assert!(poll_cnt.get() > 0 && poll_cnt.get() < count * 8 + 32);
      if count == w + 1 {
        assert!(
          tail_before_first.get(),
          "task W+1 must refill and finish while slow region 1 is still pending"
        );
      }
    }

    harness.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn oversized_region_anti_livelock_and_byte_budget() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let harness = FanoutHarness::start(Rc::new(|_, req| {
      let region_id = inspect_batch_req(&req).region_id;
      Box::pin(async move {
        let delay = if region_id == 1 || region_id == 6 {
          15
        } else {
          5
        };
        sleep(Duration::from_millis(delay)).await;
        ok_batch_resp(&req)
      })
    }))
    .await?;

    // Part A: single oversized payload (> default 4 MiB limit) + normal regions.
    let key_li = make_key_li(4);
    harness.seed(&key_li);
    let big_val_len = TiKvClient::WRITE_INFLIGHT_BYTE_LIMIT + 1024;
    let mut mutation_li = vec![MutationEntry::put(&key_li[0], &vec![b'x'; big_val_len])];
    for key in &key_li[1..] {
      mutation_li.push(MutationEntry::put(key, b"small"));
    }
    let resp = harness
      .client
      .prewrite(PrewriteReq {
        mutation_li: Rc::new(mutation_li),
        primary: key_li[0].clone(),
        secondary_li: Vec::new(),
        start_ts: 200,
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
      })
      .await?;
    let _ = writeln!(
      stdout(),
      "[oversized_default] peak_active_cnt={} peak_active_byte={} peak_multi_byte={} req_cnt={}",
      harness.store.stat.peak_active_cnt.get(),
      harness.store.stat.peak_active_byte.get(),
      harness.store.stat.peak_multi_byte.get(),
      harness.store.stat.req_cnt.get()
    );
    assert_eq!(resp.region_cnt, 4);
    assert_eq!(harness.store.stat.req_cnt.get(), 4);
    assert!(
      harness.store.stat.peak_active_byte.get() > TiKvClient::WRITE_INFLIGHT_BYTE_LIMIT,
      "single oversized region must be admitted when inflight_cnt == 0"
    );
    assert!(
      harness.store.stat.peak_multi_byte.get() <= TiKvClient::WRITE_INFLIGHT_BYTE_LIMIT,
      "normal regions must not overlap with an oversized region in flight"
    );

    // Part B: tight custom byte budget (256B): [300B, 64B, 64B, 64B, 64B, 300B, 64B].
    harness.store.stat.reset();
    let key_li_b = make_key_li(7);
    harness.seed(&key_li_b);
    let packed_len = harness.codec.pack_key(&key_li_b[0]).len();
    let small_val = 64_usize.saturating_sub(packed_len);
    let big_val = 300_usize.saturating_sub(packed_len);
    let mut mut_b = Vec::with_capacity(7);
    for (idx, key) in key_li_b.iter().enumerate() {
      let vlen = if idx == 0 || idx == 5 {
        big_val
      } else {
        small_val
      };
      mut_b.push(MutationEntry::put(key, &vec![b'b'; vlen]));
    }
    let throttled_client = harness.client.clone().with_write_fanout(8, 256);
    let resp_b = throttled_client
      .prewrite(PrewriteReq {
        mutation_li: Rc::new(mut_b),
        primary: key_li_b[0].clone(),
        secondary_li: Vec::new(),
        start_ts: 201,
        lock_ttl: 3_000,
        txn_size: 7,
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
      .await?;
    let _ = writeln!(
      stdout(),
      "[oversized_256B] peak_active_cnt={} peak_active_byte={} peak_multi_byte={} req_cnt={}",
      harness.store.stat.peak_active_cnt.get(),
      harness.store.stat.peak_active_byte.get(),
      harness.store.stat.peak_multi_byte.get(),
      harness.store.stat.req_cnt.get()
    );
    assert_eq!(resp_b.region_cnt, 7);
    assert_eq!(harness.store.stat.req_cnt.get(), 7);
    assert!(
      harness.store.stat.peak_active_cnt.get() <= 4,
      "byte budget 256B with 64B tasks must cap concurrency at <= 4, got {}",
      harness.store.stat.peak_active_cnt.get()
    );
    assert!(
      harness.store.stat.peak_multi_byte.get() <= 256,
      "concurrent in-flight bytes must stay <= 256B, got {}",
      harness.store.stat.peak_multi_byte.get()
    );

    harness.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn all_write_and_cleanup_ops_fanout_and_disk_full() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let w = TiKvClient::WRITE_REGION_CONCURRENCY;
    let count = w + 4;
    let disk_full_inject = Rc::new(Cell::new(false));
    let disk_full_h = Rc::clone(&disk_full_inject);
    let commit_ts_probe = Rc::new(Cell::new(0_u64));
    let commit_ts_h = Rc::clone(&commit_ts_probe);

    let harness = FanoutHarness::start(Rc::new(move |_, req| {
      let disk_full_h = Rc::clone(&disk_full_h);
      let commit_ts_h = Rc::clone(&commit_ts_h);
      Box::pin(async move {
        sleep(Duration::from_millis(4)).await;
        if disk_full_h.replace(false) {
          let err = RegionError {
            disk_full: Some(Box::new(DiskFull {
              store_id_li: vec![1],
              reason: String::from("almost full"),
            })),
            ..RegionError::default()
          };
          return rollback_err_batch_resp(&req, err);
        }
        if matches!(
          req.cmd.as_ref(),
          Some(batch_req::Cmd::CheckSecondaryLocks(_))
        ) && commit_ts_h.get() != 0
        {
          return BatchResp {
            cmd: Some(batch_resp::Cmd::CheckSecondaryLocks(
              CheckSecondaryLocksResponse {
                commit_ts: commit_ts_h.get(),
                ..CheckSecondaryLocksResponse::default()
              },
            )),
          };
        }
        ok_batch_resp(&req)
      })
    }))
    .await?;

    let key_li = make_key_li(count);
    harness.seed(&key_li);
    let mutation_li = Rc::new(make_mutation_li(&key_li, 16));

    // 1. Flush across W+4 regions.
    harness.store.stat.reset();
    harness
      .client
      .flush(FlushReq {
        mutation_li: Rc::clone(&mutation_li),
        primary: key_li[0].clone(),
        start_ts: 300,
        generation: 1,
        min_commit_ts: 301,
        lock_ttl: 3_000,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await?;
    assert_eq!(harness.store.stat.req_cnt.get(), count);
    assert_eq!(harness.store.stat.peak_active_cnt.get(), w);

    // 2. Commit (primary first, then W+3 secondaries bounded by W).
    harness.store.stat.reset();
    harness
      .client
      .commit(CommitReq {
        key_li: key_li.clone(),
        start_ts: 300,
        commit_ts: 305,
        primary: key_li[0].clone(),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await?;
    assert_eq!(harness.store.stat.req_cnt.get(), count);
    assert_eq!(harness.store.stat.region_li.borrow()[0], 1);
    assert_eq!(harness.store.stat.peak_active_cnt.get(), w);

    // 3. Pessimistic lock across W+4 regions.
    harness.store.stat.reset();
    let lock_resp = harness
      .client
      .pessimistic_lock(PessimisticReq {
        key_li: key_li.clone(),
        held_key_li: Vec::new(),
        primary: key_li[0].clone(),
        start_ts: 310,
        lock_ttl: 3_000,
        for_update_ts: 310,
        wait_timeout: 1_000,
        force_single: false,
        return_value: true,
        first_lock: true,
        is_shared: false,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await?;
    assert_eq!(lock_resp.value_li.len(), count);
    assert_eq!(harness.store.stat.req_cnt.get(), count);
    assert_eq!(harness.store.stat.peak_active_cnt.get(), w);

    // 4. Rollback across W+4 regions with DiskFull(AllowedOnAlmostFull) + cleanup flag check.
    harness.store.stat.reset();
    disk_full_inject.set(true);
    harness
      .client
      .rollback(RollbackReq {
        key_li: key_li.clone(),
        start_ts: 300,
        for_update_ts: 0,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await?;
    assert_eq!(harness.store.stat.req_cnt.get(), count + 1);
    assert_eq!(harness.store.stat.peak_active_cnt.get(), w);
    assert!(
      harness
        .store
        .stat
        .disk_full_opt_li
        .borrow()
        .iter()
        .all(|&opt| opt == DiskFullOpt::AllowedOnAlmostFull as i32)
    );

    // 5. Pessimistic rollback across W+4 regions with DiskFull(AllowedOnAlmostFull) + cleanup flag.
    harness.store.stat.reset();
    disk_full_inject.set(true);
    harness
      .client
      .pessimistic_rollback(RollbackReq {
        key_li: key_li.clone(),
        start_ts: 310,
        for_update_ts: 310,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await?;
    assert_eq!(harness.store.stat.req_cnt.get(), count + 1);
    assert_eq!(harness.store.stat.peak_active_cnt.get(), w);
    assert!(
      harness
        .store
        .stat
        .disk_full_opt_li
        .borrow()
        .iter()
        .all(|&opt| opt == DiskFullOpt::AllowedOnAlmostFull as i32)
    );

    // 6. CheckSecondaryLocks across W+4 regions (all W+4 + early-abort when committed).
    let phys_li: Vec<Vec<u8>> = key_li.iter().map(|k| harness.codec.pack_key(k)).collect();
    harness.store.stat.reset();
    harness
      .client
      .check_secondary_lock(CheckSecondaryReq {
        key_li: phys_li.clone(),
        start_ts: 300,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await?;
    assert_eq!(harness.store.stat.req_cnt.get(), count);
    assert_eq!(harness.store.stat.peak_active_cnt.get(), w);

    // Every region reports the same committed transaction. Whichever finishes
    // first must stop admission before a slot can be refilled.
    harness.store.stat.reset();
    commit_ts_probe.set(350);
    let probed = harness
      .client
      .check_secondary_lock(CheckSecondaryReq {
        key_li: phys_li,
        start_ts: 300,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await?;
    assert_eq!(probed.commit_ts, 350);
    assert!(harness.store.stat.req_cnt.get() <= w);

    harness.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}
