//! CDC `EventFeedV2` ordering, old values, loop filtering and isolation.

use std::{
  cell::Cell,
  error,
  future::pending,
  pin::pin,
  rc::Rc,
  task::{Context, Poll, Waker},
};

use anydb_base::TimeoutBudget;
use anydb_kv::{
  CdcClient, CdcOp, CdcPollReq, CdcPollResp, CdcSource, KeyspaceCodec, KvError, TxnCfg,
};
use anydb_kv_mock::{MockCluster, begin_mock};
use anydb_kv_proto::cdcpb;
use anydb_tuple::encode_i64;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn row_key(table: i64, handle: &[u8]) -> Vec<u8> {
  let mut key = vec![b't'];
  key.extend_from_slice(&encode_i64(table));
  key.extend_from_slice(b"_r");
  key.extend_from_slice(handle);
  key
}

fn table_boundary(table: i64) -> Vec<u8> {
  let mut key = vec![b't'];
  key.extend_from_slice(&encode_i64(table));
  key
}

#[test]
fn subscribe_range_delivers_only_the_requested_interval() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    cluster.add_keyspace("ks_range");
    let codec = cluster.codec("ks_range")?;
    let sys_key = row_key(1, b"meta");
    let mid_key = row_key(100, b"row");
    let user_key = row_key(1024, b"row");

    let mut txn = begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    txn.put(&sys_key, b"sys")?;
    txn.put(&mid_key, b"mid")?;
    txn.put(&user_key, b"user")?;
    txn.commit().await?;

    let mut cdc = CdcClient::subscribe_range(
      cluster.clone(),
      codec,
      0,
      false,
      false,
      (&table_boundary(1), &table_boundary(101)),
    );
    let batch = cdc.poll().await?;
    assert!(batch.event_li.iter().any(|event| event.key == sys_key));
    assert!(batch.event_li.iter().any(|event| event.key == mid_key));
    assert!(!batch.event_li.iter().any(|event| event.key == user_key));
    Ok::<(), anydb_kv::KvError>(())
  })?;
  Ok(())
}

#[test]
fn event_order_and_old_value() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    cluster.add_keyspace("ks_alpha");
    cluster.add_keyspace("ks_beta");
    let alpha = cluster.codec("ks_alpha")?;
    let beta = cluster.codec("ks_beta")?;
    let first = row_key(1024, b"1");
    let second = row_key(1024, b"2");
    let foreign = row_key(1024, b"3");

    let mut txn = begin_mock(
      cluster.clone(),
      alpha.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    txn.put(&first, b"v1")?;
    txn.put(&second, b"v2")?;
    let first_commit = txn.commit().await?;

    let mut update = begin_mock(
      cluster.clone(),
      alpha.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    update.put(&first, b"v1b")?;
    update.commit().await?;

    let mut filtered = begin_mock(
      cluster.clone(),
      alpha.clone(),
      TxnCfg {
        txn_source: 1,
        ..TxnCfg::new()
      },
      TimeoutBudget::empty(),
    )
    .await?;
    filtered.put(&row_key(1024, b"loop"), b"ignored")?;
    filtered.commit().await?;

    let mut other =
      begin_mock(cluster.clone(), beta, TxnCfg::new(), TimeoutBudget::empty()).await?;
    other.put(&foreign, b"other")?;
    other.commit().await?;

    let mut cdc = CdcClient::subscribe(cluster.clone(), alpha, 0, false, true);
    let batch = cdc.poll().await?;
    assert!(batch.event_li.len() >= 4);
    for pair in batch.event_li.windows(2) {
      assert!(
        (pair[0].commit_ts, pair[0].start_ts) <= (pair[1].commit_ts, pair[1].start_ts),
        "events must be ordered by (commit_ts, start_ts)"
      );
    }
    assert!(batch.resolved_ts >= first_commit.commit_ts);
    assert!(batch.event_li.iter().any(|event| event.txn_source == 1));
    assert!(!batch.event_li.iter().any(|event| event.key == foreign));
    let mut update_event = None;
    for event in &batch.event_li {
      if event.key == first && event.value == b"v1b" {
        update_event = Some(event);
        break;
      }
    }
    let Some(update_event) = update_event else {
      return Err(KvError::Cdc("missing update event"));
    };
    assert_eq!(update_event.op, CdcOp::Update);
    assert_eq!(update_event.old_value.as_deref(), Some(b"v1".as_slice()));

    let mut filtered_cdc =
      CdcClient::subscribe(cluster.clone(), cluster.codec("ks_alpha")?, 0, true, true);
    let filtered_batch = filtered_cdc.poll().await?;
    assert!(
      filtered_batch
        .event_li
        .iter()
        .all(|event| event.txn_source & 0xFF == 0)
    );
    Ok::<(), anydb_kv::KvError>(())
  })?;
  Ok(())
}

/// Source that mixes uncommitted log rows into one committed frame.
struct MixedSource {
  keyspace: KeyspaceCodec,
}

impl CdcSource for MixedSource {
  async fn poll_commit(&self, _req: CdcPollReq) -> Result<CdcPollResp, KvError> {
    let key = self.keyspace.pack_key(b"row");
    let row = |kind: cdcpb::EventType, commit_ts: u64, value: &[u8]| cdcpb::EventRow {
      start_ts: 1,
      commit_ts,
      r#type: kind as i32,
      op_type: cdcpb::OpType::Put as i32,
      key: key.clone(),
      value: value.to_vec(),
      old_value: Vec::new(),
      expire_ts_unix_sec: 0,
      txn_source: 0,
      generation: 0,
    };
    Ok(CdcPollResp {
      row_li: vec![
        row(cdcpb::EventType::Prewrite, 999, b"uncommitted"),
        row(cdcpb::EventType::Commit, 10, b"v1"),
        row(cdcpb::EventType::Rollback, 999, b"rolled"),
      ],
      resolved_ts: 50,
      region_resolved_li: vec![(1, 50)],
      active_region_li: vec![1],
    })
  }

  async fn read_at(&self, _key: Vec<u8>, _ts: u64) -> anydb_kv::KvResult<Option<Vec<u8>>> {
    Ok(None)
  }
}

#[test]
fn only_committed_row_is_delivered_and_advances_the_checkpoint() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let source = MixedSource {
      keyspace: codec.clone(),
    };
    let mut cdc = CdcClient::subscribe(source, codec, 0, false, false);
    let batch = cdc.poll().await?;
    assert_eq!(batch.event_li.len(), 1);
    assert_eq!(batch.event_li[0].commit_ts, 10);
    assert_eq!(batch.event_li[0].value, b"v1");
    assert_eq!(batch.resolved_ts, 50);
    // The uncommitted rows carry a far newer timestamp; they must neither be
    // delivered nor move the checkpoint past the resolved watermark.
    assert_eq!(cdc.checkpoint_ts(), 50);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

/// Source that emits the `Initialized` sentinel before real rows and a
/// committed row from another keyspace on the next poll.
struct SentinelSource {
  keyspace: KeyspaceCodec,
  poll_cnt: Rc<Cell<u32>>,
}

impl CdcSource for SentinelSource {
  async fn poll_commit(&self, _req: CdcPollReq) -> Result<CdcPollResp, KvError> {
    let poll = self.poll_cnt.get();
    self.poll_cnt.set(poll.saturating_add(1));
    let row = |kind: cdcpb::EventType, key: Vec<u8>, value: &[u8]| cdcpb::EventRow {
      start_ts: 1,
      commit_ts: 10,
      r#type: kind as i32,
      op_type: cdcpb::OpType::Put as i32,
      key,
      value: value.to_vec(),
      old_value: Vec::new(),
      expire_ts_unix_sec: 0,
      txn_source: 0,
      generation: 0,
    };
    Ok(if poll == 0 {
      CdcPollResp {
        row_li: vec![
          // TiKV announces an initialized region with an empty-key sentinel.
          row(cdcpb::EventType::Initialized, Vec::new(), b""),
          row(
            cdcpb::EventType::Commit,
            self.keyspace.pack_key(b"row"),
            b"v",
          ),
        ],
        resolved_ts: 50,
        region_resolved_li: vec![(1, 50)],
        active_region_li: vec![1],
      }
    } else {
      CdcPollResp {
        row_li: vec![row(cdcpb::EventType::Committed, b"foreign".to_vec(), b"v")],
        resolved_ts: 60,
        region_resolved_li: vec![(1, 60)],
        active_region_li: vec![1],
      }
    })
  }

  async fn read_at(&self, _key: Vec<u8>, _ts: u64) -> anydb_kv::KvResult<Option<Vec<u8>>> {
    Ok(None)
  }
}

#[test]
fn initialized_sentinel_is_ignored_but_a_foreign_commit_is_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let codec = MockCluster::new().codec("anydb")?;
    let source = SentinelSource {
      keyspace: codec.clone(),
      poll_cnt: Rc::new(Cell::new(0)),
    };
    let mut cdc = CdcClient::subscribe(source, codec, 0, false, false);

    // The empty-key sentinel must not trip the keyspace guard.
    let batch = cdc.poll().await?;
    assert_eq!(batch.event_li.len(), 1);
    assert_eq!(batch.event_li[0].value, b"v");
    assert_eq!(cdc.checkpoint_ts(), 50);

    // A committed row outside the keyspace is still rejected.
    let rejected = cdc.poll().await;
    assert!(
      matches!(rejected, Err(KvError::Cdc(_))),
      "a committed row outside the keyspace must still be rejected"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

/// Source that drops wire old values, forcing the `read_at` cold-miss path.
struct ColdSource {
  cluster: MockCluster,
}

impl anydb_kv::CdcSource for ColdSource {
  async fn poll_commit(&self, req: anydb_kv::CdcPollReq) -> Result<anydb_kv::CdcPollResp, KvError> {
    let mut resp = <MockCluster as anydb_kv::CdcSource>::poll_commit(&self.cluster, req).await?;
    for row in &mut resp.row_li {
      row.old_value.clear();
    }
    Ok(resp)
  }

  async fn read_at(&self, key: Vec<u8>, ts: u64) -> anydb_kv::KvResult<Option<Vec<u8>>> {
    <MockCluster as anydb_kv::CdcSource>::read_at(&self.cluster, key, ts).await
  }
}

#[test]
fn cold_miss_old_value_distinguishes_insert_and_update() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let fresh = row_key(1024, b"fresh");
    let updated = row_key(1024, b"updated");

    let mut insert = begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    insert.put(&fresh, b"v1")?;
    insert.put(&updated, b"v1")?;
    insert.commit().await?;

    let mut update = begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    update.put(&updated, b"v2")?;
    update.commit().await?;

    let source = ColdSource {
      cluster: cluster.clone(),
    };
    let mut cdc = CdcClient::subscribe(source, codec, 0, false, true);
    let batch = cdc.poll().await?;
    let fresh_event = batch
      .event_li
      .iter()
      .find(|event| event.key == fresh && event.value == b"v1")
      .ok_or(KvError::Cdc("missing fresh event"))?;
    assert_eq!(fresh_event.op, CdcOp::Insert);
    assert_eq!(fresh_event.old_value, None);
    let update_event = batch
      .event_li
      .iter()
      .find(|event| event.key == updated && event.value == b"v2")
      .ok_or(KvError::Cdc("missing update event"))?;
    assert_eq!(update_event.op, CdcOp::Update);
    assert_eq!(update_event.old_value.as_deref(), Some(b"v1".as_slice()));
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

/// Source that grows and retires its region set across polls.
struct SeedSource {
  poll_cnt: Rc<Cell<u32>>,
}

impl CdcSource for SeedSource {
  async fn poll_commit(&self, _req: CdcPollReq) -> Result<CdcPollResp, KvError> {
    let poll = self.poll_cnt.get();
    self.poll_cnt.set(poll.saturating_add(1));
    Ok(if poll == 0 {
      // Region 2 was just discovered and has not reported `resolved_ts` yet.
      CdcPollResp {
        row_li: Vec::new(),
        resolved_ts: 0,
        region_resolved_li: vec![(1, 50)],
        active_region_li: vec![1, 2],
      }
    } else {
      // Region 1 merged away and region 2 now releases past the checkpoint.
      CdcPollResp {
        row_li: Vec::new(),
        resolved_ts: 0,
        region_resolved_li: vec![(2, 80)],
        active_region_li: vec![2],
      }
    })
  }

  async fn read_at(&self, _key: Vec<u8>, _ts: u64) -> anydb_kv::KvResult<Option<Vec<u8>>> {
    Ok(None)
  }
}

#[test]
fn new_region_seed_holds_the_checkpoint_until_the_first_resolution() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let codec = MockCluster::new().codec("anydb")?;
    let source = SeedSource {
      poll_cnt: Rc::new(Cell::new(0)),
    };
    let mut cdc = CdcClient::subscribe(source, codec, 10, false, false);

    // Region 2 is seeded at the current checkpoint, so region 1 advancing to
    // 50 must not move the checkpoint past region 2's unreleased stream.
    let first = cdc.poll().await?;
    assert_eq!(first.resolved_ts, 10);
    assert_eq!(cdc.checkpoint_ts(), 10);

    // The retired region is pruned and the surviving region releases 80.
    let second = cdc.poll().await?;
    assert_eq!(second.resolved_ts, 80);
    assert_eq!(cdc.checkpoint_ts(), 80);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

/// Source whose second poll retires a region while still reporting its stale
/// resolution in the same frame.
struct RetireSource {
  poll_cnt: Rc<Cell<u32>>,
}

impl CdcSource for RetireSource {
  async fn poll_commit(&self, _req: CdcPollReq) -> Result<CdcPollResp, KvError> {
    let poll = self.poll_cnt.get();
    self.poll_cnt.set(poll.saturating_add(1));
    Ok(if poll == 0 {
      CdcPollResp {
        row_li: Vec::new(),
        resolved_ts: 0,
        region_resolved_li: vec![(1, 10), (2, 10)],
        active_region_li: vec![1, 2],
      }
    } else {
      // Region 1 retired, but the frame still reports a low stale resolution
      // for it. Reviving it would pull `min_resolved()` back to 5.
      CdcPollResp {
        row_li: Vec::new(),
        resolved_ts: 0,
        region_resolved_li: vec![(1, 5), (2, 80)],
        active_region_li: vec![2],
      }
    })
  }

  async fn read_at(&self, _key: Vec<u8>, _ts: u64) -> anydb_kv::KvResult<Option<Vec<u8>>> {
    Ok(None)
  }
}

#[test]
fn retired_region_is_not_revived_by_a_stale_resolution() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let codec = MockCluster::new().codec("anydb")?;
    let source = RetireSource {
      poll_cnt: Rc::new(Cell::new(0)),
    };
    let mut cdc = CdcClient::subscribe(source, codec, 0, false, false);
    let first = cdc.poll().await?;
    assert_eq!(first.resolved_ts, 10);
    let second = cdc.poll().await?;
    // Region 2 released 80; the retired region 1 must not drag it back to 5.
    assert_eq!(second.resolved_ts, 80);
    assert_eq!(cdc.checkpoint_ts(), 80);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

/// Source that suspends inside `read_at` exactly once.
struct CancelSource {
  keyspace: KeyspaceCodec,
  poll_cnt: Rc<Cell<u32>>,
  suspend_once: Rc<Cell<bool>>,
}

impl CdcSource for CancelSource {
  async fn poll_commit(&self, _req: CdcPollReq) -> Result<CdcPollResp, KvError> {
    self.poll_cnt.set(self.poll_cnt.get().saturating_add(1));
    Ok(CdcPollResp {
      row_li: vec![cdcpb::EventRow {
        start_ts: 1,
        commit_ts: 10,
        r#type: cdcpb::EventType::Commit as i32,
        op_type: cdcpb::OpType::Put as i32,
        key: self.keyspace.pack_key(b"row"),
        value: b"v".to_vec(),
        old_value: Vec::new(),
        expire_ts_unix_sec: 0,
        txn_source: 0,
        generation: 0,
      }],
      resolved_ts: 50,
      region_resolved_li: vec![(1, 50)],
      active_region_li: vec![1],
    })
  }

  async fn read_at(&self, _key: Vec<u8>, _ts: u64) -> anydb_kv::KvResult<Option<Vec<u8>>> {
    if self.suspend_once.get() {
      self.suspend_once.set(false);
      pending::<()>().await;
    }
    Ok(Some(b"old".to_vec()))
  }
}

#[test]
fn cancelled_poll_resumes_without_losing_the_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let codec = MockCluster::new().codec("anydb")?;
    let source = CancelSource {
      keyspace: codec.clone(),
      poll_cnt: Rc::new(Cell::new(0)),
      suspend_once: Rc::new(Cell::new(true)),
    };
    let mut cdc = CdcClient::subscribe(source, codec, 0, false, true);
    {
      // Poll once without an executor: the frame is received, then the
      // old-value read suspends, simulating a cancelled caller.
      let mut future = pin!(cdc.poll());
      let mut cx = Context::from_waker(Waker::noop());
      match future.as_mut().poll(&mut cx) {
        Poll::Pending => {}
        Poll::Ready(_) => return Err(KvError::Cdc("poll must suspend on the old-value read")),
      }
    }
    // A second poll resumes the persisted frame instead of re-requesting it.
    let batch = cdc.poll().await?;
    assert_eq!(batch.event_li.len(), 1);
    assert_eq!(batch.event_li[0].value, b"v");
    assert_eq!(
      batch.event_li[0].old_value.as_deref(),
      Some(b"old".as_slice())
    );
    assert_eq!(cdc.checkpoint_ts(), 50);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
