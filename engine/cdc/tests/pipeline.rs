//! Ordered `ResolvedTs` batches, old-value completeness and anti-loop suppression.

use std::{cell::Cell, error, rc::Rc};

use anydb_base::{EngineKind, Error as AnydbBaseError, KeyspaceSlot, TimeoutBudget, Tso};
use anydb_cdc::{CdcPipeline, Error, PipelineCfg};
use anydb_engine_spi::{CdcOrigin, ChangeOp, LogicalBatch, ReplSinkSpi, ReplicaTag};
use anydb_kv::{CdcPollReq, CdcPollResp, CdcSource, KvError, TxnCfg};
use anydb_kv_mock::{MockCluster, begin_mock};
use anydb_kv_proto::cdcpb;
use hio::MockRuntime;
use hio_sync::AbortToken;

type TestResult = Result<(), Box<dyn error::Error>>;

mod support;

use support::{commit_put, poll_all, row_key};

#[test]
fn strict_resolved_order_and_complete_old_value() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let first = row_key(b"1");
    let second = row_key(b"2");

    let mut insert = begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    insert.put(&first, b"v1")?;
    insert.put(&second, b"v2")?;
    let insert_ts = insert.commit().await?.commit_ts;

    let mut update = begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    update.put(&first, b"v1b")?;
    let update_ts = update.commit().await?.commit_ts;

    let mut delete = begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    delete.delete(&second)?;
    let delete_ts = delete.commit().await?.commit_ts;

    let mut cfg = PipelineCfg::new(EngineKind::Pg, Tso::ZERO);
    cfg.batch_max = 2;
    let mut pipeline = CdcPipeline::new(cluster.clone(), codec, cfg);
    let batch_li = poll_all(&mut pipeline).await?;

    let mut resolved_li = Vec::new();
    let mut change_li = Vec::new();
    for batch in &batch_li {
      resolved_li.push(batch.resolved_ts);
      change_li.extend(batch.change_li.iter().cloned());
    }
    assert_eq!(change_li.len(), 4);
    assert!(resolved_li.windows(2).all(|pair| pair[0] <= pair[1]));
    assert!(
      change_li
        .windows(2)
        .all(|pair| (pair[0].commit_ts, pair[0].start_ts) <= (pair[1].commit_ts, pair[1].start_ts))
    );
    assert!(
      change_li
        .iter()
        .all(|change| change.origin == CdcOrigin::Local)
    );

    let update_change = change_li
      .iter()
      .find(|change| change.key == first && change.value.as_deref() == Some(b"v1b"))
      .ok_or("missing update change")?;
    assert_eq!(update_change.op, ChangeOp::Put);
    assert_eq!(update_change.old_value.as_deref(), Some(b"v1".as_slice()));
    assert_eq!(update_change.commit_ts, Tso::new(update_ts));

    let delete_change = change_li
      .iter()
      .find(|change| change.key == second && change.op == ChangeOp::Delete)
      .ok_or("missing delete change")?;
    assert_eq!(delete_change.old_value.as_deref(), Some(b"v2".as_slice()));
    assert_eq!(delete_change.commit_ts, Tso::new(delete_ts));
    assert!(delete_change.value.is_none());

    assert!(insert_ts <= update_ts && update_ts <= delete_ts);
    assert!(pipeline.resolved_ts() >= Tso::new(delete_ts));

    let last = batch_li.last().ok_or("empty batch sequence")?;
    last.logical(|logical: LogicalBatch<'_>| {
      assert_eq!(logical.engine, EngineKind::Pg);
      assert_eq!(logical.resolved_ts, last.resolved_ts);
      assert_eq!(logical.mutation_li.len(), last.change_li.len());
    })?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn anti_loop_suppresses_every_replica_tag() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut last_ts = 0;
    for tag in 1..=15 {
      last_ts = commit_put(
        &cluster,
        &row_key(format!("loop-{tag}").as_bytes()),
        b"x",
        tag,
      )
      .await?;
    }

    let mut filtered = CdcPipeline::new(
      cluster.clone(),
      codec.clone(),
      PipelineCfg::new(EngineKind::Pg, Tso::ZERO),
    );
    let filtered_li = poll_all(&mut filtered).await?;
    assert!(filtered_li.iter().all(|batch| batch.is_empty()));
    assert!(filtered.resolved_ts() >= Tso::new(last_ts));

    let mut cfg = PipelineCfg::new(EngineKind::Pg, Tso::ZERO);
    cfg.filter_loop = false;
    let mut unfiltered = CdcPipeline::new(cluster.clone(), codec, cfg);
    let unfiltered_li = poll_all(&mut unfiltered).await?;
    let change_li: Vec<_> = unfiltered_li
      .iter()
      .flat_map(|batch| batch.change_li.iter())
      .collect();
    assert_eq!(change_li.len(), 15);
    for tag in 1..=15 {
      assert!(
        change_li.iter().any(|change| ReplicaTag::new(tag)
          .is_ok_and(|valid| change.origin == CdcOrigin::Replica(valid))),
        "missing replica tag {tag}"
      );
    }
    assert_eq!(CdcOrigin::from_txn_source(0), CdcOrigin::Local);
    assert_eq!(CdcOrigin::from_txn_source(16), CdcOrigin::Local);
    assert_eq!(CdcOrigin::from_txn_source(u64::MAX), CdcOrigin::Local);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn large_source_batch_is_streamed_without_spill_error() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    for idx in 0..4_u8 {
      commit_put(&cluster, &row_key(&[idx]), b"v", 0).await?;
    }
    let mut cfg = PipelineCfg::new(EngineKind::Pg, Tso::ZERO);
    cfg.batch_max = 1;
    let mut pipeline = CdcPipeline::new(cluster.clone(), codec, cfg);

    let mut emitted = Vec::new();
    loop {
      let batch = pipeline.poll().await?;
      if batch.is_empty() {
        break;
      }
      emitted.extend(batch.change_li);
    }
    assert_eq!(emitted.len(), 4);
    assert_eq!(pipeline.spill_cnt(), 0);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn batch_never_splits_a_transaction_that_fits() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut txn = begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    txn.put(&row_key(b"a"), b"1")?;
    txn.put(&row_key(b"b"), b"2")?;
    let first_ts = txn.commit().await?.commit_ts;
    commit_put(&cluster, &row_key(b"c"), b"3", 0).await?;

    let mut cfg = PipelineCfg::new(EngineKind::Pg, Tso::ZERO);
    cfg.batch_max = 1;
    let mut pipeline = CdcPipeline::new(cluster.clone(), codec, cfg);
    let batch = pipeline.poll().await?;
    // The two-row transaction cannot fit in batch_max=1, so the first slice
    // keeps the emitted watermark at the previous value.
    assert_eq!(batch.change_li.len(), 1);
    assert_eq!(batch.resolved_ts, Tso::ZERO);
    assert_eq!(batch.change_li[0].commit_ts, Tso::new(first_ts));

    let second = pipeline.poll().await?;
    assert_eq!(second.change_li.len(), 1);
    assert_eq!(second.change_li[0].commit_ts, Tso::new(first_ts));
    assert!(second.resolved_ts >= Tso::new(first_ts));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

/// Source that always reports a zero resolved watermark and no rows.
#[derive(Clone)]
struct EmptySource;

impl CdcSource for EmptySource {
  async fn poll_commit(&self, _req: CdcPollReq) -> Result<CdcPollResp, KvError> {
    Ok(CdcPollResp::default())
  }

  async fn read_at(&self, _key: Vec<u8>, _ts: u64) -> Result<Option<Vec<u8>>, KvError> {
    Ok(None)
  }
}

#[test]
fn a_zero_first_frame_is_not_a_resolved_ts_regression() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut cfg = PipelineCfg::new(EngineKind::Pg, Tso::new(100));
    cfg.batch_max = 2;
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut pipeline = CdcPipeline::new(EmptySource, codec, cfg);
    let batch = pipeline.poll().await?;
    assert!(batch.is_empty());
    assert_eq!(pipeline.resolved_ts(), Tso::new(100));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

/// Source that sends the active list first and region resolutions afterwards.
#[derive(Clone)]
struct LateRegionResolvedSource {
  keyspace: anydb_kv::KeyspaceCodec,
  poll_cnt: Cell<u8>,
}

impl CdcSource for LateRegionResolvedSource {
  async fn poll_commit(&self, _req: CdcPollReq) -> Result<CdcPollResp, KvError> {
    let call = self.poll_cnt.get();
    self.poll_cnt.set(call + 1);
    if call == 0 {
      let row = cdcpb::EventRow {
        start_ts: 5,
        commit_ts: 10,
        r#type: cdcpb::EventType::Commit as i32,
        op_type: cdcpb::OpType::Put as i32,
        key: self.keyspace.pack_key(b"row"),
        value: b"v".to_vec(),
        old_value: Vec::new(),
        expire_ts_unix_sec: 0,
        txn_source: 0,
        generation: 0,
      };
      Ok(CdcPollResp {
        row_li: vec![row],
        resolved_ts: 0,
        region_resolved_li: Vec::new(),
        active_region_li: vec![7],
      })
    } else {
      Ok(CdcPollResp {
        row_li: Vec::new(),
        resolved_ts: 0,
        region_resolved_li: vec![(7, 10)],
        active_region_li: Vec::new(),
      })
    }
  }

  async fn read_at(&self, _key: Vec<u8>, _ts: u64) -> Result<Option<Vec<u8>>, KvError> {
    Ok(None)
  }
}

#[test]
fn region_resolved_without_topology_change_advances_watermark() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let keyspace = cluster.codec("anydb")?;
    let source = LateRegionResolvedSource {
      keyspace: keyspace.clone(),
      poll_cnt: Cell::new(0),
    };
    let mut pipeline = CdcPipeline::new(
      source,
      keyspace,
      PipelineCfg::new(EngineKind::Pg, Tso::ZERO),
    );
    let first = pipeline.poll().await?;
    assert!(first.is_empty());
    assert_eq!(first.resolved_ts, Tso::ZERO);
    let second = pipeline.poll().await?;
    assert_eq!(second.change_li.len(), 1);
    assert_eq!(second.change_li[0].key, b"row");
    assert_eq!(second.resolved_ts, Tso::new(10));
    assert_eq!(pipeline.resolved_ts(), Tso::new(10));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

/// Sink that rejects its first batch so the retry path is exercised.
struct FailOnceSink {
  failed: Cell<bool>,
  key_li: Vec<Vec<u8>>,
}

impl ReplSinkSpi for FailOnceSink {
  const ENGINE: EngineKind = EngineKind::Pg;

  type Frame<'a> = ();

  async fn encode_batch<'a, 'b>(
    &'a mut self,
    batch: &'b LogicalBatch<'b>,
    _timeout: anydb_base::TimeoutBudget,
    _abort: &'b AbortToken,
  ) -> Result<Option<Self::Frame<'a>>, anydb_base::Error> {
    if !self.failed.get() {
      self.failed.set(true);
      return Err(AnydbBaseError::Protocol("sink rejected the batch"));
    }
    self.key_li.extend(
      batch
        .mutation_li
        .iter()
        .map(|mutation| mutation.key.to_vec()),
    );
    Ok(None)
  }

  async fn ack_watermark(
    &mut self,
    _confirmed_ts: Tso,
    _timeout: anydb_base::TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<(), anydb_base::Error> {
    Ok(())
  }
}

#[test]
fn a_failed_sink_keeps_the_batch_for_retry() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(b"retry");
    commit_put(&cluster, &key, b"v", 0).await?;
    let mut pipeline = CdcPipeline::new(
      cluster.clone(),
      codec,
      PipelineCfg::new(EngineKind::Pg, Tso::ZERO),
    );
    let mut sink = FailOnceSink {
      failed: Cell::new(false),
      key_li: Vec::new(),
    };
    assert!(
      pipeline
        .emit(&mut sink, TimeoutBudget::empty())
        .await
        .is_err()
    );
    assert_eq!(pipeline.spill_cnt(), 1);
    assert!(
      pipeline
        .emit(&mut sink, TimeoutBudget::empty())
        .await?
        .is_some()
    );
    assert_eq!(pipeline.spill_cnt(), 0);
    assert_eq!(sink.key_li, vec![key]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn from_txn_source_reads_only_the_low_txn_source_byte() {
  assert_eq!(CdcOrigin::from_txn_source(0), CdcOrigin::Local);
  assert_eq!(CdcOrigin::from_txn_source(16), CdcOrigin::Local);
  assert_eq!(CdcOrigin::from_txn_source(u64::MAX), CdcOrigin::Local);
  assert!(matches!(
    CdcOrigin::from_txn_source(0x0101),
    CdcOrigin::Replica(tag) if tag.get() == 1
  ));
  assert!(matches!(
    CdcOrigin::from_txn_source(0xff00_0000_0000_0007),
    CdcOrigin::Replica(tag) if tag.get() == 7
  ));
}

/// Source that omits the wire `OldValue`, forcing the point-lookup fallback.
#[derive(Clone)]
struct ColdSource {
  keyspace: anydb_kv::KeyspaceCodec,
  read_cnt: Rc<Cell<usize>>,
}

impl CdcSource for ColdSource {
  async fn poll_commit(&self, _req: CdcPollReq) -> Result<CdcPollResp, KvError> {
    let row = cdcpb::EventRow {
      start_ts: 1,
      commit_ts: 10,
      r#type: cdcpb::EventType::Commit as i32,
      op_type: cdcpb::OpType::Put as i32,
      key: self.keyspace.pack_key(b"row"),
      value: b"v2".to_vec(),
      old_value: Vec::new(),
      expire_ts_unix_sec: 0,
      txn_source: 0,
      generation: 0,
    };
    Ok(CdcPollResp {
      row_li: vec![row],
      resolved_ts: 10,
      region_resolved_li: vec![(1, 10)],
      active_region_li: vec![1],
    })
  }

  async fn read_at(&self, _key: Vec<u8>, _ts: u64) -> Result<Option<Vec<u8>>, KvError> {
    self.read_cnt.set(self.read_cnt.get() + 1);
    Ok(Some(b"v1".to_vec()))
  }
}

#[test]
fn old_value_cache_serves_repeated_cold_miss() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let keyspace = cluster.codec("anydb")?;
    let read_cnt = Rc::new(Cell::new(0));
    let source = ColdSource {
      keyspace,
      read_cnt: Rc::clone(&read_cnt),
    };
    let mut cfg = PipelineCfg::new(EngineKind::Pg, Tso::ZERO);
    cfg.old_value = true;
    let mut pipeline = CdcPipeline::new(source, cluster.codec("anydb")?, cfg);

    let first = pipeline.poll().await?;
    assert_eq!(first.change_li.len(), 1);
    assert_eq!(
      first.change_li[0].old_value.as_deref(),
      Some(b"v1".as_slice())
    );
    assert_eq!(read_cnt.get(), 1);
    assert_eq!(pipeline.old_value_cache_len(), 1);

    let second = pipeline.poll().await?;
    assert_eq!(second.change_li.len(), 1);
    assert_eq!(
      second.change_li[0].old_value.as_deref(),
      Some(b"v1".as_slice())
    );
    assert_eq!(read_cnt.get(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

/// Sink collecting the borrowed SPI view exactly as a protocol encoder sees it.
struct CollectSink {
  key_li: Vec<Vec<u8>>,
  ts_li: Vec<Tso>,
}

impl ReplSinkSpi for CollectSink {
  const ENGINE: EngineKind = EngineKind::Pg;

  type Frame<'a> = ();

  async fn encode_batch<'a, 'b>(
    &'a mut self,
    batch: &'b LogicalBatch<'b>,
    _timeout: anydb_base::TimeoutBudget,
    _abort: &'b AbortToken,
  ) -> Result<Option<Self::Frame<'a>>, anydb_base::Error> {
    self.ts_li.push(batch.resolved_ts);
    self.key_li.extend(
      batch
        .mutation_li
        .iter()
        .map(|mutation| mutation.key.to_vec()),
    );
    Ok(None)
  }

  async fn ack_watermark(
    &mut self,
    _confirmed_ts: Tso,
    _timeout: anydb_base::TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<(), anydb_base::Error> {
    Ok(())
  }
}

#[test]
fn emit_forwards_ordered_logical_batch() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let local = row_key(b"emit-local");
    commit_put(&cluster, &local, b"v", 0).await?;
    commit_put(&cluster, &row_key(b"emit-replica"), b"ignored", 3).await?;

    let mut pipeline = CdcPipeline::new(
      cluster.clone(),
      codec,
      PipelineCfg::new(EngineKind::Pg, Tso::ZERO),
    );
    let mut sink = CollectSink {
      key_li: Vec::new(),
      ts_li: Vec::new(),
    };
    while pipeline
      .emit(&mut sink, TimeoutBudget::empty())
      .await?
      .is_some()
    {}
    assert_eq!(sink.key_li, vec![local]);
    assert!(sink.ts_li.windows(2).all(|pair| pair[0] <= pair[1]));

    let abort = pipeline.abort_token();
    assert!(!abort.is_aborted());
    pipeline.abort();
    assert!(abort.is_aborted());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

/// Sink whose frame borrows the sink itself, proving the pipeline borrow ends.
struct BorrowSink {
  data: Vec<u8>,
}

impl ReplSinkSpi for BorrowSink {
  const ENGINE: EngineKind = EngineKind::Pg;

  type Frame<'a> = &'a [u8];

  async fn encode_batch<'a, 'b>(
    &'a mut self,
    _batch: &'b LogicalBatch<'b>,
    _timeout: TimeoutBudget,
    _abort: &'b AbortToken,
  ) -> Result<Option<Self::Frame<'a>>, AnydbBaseError> {
    Ok(Some(self.data.as_slice()))
  }

  async fn ack_watermark(
    &mut self,
    _confirmed_ts: Tso,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<(), AnydbBaseError> {
    Ok(())
  }
}

/// Sink bound to another engine so the slot guard is exercised.
struct MariaSink;

impl ReplSinkSpi for MariaSink {
  const ENGINE: EngineKind = EngineKind::MariaDb;

  type Frame<'a> = ();

  async fn encode_batch<'a, 'b>(
    &'a mut self,
    _batch: &'b LogicalBatch<'b>,
    _timeout: TimeoutBudget,
    _abort: &'b AbortToken,
  ) -> Result<Option<Self::Frame<'a>>, AnydbBaseError> {
    Ok(None)
  }

  async fn ack_watermark(
    &mut self,
    _confirmed_ts: Tso,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<(), AnydbBaseError> {
    Ok(())
  }
}

/// Sink recording the confirmed watermark handed to `ack_watermark`.
struct AckSink {
  confirmed: Option<Tso>,
}

impl ReplSinkSpi for AckSink {
  const ENGINE: EngineKind = EngineKind::Pg;

  type Frame<'a> = ();

  async fn encode_batch<'a, 'b>(
    &'a mut self,
    _batch: &'b LogicalBatch<'b>,
    _timeout: TimeoutBudget,
    _abort: &'b AbortToken,
  ) -> Result<Option<Self::Frame<'a>>, AnydbBaseError> {
    Ok(None)
  }

  async fn ack_watermark(
    &mut self,
    confirmed_ts: Tso,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<(), AnydbBaseError> {
    self.confirmed = Some(confirmed_ts);
    Ok(())
  }
}

#[test]
fn a_single_frame_above_the_spill_cap_is_streamed() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut txn = begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    for idx in 0..5_u8 {
      txn.put(&row_key(&[idx]), b"v")?;
    }
    let commit_ts = txn.commit().await?.commit_ts;
    let mut cfg = PipelineCfg::new(EngineKind::Pg, Tso::ZERO);
    cfg.batch_max = 2;
    let mut pipeline = CdcPipeline::new(cluster.clone(), codec, cfg);

    let first = pipeline.poll().await?;
    assert_eq!(first.len(), 2);
    assert_eq!(first.resolved_ts, Tso::ZERO);
    let second = pipeline.poll().await?;
    assert_eq!(second.len(), 2);
    assert_eq!(second.resolved_ts, Tso::ZERO);
    let third = pipeline.poll().await?;
    assert_eq!(third.len(), 1);
    assert_eq!(third.resolved_ts, Tso::new(commit_ts));
    assert!(pipeline.poll().await?.is_empty());
    assert_eq!(pipeline.spill_cnt(), 0);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn a_frame_above_the_spill_cap_makes_progress_every_poll() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    for idx in 0..3_u8 {
      commit_put(&cluster, &row_key(&[idx]), b"v", 0).await?;
    }
    let mut cfg = PipelineCfg::new(EngineKind::Pg, Tso::ZERO);
    cfg.batch_max = 1;
    let mut pipeline = CdcPipeline::new(cluster.clone(), codec, cfg);
    let mut emitted = 0_usize;
    let mut prev_ts = Tso::ZERO;
    loop {
      let batch = pipeline.poll().await?;
      assert!(batch.resolved_ts >= prev_ts);
      prev_ts = batch.resolved_ts;
      if batch.is_empty() {
        break;
      }
      emitted += batch.len();
    }
    assert_eq!(emitted, 3);
    assert_eq!(pipeline.spill_cnt(), 0);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn emit_rejects_a_control_plane_slot() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let cfg = PipelineCfg::for_slot(KeyspaceSlot::Sys, Tso::ZERO);
    let mut pipeline = CdcPipeline::new(EmptySource, codec, cfg);
    assert_eq!(pipeline.engine(), None);
    let mut sink = CollectSink {
      key_li: Vec::new(),
      ts_li: Vec::new(),
    };
    assert!(matches!(
      pipeline.emit(&mut sink, TimeoutBudget::empty()).await,
      Err(Error::SysSlotForSink)
    ));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn emit_rejects_a_sink_of_another_engine() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut pipeline = CdcPipeline::new(
      EmptySource,
      codec,
      PipelineCfg::new(EngineKind::Pg, Tso::ZERO),
    );
    let abort = pipeline.abort_token();
    assert!(matches!(
      pipeline
        .emit_with(&mut MariaSink, TimeoutBudget::empty(), &abort)
        .await,
      Err(Error::SlotEngineMismatch {
        pipeline: EngineKind::Pg,
        sink: EngineKind::MariaDb
      })
    ));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn emitted_frame_borrows_only_the_sink() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    commit_put(&cluster, &row_key(b"first"), b"1", 0).await?;
    let mut pipeline = CdcPipeline::new(
      cluster.clone(),
      codec,
      PipelineCfg::new(EngineKind::Pg, Tso::ZERO),
    );
    let mut sink_a = BorrowSink {
      data: b"first".to_vec(),
    };
    let mut sink_b = BorrowSink {
      data: b"second".to_vec(),
    };
    let (_, frame_a) = pipeline
      .emit(&mut sink_a, TimeoutBudget::empty())
      .await?
      .ok_or("first frame")?;
    // The pipeline is free again even though `frame_a` still borrows `sink_a`.
    let _ = pipeline.resolved_ts();
    commit_put(&cluster, &row_key(b"second"), b"2", 0).await?;
    let (_, frame_b) = pipeline
      .emit(&mut sink_b, TimeoutBudget::empty())
      .await?
      .ok_or("second frame")?;
    assert_eq!(frame_a, Some(b"first".as_slice()));
    assert_eq!(frame_b, Some(b"second".as_slice()));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn emitted_watermark_is_acknowledged_to_the_sink() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    commit_put(&cluster, &row_key(b"ack"), b"v", 0).await?;
    let mut pipeline = CdcPipeline::new(
      cluster.clone(),
      codec,
      PipelineCfg::new(EngineKind::Pg, Tso::ZERO),
    );
    let mut sink = AckSink { confirmed: None };
    let (watermark, _) = pipeline
      .emit(&mut sink, TimeoutBudget::empty())
      .await?
      .ok_or("emitted batch")?;
    pipeline
      .ack_watermark(&mut sink, TimeoutBudget::empty(), &pipeline.abort_token())
      .await?;
    assert_eq!(sink.confirmed, Some(watermark));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
