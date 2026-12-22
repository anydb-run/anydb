//! Ordered watermark batches over `CdcSource` and `ReplSinkSpi`.

#[path = "pipeline/emit.rs"]
mod emit;

use std::{cell::Cell, error, time::Instant};

use anydb_base::{EngineKind, Error as AnydbBaseError, KeyspaceCodec, KeyspaceId, TimeoutBudget, Tso};
use anydb_cdc::{CdcPipeline, PipelineCfg};
use anydb_engine_spi::{CdcOrigin, ChangeOp, LogicalBatch, ReplSinkSpi};
use anydb_kv_spi::{CdcEvent, CdcOp, CdcSource, KvErr, KvStore, KvTxn};
use hio::MockRuntime;
use hio_sync::AbortToken;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

mod support;

use support::{commit_put, commit_tso, default_store, poll_all, row_key};

#[test]
fn strict_resolved_order_and_mutation_projection() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, store) = default_store();
    let first = row_key(b"1");
    let second = row_key(b"2");

    let mut insert = store.begin(None).await?;
    insert.put(first.clone(), b"v1".to_vec())?;
    insert.put(second.clone(), b"v2".to_vec())?;
    let insert_ts = commit_tso(insert.commit(None).await?.commit_ts);

    let mut update = store.begin(None).await?;
    update.put(first.clone(), b"v1b".to_vec())?;
    let update_ts = commit_tso(update.commit(None).await?.commit_ts);

    let mut delete = store.begin(None).await?;
    delete.delete(second.clone())?;
    let delete_ts = commit_tso(delete.commit(None).await?.commit_ts);

    let mut cfg = PipelineCfg::new(EngineKind::Pg, Tso::ZERO);
    cfg.batch_max = 2;
    let mut pipeline = CdcPipeline::new(store.clone(), store.codec().clone(), cfg);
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
    assert_eq!(update_change.commit_ts, update_ts);

    let delete_change = change_li
      .iter()
      .find(|change| change.key == second && change.op == ChangeOp::Delete)
      .ok_or("missing delete change")?;
    assert_eq!(delete_change.commit_ts, delete_ts);
    assert!(delete_change.value.is_none());

    assert!(insert_ts <= update_ts && update_ts <= delete_ts);
    assert!(pipeline.resolved_ts() >= delete_ts);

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
fn large_source_batch_is_streamed_without_spill_error() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, store) = default_store();
    for idx in 0..4_u8 {
      commit_put(&store, &row_key(&[idx]), b"v").await?;
    }
    let mut cfg = PipelineCfg::new(EngineKind::Pg, Tso::ZERO);
    cfg.batch_max = 1;
    let mut pipeline = CdcPipeline::new(store.clone(), store.codec().clone(), cfg);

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
    let (_cluster, store) = default_store();
    let mut txn = store.begin(None).await?;
    txn.put(row_key(b"a"), b"1".to_vec())?;
    txn.put(row_key(b"b"), b"2".to_vec())?;
    let first_ts = commit_tso(txn.commit(None).await?.commit_ts);
    commit_put(&store, &row_key(b"c"), b"3").await?;

    let mut cfg = PipelineCfg::new(EngineKind::Pg, Tso::ZERO);
    cfg.batch_max = 1;
    let mut pipeline = CdcPipeline::new(store.clone(), store.codec().clone(), cfg);
    let batch = pipeline.poll().await?;
    assert_eq!(batch.change_li.len(), 1);
    assert_eq!(batch.resolved_ts, Tso::ZERO);
    assert_eq!(batch.change_li[0].commit_ts, first_ts);

    let second = pipeline.poll().await?;
    assert_eq!(second.change_li.len(), 1);
    assert_eq!(second.change_li[0].commit_ts, first_ts);
    assert!(second.resolved_ts >= first_ts);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

/// Source that always yields no events.
#[derive(Clone)]
struct EmptySource;

impl CdcSource for EmptySource {
  async fn poll_cdc(
    &self,
    _after_ts: HlcTs,
    _limit: usize,
    _deadline: Option<Instant>,
  ) -> Result<Vec<CdcEvent>, KvErr> {
    Ok(Vec::new())
  }
}

#[test]
fn a_zero_first_frame_is_not_a_resolved_ts_regression() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let start_ts = Tso::compose(100, 0)?;
    let mut cfg = PipelineCfg::new(EngineKind::Pg, start_ts);
    cfg.batch_max = 2;
    let codec = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
    let mut pipeline = CdcPipeline::new(EmptySource, codec, cfg);
    let batch = pipeline.poll().await?;
    assert!(batch.is_empty());
    assert_eq!(pipeline.resolved_ts(), start_ts);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

/// Source that emits a regressed commit timestamp to test monotonic guard.
#[derive(Clone)]
struct RegressingSource {
  keyspace: KeyspaceCodec,
}

impl CdcSource for RegressingSource {
  async fn poll_cdc(
    &self,
    _after_ts: HlcTs,
    _limit: usize,
    _deadline: Option<Instant>,
  ) -> Result<Vec<CdcEvent>, KvErr> {
    Ok(vec![CdcEvent {
      commit_ts: HlcTs::new(5, 0),
      op: CdcOp::Put,
      key: self.keyspace.pack_key(b"row"),
      val: Some(b"v".to_vec()),
    }])
  }
}

#[test]
fn regressed_commit_ts_is_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
    let start_ts = Tso::compose(20, 0)?;
    let mut pipeline = CdcPipeline::new(
      RegressingSource {
        keyspace: keyspace.clone(),
      },
      keyspace,
      PipelineCfg::new(EngineKind::Pg, start_ts),
    );
    assert!(matches!(
      pipeline.poll().await,
      Err(anydb_cdc::Error::ResolvedTsRegressed { .. })
    ));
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
    _timeout: TimeoutBudget,
    _abort: &'b AbortToken,
  ) -> Result<Option<Self::Frame<'a>>, AnydbBaseError> {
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
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<(), AnydbBaseError> {
    Ok(())
  }
}

#[test]
fn a_failed_sink_keeps_the_batch_for_retry() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, store) = default_store();
    let key = row_key(b"retry");
    commit_put(&store, &key, b"v").await?;
    let mut pipeline = CdcPipeline::new(
      store.clone(),
      store.codec().clone(),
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
    _timeout: TimeoutBudget,
    _abort: &'b AbortToken,
  ) -> Result<Option<Self::Frame<'a>>, AnydbBaseError> {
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
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<(), AnydbBaseError> {
    Ok(())
  }
}
