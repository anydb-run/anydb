//! Ordered watermark batches over `CdcSource` and `ReplSinkSpi`.

#[path = "pipeline/emit.rs"]
mod emit;

use std::{cell::Cell, error};

use anydb_base::{TimeoutBudget, Tso};
use anydb_cdc::{
  CdcOrigin, CdcPipeline, Error, LogicalBatch, OwnedMutation, PipelineCfg, ReplSinkSpi,
  Result as CdcResult, hlc_to_tso, tso_to_hlc,
};
use anydb_spi_kv::{
  CdcCursor, CdcEvent, CdcOldEvent, CdcOldPage, CdcOldValue, CdcOp, CdcPage, CdcSource, KvErr,
  KvStore, KvTxn,
};
use anydb_spi_type::{CommitTs, DeadlineMs, EngineId, KeyspaceCodec, KeyspaceId};
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

mod support;

use support::{commit_put, commit_tso, default_store, poll_all, row_key};

#[test]
fn strict_resolved_order_and_mutation_projection() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (cluster, store) = default_store();
    let first = row_key(b"1");
    let second = row_key(b"2");

    let mut insert = store.begin(None).await?;
    let insert_start = insert.start_ts();
    let fence_li = [store.shard_fence(&first)?, store.shard_fence(&second)?];
    insert.put(first.clone(), b"v1".to_vec())?;
    insert.put(second.clone(), b"v2".to_vec())?;
    let insert_ts = commit_tso(insert.commit(&fence_li, None).await?.commit_ts);

    let mut update = store.begin(None).await?;
    let update_start = update.start_ts();
    let f1 = store.shard_fence(&first)?;
    update.put(first.clone(), b"v1b".to_vec())?;
    let update_ts = commit_tso(update.commit(&[f1], None).await?.commit_ts);

    let mut delete = store.begin(None).await?;
    let delete_start = delete.start_ts();
    let f2 = store.shard_fence(&second)?;
    delete.delete(second.clone())?;
    let delete_ts = commit_tso(delete.commit(&[f2], None).await?.commit_ts);

    let mut cfg = PipelineCfg::new(EngineId::PG, Tso::ZERO);
    cfg.batch_max = 2;
    let mut pipeline = CdcPipeline::new(cluster.store(), store.codec().clone(), cfg);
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
      .find(|change| change.key == first && change.value() == Some(b"v1b"))
      .ok_or("missing update change")?;
    let insert_change = change_li
      .iter()
      .find(|change| change.key == first && change.value() == Some(b"v1"))
      .ok_or("missing insert change")?;
    assert_eq!(update_change.change, OwnedMutation::Put(b"v1b".to_vec()));
    assert_eq!(update_change.old_value.as_deref(), Some(b"v1".as_slice()));
    assert_eq!(insert_change.start_ts, hlc_to_tso(insert_start)?);
    assert!(insert_change.old_value.is_none());
    assert_eq!(update_change.start_ts, hlc_to_tso(update_start)?);
    assert_eq!(update_change.commit_ts, update_ts);

    let delete_change = change_li
      .iter()
      .find(|change| change.key == second && matches!(change.change, OwnedMutation::Delete))
      .ok_or("missing delete change")?;
    assert_eq!(delete_change.commit_ts, delete_ts);
    assert_eq!(delete_change.start_ts, hlc_to_tso(delete_start)?);
    assert!(delete_change.value().is_none());
    assert_eq!(delete_change.change, OwnedMutation::Delete);
    assert_eq!(delete_change.old_value.as_deref(), Some(b"v2".as_slice()));

    assert!(insert_ts <= update_ts && update_ts <= delete_ts);
    assert!(pipeline.resolved_ts() >= delete_ts);

    let last = batch_li.last().ok_or("empty batch sequence")?;
    let mut buf = Vec::new();
    last.logical_with(&mut buf, |logical: LogicalBatch<'_>| {
      assert_eq!(logical.engine, EngineId::PG);
      assert_eq!(
        logical.resolved_ts,
        CommitTs::new(tso_to_hlc(last.resolved_ts))
      );
      assert_eq!(logical.mutation_li.len(), last.change_li.len());
    })?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn large_source_batch_is_streamed_without_spill_error() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (cluster, store) = default_store();
    for idx in 0..4_u8 {
      commit_put(&store, &row_key(&[idx]), b"v").await?;
    }
    let mut cfg = PipelineCfg::new(EngineId::PG, Tso::ZERO);
    cfg.batch_max = 1;
    let mut pipeline = CdcPipeline::new(cluster.store(), store.codec().clone(), cfg);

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
  }))?;
  Ok(())
}

#[test]
fn batch_never_splits_a_transaction_that_fits() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (cluster, store) = default_store();
    let mut txn = store.begin(None).await?;
    let ka = row_key(b"a");
    let kb = row_key(b"b");
    let fence_li = [store.shard_fence(&ka)?, store.shard_fence(&kb)?];
    txn.put(ka, b"1".to_vec())?;
    txn.put(kb, b"2".to_vec())?;
    let first_ts = commit_tso(txn.commit(&fence_li, None).await?.commit_ts);
    commit_put(&store, &row_key(b"c"), b"3").await?;

    let mut cfg = PipelineCfg::new(EngineId::PG, Tso::ZERO);
    cfg.batch_max = 1;
    let mut pipeline = CdcPipeline::new(cluster.store(), store.codec().clone(), cfg);
    let batch = pipeline.poll().await?;
    assert_eq!(batch.change_li.len(), 1);
    assert_eq!(batch.resolved_ts, Tso::ZERO);
    assert_eq!(batch.change_li[0].commit_ts, first_ts);

    let second = pipeline.poll().await?;
    assert_eq!(second.change_li.len(), 1);
    assert_eq!(second.change_li[0].commit_ts, first_ts);
    assert!(second.resolved_ts >= first_ts);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

/// Source that always yields no events.
#[derive(Clone)]
struct EmptySource;

impl CdcSource for EmptySource {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    _limit: usize,
    _deadline: Option<DeadlineMs>,
  ) -> Result<CdcPage, KvErr> {
    Ok(CdcPage {
      event_li: Vec::new(),
      next_cursor: after,
      has_more: false,
    })
  }
}

#[test]
fn a_zero_first_frame_is_not_a_resolved_ts_regression() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let start_ts = Tso::compose(100, 0)?;
    let mut cfg = PipelineCfg::new(EngineId::PG, start_ts);
    cfg.batch_max = 2;
    let codec = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
    let mut pipeline = CdcPipeline::new(EmptySource, codec, cfg);
    let batch = pipeline.poll().await?;
    assert!(batch.is_empty());
    assert_eq!(pipeline.resolved_ts(), start_ts);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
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
    _after: CdcCursor,
    _limit: usize,
    _deadline: Option<DeadlineMs>,
  ) -> Result<CdcPage, KvErr> {
    let ev = CdcEvent {
      start_ts: HlcTs::new(5, 0),
      commit_ts: HlcTs::new(5, 0),
      seq: 1,
      txn_source: 0,
      op: CdcOp::Put,
      key: self.keyspace.pack_key(b"row"),
      val: Some(b"v".to_vec()),
    };
    let next_cursor = ev.cursor();
    Ok(CdcPage {
      event_li: vec![ev],
      next_cursor,
      has_more: false,
    })
  }
}

/// Source that reports unresolved previous-row history for a committed change.
#[derive(Clone)]
struct MissingHistorySource {
  keyspace: KeyspaceCodec,
}

impl CdcSource for MissingHistorySource {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    _limit: usize,
    _deadline: Option<DeadlineMs>,
  ) -> Result<CdcPage, KvErr> {
    Ok(CdcPage {
      event_li: Vec::new(),
      next_cursor: after,
      has_more: false,
    })
  }

  async fn poll_cdc_with_old(
    &self,
    _after: CdcCursor,
    _limit: usize,
    _old_value: bool,
    _deadline: Option<DeadlineMs>,
  ) -> Result<CdcOldPage, KvErr> {
    let ev = CdcEvent {
      start_ts: HlcTs::new(100, 0),
      commit_ts: HlcTs::new(100, 0),
      seq: 1,
      txn_source: 0,
      op: CdcOp::Put,
      key: self.keyspace.pack_key(b"row"),
      val: Some(b"v".to_vec()),
    };
    let next_cursor = ev.cursor();
    Ok(CdcOldPage {
      event_li: vec![CdcOldEvent {
        event: ev,
        old_value: CdcOldValue::Missing,
      }],
      next_cursor,
      has_more: false,
    })
  }
}

#[test]
fn missing_history_fails_without_advancing_watermarks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
    let mut pipeline = CdcPipeline::new(
      MissingHistorySource {
        keyspace: keyspace.clone(),
      },
      keyspace,
      PipelineCfg::new(EngineId::PG, Tso::ZERO),
    );
    let err = pipeline
      .poll()
      .await
      .expect_err("missing history must fail");
    assert!(matches!(err, Error::OldValueMissing));
    assert_eq!(pipeline.resolved_ts(), Tso::ZERO);
    assert_eq!(pipeline.checkpoint_ts(), Tso::ZERO);
    assert_eq!(pipeline.buffered_cnt(), 0);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn regressed_commit_ts_is_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
    let start_ts = Tso::compose(20, 0)?;
    let mut pipeline = CdcPipeline::new(
      RegressingSource {
        keyspace: keyspace.clone(),
      },
      keyspace,
      PipelineCfg::new(EngineId::PG, start_ts),
    );
    assert!(matches!(
      pipeline.poll().await,
      Err(anydb_cdc::Error::ResolvedTsRegressed { .. })
    ));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

/// Sink that rejects its first batch so the retry path is exercised.
struct FailOnceSink {
  failed: Cell<bool>,
  key_li: Vec<Vec<u8>>,
}

impl ReplSinkSpi for FailOnceSink {
  const ENGINE: EngineId = EngineId::PG;

  type Frame<'a> = ();

  async fn encode_batch<'a, 'b>(
    &'a mut self,
    batch: &'b LogicalBatch<'b>,
  ) -> CdcResult<Option<Self::Frame<'a>>> {
    if !self.failed.get() {
      self.failed.set(true);
      return Err(Error::ReplFail("sink rejected the batch".into()));
    }
    self.key_li.extend(
      batch
        .mutation_li
        .iter()
        .map(|mutation| mutation.key.to_vec()),
    );
    Ok(None)
  }

  async fn ack_watermark(&mut self, _confirmed_ts: CommitTs) -> CdcResult<()> {
    Ok(())
  }
}

#[test]
fn a_failed_sink_keeps_the_batch_for_retry() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (cluster, store) = default_store();
    let key = row_key(b"retry");
    commit_put(&store, &key, b"v").await?;
    let mut pipeline = CdcPipeline::new(
      cluster.store(),
      store.codec().clone(),
      PipelineCfg::new(EngineId::PG, Tso::ZERO),
    );
    let mut sink = FailOnceSink {
      failed: Cell::new(false),
      key_li: Vec::new(),
    };
    assert!(matches!(
      pipeline.emit(&mut sink, TimeoutBudget::empty()).await,
      Err(Error::ReplFail(_))
    ));
    assert_eq!(pipeline.spill_cnt(), 1);
    let emitted = pipeline.emit(&mut sink, TimeoutBudget::empty()).await?;
    assert!(
      matches!(emitted, Some((ts, None)) if ts > Tso::ZERO),
      "retry after sink error must emit batch with positive tso: {emitted:?}"
    );
    assert_eq!(pipeline.spill_cnt(), 0);
    assert_eq!(sink.key_li, vec![key]);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn from_txn_source_preserves_every_non_zero_source_without_local_folding() {
  assert_eq!(CdcOrigin::from_txn_source(0), CdcOrigin::Local);
  assert!(!CdcOrigin::Local.is_replica());

  for tag in [1_u64, 15] {
    let origin = CdcOrigin::from_txn_source(tag);
    assert!(matches!(origin, CdcOrigin::Replica(t) if u64::from(t.get()) == tag));
    assert!(origin.is_replica());
  }

  for wide in [16_u64, 256, 0x0101, 0xff00_0000_0000_0007, u64::MAX] {
    let origin = CdcOrigin::from_txn_source(wide);
    assert!(matches!(origin, CdcOrigin::ReplicaWide(nz) if nz.get() == wide));
    assert!(origin.is_replica());
  }
}

#[test]
fn single_commit_larger_than_spill_cap_streams_all_events_via_cursor() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (cluster, store) = default_store();
    let mut txn = store.begin(None).await?;
    let mut fence_li = Vec::with_capacity(25);
    for idx in 0..25_u8 {
      let key = row_key(&[idx]);
      fence_li.push(store.shard_fence(&key)?);
      txn.put(key, vec![idx])?;
    }
    let commit_tso = commit_tso(txn.commit(&fence_li, None).await?.commit_ts);

    let mut cfg = PipelineCfg::new(EngineId::PG, Tso::ZERO);
    cfg.spill_cap = 7;
    cfg.batch_max = 7;
    let mut pipeline = CdcPipeline::new(cluster.store(), store.codec().clone(), cfg);

    let mut out_li = Vec::new();
    let mut last_complete = false;
    loop {
      let batch = pipeline.poll().await?;
      if batch.is_empty() {
        break;
      }
      last_complete = batch.txn_complete();
      out_li.extend(batch.change_li);
    }
    assert!(last_complete);
    assert_eq!(out_li.len(), 25);
    assert!(pipeline.resolved_ts() >= commit_tso);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn txn_source_anti_loop_filters_replica_and_exposes_when_disabled() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (cluster, store) = default_store();
    let mut local_tx = store.begin(None).await?;
    let k_local = row_key(b"local");
    let f_local = store.shard_fence(&k_local)?;
    local_tx.put(k_local, b"1".to_vec())?;
    local_tx.commit(&[f_local], None).await?;

    let mut repl_tx = store.begin(None).await?;
    let k_echo = row_key(b"echo");
    let f_echo = store.shard_fence(&k_echo)?;
    repl_tx.set_txn_source(3);
    repl_tx.put(k_echo, b"2".to_vec())?;
    repl_tx.commit(&[f_echo], None).await?;

    let mut filtered = CdcPipeline::new(
      cluster.store(),
      store.codec().clone(),
      PipelineCfg::new(EngineId::PG, Tso::ZERO),
    );
    let mut kept = Vec::new();
    loop {
      let b = filtered.poll().await?;
      if b.is_empty() {
        break;
      }
      kept.extend(b.change_li);
    }
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0].key, row_key(b"local"));
    assert_eq!(kept[0].origin, CdcOrigin::Local);

    let mut cfg_open = PipelineCfg::new(EngineId::PG, Tso::ZERO);
    cfg_open.filter_loop = false;
    let mut unfiltered = CdcPipeline::new(cluster.store(), store.codec().clone(), cfg_open);
    let mut all = Vec::new();
    loop {
      let b = unfiltered.poll().await?;
      if b.is_empty() {
        break;
      }
      all.extend(b.change_li);
    }
    assert_eq!(all.len(), 2);
    assert!(matches!(all[1].origin, CdcOrigin::Replica(tag) if tag.get() == 3));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

/// Sink collecting the borrowed SPI view exactly as a protocol encoder sees it.
struct CollectSink {
  key_li: Vec<Vec<u8>>,
  ts_li: Vec<Tso>,
}

impl ReplSinkSpi for CollectSink {
  const ENGINE: EngineId = EngineId::PG;

  type Frame<'a> = ();

  async fn encode_batch<'a, 'b>(
    &'a mut self,
    batch: &'b LogicalBatch<'b>,
  ) -> CdcResult<Option<Self::Frame<'a>>> {
    self
      .ts_li
      .push(hlc_to_tso(batch.resolved_ts.get()).unwrap());
    self.key_li.extend(
      batch
        .mutation_li
        .iter()
        .map(|mutation| mutation.key.to_vec()),
    );
    Ok(None)
  }

  async fn ack_watermark(&mut self, _confirmed_ts: CommitTs) -> CdcResult<()> {
    Ok(())
  }
}
