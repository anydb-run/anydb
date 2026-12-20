//! Sink emission, oversized frame streaming and watermark ack tests.

use std::error;

use anydb_base::{EngineKind, Error as AnydbBaseError, KeyspaceSlot, TimeoutBudget, Tso};
use anydb_cdc::{CdcPipeline, Error, PipelineCfg};
use anydb_engine_spi::{LogicalBatch, ReplSinkSpi};
use anydb_kv::TxnCfg;
use anydb_kv_mock::{MockCluster, begin_mock};
use hio::MockRuntime;
use hio_sync::AbortToken;

use super::{
  CollectSink, EmptySource, TestResult,
  support::{commit_put, row_key},
};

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
