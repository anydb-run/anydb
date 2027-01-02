//! Watermark advancement when a source frame has only out-of-scope events.

use std::error;

use anydb_base::{TimeoutBudget, Tso};
use anydb_cdc::{CdcPipeline, LogicalBatch, PipelineCfg, ReplSinkSpi, Result as CdcResult};
use anydb_spi_kv::{CdcCursor, CdcEvent, CdcOp, CdcPage, CdcSource, KvErr};
use anydb_spi_type::{CommitTs, DeadlineMs, EngineId, KeyspaceCodec, KeyspaceId};
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Source emitting an event belonging to a foreign keyspace, advancing the watermark.
#[derive(Clone)]
struct ForeignKeyspaceSource {
  foreign: KeyspaceCodec,
}

impl CdcSource for ForeignKeyspaceSource {
  #[inline]
  fn is_keyspace_scoped(&self) -> bool {
    false
  }

  async fn poll_cdc(
    &self,
    after: CdcCursor,
    _limit: usize,
    _deadline: Option<DeadlineMs>,
  ) -> Result<CdcPage, KvErr> {
    if after.commit_ts >= HlcTs::new(50, 0) {
      return Ok(CdcPage {
        event_li: Vec::new(),
        next_cursor: after,
        has_more: false,
      });
    }
    let ev = CdcEvent {
      start_ts: HlcTs::new(50, 0),
      commit_ts: HlcTs::new(50, 0),
      seq: 1,
      txn_source: 0,
      op: CdcOp::Put,
      key: self.foreign.pack_key(b"foreign-row"),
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

/// Sink that discards every frame.
struct EmptySink;

impl ReplSinkSpi for EmptySink {
  const ENGINE: EngineId = EngineId::PG;

  type Frame<'a> = ();

  async fn encode_batch<'a, 'b>(
    &'a mut self,
    _batch: &'b LogicalBatch<'b>,
  ) -> CdcResult<Option<Self::Frame<'a>>> {
    Ok(None)
  }

  async fn ack_watermark(&mut self, _confirmed_ts: CommitTs) -> CdcResult<()> {
    Ok(())
  }
}

#[test]
fn a_fully_filtered_emit_advances_the_watermark() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let codec = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
    let foreign = KeyspaceCodec::new(KeyspaceId::new(2)?, "other");
    let start_ts = Tso::compose(10, 0)?;
    let cfg = PipelineCfg::new(EngineId::PG, start_ts);
    let source = ForeignKeyspaceSource { foreign };
    let mut pipeline = CdcPipeline::new(source, codec, cfg);
    assert!(
      pipeline
        .emit(&mut EmptySink, TimeoutBudget::empty())
        .await?
        .is_none()
    );
    assert_eq!(pipeline.resolved_ts(), Tso::compose(50, 0)?);
    assert_eq!(pipeline.spill_cnt(), 0);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn poll_advances_checkpoint_and_resolved_ts_on_empty_filtered_batch() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let codec = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
    let foreign = KeyspaceCodec::new(KeyspaceId::new(2)?, "other");
    let start_ts = Tso::compose(10, 0)?;
    let cfg = PipelineCfg::new(EngineId::PG, start_ts);
    let source = ForeignKeyspaceSource { foreign };
    let mut pipeline = CdcPipeline::new(source, codec, cfg);

    let batch = pipeline.poll().await?;
    assert!(batch.is_empty());
    let expected = Tso::compose(50, 0)?;
    assert_eq!(batch.resolved_ts, expected);
    assert_eq!(pipeline.resolved_ts(), expected);
    assert_eq!(pipeline.checkpoint_ts(), expected);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

/// Source emitting an event inside the subscribed keyspace but outside the
/// pipeline's configured `key_range_li`.
#[derive(Clone)]
struct OutOfRangeSource {
  keyspace: KeyspaceCodec,
}

impl CdcSource for OutOfRangeSource {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    _limit: usize,
    _deadline: Option<DeadlineMs>,
  ) -> Result<CdcPage, KvErr> {
    if after.commit_ts >= HlcTs::new(80, 0) {
      return Ok(CdcPage {
        event_li: Vec::new(),
        next_cursor: after,
        has_more: false,
      });
    }
    let ev = CdcEvent {
      start_ts: HlcTs::new(80, 0),
      commit_ts: HlcTs::new(80, 0),
      seq: 1,
      txn_source: 0,
      op: CdcOp::Put,
      key: self.keyspace.pack_key(b"user-row"),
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

#[test]
fn out_of_range_events_advance_checkpoint_and_resolved_ts_on_poll_and_emit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let codec = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
    let start_ts = Tso::compose(10, 0)?;
    let expected = Tso::compose(80, 0)?;
    let cfg = PipelineCfg::new(EngineId::PG, start_ts).with_key_range(b"s".to_vec(), b"t".to_vec());

    let mut poll_pipe = CdcPipeline::new(
      OutOfRangeSource {
        keyspace: codec.clone(),
      },
      codec.clone(),
      cfg.clone(),
    );
    let batch = poll_pipe.poll().await?;
    assert!(batch.is_empty());
    assert_eq!(batch.resolved_ts, expected);
    assert_eq!(poll_pipe.resolved_ts(), expected);
    assert_eq!(poll_pipe.checkpoint_ts(), expected);

    let mut emit_pipe = CdcPipeline::new(
      OutOfRangeSource {
        keyspace: codec.clone(),
      },
      codec,
      cfg,
    );
    assert!(
      emit_pipe
        .emit(&mut EmptySink, TimeoutBudget::empty())
        .await?
        .is_none()
    );
    assert_eq!(emit_pipe.resolved_ts(), expected);
    assert_eq!(emit_pipe.checkpoint_ts(), expected);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
