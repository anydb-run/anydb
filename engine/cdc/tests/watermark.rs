//! Watermark advancement when a source frame has only out-of-scope events.

use std::{error, time::Instant};

use anydb_base::{EngineKind, KeyspaceCodec, KeyspaceId, TimeoutBudget, Tso};
use anydb_cdc::{CdcPipeline, PipelineCfg};
use anydb_engine_spi::{LogicalBatch, ReplSinkSpi};
use anydb_kv_spi::{CdcEvent, CdcOp, CdcSource, KvErr};
use hio::MockRuntime;
use hio_sync::AbortToken;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Source emitting an event belonging to a foreign keyspace, advancing the watermark.
#[derive(Clone)]
struct ForeignKeyspaceSource {
  foreign: KeyspaceCodec,
}

impl CdcSource for ForeignKeyspaceSource {
  async fn poll_cdc(
    &self,
    after_ts: HlcTs,
    _limit: usize,
    _deadline: Option<Instant>,
  ) -> Result<Vec<CdcEvent>, KvErr> {
    if after_ts >= HlcTs::new(50, 0) {
      return Ok(Vec::new());
    }
    Ok(vec![CdcEvent {
      commit_ts: HlcTs::new(50, 0),
      op: CdcOp::Put,
      key: self.foreign.pack_key(b"foreign-row"),
      val: Some(b"v".to_vec()),
    }])
  }
}

/// Sink that discards every frame.
struct EmptySink;

impl ReplSinkSpi for EmptySink {
  const ENGINE: EngineKind = EngineKind::Pg;

  type Frame<'a> = ();

  async fn encode_batch<'a, 'b>(
    &'a mut self,
    _batch: &'b LogicalBatch<'b>,
    _timeout: TimeoutBudget,
    _abort: &'b AbortToken,
  ) -> Result<Option<Self::Frame<'a>>, anydb_base::Error> {
    Ok(None)
  }

  async fn ack_watermark(
    &mut self,
    _confirmed_ts: Tso,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<(), anydb_base::Error> {
    Ok(())
  }
}

#[test]
fn a_fully_filtered_emit_advances_the_watermark() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let codec = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
    let foreign = KeyspaceCodec::new(KeyspaceId::new(2)?, "other");
    let start_ts = Tso::compose(10, 0)?;
    let cfg = PipelineCfg::new(EngineKind::Pg, start_ts);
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
  })?;
  Ok(())
}
