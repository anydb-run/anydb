//! Watermark advancement when a source frame is fully filtered.

use std::error;

use anydb_base::{EngineKind, TimeoutBudget, Tso};
use anydb_cdc::{CdcPipeline, PipelineCfg};
use anydb_engine_spi::{LogicalBatch, ReplSinkSpi};
use anydb_kv::{CdcPollReq, CdcPollResp, CdcSource, KeyspaceCodec, KvError};
use anydb_kv_mock::MockCluster;
use anydb_kv_proto::cdcpb;
use hio::MockRuntime;
use hio_sync::AbortToken;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Source that reports a resolved watermark with one fully filtered row.
#[derive(Clone)]
struct WatermarkSource {
  keyspace: KeyspaceCodec,
}

impl CdcSource for WatermarkSource {
  async fn poll_commit(&self, _req: CdcPollReq) -> Result<CdcPollResp, KvError> {
    let row = cdcpb::EventRow {
      start_ts: 10,
      commit_ts: 10,
      r#type: cdcpb::EventType::Commit as i32,
      op_type: cdcpb::OpType::Put as i32,
      key: self.keyspace.pack_key(b"replica-row"),
      value: b"v".to_vec(),
      old_value: Vec::new(),
      expire_ts_unix_sec: 0,
      txn_source: 3,
      generation: 0,
    };
    Ok(CdcPollResp {
      row_li: vec![row],
      resolved_ts: 50,
      region_resolved_li: vec![(1, 50)],
      active_region_li: vec![1],
    })
  }

  async fn read_at(&self, _key: Vec<u8>, _ts: u64) -> Result<Option<Vec<u8>>, KvError> {
    Ok(None)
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
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let cfg = PipelineCfg::new(EngineKind::Pg, Tso::new(10));
    let source = WatermarkSource {
      keyspace: codec.clone(),
    };
    let mut pipeline = CdcPipeline::new(source, codec, cfg);
    assert!(
      pipeline
        .emit(&mut EmptySink, TimeoutBudget::empty())
        .await?
        .is_none()
    );
    assert_eq!(pipeline.resolved_ts(), Tso::new(50));
    assert_eq!(pipeline.spill_cnt(), 0);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
