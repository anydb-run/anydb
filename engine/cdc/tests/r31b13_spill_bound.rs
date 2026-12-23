//! Spill buffer upper bounds under oversized CDC bursts.

use std::error;

use anydb_base::Tso;
use anydb_catalog::table_prefix_with;
use anydb_cdc::{CdcPipeline, Error, PipelineCfg};
use anydb_spi_kv::{CdcCursor, CdcEvent, CdcOp, CdcPage, CdcSource, KvErr};
use anydb_spi_type::{DeadlineMs, EngineId, KeyspaceCodec, KeyspaceId};
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

fn row_key(table: i64, handle: &[u8]) -> Vec<u8> {
  let mut key = table_prefix_with(table, handle.len());
  key.extend_from_slice(handle);
  key
}

/// Single-range source emitting one oversized frame at a single commit timestamp.
#[derive(Clone)]
struct BurstSource {
  keyspace: KeyspaceCodec,
  rows: usize,
}

impl CdcSource for BurstSource {
  async fn poll_cdc(
    &self,
    _after: CdcCursor,
    _limit: usize,
    _deadline: Option<DeadlineMs>,
  ) -> Result<CdcPage, KvErr> {
    let event_li: Vec<CdcEvent> = (0..self.rows)
      .map(|idx| CdcEvent {
        commit_ts: HlcTs::new(100, 0),
        seq: u32::try_from(idx + 1).unwrap_or(u32::MAX),
        txn_source: 0,
        op: CdcOp::Put,
        key: self.keyspace.pack_key(&row_key(1, &[idx as u8])),
        val: Some(b"v".to_vec()),
      })
      .collect();
    let next_cursor = event_li.last().map_or(CdcCursor::ZERO, CdcEvent::cursor);
    Ok(CdcPage {
      event_li,
      next_cursor,
      has_more: false,
    })
  }
}

#[test]
fn a_frame_above_the_hard_count_bound_is_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
    let mut cfg = PipelineCfg::new(EngineId::PG, Tso::ZERO);
    cfg.spill_cap = 4;
    let mut pipeline = CdcPipeline::new(
      BurstSource {
        keyspace: keyspace.clone(),
        rows: 5,
      },
      keyspace,
      cfg,
    );
    let result = pipeline.poll().await;
    assert!(matches!(result, Err(Error::Kv(KvErr::Internal(_)))));
    assert_eq!(pipeline.buffered_cnt(), 0);
    assert_eq!(pipeline.buffered_bytes(), 0);
    assert_eq!(pipeline.resolved_ts(), Tso::ZERO);
    assert!(matches!(pipeline.poll().await, Err(Error::Aborted)));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn a_frame_above_the_hard_byte_bound_is_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
    let mut cfg = PipelineCfg::new(EngineId::PG, Tso::ZERO);
    cfg.spill_max_bytes = 8;
    let mut pipeline = CdcPipeline::new(
      BurstSource {
        keyspace: keyspace.clone(),
        rows: 1,
      },
      keyspace,
      cfg,
    );
    let result = pipeline.poll().await;
    assert!(matches!(result, Err(Error::Kv(KvErr::Internal(_)))));
    assert_eq!(pipeline.buffered_cnt(), 0);
    assert_eq!(pipeline.buffered_bytes(), 0);
    assert_eq!(pipeline.resolved_ts(), Tso::ZERO);
    assert!(matches!(pipeline.poll().await, Err(Error::Aborted)));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
