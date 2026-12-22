//! Spill buffer upper bounds under oversized CDC bursts.

use std::{error, time::Instant};

use anydb_base::{EngineKind, KeyspaceCodec, KeyspaceId, Tso};
use anydb_cdc::{CdcPipeline, Error, PipelineCfg};
use anydb_kv_spi::{CdcEvent, CdcOp, CdcSource, KvErr};
use anydb_tuple::encode_i64;
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

fn table_boundary(table: i64) -> Vec<u8> {
  let mut key = vec![b't'];
  key.extend_from_slice(&encode_i64(table));
  key
}

fn row_key(table: i64, handle: &[u8]) -> Vec<u8> {
  let mut key = table_boundary(table);
  key.extend_from_slice(b"_r");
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
    _after_ts: HlcTs,
    _limit: usize,
    _deadline: Option<Instant>,
  ) -> Result<Vec<CdcEvent>, KvErr> {
    let list = (0..self.rows)
      .map(|idx| CdcEvent {
        commit_ts: HlcTs::new(100, 0),
        op: CdcOp::Put,
        key: self.keyspace.pack_key(&row_key(1, &[idx as u8])),
        val: Some(b"v".to_vec()),
      })
      .collect();
    Ok(list)
  }
}

#[test]
fn a_frame_above_the_hard_count_bound_is_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
    let mut cfg = PipelineCfg::new(EngineKind::Pg, Tso::ZERO);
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
    let mut cfg = PipelineCfg::new(EngineKind::Pg, Tso::ZERO);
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
