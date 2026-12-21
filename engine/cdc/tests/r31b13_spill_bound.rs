//! Spill buffer upper bounds and lagging-range fairness under a stalled range.

use std::{cell::Cell, error, rc::Rc};

use anydb_base::{EngineKind, Tso};
use anydb_cdc::{CdcPipeline, Error, PipelineCfg};
use anydb_kv::{CdcPollReq, CdcPollResp, CdcSource, KeyspaceCodec, KvError};
use anydb_kv_mock::MockCluster;
use anydb_kv_proto::cdcpb;
use anydb_tuple::encode_i64;
use hio::MockRuntime;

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

fn put_row(keyspace: &KeyspaceCodec, key: &[u8], commit_ts: u64) -> cdcpb::EventRow {
  cdcpb::EventRow {
    start_ts: commit_ts.saturating_sub(1),
    commit_ts,
    r#type: cdcpb::EventType::Commit as i32,
    op_type: cdcpb::OpType::Put as i32,
    key: keyspace.pack_key(key),
    value: b"v".to_vec(),
    old_value: Vec::new(),
    expire_ts_unix_sec: 0,
    txn_source: 0,
    generation: 0,
  }
}

/// Two-range source whose lagging range never advances while the leading
/// range produces one committed event per poll.
#[derive(Clone)]
struct StalledRangeSource {
  keyspace: KeyspaceCodec,
  fast_bounds: (Vec<u8>, Vec<u8>),
  slow_bounds: (Vec<u8>, Vec<u8>),
  fast_call: Rc<Cell<u32>>,
  slow_call: Rc<Cell<u32>>,
}

impl StalledRangeSource {
  fn new(keyspace: KeyspaceCodec) -> Self {
    let slow_bounds = keyspace.mce_range(&table_boundary(1), &table_boundary(2));
    let fast_bounds = keyspace.mce_range(&table_boundary(3), &table_boundary(4));
    Self {
      keyspace,
      fast_bounds,
      slow_bounds,
      fast_call: Rc::new(Cell::new(0)),
      slow_call: Rc::new(Cell::new(0)),
    }
  }

  fn is_fast(&self, req: &CdcPollReq) -> Result<bool, KvError> {
    if (req.observed_start.as_slice(), req.observed_end.as_slice())
      == (self.fast_bounds.0.as_slice(), self.fast_bounds.1.as_slice())
    {
      Ok(true)
    } else if (req.observed_start.as_slice(), req.observed_end.as_slice())
      == (self.slow_bounds.0.as_slice(), self.slow_bounds.1.as_slice())
    {
      Ok(false)
    } else {
      Err(KvError::Cdc("unexpected range bounds"))
    }
  }
}

impl CdcSource for StalledRangeSource {
  async fn poll_commit(&self, req: CdcPollReq) -> Result<CdcPollResp, KvError> {
    if self.is_fast(&req)? {
      let call = self.fast_call.get();
      self.fast_call.set(call + 1);
      let commit_ts = u64::from(call + 1) * 10;
      let key = row_key(3, format!("f{call}").as_bytes());
      return Ok(CdcPollResp {
        row_li: vec![put_row(&self.keyspace, &key, commit_ts)],
        resolved_ts: commit_ts,
        ..CdcPollResp::default()
      });
    }
    self.slow_call.set(self.slow_call.get() + 1);
    Ok(CdcPollResp::default())
  }

  async fn read_at(&self, _key: Vec<u8>, _ts: u64) -> Result<Option<Vec<u8>>, KvError> {
    Ok(None)
  }
}

#[test]
fn a_stalled_range_bounds_the_leading_range_buffer() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let keyspace = cluster.codec("anydb")?;
    let source = StalledRangeSource::new(keyspace.clone());
    let fast_call = Rc::clone(&source.fast_call);
    let slow_call = Rc::clone(&source.slow_call);
    let mut cfg = PipelineCfg::new(EngineKind::Pg, Tso::ZERO)
      .with_key_range(table_boundary(1), table_boundary(2))
      .with_key_range(table_boundary(3), table_boundary(4));
    cfg.spill_cap = 8;
    let max_bytes = cfg.spill_max_bytes;
    let mut pipeline = CdcPipeline::new(source, keyspace, cfg);

    for _ in 0..16 {
      let batch = pipeline.poll().await?;
      assert!(batch.is_empty());
      assert!(pipeline.buffered_cnt() <= 8);
      assert!(pipeline.buffered_bytes() <= max_bytes);
    }
    // The leading range stops once the buffer is half full; the lagging range
    // keeps being polled instead of being cancelled behind a ready range.
    assert_eq!(fast_call.get(), 4);
    assert!(slow_call.get() >= 4);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

/// Single-range source emitting one oversized frame.
#[derive(Clone)]
struct BurstSource {
  keyspace: KeyspaceCodec,
  rows: usize,
}

impl CdcSource for BurstSource {
  async fn poll_commit(&self, _req: CdcPollReq) -> Result<CdcPollResp, KvError> {
    let row_li = (0..self.rows)
      .map(|idx| put_row(&self.keyspace, &row_key(1, &[idx as u8]), 10 + idx as u64))
      .collect();
    Ok(CdcPollResp {
      row_li,
      resolved_ts: 100,
      ..CdcPollResp::default()
    })
  }

  async fn read_at(&self, _key: Vec<u8>, _ts: u64) -> Result<Option<Vec<u8>>, KvError> {
    Ok(None)
  }
}

#[test]
fn a_frame_above_the_hard_count_bound_is_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let keyspace = cluster.codec("anydb")?;
    let mut cfg = PipelineCfg::new(EngineKind::Pg, Tso::ZERO);
    cfg.spill_cap = 4;
    let mut pipeline = CdcPipeline::new(
      BurstSource {
        keyspace,
        rows: 5,
      },
      cluster.codec("anydb")?,
      cfg,
    );
    let result = pipeline.poll().await;
    assert!(matches!(result, Err(Error::Kv(KvError::Cdc(_)))));
    assert_eq!(pipeline.buffered_cnt(), 0);
    assert_eq!(pipeline.buffered_bytes(), 0);
    assert_eq!(pipeline.resolved_ts(), Tso::ZERO);
    // Overflow aborts the pipeline so a retry cannot skip dropped rows.
    assert!(matches!(pipeline.poll().await, Err(Error::Aborted)));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn a_frame_above_the_hard_byte_bound_is_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let keyspace = cluster.codec("anydb")?;
    let mut cfg = PipelineCfg::new(EngineKind::Pg, Tso::ZERO);
    cfg.spill_max_bytes = 8;
    let mut pipeline = CdcPipeline::new(
      BurstSource {
        keyspace,
        rows: 1,
      },
      cluster.codec("anydb")?,
      cfg,
    );
    let result = pipeline.poll().await;
    assert!(matches!(result, Err(Error::Kv(KvError::Cdc(_)))));
    assert_eq!(pipeline.buffered_cnt(), 0);
    assert_eq!(pipeline.buffered_bytes(), 0);
    assert_eq!(pipeline.resolved_ts(), Tso::ZERO);
    // Overflow aborts the pipeline so a retry cannot skip dropped rows.
    assert!(matches!(pipeline.poll().await, Err(Error::Aborted)));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
