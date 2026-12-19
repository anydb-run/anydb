//! Multi-range watermark ordering under staggered and slow range polls.

use std::{
  cell::{Cell, RefCell},
  error,
  future::pending,
  rc::Rc,
};

use anydb_base::{EngineKind, Tso};
use anydb_cdc::{CdcPipeline, PipelineCfg};
use anydb_kv::{CdcPollReq, CdcPollResp, CdcSource, KeyspaceCodec, KvError};
use anydb_kv_mock::MockCluster;
use anydb_kv_proto::cdcpb;
use anydb_tuple::encode_i64;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn row_key(table: i64, handle: &[u8]) -> Vec<u8> {
  let mut key = vec![b't'];
  key.extend_from_slice(&encode_i64(table));
  key.extend_from_slice(b"_r");
  key.extend_from_slice(handle);
  key
}

fn table_boundary(table: i64) -> Vec<u8> {
  let mut key = vec![b't'];
  key.extend_from_slice(&encode_i64(table));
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

/// Two-range source whose second range lags one round behind the first.
#[derive(Clone)]
struct StaggerSource {
  keyspace: KeyspaceCodec,
  low_bounds: (Vec<u8>, Vec<u8>),
  high_bounds: (Vec<u8>, Vec<u8>),
  call_cnt: Rc<RefCell<[u32; 2]>>,
}

impl StaggerSource {
  fn new(keyspace: KeyspaceCodec) -> Self {
    let low_bounds = keyspace.mce_range(&table_boundary(1), &table_boundary(2));
    let high_bounds = keyspace.mce_range(&table_boundary(3), &table_boundary(4));
    Self {
      keyspace,
      low_bounds,
      high_bounds,
      call_cnt: Rc::new(RefCell::new([0; 2])),
    }
  }

  fn range_idx(&self, req: &CdcPollReq) -> Result<usize, KvError> {
    if (req.observed_start.as_slice(), req.observed_end.as_slice())
      == (self.low_bounds.0.as_slice(), self.low_bounds.1.as_slice())
    {
      Ok(0)
    } else if (req.observed_start.as_slice(), req.observed_end.as_slice())
      == (self.high_bounds.0.as_slice(), self.high_bounds.1.as_slice())
    {
      Ok(1)
    } else {
      Err(KvError::Cdc("unexpected range bounds"))
    }
  }
}

impl CdcSource for StaggerSource {
  async fn poll_commit(&self, req: CdcPollReq) -> Result<CdcPollResp, KvError> {
    let idx = self.range_idx(&req)?;
    let call = {
      let mut call_cnt = self.call_cnt.borrow_mut();
      let call = call_cnt[idx];
      call_cnt[idx] += 1;
      call
    };
    let resp = match (idx, call) {
      (0, 0) => CdcPollResp {
        row_li: vec![put_row(&self.keyspace, &row_key(1, b"e1"), 200)],
        resolved_ts: 200,
        ..CdcPollResp::default()
      },
      (0, _) => CdcPollResp {
        resolved_ts: 200,
        ..CdcPollResp::default()
      },
      (1, 0) => CdcPollResp {
        resolved_ts: 150,
        ..CdcPollResp::default()
      },
      (1, 1) => CdcPollResp {
        row_li: vec![put_row(&self.keyspace, &row_key(3, b"e2"), 160)],
        resolved_ts: 220,
        ..CdcPollResp::default()
      },
      _ => CdcPollResp {
        resolved_ts: 220,
        ..CdcPollResp::default()
      },
    };
    Ok(resp)
  }

  async fn read_at(&self, _key: Vec<u8>, _ts: u64) -> Result<Option<Vec<u8>>, KvError> {
    Ok(None)
  }
}

#[test]
fn stagger_range_holds_ahead_event_until_min_watermark() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let keyspace = cluster.codec("anydb")?;
    let cfg = PipelineCfg::new(EngineKind::Pg, Tso::ZERO)
      .with_key_range(table_boundary(1), table_boundary(2))
      .with_key_range(table_boundary(3), table_boundary(4));
    let mut pipeline = CdcPipeline::new(
      StaggerSource::new(keyspace.clone()),
      keyspace.clone(),
      cfg,
    );

    // The first range already resolved 200, but the second only resolved 150.
    // E1(200) must stay buffered and the watermark must not pass 150.
    let first = pipeline.poll().await?;
    assert!(first.is_empty());
    assert!(first.resolved_ts <= Tso::new(150));
    assert!(pipeline.resolved_ts() <= Tso::new(150));

    // The second range now fills [150, 220) with E2(160). Both events must be
    // released in commit order without a ResolvedTsRegressed error.
    let second = pipeline.poll().await?;
    let commits: Vec<u64> = second
      .change_li
      .iter()
      .map(|change| change.commit_ts.get())
      .collect();
    assert_eq!(commits, vec![160, 200]);
    assert_eq!(second.resolved_ts, Tso::new(200));
    assert_eq!(pipeline.resolved_ts(), Tso::new(200));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

/// One range resolves immediately on every call while the other stays pending
/// until three fast events have been staged.
#[derive(Clone)]
struct SlowRangeSource {
  keyspace: KeyspaceCodec,
  fast_bounds: (Vec<u8>, Vec<u8>),
  slow_bounds: (Vec<u8>, Vec<u8>),
  fast_call: Rc<Cell<u32>>,
  slow_call: Rc<Cell<u32>>,
}

impl SlowRangeSource {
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

impl CdcSource for SlowRangeSource {
  async fn poll_commit(&self, req: CdcPollReq) -> Result<CdcPollResp, KvError> {
    if self.is_fast(&req)? {
      let call = self.fast_call.get();
      self.fast_call.set(call + 1);
      if call < 3 {
        let commit_ts = u64::from(call + 1) * 10;
        let key = row_key(3, format!("f{call}").as_bytes());
        return Ok(CdcPollResp {
          row_li: vec![put_row(&self.keyspace, &key, commit_ts)],
          resolved_ts: commit_ts,
          ..CdcPollResp::default()
        });
      }
      return Ok(CdcPollResp {
        resolved_ts: 30,
        ..CdcPollResp::default()
      });
    }
    let call = self.slow_call.get();
    self.slow_call.set(call + 1);
    if self.fast_call.get() < 3 {
      pending::<()>().await;
    }
    Ok(CdcPollResp {
      resolved_ts: 50,
      ..CdcPollResp::default()
    })
  }

  async fn read_at(&self, _key: Vec<u8>, _ts: u64) -> Result<Option<Vec<u8>>, KvError> {
    Ok(None)
  }
}

#[test]
fn slow_range_does_not_block_ready_range_staging() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let keyspace = cluster.codec("anydb")?;
    let source = SlowRangeSource::new(keyspace.clone());
    let fast_call = Rc::clone(&source.fast_call);
    let slow_call = Rc::clone(&source.slow_call);
    let cfg = PipelineCfg::new(EngineKind::Pg, Tso::ZERO)
      .with_key_range(table_boundary(1), table_boundary(2))
      .with_key_range(table_boundary(3), table_boundary(4));
    let mut pipeline = CdcPipeline::new(source, keyspace.clone(), cfg);

    // The slow range is pending, yet each poll returns promptly and stages the
    // fast range's event without releasing it above the minimum watermark.
    for _ in 0..3 {
      let batch = pipeline.poll().await?;
      assert!(batch.is_empty());
      assert_eq!(batch.resolved_ts, Tso::ZERO);
      assert_eq!(pipeline.resolved_ts(), Tso::ZERO);
    }
    assert_eq!(fast_call.get(), 3);
    assert_eq!(slow_call.get(), 3);

    // Once the slow range resolves 50, the fast range still bounds the
    // watermark at 30 and all staged events are released in order.
    let batch = pipeline.poll().await?;
    let commits: Vec<u64> = batch
      .change_li
      .iter()
      .map(|change| change.commit_ts.get())
      .collect();
    assert_eq!(commits, vec![10, 20, 30]);
    assert_eq!(batch.resolved_ts, Tso::new(30));
    assert_eq!(pipeline.resolved_ts(), Tso::new(30));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
