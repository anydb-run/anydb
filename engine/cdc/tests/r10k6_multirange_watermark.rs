//! Multi-range watermark ordering and keyspace isolation over `CdcSource`.

use std::{
  cell::Cell,
  error,
  rc::Rc,
  time::Instant,
};

use anydb_base::{EngineKind, KeyspaceCodec, KeyspaceId, Tso};
use anydb_cdc::{CdcPipeline, PipelineCfg};
use anydb_kv_spi::{CdcEvent, CdcOp, CdcSource, KvErr};
use anydb_tuple::encode_i64;
use hio::MockRuntime;
use hlc_clock::HlcTs;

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

/// Source delivering out-of-order commits across multiple ranges across polls.
#[derive(Clone)]
struct StaggerSource {
  keyspace: KeyspaceCodec,
  call_cnt: Rc<Cell<u32>>,
}

impl CdcSource for StaggerSource {
  async fn poll_cdc(
    &self,
    _after_ts: HlcTs,
    _limit: usize,
    _deadline: Option<Instant>,
  ) -> Result<Vec<CdcEvent>, KvErr> {
    let call = self.call_cnt.get();
    self.call_cnt.set(call + 1);
    let events = match call {
      0 => vec![
        CdcEvent {
          commit_ts: HlcTs::new(200, 0),
          op: CdcOp::Put,
          key: self.keyspace.pack_key(&row_key(1, b"e1")),
          val: Some(b"v1".to_vec()),
        },
        CdcEvent {
          commit_ts: HlcTs::new(160, 0),
          op: CdcOp::Put,
          key: self.keyspace.pack_key(&row_key(3, b"e2")),
          val: Some(b"v2".to_vec()),
        },
      ],
      _ => Vec::new(),
    };
    Ok(events)
  }
}

#[test]
fn multi_range_pipeline_reorders_by_commit_ts() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
    let cfg = PipelineCfg::new(EngineKind::Pg, Tso::ZERO)
      .with_key_range(table_boundary(1), table_boundary(2))
      .with_key_range(table_boundary(3), table_boundary(4));
    let mut pipeline = CdcPipeline::new(
      StaggerSource {
        keyspace: keyspace.clone(),
        call_cnt: Rc::new(Cell::new(0)),
      },
      keyspace,
      cfg,
    );

    let batch = pipeline.poll().await?;
    let commits: Vec<u64> = batch
      .change_li
      .iter()
      .map(|change| change.commit_ts.get())
      .collect();
    assert_eq!(
      commits,
      vec![Tso::compose(160, 0)?.get(), Tso::compose(200, 0)?.get()]
    );
    assert_eq!(batch.resolved_ts, Tso::compose(200, 0)?);
    assert_eq!(pipeline.resolved_ts(), Tso::compose(200, 0)?);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
