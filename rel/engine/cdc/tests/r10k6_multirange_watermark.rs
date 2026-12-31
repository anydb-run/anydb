//! Multi-range watermark ordering and keyspace isolation over `CdcSource`.

use std::{cell::Cell, error, rc::Rc};

use anydb_base::Tso;
use anydb_catalog::{table_boundary, table_prefix_with};
use anydb_cdc::{CdcPipeline, PipelineCfg};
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

/// Source delivering out-of-order commits across multiple ranges across polls.
#[derive(Clone)]
struct StaggerSource {
  keyspace: KeyspaceCodec,
  call_cnt: Rc<Cell<u32>>,
}

impl CdcSource for StaggerSource {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    _limit: usize,
    _deadline: Option<DeadlineMs>,
  ) -> Result<CdcPage, KvErr> {
    let call = self.call_cnt.get();
    self.call_cnt.set(call + 1);
    let event_li = match call {
      0 => vec![
        CdcEvent {
          start_ts: HlcTs::new(200, 0),
          commit_ts: HlcTs::new(200, 0),
          seq: 1,
          txn_source: 0,
          op: CdcOp::Put,
          key: self.keyspace.pack_key(&row_key(1, b"e1")),
          val: Some(b"v1".to_vec()),
        },
        CdcEvent {
          start_ts: HlcTs::new(160, 0),
          commit_ts: HlcTs::new(160, 0),
          seq: 1,
          txn_source: 0,
          op: CdcOp::Put,
          key: self.keyspace.pack_key(&row_key(3, b"e2")),
          val: Some(b"v2".to_vec()),
        },
      ],
      _ => Vec::new(),
    };
    let next_cursor = event_li.iter().map(CdcEvent::cursor).max().unwrap_or(after);
    Ok(CdcPage {
      event_li,
      next_cursor,
      has_more: false,
    })
  }
}

#[test]
fn multi_range_pipeline_reorders_by_commit_ts() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
    let mut cfg = PipelineCfg::new(EngineId::PG, Tso::ZERO)
      .with_key_range(table_boundary(1), table_boundary(2))
      .with_key_range(table_boundary(3), table_boundary(4));
    cfg.old_value = false;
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
  }))?;
  Ok(())
}
