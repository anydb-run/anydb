//! Exact per-range source subscriptions for disjoint control-plane keys.

use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{EngineKind, TimeoutBudget, Tso};
use anydb_cdc::{CdcPipeline, PipelineCfg};
use anydb_kv::{CdcPollReq, CdcPollResp, CdcSource, KeyspaceCodec, KvError, TxnCfg};
use anydb_kv_mock::{MockCluster, begin_mock};
use anydb_tuple::encode_i64;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

type FrameLog = Rc<RefCell<Vec<(Vec<u8>, Vec<u8>, Vec<Vec<u8>>)>>>;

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

/// Records every observed interval and the source rows delivered for it.
#[derive(Clone)]
struct ProbeSource {
  inner: MockCluster,
  log: FrameLog,
}

impl CdcSource for ProbeSource {
  async fn poll_commit(&self, req: CdcPollReq) -> Result<CdcPollResp, KvError> {
    let start = req.observed_start.clone();
    let end = req.observed_end.clone();
    let resp = self.inner.poll_commit(req).await?;
    let keys = resp.row_li.iter().map(|row| row.key.clone()).collect();
    self.log.borrow_mut().push((start, end, keys));
    Ok(resp)
  }

  async fn read_at(&self, key: Vec<u8>, ts: u64) -> Result<Option<Vec<u8>>, KvError> {
    self.inner.read_at(key, ts).await
  }
}

#[test]
fn r9k13c_disjoint_ranges_subscribe_exact_source_bounds() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let low = row_key(1, b"low");
    let gap = row_key(2, b"gap");
    let high = row_key(3, b"high");

    let mut txn = begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    txn.put(&low, b"1")?;
    txn.put(&gap, b"2")?;
    txn.put(&high, b"3")?;
    txn.commit().await?;

    let log: FrameLog = Rc::new(RefCell::new(Vec::new()));
    let source = ProbeSource {
      inner: cluster.clone(),
      log: Rc::clone(&log),
    };
    let cfg = PipelineCfg::new(EngineKind::Pg, Tso::ZERO)
      .with_key_range(table_boundary(1), table_boundary(2))
      .with_key_range(table_boundary(3), table_boundary(4));
    let expected_li = [
      codec.mce_range(&table_boundary(1), &table_boundary(2)),
      codec.mce_range(&table_boundary(3), &table_boundary(4)),
    ];
    let mut pipeline = CdcPipeline::new(source, codec, cfg);
    let mut key_li = Vec::new();
    loop {
      let batch = pipeline.poll().await?;
      if batch.is_empty() {
        break;
      }
      key_li.extend(batch.change_li.into_iter().map(|change| change.key));
    }

    let frames = log.borrow();
    assert!(
      frames
        .iter()
        .all(|(start, end, _)| expected_li.iter().any(|pair| pair == &(start.clone(), end.clone()))),
      "a source subscription must match one exact target range: {frames:?}"
    );
    assert!(
      frames.iter().all(|(_, _, keys)| !keys.contains(&gap)),
      "the source must not deliver rows from the gap between target ranges"
    );
    assert!(key_li.contains(&low));
    assert!(key_li.contains(&high));
    assert!(!key_li.contains(&gap));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
