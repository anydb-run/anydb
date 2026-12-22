//! Big-transaction slice contract of the ordered CDC pipeline.

use std::error;

use anydb_base::{EngineKind, Tso};
use anydb_cdc::{CdcChangeBatch, CdcPipeline, Error, PipelineCfg, hlc_to_tso};
use anydb_kv_mock::spi::MockKvCluster;
use anydb_kv_spi::{CdcSource, KvStore, KvTxn};
use anydb_tuple::encode_i64;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn row_key(handle: &[u8]) -> Vec<u8> {
  let mut key = vec![b't'];
  key.extend_from_slice(&encode_i64(1024));
  key.extend_from_slice(b"_r");
  key.extend_from_slice(handle);
  key
}

/// Polls one slice and returns it with its slice completion verdict.
async fn poll_slice<S: CdcSource>(
  pipeline: &mut CdcPipeline<S>,
) -> Result<(CdcChangeBatch, bool), Error> {
  let batch = pipeline.poll().await?;
  let complete = batch.txn_complete();
  Ok((batch, complete))
}

#[test]
fn eight_change_transaction_streams_four_complete_ordered_slices() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = cluster.scoped_by_name("anydb")?;
    let mut txn = store.begin(None).await?;
    for idx in 0..8_u8 {
      txn.put(row_key(&[idx]), vec![b'v', idx])?;
    }
    let commit_ts = hlc_to_tso(txn.commit(None).await?.commit_ts)?;

    let mut cfg = PipelineCfg::new(EngineKind::Pg, Tso::ZERO);
    cfg.batch_max = 2;
    let mut pipeline = CdcPipeline::new(store.clone(), store.codec().clone(), cfg);

    let mut key_li = Vec::new();
    for idx in 0..4 {
      let (batch, complete) = poll_slice(&mut pipeline).await?;
      assert_eq!(batch.len(), 2, "slice {idx} must hold batch_max rows");
      assert_eq!(batch.change_li[0].commit_ts, commit_ts);
      assert_eq!(batch.change_li[1].commit_ts, commit_ts);
      if idx < 3 {
        assert_eq!(batch.resolved_ts, Tso::ZERO);
        assert!(!complete, "non-final slice must not look complete");
        assert_eq!(pipeline.resolved_ts(), Tso::ZERO);
      } else {
        assert!(batch.resolved_ts >= commit_ts);
        assert!(complete, "final slice must carry the commit watermark");
        assert!(pipeline.resolved_ts() >= commit_ts);
      }
      key_li.extend(batch.change_li.iter().map(|change| change.key.clone()));
    }
    let mut expected_li: Vec<Vec<u8>> = (0..8_u8).map(|idx| row_key(&[idx])).collect();
    expected_li.sort();
    assert_eq!(key_li, expected_li);
    assert!(pipeline.poll().await?.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
