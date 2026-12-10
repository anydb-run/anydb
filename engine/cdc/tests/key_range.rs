//! Key-range-scoped subscriptions filter out writes outside the observed range.

use std::error;

use anydb_base::{EngineKind, TimeoutBudget, Tso};
use anydb_cdc::{CdcPipeline, PipelineCfg};
use anydb_kv::{TxnCfg};
use anydb_kv_mock::{begin_mock, MockCluster};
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

#[test]
fn key_range_delivers_system_rows_and_drops_user_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let sys_key = row_key(1, b"meta");
    let user_key = row_key(1024, b"row");

    let mut txn = begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    txn.put(&sys_key, b"sys")?;
    txn.put(&user_key, b"user")?;
    txn.commit().await?;

    let cfg = PipelineCfg::new(EngineKind::Pg, Tso::ZERO)
      .with_key_range(table_boundary(1), table_boundary(2));
    let mut pipeline = CdcPipeline::new(cluster, codec, cfg);
    let batch = pipeline.poll().await?;
    assert!(batch.change_li.iter().any(|change| change.key == sys_key));
    assert!(!batch.change_li.iter().any(|change| change.key == user_key));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
