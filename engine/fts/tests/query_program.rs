//! Malformed postfix query programs are rejected as syntax errors.

use std::error::Error as StdError;

use anydb_base::{IndexId, SQLSTATE_SYNTAX_ERROR, TimeoutBudget};
use anydb_fts::{
  Error,
  gin::{EvalOp, GinConfig, ShardedGin, TiKvGinStore},
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{SqlTxn, SqlTxnCfg};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn StdError>>;

async fn begin(cluster: &MockCluster) -> Result<SqlTxn<MockTiKvClient>, Box<dyn StdError>> {
  let codec = cluster.codec("anydb")?;
  let backend = MockTiKvClient::new(cluster.clone(), codec);
  Ok(SqlTxn::begin(backend, SqlTxnCfg::new()).await?)
}

fn gin() -> anydb_fts::Result<ShardedGin> {
  ShardedGin::new(GinConfig::new(1024, IndexId::new(1), None))
}

#[test]
fn underflow_program_is_a_syntax_error() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster).await?;
    let mut store = TiKvGinStore::new(&mut txn);
    let error = gin()?
      .eval_program(&mut store, &[EvalOp::Not], TimeoutBudget::empty())
      .await
      .expect_err("a program that pops an empty stack must fail");
    assert!(matches!(error, Error::InvalidQuery));
    assert_eq!(error.sqlstate(), SQLSTATE_SYNTAX_ERROR);
    Ok(())
  })
}

#[test]
fn unbalanced_suffix_is_a_syntax_error() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster).await?;
    let mut store = TiKvGinStore::new(&mut txn);
    let error = gin()?
      .eval_program(
        &mut store,
        &[EvalOp::Empty, EvalOp::Empty],
        TimeoutBudget::empty(),
      )
      .await
      .expect_err("a leftover operand must fail");
    assert!(matches!(error, Error::InvalidQuery));
    assert_eq!(error.sqlstate(), SQLSTATE_SYNTAX_ERROR);
    Ok(())
  })
}

#[test]
fn zero_arity_set_operators_are_syntax_errors() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    for op in [EvalOp::Intersect(0), EvalOp::Union(0)] {
      let mut txn = begin(&cluster).await?;
      let mut store = TiKvGinStore::new(&mut txn);
      let error = gin()?
        .eval_program(&mut store, &[op], TimeoutBudget::empty())
        .await
        .expect_err("a zero-arity set operator has no result");
      assert!(matches!(error, Error::InvalidQuery));
    }
    Ok(())
  })
}
