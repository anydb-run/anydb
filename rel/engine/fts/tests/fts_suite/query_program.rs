//! Malformed postfix query programs are rejected as syntax errors.

use anydb_base::{SQLSTATE_SYNTAX_ERROR, TimeoutBudget};
use anydb_fts::{error::Error, gin::query::EvalOp, store::KvGinStore};
use anydb_mock_kv::spi::MockKvCluster;
use hio::MockRuntime;

use crate::support::{TestError, begin, gin};

type TestResult = Result<(), TestError>;

#[test]
fn underflow_program_is_a_syntax_error() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster).await?;
    let mut store = KvGinStore::new(&mut txn);
    let error = gin(1)?
      .eval_program(&mut store, &[EvalOp::Not], TimeoutBudget::empty())
      .await
      .expect_err("a program that pops an empty stack must fail");
    assert!(matches!(error, Error::InvalidQuery));
    assert_eq!(error.sqlstate(), SQLSTATE_SYNTAX_ERROR);
    Ok(())
  }))
}

#[test]
fn unbalanced_suffix_is_a_syntax_error() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster).await?;
    let mut store = KvGinStore::new(&mut txn);
    let error = gin(1)?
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
  }))
}

#[test]
fn zero_arity_set_operators_are_syntax_errors() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    for op in [EvalOp::Intersect(0), EvalOp::Union(0)] {
      let mut txn = begin(&cluster).await?;
      let mut store = KvGinStore::new(&mut txn);
      let error = gin(1)?
        .eval_program(&mut store, &[op], TimeoutBudget::empty())
        .await
        .expect_err("a zero-arity set operator has no result");
      assert!(matches!(error, Error::InvalidQuery));
    }
    Ok(())
  }))
}
