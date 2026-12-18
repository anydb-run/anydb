//! Transaction deadline defaults and the replication budget override.

use std::error::Error as StdError;

use anydb_base::TimeoutBudget;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{SqlTxn, SqlTxnCfg};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn StdError>>;
type TxnResult = Result<SqlTxn<MockTiKvClient>, Box<dyn StdError>>;

async fn begin(cluster: &MockCluster, cfg: SqlTxnCfg) -> TxnResult {
  let codec = cluster.codec("anydb")?;
  Ok(SqlTxn::begin(MockTiKvClient::new(cluster.clone(), codec), cfg).await?)
}

#[test]
fn replication_budget_overrides_the_default_deadline() {
  // The default must stay bounded for callers that never resolve a session
  // policy, while an inbound apply, which spans a whole source transaction,
  // gets an empty budget from its replication path.
  let default = SqlTxnCfg::new();
  assert!(default.budget.effective_deadline().is_some());
  let repl = SqlTxnCfg::new().with_budget(TimeoutBudget::empty());
  assert!(repl.budget.effective_deadline().is_none());
}

#[test]
fn replication_entrances_build_an_unbounded_transaction() -> TestResult {
  // The four inbound-apply entrances build their configuration independently:
  // `db/pg/engine/src/repl.rs` twice (optimistic), `repl_sub/sink.rs` once (with
  // a transaction source) and `db/mariadb/server/src/engine/mod.rs` once (plain).
  // Reproducing those exact constructions keeps a fallback to the default
  // 300-second deadline visible as a test failure, whether it comes from
  // `TimeoutBudget::empty()` changing meaning or from the store injecting a
  // deadline for an empty budget.
  let cfg_li = [
    SqlTxnCfg::new()
      .optimistic()
      .with_budget(TimeoutBudget::empty()),
    SqlTxnCfg::new()
      .with_txn_source(7)
      .with_budget(TimeoutBudget::empty()),
    SqlTxnCfg::new().with_budget(TimeoutBudget::empty()),
  ];
  for cfg in &cfg_li {
    assert!(
      cfg.budget.effective_deadline().is_none(),
      "an apply entrance must not inherit the default transaction deadline"
    );
  }
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    for cfg in cfg_li {
      let mut txn = begin(&cluster, cfg).await?;
      assert!(
        txn.budget().effective_deadline().is_none(),
        "a started apply transaction must stay unbounded"
      );
      txn.rollback().await?;
    }
    Ok::<(), Box<dyn StdError>>(())
  })?;
  Ok(())
}
