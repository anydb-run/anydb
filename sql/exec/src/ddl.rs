//! Dialect transaction policy applied around DDL statements.

use anydb_kv_spi::KvStore;
use anydb_sql_dialect::{SqlDialect, TxnDdlMode};
use anydb_store::{SqlTxn, TxnDdlPolicy};

use crate::error::Result;

/// Maps the dialect DDL policy onto the protocol-neutral store policy.
pub const fn txn_ddl_policy<D: SqlDialect>() -> TxnDdlPolicy {
  match D::TXN_DDL_MODE {
    TxnDdlMode::Transactional => TxnDdlPolicy::Transactional,
    TxnDdlMode::ImplicitCommitBeforeAfter => TxnDdlPolicy::ImplicitCommitBeforeAfter,
  }
}

/// Whether DDL in this dialect commits the active transaction implicitly.
pub const fn ddl_implicit_commit<D: SqlDialect>() -> bool {
  txn_ddl_policy::<D>().implicit_commit()
}

/// Applies the pre-DDL half of the dialect transaction policy.
pub async fn ddl_pre_commit<D: SqlDialect>(txn: &mut SqlTxn<impl KvStore>) -> Result<()> {
  txn.ddl_pre_commit(txn_ddl_policy::<D>()).await?;
  Ok(())
}

/// Applies the post-DDL half of the dialect transaction policy.
pub async fn ddl_post_commit<D: SqlDialect>(txn: &mut SqlTxn<impl KvStore>) -> Result<()> {
  txn.ddl_post_commit(txn_ddl_policy::<D>()).await?;
  Ok(())
}
