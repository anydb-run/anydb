//! Shared fixtures for the store integration tests.
use std::error;

use anydb_base::{ColId, DatabaseId, OrgId, RoleId, SchemaId, TableId, TierPolicy};
use anydb_catalog::{ColumnMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_type::SqlType;
use anydb_store::{SqlTxn, SqlTxnCfg};

/// Result type shared by every integration test.
pub type TestResult = Result<(), Box<dyn error::Error>>;

/// Two-column row table.
pub fn table_meta() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 4096,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "name", SqlType::Text),
    ],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

/// Starts a mock transaction against `cluster`.
pub async fn begin(
  cluster: &MockKvCluster,
  cfg: SqlTxnCfg,
) -> Result<SqlTxn<ScopedMemKvStore>, Box<dyn error::Error>> {
  let store = cluster.scoped_by_name("anydb")?;
  let cfg = cfg.with_keyspace_id(store.codec().id());
  let mut txn = SqlTxn::begin(store, cfg).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}
