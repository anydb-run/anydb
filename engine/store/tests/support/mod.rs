//! Shared fixtures for the store integration tests.
#![allow(dead_code)]
use std::error;

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, ScopeId, SqlType, TableId, TierPolicy,
};
use anydb_catalog::{ColumnMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_kv::KvClient;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{SqlTxn, SqlTxnCfg};

/// Result type shared by every integration test.
pub type TestResult = Result<(), Box<dyn error::Error>>;

/// Two-column row table, optionally scoped.
pub fn table_meta(scope: Option<u64>) -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 1024,
    scope_id: scope.map(ScopeId::new),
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

/// One row with id `1` and name `alpha`.
pub fn row_a() -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(1)),
    (ColId::new(2), OwnedDatum::Text("alpha".into())),
  ]
}

/// Starts a mock transaction against `cluster`.
pub async fn begin(
  cluster: &MockCluster,
  cfg: SqlTxnCfg,
) -> Result<SqlTxn<MockTiKvClient>, Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  let mut txn = SqlTxn::begin(MockTiKvClient::new(cluster.clone(), codec), cfg).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}

/// Drives the paged epoch reclamation entry until one table or scope is
/// exhausted.
pub async fn gc_ssi_epoch_all<B: KvClient>(
  txn: &SqlTxn<B>,
  phys_table_id: i64,
  scope_id: Option<ScopeId>,
  safe_watermark_ts: Option<u64>,
) -> Result<usize, Box<dyn error::Error>> {
  let mut deleted = 0_usize;
  let mut cursor = Vec::new();
  loop {
    let (page_deleted, next) = txn
      .gc_ssi_epoch_page(phys_table_id, scope_id, safe_watermark_ts, &cursor)
      .await?;
    deleted += page_deleted;
    let Some(next) = next else {
      break;
    };
    cursor = next;
  }
  Ok(deleted)
}
