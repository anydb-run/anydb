//! Dense fast path and sparse fallback of the table column/index lookups.

use anydb_base::{
  ColId, DatabaseId, IndexId, OrgId, RoleId, SchemaId, SqlType, TableId, TierPolicy,
};
use anydb_catalog::{ColumnMeta, IndexMeta, ReplicaIdentity, TableMeta};

fn meta(col_id_li: &[u32], index_id_li: &[u64]) -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "orders".into(),
    pg_oid: 16_384,
    phys_table_id: 2048,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: col_id_li
      .iter()
      .map(|col_id| ColumnMeta::new(ColId::new(*col_id), "c", SqlType::Int8))
      .collect(),
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: index_id_li
      .iter()
      .map(|index_id| IndexMeta::new(IndexId::new(*index_id), "i", 20_000, Vec::new()))
      .collect(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

#[test]
fn dense_identifiers_hit_the_index_fast_path() {
  let table = meta(&[1, 2, 3], &[1, 2]);
  for raw in 1..=3 {
    assert_eq!(
      table.column(ColId::new(raw)).expect("column").col_id,
      ColId::new(raw)
    );
  }
  for raw in 1..=2 {
    assert_eq!(
      table.index(IndexId::new(raw)).expect("index").index_id,
      IndexId::new(raw)
    );
  }
  assert!(table.column(ColId::new(4)).is_none());
  assert!(table.index(IndexId::new(3)).is_none());
}

#[test]
fn sparse_identifiers_fall_back_to_binary_search() {
  let table = meta(&[1, 3, 5], &[2, 5, 9]);
  assert_eq!(
    table.column(ColId::new(1)).expect("first").col_id,
    ColId::new(1)
  );
  assert_eq!(
    table.column(ColId::new(3)).expect("middle").col_id,
    ColId::new(3)
  );
  assert_eq!(
    table.column(ColId::new(5)).expect("last").col_id,
    ColId::new(5)
  );
  assert!(table.column(ColId::new(2)).is_none());
  assert!(table.column(ColId::new(0)).is_none());

  assert_eq!(
    table.index(IndexId::new(2)).expect("first").index_id,
    IndexId::new(2)
  );
  assert_eq!(
    table.index(IndexId::new(5)).expect("middle").index_id,
    IndexId::new(5)
  );
  assert_eq!(
    table.index(IndexId::new(9)).expect("last").index_id,
    IndexId::new(9)
  );
  assert!(table.index(IndexId::new(3)).is_none());
  assert!(table.index(IndexId::new(0)).is_none());
}
