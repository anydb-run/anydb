//! Chunked virtual-dictionary scans stay bounded and complete.

use std::rc::Rc;

use anydb_base::{
  ColId, DatabaseId, PrivFlag, RoleId, SchemaId, SqlType, TableId, TenantId, TierPolicy,
};
use anydb_catalog::{ColumnMeta, DatabaseMeta, ReplicaIdentity, TableMeta};
use anydb_mariadb_sysview::{
  DictCatalog, DictDatabase, DictProgram, DictProgramKind, DictScanSession, DictSnapshot, relation,
};

/// Builds one minimal table with `column_cnt` public integer columns.
fn table(table_id: u64, column_cnt: u64) -> TableMeta {
  let column_li = (0..column_cnt)
    .map(|offset| {
      ColumnMeta::new(
        ColId::new(u32::try_from(offset + 1).expect("column id")),
        "c",
        SqlType::Int8,
      )
    })
    .collect();
  TableMeta {
    tenant_id: TenantId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(table_id),
    name: format!("t{table_id}").into(),
    pg_oid: 10_000 + u32::try_from(table_id).expect("oid"),
    phys_table_id: i64::try_from(table_id).expect("phys"),
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    relallfrozen: 0,
    table_version: table_id,
    identity_col: None,
    column_li,
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

/// Builds one database descriptor.
fn database() -> DatabaseMeta {
  DatabaseMeta {
    db_id: DatabaseId::new(1),
    name: "appdb".into(),
    collate: "utf8mb4_general_ci".into(),
    owner_role_id: RoleId::new(1),
    ..DatabaseMeta::default()
  }
}

/// Builds one administrative session over the sample database.
fn session() -> DictScanSession {
  DictScanSession {
    tenant_id: TenantId::new(1),
    db_id: DatabaseId::new(1),
    db_name: String::from("appdb"),
    user: String::from("alice"),
    host: String::from("127.0.0.1"),
    role_id: RoleId::new(7),
    priv_flag: PrivFlag::NONE,
    is_admin: true,
    connection_id: 1,
    var_li: Vec::new(),
  }
}

#[test]
fn columns_scan_renders_one_table_per_chunk() {
  let table_li: Vec<TableMeta> = (1..=5).map(|id| table(id, 2)).collect();
  let database = database();
  let db_li = [DictDatabase::new(TenantId::new(1), &database)];
  let full = DictCatalog::new(&db_li, &table_li, &[], &[], &[], &[])
    .row_li("information_schema", "columns", &session().as_dict())
    .expect("full render");
  let snapshot = Rc::new(DictSnapshot::new(
    vec![(TenantId::new(1), database)],
    table_li,
    Vec::new(),
    Vec::new(),
    Vec::new(),
    Vec::new(),
  ));
  let view = relation("information_schema", "columns").expect("columns view");
  let mut cursor = snapshot.cursor(session(), view.view_id).expect("cursor");
  let mut total = 0_usize;
  let mut table_chunk_li = Vec::new();
  while let Some(row_li) = cursor.next_chunk().expect("chunk") {
    total += row_li.len();
    table_chunk_li.push(row_li.len());
  }
  assert_eq!(total, full.len());
  // One static relation-prefix chunk followed by one chunk per table.
  assert_eq!(table_chunk_li.len(), 6);
  assert!(table_chunk_li[1..].iter().all(|cnt| *cnt == 2));
}

#[test]
fn routines_scan_batches_stored_programs() {
  let program_li: Vec<DictProgram> = (0..40)
    .map(|index| DictProgram {
      tenant: 1,
      kind: DictProgramKind::Procedure,
      db: String::from("appdb"),
      name: format!("p{index}"),
      raw: format!("CREATE PROCEDURE p{index}() BEGIN SELECT {index}; END"),
      table: String::new(),
      definer: String::from("alice@%"),
      created_ms: 0,
    })
    .collect();
  let snapshot = Rc::new(DictSnapshot::new(
    Vec::new(),
    Vec::new(),
    Vec::new(),
    Vec::new(),
    Vec::new(),
    program_li,
  ));
  let view = relation("information_schema", "routines").expect("routines view");
  let mut cursor = snapshot.cursor(session(), view.view_id).expect("cursor");
  let mut chunk_li = Vec::new();
  while let Some(row_li) = cursor.next_chunk().expect("chunk") {
    chunk_li.push(row_li.len());
  }
  assert_eq!(chunk_li, vec![16, 16, 8]);
}
