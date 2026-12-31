//! ST1_15: committed catalog physical identities stay explainable for backup roots.

use std::error;

use anydb_base::{
  ColId, DatabaseId, OrgId, RoleId, SchemaId, TableId, TierPolicy, TimeoutBudget, TimeoutCeiling,
};
use anydb_catalog::{Catalog, ColumnMeta, DatabaseMeta, MetaObject, ReplicaIdentity, TableMeta};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_spi_type::SqlType;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn table_meta(
  org: OrgId,
  db: DatabaseId,
  schema: SchemaId,
  tid: u64,
  phys: i64,
  oid: u32,
) -> TableMeta {
  TableMeta {
    org_id: org,
    db_id: db,
    schema_id: schema,
    table_id: TableId::new(tid),
    name: if tid == 10 { "t_10" } else { "t_11" }.into(),
    pg_oid: oid,
    phys_table_id: phys,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: tid,
    identity_col: Some(ColId::new(1)),
    column_li: vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

#[test]
fn st1_15_catalog_backup_scan_preserves_non_contiguous_physical_ids() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let client = cluster.scoped_by_name("anydb")?;
    let catalog = Catalog::new(client)?;
    let org = OrgId::new(7);
    let db = DatabaseId::new(9);
    let schema = SchemaId::new(3);
    let db_meta = DatabaseMeta {
      pg_oid: 20_000,
      db_id: db,
      owner_role_id: RoleId::new(1),
      name: "st1_15_db".into(),
      datlocale: "C".into(),
      datlocprovider: 'c',
      encoding: 6,
      collate: "C".into(),
      ctype: "C".into(),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
      is_template: false,
      allow_connections: true,
      phys_extent_li: Vec::new(),
      phys_alloc_cursor: 0,
    };
    catalog
      .register_database(org, &db_meta, None, TimeoutBudget::empty())
      .await?;
    catalog
      .register_schema(
        &MetaObject {
          org_id: org,
          db_id: db,
          schema_id: schema,
          object_id: 3,
          name: "public".into(),
          pg_oid: 0,
          version: 1,
          payload: Vec::new(),
        },
        TimeoutBudget::empty(),
      )
      .await?;
    for (tid, phys, oid) in [(10_u64, 5_005_i64, 20_001_u32), (11, 5_001, 20_003)] {
      catalog
        .register_table(
          &table_meta(org, db, schema, tid, phys, oid),
          42,
          TimeoutBudget::empty(),
        )
        .await?;
    }
    let scan = catalog.backup_catalog_scan(TimeoutBudget::empty()).await?;
    assert_eq!(scan.preserved_phys_id_li, vec![5_001, 5_005]);
    assert_eq!(scan.max_phys_table_id, 5_005);
    assert_eq!(scan.max_pg_oid, 20_003);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
