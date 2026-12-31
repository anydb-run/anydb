//! Zero-scan O(1) name lookup coverage over `SYS_META_NAME`.

use std::error;

use anydb_base::{
  ColId, DatabaseId, OrgId, RoleId, SchemaId, TableId, TierPolicy, TimeoutBudget, TimeoutCeiling,
};
use anydb_catalog::{
  Catalog, CatalogNameKind, ColumnMeta, DatabaseMeta, FIRST_USER_OID, FIRST_USER_PHYS_TABLE_ID,
  MetaKind, MetaObject, MetaObjectKey, ReplicaIdentity, TableExtList, TableKey, TableMeta,
  table_scoped_name,
};
use anydb_spi_type::SqlType;
use hio::MockRuntime;

use super::support::TestCluster;

type TestResult = Result<(), Box<dyn error::Error>>;

fn db_meta(db_id: DatabaseId) -> DatabaseMeta {
  DatabaseMeta {
    pg_oid: FIRST_USER_OID,
    db_id,
    owner_role_id: RoleId::new(1),
    name: "app".into(),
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
  }
}

fn schema_obj(org_id: OrgId, db_id: DatabaseId, schema_id: SchemaId, name: &str) -> MetaObject {
  MetaObject {
    org_id,
    db_id,
    schema_id,
    object_id: schema_id.get(),
    pg_oid: 0,
    version: 1,
    name: name.into(),
    payload: Vec::new(),
  }
}

fn table_meta(
  org_id: OrgId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  table_id: TableId,
  name: &str,
) -> TableMeta {
  TableMeta {
    org_id,
    db_id,
    schema_id,
    table_id,
    name: name.into(),
    pg_oid: FIRST_USER_OID + u32::try_from(table_id.get()).unwrap_or(0),
    phys_table_id: FIRST_USER_PHYS_TABLE_ID + i64::try_from(table_id.get()).unwrap_or(0),
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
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
fn point_name_lookups_execute_without_scans() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let catalog = Catalog::new(cluster.store()?)?;
    let budget = TimeoutBudget::empty();
    let org_id = OrgId::new(1);
    let db_id = DatabaseId::new(2);
    let s1 = SchemaId::new(1);
    let s2 = SchemaId::new(2);
    let t1 = TableId::new(100);

    catalog
      .register_database(org_id, &db_meta(db_id), None, budget)
      .await?;
    catalog
      .register_schema(&schema_obj(org_id, db_id, s1, "public"), budget)
      .await?;
    catalog
      .register_schema(&schema_obj(org_id, db_id, s2, "analytics"), budget)
      .await?;

    cluster.reset_counts();
    assert!(
      catalog
        .schema_exists_by_name(org_id, db_id, "public", budget)
        .await?
    );
    assert!(
      !catalog
        .schema_exists_by_name(org_id, db_id, "missing_schema", budget)
        .await?
    );
    assert_eq!(
      cluster.scan_call_cnt(),
      0,
      "schema existence check must not scan"
    );

    let mut tbl = table_meta(org_id, db_id, s1, t1, "Orders");
    catalog
      .register_table_with_ext(&tbl, 1, &TableExtList::default(), budget)
      .await?;

    cluster.reset_counts();
    assert!(
      catalog
        .table_exists_by_name(org_id, db_id, s1, "Orders", budget)
        .await?
    );
    assert_eq!(
      catalog
        .get_table_by_name(org_id, db_id, s1, "Orders", budget)
        .await?
        .map(|(meta, _)| meta.table_id),
      Some(t1)
    );
    assert!(
      !catalog
        .table_exists_by_name(org_id, db_id, s1, "orders", budget)
        .await?,
      "quoted names differing only in case must stay distinct"
    );
    let lower = table_meta(org_id, db_id, s1, TableId::new(101), "orders");
    catalog
      .register_table_with_ext(&lower, 1, &TableExtList::default(), budget)
      .await?;
    assert!(
      catalog
        .table_exists_by_name(org_id, db_id, s1, "orders", budget)
        .await?
    );
    assert_eq!(
      catalog
        .get_table_by_name(org_id, db_id, s1, "orders", budget)
        .await?
        .map(|(meta, _)| meta.table_id),
      Some(TableId::new(101))
    );
    assert!(
      !catalog
        .table_exists_by_name(org_id, db_id, s1, "other_tbl", budget)
        .await?
    );
    assert_eq!(
      cluster.scan_call_cnt(),
      0,
      "table name lookups must not scan"
    );

    // Moving table across schemas updates `SYS_META_NAME` to the new schema.
    tbl.schema_id = s2;
    tbl.name = "Orders_V2".into();
    catalog
      .move_table_with_ext(s1, &tbl, 2, &TableExtList::default(), budget)
      .await?;

    cluster.reset_counts();
    assert!(
      !catalog
        .table_exists_by_name(org_id, db_id, s1, "Orders", budget)
        .await?
    );
    assert!(
      catalog
        .table_exists_by_name(org_id, db_id, s2, "Orders_V2", budget)
        .await?
    );
    assert_eq!(cluster.scan_call_cnt(), 0);

    // Object-level direct & explicitly named entries avoid scans too.
    let view = MetaObject {
      org_id,
      db_id,
      schema_id: s1,
      object_id: 200,
      pg_oid: 20_200,
      version: 1,
      name: "V_Summary".into(),
      payload: Vec::new(),
    };
    catalog.put_view(&view, budget).await?;

    let ext = MetaObject {
      org_id,
      db_id,
      schema_id: s2,
      object_id: 201,
      pg_oid: 20_201,
      version: 1,
      name: "pg_trgm".into(),
      payload: Vec::new(),
    };
    catalog
      .put_db_named_meta_object(CatalogNameKind::Extension, &ext, budget)
      .await?;

    let pol = MetaObject {
      org_id,
      db_id,
      schema_id: s2,
      object_id: 202,
      pg_oid: 20_202,
      version: 1,
      name: "p1".into(),
      payload: Vec::new(),
    };
    catalog
      .put_named_meta_object(
        CatalogNameKind::Policy,
        &table_scoped_name(t1.get(), "p1"),
        &pol,
        Some(t1.get()),
        budget,
      )
      .await?;

    cluster.reset_counts();
    assert!(
      catalog
        .meta_object_exists_by_name(MetaKind::View, (org_id, db_id, s1), "V_Summary", budget)
        .await?
    );
    assert_eq!(
      catalog
        .get_db_named_meta_object(CatalogNameKind::Extension, org_id, db_id, "pg_trgm", budget)
        .await?
        .map(|obj| obj.object_id),
      Some(201)
    );
    assert_eq!(
      catalog
        .get_named_meta_object(
          CatalogNameKind::Policy,
          (org_id, db_id, s2),
          &table_scoped_name(t1.get(), "p1"),
          budget,
        )
        .await?
        .map(|obj| obj.object_id),
      Some(202)
    );
    assert!(
      catalog
        .get_named_meta_object(
          CatalogNameKind::Policy,
          (org_id, db_id, s2),
          &table_scoped_name(t1.get() + 1, "p1"),
          budget,
        )
        .await?
        .is_none(),
      "table-scoped policy name must isolate separate tables"
    );
    assert_eq!(
      cluster.scan_call_cnt(),
      0,
      "meta object point lookups must not scan"
    );

    // Deletion clears the name entry cleanly.
    catalog
      .delete_table_bundle(
        TableKey::new(org_id, db_id, s2, t1),
        tbl.pg_oid,
        &[],
        budget,
      )
      .await?;
    catalog
      .delete_db_named_meta_object(
        CatalogNameKind::Extension,
        MetaObjectKey::new(MetaKind::Extension, org_id, db_id, s2, 201),
        budget,
      )
      .await?;

    cluster.reset_counts();
    assert!(
      !catalog
        .table_exists_by_name(org_id, db_id, s2, "Orders_V2", budget)
        .await?
    );
    assert!(
      catalog
        .get_db_named_meta_object(CatalogNameKind::Extension, org_id, db_id, "pg_trgm", budget)
        .await?
        .is_none()
    );
    assert_eq!(cluster.scan_call_cnt(), 0);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
