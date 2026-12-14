//! Catalog cache consistency across schema drops and table-name hints.

use std::error;

use anydb_base::{
  ColId, DatabaseId, RoleId, SchemaId, SqlType, TableId, TenantId, TierPolicy, TimeoutBudget,
  TimeoutCeiling,
};
use anydb_catalog::{
  Catalog, ColumnMeta, DatabaseMeta, FIRST_USER_OID, FIRST_USER_PHYS_TABLE_ID, MetaObject,
  ReplicaIdentity, TableExtList, TableKey, TableMeta,
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

const TENANT: TenantId = TenantId::new(1);
const DB: DatabaseId = DatabaseId::new(2);
const SCHEMA: SchemaId = SchemaId::new(3);
const TABLE: TableId = TableId::new(4);

fn table_meta(name: &str) -> TableMeta {
  TableMeta {
    tenant_id: TENANT,
    db_id: DB,
    schema_id: SCHEMA,
    table_id: TABLE,
    name: name.into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: FIRST_USER_PHYS_TABLE_ID,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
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

async fn seed_schema(catalog: &Catalog<MockTiKvClient>, budget: TimeoutBudget) -> TestResult {
  catalog
    .register_database(
      TENANT,
      &DatabaseMeta {
        pg_oid: FIRST_USER_OID,
        db_id: DB,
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
      },
      None,
      budget,
    )
    .await?;
  catalog
    .put_schema(
      &MetaObject {
        tenant_id: TENANT,
        db_id: DB,
        schema_id: SCHEMA,
        object_id: SCHEMA.get(),
        name: "public".into(),
        pg_oid: 0,
        version: 1,
        payload: Vec::new(),
      },
      budget,
    )
    .await?;
  Ok(())
}

#[test]
fn delete_schema_evicts_resident_tables_and_name_hints() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let catalog = Catalog::new(MockTiKvClient::new(
      cluster.clone(),
      cluster.codec("anydb")?,
    ))?;
    let budget = TimeoutBudget::empty();
    seed_schema(&catalog, budget).await?;
    catalog
      .register_table_with_ext(&table_meta("orders"), 1, &TableExtList::default(), budget)
      .await?;

    let key = TableKey::new(TENANT, DB, SCHEMA, TABLE);
    assert!(
      catalog
        .get_table_rc(TENANT, DB, SCHEMA, TABLE, budget)
        .await?
        .is_some()
    );
    catalog
      .cache()
      .name_remember(TENANT.get(), DB.get(), SCHEMA.get(), "orders", TABLE);
    assert!(catalog.cache().get(key).is_some());
    assert_eq!(
      catalog
        .cache()
        .name_lookup(TENANT.get(), DB.get(), SCHEMA.get(), "orders"),
      Some(Some(TABLE))
    );

    catalog.delete_schema(TENANT, DB, SCHEMA, budget).await?;

    assert!(
      catalog.cache().get(key).is_none(),
      "a dropped schema must not keep a resident table"
    );
    assert_eq!(
      catalog
        .cache()
        .name_lookup(TENANT.get(), DB.get(), SCHEMA.get(), "orders"),
      None,
      "a dropped schema must not keep a name hint"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn table_write_forgets_a_negative_name_hint() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let catalog = Catalog::new(MockTiKvClient::new(
      cluster.clone(),
      cluster.codec("anydb")?,
    ))?;
    let budget = TimeoutBudget::empty();
    seed_schema(&catalog, budget).await?;

    catalog
      .cache()
      .name_remember_absent(TENANT.get(), DB.get(), SCHEMA.get(), "orders");
    assert_eq!(
      catalog
        .cache()
        .name_lookup(TENANT.get(), DB.get(), SCHEMA.get(), "orders"),
      Some(None)
    );
    let generation = catalog.cache().name_generation();

    catalog
      .register_table_with_ext(&table_meta("orders"), 1, &TableExtList::default(), budget)
      .await?;

    assert_eq!(
      catalog
        .cache()
        .name_lookup(TENANT.get(), DB.get(), SCHEMA.get(), "orders"),
      None,
      "a created table must clear the negative name hint it contradicts"
    );
    assert!(catalog.cache().name_generation() > generation);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
