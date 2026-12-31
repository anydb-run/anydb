//! Catalog cache consistency across schema drops and table-name hints.

use std::error;

use anydb_base::{
  ColId, DatabaseId, OrgId, RoleId, SchemaId, TableId, TierPolicy, TimeoutBudget, TimeoutCeiling,
};
use anydb_catalog::{
  Catalog, ColumnMeta, DatabaseMeta, FIRST_USER_OID, FIRST_USER_PHYS_TABLE_ID, MetaObject,
  ReplicaIdentity, TableExtList, TableKey, TableMeta,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_type::SqlType;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

const ORG: OrgId = OrgId::new(1);
const DB: DatabaseId = DatabaseId::new(2);
const SCHEMA: SchemaId = SchemaId::new(3);
const TABLE: TableId = TableId::new(4);

fn table_meta(name: &str) -> TableMeta {
  TableMeta {
    org_id: ORG,
    db_id: DB,
    schema_id: SCHEMA,
    table_id: TABLE,
    name: name.into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: FIRST_USER_PHYS_TABLE_ID,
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

async fn seed_schema(catalog: &Catalog<ScopedMemKvStore>, budget: TimeoutBudget) -> TestResult {
  catalog
    .register_database(
      ORG,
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
        phys_extent_li: Vec::new(),
        phys_alloc_cursor: 0,
      },
      None,
      budget,
    )
    .await?;
  catalog
    .put_schema(
      &MetaObject {
        org_id: ORG,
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
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let catalog = Catalog::new(cluster.scoped_by_name("anydb")?)?;
    let budget = TimeoutBudget::empty();
    seed_schema(&catalog, budget).await?;
    catalog
      .register_table_with_ext(&table_meta("orders"), 1, &TableExtList::default(), budget)
      .await?;

    let key = TableKey::new(ORG, DB, SCHEMA, TABLE);
    assert_eq!(
      catalog
        .get_table_rc(ORG, DB, SCHEMA, TABLE, budget)
        .await?
        .map(|meta| (meta.table_id, meta.name.clone())),
      Some((TABLE, "orders".into()))
    );
    catalog
      .cache()
      .name_remember(ORG.get(), DB.get(), SCHEMA.get(), "orders", TABLE);
    assert_eq!(
      catalog.cache().get(key).map(|meta| meta.table_id),
      Some(TABLE)
    );
    assert_eq!(
      catalog
        .cache()
        .name_lookup(ORG.get(), DB.get(), SCHEMA.get(), "orders"),
      Some(Some(TABLE))
    );

    catalog.delete_schema(ORG, DB, SCHEMA, budget).await?;

    assert!(
      catalog.cache().get(key).is_none(),
      "a dropped schema must not keep a resident table"
    );
    assert_eq!(
      catalog
        .cache()
        .name_lookup(ORG.get(), DB.get(), SCHEMA.get(), "orders"),
      None,
      "a dropped schema must not keep a name hint"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn table_write_forgets_a_negative_name_hint() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let catalog = Catalog::new(cluster.scoped_by_name("anydb")?)?;
    let budget = TimeoutBudget::empty();
    seed_schema(&catalog, budget).await?;

    catalog
      .cache()
      .name_remember_absent(ORG.get(), DB.get(), SCHEMA.get(), "orders");
    assert_eq!(
      catalog
        .cache()
        .name_lookup(ORG.get(), DB.get(), SCHEMA.get(), "orders"),
      Some(None)
    );
    let generation = catalog.cache().name_generation();

    catalog
      .register_table_with_ext(&table_meta("orders"), 1, &TableExtList::default(), budget)
      .await?;

    assert_eq!(
      catalog
        .cache()
        .name_lookup(ORG.get(), DB.get(), SCHEMA.get(), "orders"),
      None,
      "a created table must clear the negative name hint it contradicts"
    );
    assert!(catalog.cache().name_generation() > generation);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
