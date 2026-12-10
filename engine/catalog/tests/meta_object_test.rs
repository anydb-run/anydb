//! Object-level catalog tables and schema CRUD.
use anydb_kv_mock::{MockCluster, MockTiKvClient};

use std::error;

use anydb_base::{DatabaseId, RoleId, SchemaId, TenantId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{Catalog, DatabaseMeta, Error, FIRST_USER_OID, MetaKind, MetaObject};

use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn database() -> DatabaseMeta {
  DatabaseMeta {
    pg_oid: FIRST_USER_OID,
    db_id: DatabaseId::new(2),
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
  }
}

fn view(id: u64, name: &str) -> MetaObject {
  MetaObject {
    tenant_id: TenantId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    object_id: id,
    name: name.into(),
    pg_oid: 20_000 + id as u32,
    version: 1,
    payload: vec![id as u8],
  }
}

#[test]
fn meta_object_round_trip_and_delete() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let catalog = Catalog::new(MockTiKvClient::new(cluster, codec))?;
    let budget = TimeoutBudget::empty();
    catalog
      .register_database(TenantId::new(1), &database(), None, budget)
      .await?;
    let mut schema = view(3, "public");
    schema.object_id = 3;
    catalog.put_schema(&schema, budget).await?;
    catalog.put_view(&view(7, "v1"), budget).await?;
    catalog.put_view(&view(8, "v2"), budget).await?;
    assert_eq!(
      catalog
        .get_view(
          TenantId::new(1),
          DatabaseId::new(2),
          SchemaId::new(3),
          7,
          budget
        )
        .await?,
      Some(view(7, "v1"))
    );
    assert_eq!(
      catalog
        .list_view_li(
          TenantId::new(1),
          DatabaseId::new(2),
          SchemaId::new(3),
          budget
        )
        .await?
        .len(),
      2
    );
    catalog
      .delete_view(
        TenantId::new(1),
        DatabaseId::new(2),
        SchemaId::new(3),
        7,
        budget,
      )
      .await?;
    assert!(
      catalog
        .get_view(
          TenantId::new(1),
          DatabaseId::new(2),
          SchemaId::new(3),
          7,
          budget
        )
        .await?
        .is_none()
    );

    let mut schema = view(3, "public");
    schema.object_id = 3;
    assert_eq!(
      catalog
        .get_schema(
          TenantId::new(1),
          DatabaseId::new(2),
          SchemaId::new(3),
          budget
        )
        .await?,
      Some(schema.clone())
    );
    assert_eq!(
      catalog
        .list_schema_li(TenantId::new(1), DatabaseId::new(2), budget)
        .await?,
      vec![schema]
    );
    Ok(())
  })
}

#[test]
fn object_write_needs_parent_database_and_schema() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let catalog = Catalog::new(MockTiKvClient::new(cluster, codec))?;
    let budget = TimeoutBudget::empty();
    assert!(matches!(
      catalog.put_view(&view(7, "v1"), budget).await,
      Err(Error::DatabaseNotFound { .. })
    ));
    let mut schema = view(3, "public");
    schema.object_id = 3;
    assert!(matches!(
      catalog.put_schema(&schema, budget).await,
      Err(Error::DatabaseNotFound { .. })
    ));
    assert!(matches!(
      catalog
        .register_meta_object(MetaKind::View, &view(7, "v1"), budget)
        .await,
      Err(Error::DatabaseNotFound { .. })
    ));
    assert!(matches!(
      catalog.register_schema(&schema, budget).await,
      Err(Error::DatabaseNotFound { .. })
    ));

    catalog
      .register_database(TenantId::new(1), &database(), None, budget)
      .await?;
    // The database exists now, but the parent schema row was never created.
    assert!(matches!(
      catalog.put_view(&view(7, "v1"), budget).await,
      Err(Error::SchemaNotFound { .. })
    ));
    assert!(matches!(
      catalog
        .register_meta_object(MetaKind::View, &view(7, "v1"), budget)
        .await,
      Err(Error::SchemaNotFound { .. })
    ));

    catalog.put_schema(&schema, budget).await?;
    catalog.put_view(&view(7, "v1"), budget).await?;

    // Deleting the schema invalidates every later object write.
    catalog
      .delete_schema(
        TenantId::new(1),
        DatabaseId::new(2),
        SchemaId::new(3),
        budget,
      )
      .await?;
    assert!(matches!(
      catalog.put_view(&view(7, "v1"), budget).await,
      Err(Error::SchemaNotFound { .. })
    ));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn delete_schema_removes_every_object_of_the_schema() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let catalog = Catalog::new(MockTiKvClient::new(cluster, codec))?;
    let budget = TimeoutBudget::empty();
    catalog
      .register_database(TenantId::new(1), &database(), None, budget)
      .await?;
    let mut schema = view(3, "public");
    schema.object_id = 3;
    catalog.put_schema(&schema, budget).await?;
    catalog.put_view(&view(7, "v1"), budget).await?;
    catalog.put_seq(&view(8, "s1"), budget).await?;
    catalog.put_extension(&view(11, "ext"), budget).await?;
    let mut other_schema = view(4, "other");
    other_schema.object_id = 4;
    other_schema.schema_id = SchemaId::new(4);
    catalog.put_schema(&other_schema, budget).await?;
    let mut other = view(9, "v2");
    other.schema_id = SchemaId::new(4);
    catalog.put_view(&other, budget).await?;

    catalog
      .delete_schema(
        TenantId::new(1),
        DatabaseId::new(2),
        SchemaId::new(3),
        budget,
      )
      .await?;

    assert!(
      catalog
        .get_schema(
          TenantId::new(1),
          DatabaseId::new(2),
          SchemaId::new(3),
          budget
        )
        .await?
        .is_none()
    );
    assert!(
      catalog
        .list_view_li(
          TenantId::new(1),
          DatabaseId::new(2),
          SchemaId::new(3),
          budget
        )
        .await?
        .is_empty()
    );
    assert!(
      catalog
        .get_seq(
          TenantId::new(1),
          DatabaseId::new(2),
          SchemaId::new(3),
          8,
          budget
        )
        .await?
        .is_none()
    );
    assert!(
      catalog
        .get_extension(
          TenantId::new(1),
          DatabaseId::new(2),
          SchemaId::new(3),
          11,
          budget
        )
        .await?
        .is_none()
    );
    assert_eq!(
      catalog
        .list_view_li(
          TenantId::new(1),
          DatabaseId::new(2),
          SchemaId::new(4),
          budget
        )
        .await?
        .len(),
      1
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
