//! Object-level catalog tables and schema CRUD.

use std::error;

use anydb_base::{DatabaseId, SchemaId, TenantId, TimeoutBudget};
use anydb_catalog::{Catalog, MetaObject};
use anydb_kv::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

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
    catalog.put_schema(&schema, budget).await?;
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
