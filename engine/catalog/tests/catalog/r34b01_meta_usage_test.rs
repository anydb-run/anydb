//! Catalog metadata usage deltas conserve bytes and counts across create/drop.

use core::slice::from_ref;
use std::error;

use anydb_base::{
  DatabaseId, MetaUsageCtx, MetaUsageDelta, OrgId, SchemaId, TableId, TimeoutBudget,
};
use anydb_catalog::{Catalog, TableKey, db_key, schema_diff_key};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn catalog_metadata_create_and_drop_conserve_bytes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let ctx = MetaUsageCtx::new();
    let catalog = Catalog::with_meta_usage(
      MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?),
      ctx.clone(),
    )?;
    let org_id = OrgId::new(7);
    let db_id = DatabaseId::new(9);
    let key = db_key(org_id.get(), db_id.get());
    let value = vec![1_u8; 32];
    let budget = TimeoutBudget::empty();
    let expected_byte = i64::try_from(key.len() + value.len())?;

    catalog.put_raw(&key, &value, budget).await?;
    {
      let events = ctx.take();
      assert_eq!(events.len(), 1);
      assert_eq!(events[0].0, org_id);
      assert_eq!(events[0].1, db_id);
      assert_eq!(events[0].2, MetaUsageDelta::new(expected_byte, 0, 0, 0));
    }
    let overwrite = vec![2_u8; value.len()];
    for _ in 0..8 {
      catalog.put_raw(&key, &overwrite, budget).await?;
    }
    assert!(ctx.is_empty());
    catalog.delete_raw_li(from_ref(&key), budget).await?;
    {
      let events = ctx.take();
      assert_eq!(events.len(), 1);
      assert_eq!(events[0].0, org_id);
      assert_eq!(events[0].1, db_id);
      assert_eq!(events[0].2, MetaUsageDelta::new(-expected_byte, 0, 0, 0));
      let total = MetaUsageDelta::new(expected_byte, 0, 0, 0);
      let mut sum = total;
      sum.add(events[0].2);
      assert!(sum.is_zero());
    }

    let diff_key = schema_diff_key(org_id.get(), db_id.get(), 1);
    catalog.put_raw(&diff_key, &[7_u8; 16], budget).await?;
    assert!(ctx.is_empty());
    let reserved = TableKey::new(org_id, db_id, SchemaId::new(1), TableId::new(1));
    assert!(catalog.register_oid(1, reserved, budget).await.is_err());
    assert!(ctx.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn catalog_without_metering_keeps_no_metadata_context() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let catalog = Catalog::without_metering(MockTiKvClient::new(
      cluster.clone(),
      cluster.codec("anydb")?,
    ))?;
    assert!(catalog.meta_usage().is_none());
    let org_id = OrgId::new(7);
    let db_id = DatabaseId::new(9);
    let key = db_key(org_id.get(), db_id.get());
    let budget = TimeoutBudget::empty();
    catalog.put_raw(&key, &[1_u8; 32], budget).await?;
    assert!(catalog.meta_usage().is_none());
    assert!(catalog.get_raw(&key, budget).await?.is_some());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
