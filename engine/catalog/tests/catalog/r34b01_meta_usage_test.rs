//! Catalog metadata usage deltas conserve bytes and counts across create/drop.

use core::slice::from_ref;
use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{
  DatabaseId, MetaUsageDelta, OrgId, TimeoutBudget, record_meta_usage_delta, set_meta_usage_sink,
};
use anydb_catalog::{Catalog, db_key, schema_diff_key};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn catalog_metadata_create_and_drop_conserve_bytes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let catalog = Catalog::new(MockTiKvClient::new(
      cluster.clone(),
      cluster.codec("anydb")?,
    ))?;
    let org_id = OrgId::new(7);
    let db_id = DatabaseId::new(9);
    let key = db_key(org_id.get(), db_id.get());
    let value = vec![1_u8; 32];
    let event_li = Rc::new(RefCell::new(Vec::new()));
    let sink_event_li = Rc::clone(&event_li);
    set_meta_usage_sink(Some(Rc::new(move |org_id, db_id, delta| {
      sink_event_li.borrow_mut().push((org_id, db_id, delta));
    })));
    let budget = TimeoutBudget::empty();
    let expected_byte = i64::try_from(key.len() + value.len())?;

    catalog.put_raw(&key, &value, budget).await?;
    {
      let events = event_li.borrow();
      assert_eq!(events.len(), 1);
      assert_eq!(events[0].0, org_id);
      assert_eq!(events[0].1, db_id);
      assert_eq!(events[0].2, MetaUsageDelta::new(expected_byte, 0, 0, 0));
    }
    let overwrite = vec![2_u8; value.len()];
    for _ in 0..8 {
      catalog.put_raw(&key, &overwrite, budget).await?;
    }
    assert_eq!(event_li.borrow().len(), 1);
    catalog.delete_raw_li(from_ref(&key), budget).await?;
    {
      let events = event_li.borrow();
      assert_eq!(events.len(), 2);
      assert_eq!(events[1].2, MetaUsageDelta::new(-expected_byte, 0, 0, 0));
      let total = events[0].2;
      let mut sum = total;
      sum.add(events[1].2);
      assert!(sum.is_zero());
    }

    let diff_key = schema_diff_key(org_id.get(), db_id.get(), 1);
    catalog.put_raw(&diff_key, &[7_u8; 16], budget).await?;
    assert_eq!(event_li.borrow().len(), 2);
    set_meta_usage_sink(None);
    record_meta_usage_delta(org_id, db_id, MetaUsageDelta::new(1, 0, 0, 0));
    assert_eq!(event_li.borrow().len(), 2);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
