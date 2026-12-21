//! Org control-plane metadata commits emit per-org deltas without sharing rows.

use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{DatabaseId, MetaUsageDelta, TimeoutBudget, set_meta_usage_sink};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::TiKvOrgStore;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn org_directory_mutations_emit_metadata_deltas() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TiKvOrgStore::new(MockTiKvClient::new(
      cluster.clone(),
      cluster.codec("anydb")?,
    ));
    let event_li = Rc::new(RefCell::new(Vec::new()));
    let sink_event_li = Rc::clone(&event_li);
    set_meta_usage_sink(Some(Rc::new(move |org_id, db_id, delta| {
      sink_event_li.borrow_mut().push((org_id, db_id, delta));
    })));
    let budget = TimeoutBudget::empty();

    let org_id = store.ensure_bound_org(11, 22, budget).await?;
    {
      let events = event_li.borrow();
      assert_eq!(events.len(), 1);
      assert_eq!(events[0].0, org_id);
      assert_eq!(events[0].1, DatabaseId::new(0));
      assert!(events[0].2.meta_byte_delta > 0);
      assert!(events[0].2.obj_cnt_delta > 0);
    }

    event_li.borrow_mut().clear();
    let mut meta = store.get_org(org_id, budget).await?.ok_or("bound org")?;
    meta.name = "acme".into();
    store.upsert_org(&meta, budget).await?;
    {
      let events = event_li.borrow();
      assert_eq!(events.len(), 1);
      assert_eq!(events[0].0, org_id);
      assert_eq!(events[0].1, DatabaseId::new(0));
      assert!(!events[0].2.is_zero());
      assert_ne!(events[0].2, MetaUsageDelta::default());
    }
    event_li.borrow_mut().clear();
    for _ in 0..8 {
      store.upsert_org(&meta, budget).await?;
    }
    assert!(event_li.borrow().is_empty());
    set_meta_usage_sink(None);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
