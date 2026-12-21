//! Regression tests for `r36b07`: atomic CAS `Catalog::alloc_database_phys_table_id`
//! across 64 concurrent callers and extent expansion boundaries.

use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, PhysExtent, RoleId, TimeoutBudget};
use anydb_catalog::{Catalog, DatabaseMeta, FIRST_USER_PHYS_TABLE_ID};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;
use hipstr::LocalHipStr;
use ihash::HashSet;

type TestResult = Result<(), Box<dyn error::Error>>;

const ORG_ID: OrgId = OrgId::new(1);
const DB_ID: DatabaseId = DatabaseId::new(2);

#[test]
fn alloc_database_phys_table_id_is_unique_under_64_way_concurrency() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let catalog = Catalog::new(client.clone())?;
    let budget = TimeoutBudget::empty();

    let mut initial = DatabaseMeta {
      pg_oid: 16_384,
      db_id: DB_ID,
      owner_role_id: RoleId::new(1),
      name: LocalHipStr::from("r36b07_db"),
      datlocale: LocalHipStr::from("C"),
      datlocprovider: 'c',
      encoding: 6,
      collate: LocalHipStr::from("C"),
      ctype: LocalHipStr::from("C"),
      ..DatabaseMeta::default()
    };
    let initial_ext = PhysExtent::new(FIRST_USER_PHYS_TABLE_ID, FIRST_USER_PHYS_TABLE_ID + 10)?;
    assert!(initial.append_phys_extent(initial_ext));
    catalog.register_database(ORG_ID, &initial, None, budget).await?;

    // Simulated allocator issuing disjoint non-adjacent extents across the 64 callers.
    let next_start = Rc::new(RefCell::new(FIRST_USER_PHYS_TABLE_ID + 1_000));
    let issued_extents = Rc::new(RefCell::new(vec![initial_ext]));

    let mut handle_li = Vec::with_capacity(64);
    for _ in 0..64 {
      let catalog = Catalog::new(client.clone())?;
      let next_start = Rc::clone(&next_start);
      let issued_extents = Rc::clone(&issued_extents);
      handle_li.push(hio::spawn_local(async move {
        catalog
          .alloc_database_phys_table_id::<_, _, anydb_catalog::Error>(
            ORG_ID,
            DB_ID,
            budget,
            || {
              let next_start = Rc::clone(&next_start);
              let issued_extents = Rc::clone(&issued_extents);
              async move {
                hio::maybe_yield().await;
                let mut cur = next_start.borrow_mut();
                let start = *cur;
                let end = start + 16;
                *cur = end + 100; // leave a foreign gap between extents
                let ext = PhysExtent::new(start, end)
                  .map_err(|err| anydb_catalog::Error::InvalidTable { reason: err.to_string().leak() })?;
                issued_extents.borrow_mut().push(ext);
                Ok(ext)
              }
            },
          )
          .await
      }));
    }

    let mut id_set = HashSet::default();
    for handle in handle_li {
      let alloc = handle.await??;
      assert!(
        id_set.insert(alloc.phys_table_id),
        "duplicate phys_table_id {}",
        alloc.phys_table_id
      );
    }
    assert_eq!(id_set.len(), 64);

    let stored = catalog
      .get_database(ORG_ID, DB_ID, budget)
      .await?
      .ok_or("database disappeared")?;
    let expected = issued_extents.borrow();
    for ext in expected.iter() {
      assert!(
        stored.phys_extent_li.contains(ext),
        "allocated extent {:?} was lost during concurrent CAS",
        ext
      );
    }
    assert_eq!(stored.phys_extent_li.len(), expected.len());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
