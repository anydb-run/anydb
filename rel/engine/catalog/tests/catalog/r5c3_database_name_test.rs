//! Unique database-name key, concurrency, point-lookup bound, rename, drop and rollback.

use std::error;

use anydb_base::{DatabaseId, OrgId, RoleId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{
  Catalog, DatabaseMeta, Error, FIRST_USER_OID, RenameDatabaseReq, db_key, db_name_key,
  db_norm_key, db_org_prefix, parse_db_key, parse_db_name_key,
};
use anydb_spi_kv::KvErr;
use hio::MockRuntime;

use super::support::TestCluster;

type TestResult = Result<(), Box<dyn error::Error>>;

fn db_meta(db_id: u64, name: &str) -> DatabaseMeta {
  DatabaseMeta {
    pg_oid: FIRST_USER_OID + db_id as u32,
    db_id: DatabaseId::new(db_id),
    owner_role_id: RoleId::new(1),
    name: name.into(),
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

#[test]
fn db_name_key_encodes_full_normalized_bytes_without_hash_truncation() {
  let long_prefix = "a".repeat(80);
  let name_a = format!("{long_prefix}_alpha");
  let name_b = format!("{long_prefix}_beta");
  let key_a = db_name_key(7, &name_a);
  let key_b = db_name_key(7, &name_b);
  assert_ne!(key_a, key_b);
  assert_eq!(parse_db_name_key(&key_a), Some((7, name_a.as_str())));
  assert_eq!(parse_db_name_key(&key_b), Some((7, name_b.as_str())));
  assert!(parse_db_key(&key_a).is_none());
  assert!(!key_a.starts_with(&db_org_prefix(7)));
  assert_ne!(db_name_key(7, "app"), db_name_key(8, "app"));
}

#[test]
fn concurrent_register_same_name_allows_only_one_winner() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let cat_a = Catalog::new(cluster.store()?)?;
    let cat_b = Catalog::new(cluster.store()?)?;
    let org = OrgId::new(11);
    let budget = TimeoutBudget::empty();

    let meta_a = db_meta(101, "orders");
    let meta_b = db_meta(202, "orders");
    let (res_a, res_b) = hio::join(
      cat_a.register_database_named_ts(org, &meta_a, "orders", None, budget),
      cat_b.register_database_named_ts(org, &meta_b, "orders", None, budget),
    )
    .await;

    match (res_a, res_b) {
      (Ok(_), Err(err)) | (Err(err), Ok(_)) => {
        assert!(matches!(err, Error::DatabaseExists { .. }));
      }
      other => return Err(format!("expected one winner and one loser, got {other:?}").into()),
    }

    // A second org can still create the exact same name concurrently.
    let other_org = OrgId::new(12);
    cat_b
      .register_database_named_ts(other_org, &meta_b, "orders", None, budget)
      .await?;
    assert_eq!(cat_a.list_database_li(org, budget).await?.len(), 1);
    assert_eq!(cat_a.list_database_li(other_org, budget).await?.len(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn get_database_by_name_uses_at_most_two_point_lookups() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let catalog = Catalog::new(cluster.store()?)?;
    let org = OrgId::new(5);
    let budget = TimeoutBudget::empty();

    catalog
      .register_database_named_ts(org, &db_meta(42, "MixedApp"), "mixedapp", None, budget)
      .await?;

    cluster.reset_counts();
    let (missing, _) = catalog
      .get_database_by_name_with_ts(org, "ghost", budget)
      .await?;
    assert!(missing.is_none());
    assert_eq!(cluster.scan_call_cnt(), 0);
    assert_eq!(cluster.get_cnt(), 1);

    cluster.reset_counts();
    let (found, _) = catalog
      .get_database_by_name_with_ts(org, "mixedapp", budget)
      .await?;
    assert_eq!(found.map(|m| m.db_id), Some(DatabaseId::new(42)));
    assert_eq!(cluster.scan_call_cnt(), 0);
    assert_eq!(cluster.get_cnt(), 2);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn rename_drop_recreate_and_commit_rollback_keep_name_key_consistent() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let catalog = Catalog::new(cluster.store()?)?;
    let org = OrgId::new(9);
    let budget = TimeoutBudget::empty();

    catalog
      .register_database_named_ts(org, &db_meta(10, "DbOne"), "dbone", None, budget)
      .await?;
    catalog
      .register_database_named_ts(org, &db_meta(20, "DbTwo"), "dbtwo", None, budget)
      .await?;

    // Renaming onto an existing normalized name must fail without mutating either row.
    let conflict = catalog
      .rename_database(
        RenameDatabaseReq {
          org_id: org,
          db_id: DatabaseId::new(10),
          new_name: "DBTWO",
          new_normalized_name: "dbtwo",
          org_policy: None,
        },
        budget,
      )
      .await
      .expect_err("rename collision must fail");
    assert!(matches!(conflict, Error::DatabaseExists { .. }));
    assert_eq!(
      catalog
        .get_database_by_name(org, "dbone", budget)
        .await?
        .map(|meta| meta.db_id),
      Some(DatabaseId::new(10))
    );

    // Renaming to a free name moves the unique key and releases the old one.
    let renamed = catalog
      .rename_database(
        RenameDatabaseReq {
          org_id: org,
          db_id: DatabaseId::new(10),
          new_name: "DbThree",
          new_normalized_name: "dbthree",
          org_policy: None,
        },
        budget,
      )
      .await?;
    assert_eq!(renamed.name.as_str(), "DbThree");
    assert!(
      catalog
        .get_database_by_name(org, "dbone", budget)
        .await?
        .is_none()
    );
    assert_eq!(
      catalog
        .get_database_by_name(org, "dbthree", budget)
        .await?
        .map(|m| m.db_id),
      Some(DatabaseId::new(10))
    );

    // The released old name can be claimed immediately by a new database.
    catalog
      .register_database_named_ts(org, &db_meta(30, "DbOne"), "dbone", None, budget)
      .await?;

    // Deleting a database removes `db_key`, `db_name_key` and `db_norm_key` atomically.
    catalog
      .delete_database_ts(org, DatabaseId::new(10), budget)
      .await?;
    assert!(
      catalog
        .get_raw(&db_key(org.get(), 10), budget)
        .await?
        .is_none()
    );
    assert!(
      catalog
        .get_raw(&db_name_key(org.get(), "dbthree"), budget)
        .await?
        .is_none()
    );
    assert!(
      catalog
        .get_raw(&db_norm_key(org.get(), 10), budget)
        .await?
        .is_none()
    );

    // A failed commit leaves neither descriptor nor unique name key behind.
    cluster.inject_commit_error(KvErr::Unavailable("injected commit failure".into()));
    let aborted = catalog
      .register_database_named_ts(org, &db_meta(40, "DbThree"), "dbthree", None, budget)
      .await;
    assert!(matches!(aborted, Err(Error::Kv(KvErr::Unavailable(_)))));
    assert!(
      catalog
        .get_raw(&db_key(org.get(), 40), budget)
        .await?
        .is_none()
    );
    assert!(
      catalog
        .get_raw(&db_name_key(org.get(), "dbthree"), budget)
        .await?
        .is_none()
    );

    // Retrying after rollback succeeds.
    catalog
      .register_database_named_ts(org, &db_meta(41, "DbThree"), "dbthree", None, budget)
      .await?;
    assert_eq!(
      catalog
        .get_database_by_name(org, "dbthree", budget)
        .await?
        .map(|m| m.db_id),
      Some(DatabaseId::new(41))
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
