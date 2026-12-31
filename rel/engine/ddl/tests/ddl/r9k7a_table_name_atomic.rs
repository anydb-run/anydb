//! r9k7a: table create/drop and the name index commit atomically.

use anydb_base::{DatabaseId, OrgId, SchemaId, TimeoutBudget};
use anydb_catalog::{Catalog, CatalogNameKind, TableKey, meta_name_key, meta_name_schema_prefix};
use anydb_ddl::{DEFAULT_DDL_SHARD_CNT, DdlExecutor, Error as DdlError, load_table};
use anydb_spi_kv::{KeyRange, KvErr, KvPair, KvStore};
use hio::MockRuntime;
use ordkey::prefix_end;

use super::common::{DB_ID, SCHEMA_ID, TestCluster, TestResult, backend, seed_parent, table_meta};

async fn name_rows(cluster: &TestCluster) -> TestResult<Vec<KvPair>> {
  let begin = meta_name_schema_prefix(1, DB_ID, SCHEMA_ID);
  let end = prefix_end(&begin).ok_or("name prefix overflow")?;
  let kv = backend(cluster)?;
  Ok(
    kv.scan(&KeyRange::forward(begin, end, 64), None, None)
      .await?,
  )
}

#[test]
fn r9k7a_create_drop_and_name_key_share_one_transaction() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let catalog = Catalog::new(backend(&cluster)?)?;
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let budget = TimeoutBudget::empty();
    let org_id = OrgId::new(1);

    let mut meta = table_meta(1, 40, 8192);
    meta.name = "orders".into();
    executor.create_table(&meta, budget).await?;
    assert!(
      catalog
        .table_exists_by_name(
          org_id,
          DatabaseId::new(DB_ID),
          SchemaId::new(SCHEMA_ID),
          "orders",
          budget
        )
        .await?
    );
    assert_eq!(
      catalog
        .get_raw(
          &meta_name_key(1, DB_ID, SCHEMA_ID, CatalogNameKind::Table, "orders"),
          budget,
        )
        .await?,
      Some(40_u64.to_be_bytes().to_vec())
    );

    // A concurrent duplicate name cannot overwrite the existing table.
    let mut dup = table_meta(1, 41, 8193);
    dup.name = "orders".into();
    let dup_res = executor.create_table(&dup, budget).await;
    assert!(
      matches!(dup_res, Err(DdlError::Kv(KvErr::AlreadyExists))),
      "duplicate table name must fail with AlreadyExists, got {dup_res:?}"
    );
    assert!(
      load_table(&backend(&cluster)?, 1, DB_ID, SCHEMA_ID, 41, budget)
        .await?
        .is_none()
    );
    assert_eq!(
      catalog
        .get_raw(
          &meta_name_key(1, DB_ID, SCHEMA_ID, CatalogNameKind::Table, "orders"),
          budget,
        )
        .await?,
      Some(40_u64.to_be_bytes().to_vec())
    );

    executor.drop_table(&meta, budget).await?;
    assert!(
      load_table(&backend(&cluster)?, 1, DB_ID, SCHEMA_ID, 40, budget)
        .await?
        .is_none()
    );
    assert!(
      catalog
        .get_raw(
          &meta_name_key(1, DB_ID, SCHEMA_ID, CatalogNameKind::Table, "orders"),
          budget,
        )
        .await?
        .is_none(),
      "drop must remove the name key in the same transaction"
    );
    assert!(name_rows(&cluster).await?.is_empty());

    // The freed name can be reused by a fresh descriptor.
    let mut next = table_meta(1, 42, 8194);
    next.name = "orders".into();
    executor.create_table(&next, budget).await?;
    assert_eq!(
      catalog
        .get_raw(
          &meta_name_key(1, DB_ID, SCHEMA_ID, CatalogNameKind::Table, "orders"),
          budget,
        )
        .await?,
      Some(42_u64.to_be_bytes().to_vec())
    );

    // Drop requires the name key to exist: a missing index row aborts the drop.
    catalog
      .delete_table_name_entry(
        TableKey::new(
          org_id,
          DatabaseId::new(DB_ID),
          SchemaId::new(SCHEMA_ID),
          next.table_id,
        ),
        "orders",
        budget,
      )
      .await?;
    let drop_res = executor.drop_table(&next, budget).await;
    assert!(
      matches!(drop_res, Err(DdlError::Kv(KvErr::KeyNotFound))),
      "drop without the name key must fail with KeyNotFound, got {drop_res:?}"
    );
    let kept = load_table(&backend(&cluster)?, 1, DB_ID, SCHEMA_ID, 42, budget)
      .await?
      .expect("failed drop must leave the descriptor intact");
    assert_eq!(kept.phys_table_id, next.phys_table_id);
    Ok(())
  }))
}

#[test]
fn r9k7a_concurrent_same_name_create_has_one_winner() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let catalog = Catalog::new(backend(&cluster)?)?;
    let exec_a = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let exec_b = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let budget = TimeoutBudget::empty();

    let mut meta_a = table_meta(1, 50, 9000);
    meta_a.name = "race".into();
    let mut meta_b = table_meta(1, 51, 9001);
    meta_b.name = "race".into();
    let (res_a, res_b) = hio::join(
      exec_a.create_table(&meta_a, budget),
      exec_b.create_table(&meta_b, budget),
    )
    .await;
    let ok_cnt = usize::from(res_a.is_ok()) + usize::from(res_b.is_ok());
    assert_eq!(ok_cnt, 1, "exactly one concurrent create must succeed");
    let (winner, loser) = if res_a.is_ok() {
      (50_u64, 51_u64)
    } else {
      (51_u64, 50_u64)
    };

    let org_id = OrgId::new(1);
    let db_id = DatabaseId::new(DB_ID);
    let schema_id = SchemaId::new(SCHEMA_ID);
    assert_eq!(
      catalog
        .get_raw(
          &meta_name_key(1, DB_ID, SCHEMA_ID, CatalogNameKind::Table, "race"),
          budget,
        )
        .await?,
      Some(winner.to_be_bytes().to_vec())
    );
    let winner_meta = load_table(&backend(&cluster)?, 1, DB_ID, SCHEMA_ID, winner, budget)
      .await?
      .expect("winner table descriptor must exist");
    assert_eq!(winner_meta.name.as_str(), "race");
    assert!(
      load_table(&backend(&cluster)?, 1, DB_ID, SCHEMA_ID, loser, budget)
        .await?
        .is_none()
    );
    let rows = name_rows(&cluster).await?;
    assert_eq!(rows.len(), 1, "only the winner may publish a name key");
    assert!(
      catalog
        .table_exists_by_name(org_id, db_id, schema_id, "race", budget)
        .await?
    );
    Ok(())
  }))
}
