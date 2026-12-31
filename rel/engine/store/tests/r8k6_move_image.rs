//! Cross-partition row movement relies on same-transaction delete plus insert.

use anydb_base::{ColId, IndexId, OwnedDatum};
use anydb_catalog::{FIRST_USER_OID, IndexMeta, TableMeta};
use anydb_index::Handle;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_store::{SqlTxnCfg, TableStore};
use hio::MockRuntime;

mod support;

use support::{TestResult, begin, table_meta};

fn unique_meta(phys_table_id: i64) -> TableMeta {
  let mut meta = table_meta();
  meta.phys_table_id = phys_table_id;
  let mut index = IndexMeta::new(
    IndexId::new(7),
    "uq_name",
    FIRST_USER_OID + 20,
    vec![ColId::new(2)],
  );
  index.unique = true;
  meta.index_li.push(index);
  meta
}

fn row(id: i64, name: &str) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(id)),
    (ColId::new(2), OwnedDatum::Text(name.into())),
  ]
}

async fn insert_committed(
  cluster: &MockKvCluster,
  store: &TableStore,
  id: i64,
  name: &str,
) -> TestResult {
  let mut txn = begin(cluster, SqlTxnCfg::new()).await?;
  store.insert(&mut txn, &Handle::Int(id), &row(id, name))?;
  txn.commit().await?;
  Ok(())
}

#[test]
fn r8k6_cross_partition_move_removes_source_row_and_index() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let source = TableStore::new(unique_meta(4096), ColId::new(1))?;
    let target = TableStore::new(unique_meta(5120), ColId::new(1))?;
    insert_committed(&cluster, &source, 1, "a").await?;

    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    assert!(
      source
        .delete_with_old(&mut txn, &Handle::Int(1), None)
        .await?
    );
    target.insert(&mut txn, &Handle::Int(1), &row(1, "b"))?;
    txn.commit().await?;

    let mut reader = begin(&cluster, SqlTxnCfg::new()).await?;
    let projection = [ColId::new(1), ColId::new(2)];
    assert!(
      source
        .get(&mut reader, &Handle::Int(1), &projection)
        .await?
        .is_none()
    );
    let source_entry_li = source
      .scan_index(
        &mut reader,
        source
          .meta()
          .index_li
          .first()
          .ok_or("missing source index")?,
        (None, None),
        10,
        false,
      )
      .await?;
    assert!(
      source_entry_li.is_empty(),
      "the old partition index entry must be deleted"
    );
    let moved = target
      .get(&mut reader, &Handle::Int(1), &projection)
      .await?
      .ok_or("the destination partition must receive the row")?;
    assert_eq!(moved[1].1, OwnedDatum::Text("b".into()));
    let target_entry_li = target
      .scan_index(
        &mut reader,
        target
          .meta()
          .index_li
          .first()
          .ok_or("missing target index")?,
        (None, None),
        10,
        false,
      )
      .await?;
    assert_eq!(target_entry_li.len(), 1);
    reader.rollback().await?;
    Ok(())
  }))
}

#[test]
fn r8k6_cross_partition_move_rolls_back_on_destination_unique_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let source = TableStore::new(unique_meta(4096), ColId::new(1))?;
    let target = TableStore::new(unique_meta(5120), ColId::new(1))?;
    insert_committed(&cluster, &source, 1, "a").await?;
    insert_committed(&cluster, &target, 2, "b").await?;

    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    assert!(
      source
        .delete_with_old(&mut txn, &Handle::Int(1), None)
        .await?
    );
    target.insert(&mut txn, &Handle::Int(1), &row(1, "b"))?;
    let err = txn
      .commit()
      .await
      .err()
      .ok_or("the destination unique index must reject the move")?;
    assert_eq!(err.sqlstate(), "23505");
    txn.rollback().await?;

    let mut reader = begin(&cluster, SqlTxnCfg::new()).await?;
    let projection = [ColId::new(1), ColId::new(2)];
    let source_row = source
      .get(&mut reader, &Handle::Int(1), &projection)
      .await?
      .ok_or("a failed move must keep the source row")?;
    assert_eq!(source_row[1].1, OwnedDatum::Text("a".into()));
    let source_entry_li = source
      .scan_index(
        &mut reader,
        source
          .meta()
          .index_li
          .first()
          .ok_or("missing source index")?,
        (None, None),
        10,
        false,
      )
      .await?;
    assert_eq!(source_entry_li.len(), 1);
    assert!(
      target
        .get(&mut reader, &Handle::Int(1), &projection)
        .await?
        .is_none()
    );
    assert!(
      target
        .get(&mut reader, &Handle::Int(2), &projection)
        .await?
        .is_some()
    );
    reader.rollback().await?;
    Ok(())
  }))
}
