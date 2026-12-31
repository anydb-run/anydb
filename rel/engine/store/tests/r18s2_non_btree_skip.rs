//! r18s2: TableStore never emits B-tree secondary-index entries for GIN or HNSW indexes.

use std::error::Error as StdError;

use anydb_base::{ColId, IndexId, OwnedDatum};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, IndexKind, IndexMeta, TableMeta};
use anydb_index::{Handle, index_range};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_spi_type::SqlType;
use anydb_store::{SqlTxnCfg, TableStore};
use hio::MockRuntime;

mod support;

use support::{TestResult, begin, table_meta};

fn multi_kind_meta() -> TableMeta {
  let mut meta = table_meta();
  meta.column_li = vec![
    ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
    ColumnMeta::new(ColId::new(2), "v_int", SqlType::Int8),
    ColumnMeta::new(ColId::new(3), "v_uint", SqlType::Uint8),
    ColumnMeta::new(ColId::new(4), "v_dec", SqlType::Numeric),
    ColumnMeta::new(ColId::new(5), "doc", SqlType::Text),
    ColumnMeta::new(ColId::new(6), "vec", SqlType::Vector),
  ];
  let btree = IndexMeta::new(
    IndexId::new(1),
    "idx_btree",
    FIRST_USER_OID + 1,
    vec![ColId::new(2)],
  );
  let gin = IndexMeta::new(
    IndexId::new(2),
    "idx_gin",
    FIRST_USER_OID + 2,
    vec![ColId::new(5)],
  )
  .with_kind(IndexKind::Gin { raw: Vec::new() });
  let hnsw = IndexMeta::new(
    IndexId::new(3),
    "idx_hnsw",
    FIRST_USER_OID + 3,
    vec![ColId::new(6)],
  )
  .with_kind(IndexKind::Hnsw { raw: Vec::new() });
  meta.index_li = vec![btree, gin, hnsw];
  meta
}

#[test]
fn non_btree_indexes_emit_zero_btree_keys_on_dml() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = multi_kind_meta();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;

    let row_null = vec![
      (ColId::new(1), OwnedDatum::Int8(1)),
      (ColId::new(2), OwnedDatum::Null),
      (ColId::new(3), OwnedDatum::Null),
      (ColId::new(4), OwnedDatum::Null),
      (ColId::new(5), OwnedDatum::Null),
      (ColId::new(6), OwnedDatum::Null),
    ];
    let row_val = vec![
      (ColId::new(1), OwnedDatum::Int8(2)),
      (ColId::new(2), OwnedDatum::Int8(42)),
      (ColId::new(3), OwnedDatum::Uint8(99)),
      (ColId::new(4), OwnedDatum::Numeric("12.34".parse()?)),
      (ColId::new(5), OwnedDatum::Text("hello world".into())),
      (ColId::new(6), OwnedDatum::Vector(vec![0.5_f32, -1.5])),
    ];
    store.insert(&mut txn, &Handle::Int(1), &row_null)?;
    store.insert(&mut txn, &Handle::Int(2), &row_val)?;
    txn.commit().await?;

    let mut scan_txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let btree_range = index_range(meta.phys_table_id, IndexId::new(1))?;
    let (btree_begin, btree_end) = btree_range.to_kv_bounds();
    let btree_li = scan_txn.scan(&btree_begin, &btree_end, 64).await?;
    assert_eq!(btree_li.len(), 2, "B-tree index maintains rows");

    let gin_range = index_range(meta.phys_table_id, IndexId::new(2))?;
    let (gin_begin, gin_end) = gin_range.to_kv_bounds();
    let gin_li = scan_txn.scan(&gin_begin, &gin_end, 64).await?;
    assert!(
      gin_li.is_empty(),
      "GIN prefix must stay free of B-tree entries"
    );

    let hnsw_range = index_range(meta.phys_table_id, IndexId::new(3))?;
    let (hnsw_begin, hnsw_end) = hnsw_range.to_kv_bounds();
    let hnsw_li = scan_txn.scan(&hnsw_begin, &hnsw_end, 64).await?;
    assert!(
      hnsw_li.is_empty(),
      "HNSW prefix must stay free of B-tree entries"
    );
    Ok::<(), Box<dyn StdError>>(())
  }))
}
