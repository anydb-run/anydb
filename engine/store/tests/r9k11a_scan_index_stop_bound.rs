//! r9k11a index scan upper bound and range clamping.
use anydb_base::{ColId, IndexId, OwnedDatum};
use anydb_catalog::{FIRST_USER_OID, IndexMeta};
use anydb_index::Handle;
use anydb_kv_mock::MockCluster;
use anydb_store::{SqlTxnCfg, TableStore};
use anydb_tuple::{KeyDatum, encode_key};
use hio::MockRuntime;

mod support;

use support::{TestResult, begin, table_meta};

fn row(id: i64, name: &str) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(id)),
    (ColId::new(2), OwnedDatum::Text(name.into())),
  ]
}

fn idx_bound(
  store: &TableStore,
  index: &IndexMeta,
  name: &str,
) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
  let mut key = store.index_range(index)?.to_kv_bounds().0;
  encode_key(&KeyDatum::Bytea(name.as_bytes().into()), &mut key)?;
  Ok(key)
}

#[test]
fn r9k11a_scan_index_honors_bounds_forward_reverse_and_empty() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut meta = table_meta(None);
    meta.index_li.push(IndexMeta::new(
      IndexId::new(7),
      "idx_name",
      FIRST_USER_OID + 20,
      vec![ColId::new(2)],
    ));
    let store = TableStore::new(meta, ColId::new(1))?;
    let mut writer = begin(&cluster, SqlTxnCfg::new()).await?;
    for (id, name) in [(1_i64, "a"), (2, "b"), (3, "c")] {
      store.insert(&mut writer, &Handle::Int(id), &row(id, name))?;
    }
    writer.commit().await?;

    let index = store.meta().index_li.first().ok_or("missing index")?;
    let (index_start, index_stop) = store.index_range(index)?.to_kv_bounds();
    let lo = idx_bound(&store, index, "a")?;
    let hi = idx_bound(&store, index, "c")?;
    let mid = idx_bound(&store, index, "b")?;

    let mut reader = begin(&cluster, SqlTxnCfg::new()).await?;
    let forward = store
      .scan_index(
        &mut reader,
        index,
        (Some(&lo), Some(&hi)),
        10,
        false,
      )
      .await?;
    assert_eq!(forward.len(), 2);
    assert!(forward[0].0 < forward[1].0);
    assert!(forward.iter().all(|(key, _)| key.as_slice() >= lo.as_slice()));
    assert!(forward.iter().all(|(key, _)| key.as_slice() < hi.as_slice()));

    let reverse = store
      .scan_index(
        &mut reader,
        index,
        (Some(&lo), Some(&hi)),
        10,
        true,
      )
      .await?;
    let forward_key_li: Vec<&[u8]> = forward.iter().map(|(key, _)| key.as_slice()).collect();
    let reverse_key_li: Vec<&[u8]> = reverse.iter().map(|(key, _)| key.as_slice()).collect();
    assert_eq!(reverse_key_li, forward_key_li.into_iter().rev().collect::<Vec<_>>());

    // Empty caller ranges short-circuit in both scan directions.
    for reverse in [false, true] {
      let empty = store
        .scan_index(
          &mut reader,
          index,
          (Some(&hi), Some(&lo)),
          10,
          reverse,
        )
        .await?;
      assert!(empty.is_empty());
      let touching = store
        .scan_index(
          &mut reader,
          index,
          (Some(&mid), Some(&mid)),
          10,
          reverse,
        )
        .await?;
      assert!(touching.is_empty());
    }

    // An end beyond the index prefix is clamped to the index upper bound.
    let mut wide_end = index_stop.clone();
    wide_end.push(0);
    let clamped = store
      .scan_index(
        &mut reader,
        index,
        (Some(&index_start), Some(&wide_end)),
        10,
        false,
      )
      .await?;
    assert_eq!(clamped.len(), 3);
    assert!(clamped.iter().all(|(key, _)| key.as_slice() < index_stop.as_slice()));

    reader.rollback().await?;
    Ok(())
  })
}
