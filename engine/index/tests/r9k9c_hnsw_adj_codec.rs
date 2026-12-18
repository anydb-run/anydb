//! r9k9c: adjacency rows store only delta-varint neighbor lists.

use std::error;

use anydb_base::{IndexId, TimeoutBudget};
use anydb_index::{Error, KvHnsw, KvHnswIndex, VectorMetric, decode_adjacency, encode_adjacency};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn spec(index_id: u64) -> KvHnsw {
  KvHnsw {
    phys_table_id: 1024,
    index_id: IndexId::new(index_id),
    scope_id: None,
  }
}

#[test]
fn r9k9c_adjacency_codec_has_no_vector_or_delete_flag() -> TestResult {
  // Version 2, count 3, absolute node 1, then deltas 2 and 6.
  let raw = encode_adjacency(&[9_u64, 3, 9, 1]);
  assert_eq!(raw, vec![2, 3, 1, 2, 6]);
  assert_eq!(decode_adjacency(&raw)?, vec![1, 3, 9]);
  assert_eq!(decode_adjacency(&encode_adjacency(&[]))?, Vec::<u64>::new());

  // A legacy row starting with version 1 and a delete/quant flag is rejected.
  assert!(matches!(
    decode_adjacency(&[1, 0, 1, 5]),
    Err(Error::CorruptEntry(_))
  ));
  // Trailing bytes are still rejected.
  let mut trailing = raw.clone();
  trailing.push(0);
  assert!(matches!(
    decode_adjacency(&trailing),
    Err(Error::CorruptEntry(_))
  ));
  Ok(())
}

#[test]
fn r9k9c_persisted_adjacency_row_drops_vector_and_delete_flag() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec.clone());
    let spec = spec(9301);
    let budget = TimeoutBudget::empty();
    let mut index = KvHnswIndex::new(kv, spec.clone(), VectorMetric::L2, 16)?;
    let neighbor_li = vec![3_u64, 1, 2];
    index
      .put_node(7, &[0.25_f32, -0.5, 1.5], &neighbor_li, budget)
      .await?;

    let ts = cluster.tso_one();
    let raw = cluster
      .get_value(&codec.pack_key(&spec.adjacency_key(0, 7)?), ts)
      .ok_or(Error::CorruptEntry("missing level-0 adjacency row"))?;
    let expected = encode_adjacency(&neighbor_li);
    assert_eq!(raw, expected, "write path must persist adjacency only");
    assert_eq!(decode_adjacency(&raw)?, vec![1, 2, 3]);

    // The separate vector row remains authoritative for the full payload.
    let vector_raw = cluster
      .get_value(&codec.pack_key(&spec.vector_key(7)?), ts)
      .ok_or(Error::CorruptEntry("missing vector row"))?;
    assert_eq!(
      anydb_index::decode_vector(&vector_raw)?,
      vec![0.25_f32, -0.5, 1.5]
    );
    Ok::<(), Error>(())
  })?;
  Ok(())
}
