//! r9k9c: adjacency rows store only delta-varint neighbor lists.

use std::error;

use anydb_base::{IndexId, TimeoutBudget};
use anydb_index::{
  Error, KvHnsw, KvHnswIndex, VectorMetric, decode_node_layers, encode_node_layers,
};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_spi_kv::KvStore;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn spec(index_id: u64) -> KvHnsw {
  KvHnsw {
    phys_table_id: 4096,
    index_id: IndexId::new(index_id),
  }
}

#[test]
fn r9k9c_adjacency_codec_has_no_vector_or_delete_flag() -> TestResult {
  // Flags 0, 1 layer, u32 payload end offset 4 (LE), count 3, absolute node 1, then deltas 2 and 6.
  let raw = encode_node_layers(false, &[&[9_u64, 3, 9, 1]])?;
  assert_eq!(raw, vec![0, 1, 4, 0, 0, 0, 3, 1, 2, 6]);
  assert_eq!(decode_node_layers(&raw)?.layer_li, vec![vec![1, 3, 9]]);
  let empty = encode_node_layers(false, &[&[]])?;
  assert_eq!(
    decode_node_layers(&empty)?.layer_li,
    vec![Vec::<u64>::new()]
  );

  // Legacy version-2 row is rejected.
  assert!(matches!(
    decode_node_layers(&[2, 3, 1, 2, 6]),
    Err(Error::CorruptEntry(_))
  ));
  // Trailing bytes are still rejected.
  let mut trailing = raw.clone();
  trailing.push(0);
  assert!(matches!(
    decode_node_layers(&trailing),
    Err(Error::CorruptEntry(_))
  ));
  Ok(())
}

#[test]
fn r9k9c_persisted_adjacency_row_drops_vector_and_delete_flag() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = spec(9301);
    let budget = TimeoutBudget::empty();
    let mut index = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 16)?;
    let neighbor_li = vec![3_u64, 1, 2];
    index
      .put_node(7, &[0.25_f32, -0.5, 1.5], &neighbor_li, budget)
      .await?;

    let raw = kv
      .get(&spec.adjacency_key(7)?, None, None)
      .await?
      .ok_or(Error::CorruptEntry("missing merged adjacency row"))?;
    let expected = encode_node_layers(false, &[&neighbor_li])?;
    assert_eq!(raw, expected, "write path must persist adjacency only");
    assert_eq!(decode_node_layers(&raw)?.layer_li, vec![vec![1, 2, 3]]);

    // The separate vector row remains authoritative for the full payload.
    let vector_raw = kv
      .get(&spec.vector_key(7)?, None, None)
      .await?
      .ok_or(Error::CorruptEntry("missing vector row"))?;
    assert_eq!(
      anydb_index::decode_vector(&vector_raw)?,
      vec![0.25_f32, -0.5, 1.5]
    );
    Ok::<(), Error>(())
  }))?;
  Ok(())
}
