//! Wire-level tests for the versioned, colocated HNSW storage layout.

use std::error;

use anydb_base::{IndexId, TimeoutBudget};
use anydb_catalog::{CatalogMutation, commit_mutation_li};
use anydb_index::{
  Error, HANDLE_TAG, Handle, KvHnsw, KvHnswIndex, REVERSE_TAG, VectorMetric, decode_node_layers,
  encode_node_layers,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::KvStore;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn spec(index_id: u64) -> KvHnsw {
  KvHnsw {
    phys_table_id: 4096,
    index_id: IndexId::new(index_id),
  }
}

/// Persists one mapping pair as an earlier writer would have left it.
async fn seed_mapping(
  index: &KvHnswIndex<ScopedMemKvStore>,
  node: u64,
  handle: &Handle,
  budget: TimeoutBudget,
) -> Result<(), Error> {
  let spec = index.spec();
  let raw = handle.encode_handle();
  let space = match handle {
    Handle::Int(_) => 0_u8,
    Handle::Common(_) => 1_u8,
  };
  let mut handle_key = spec.base_prefix()?;
  handle_key.push(HANDLE_TAG);
  handle_key.extend_from_slice(&node.to_be_bytes());
  let mut reverse_key = spec.base_prefix()?;
  reverse_key.push(REVERSE_TAG);
  reverse_key.push(space);
  reverse_key.extend_from_slice(&raw);
  let mut value = vec![space];
  value.extend_from_slice(&raw);
  let kv = index.backend().clone();
  commit_mutation_li(
    &kv,
    vec![
      CatalogMutation::put(&handle_key, &value),
      CatalogMutation::put(&reverse_key, &node.to_be_bytes()),
    ],
    budget,
  )
  .await?;
  Ok(())
}

#[test]
fn sequential_node_keys_preserve_locality() -> TestResult {
  let s = spec(100);
  for node in 0..1_000_u64 {
    let k0 = s.vector_key(node)?;
    let k1 = s.vector_key(node + 1)?;
    assert!(k0 < k1, "vector keys must preserve sequential node order");
    let a0 = s.adjacency_key(node)?;
    let a1 = s.adjacency_key(node + 1)?;
    assert!(
      a0 < a1,
      "adjacency keys must preserve sequential node order"
    );
  }
  Ok(())
}

#[test]
fn delta_varint_adjacency_stays_inline() -> TestResult {
  let neighbor_li: Vec<u64> = (0..32_u64).map(|index| index * 7 + 1).collect();
  let raw = encode_node_layers(false, &[&neighbor_li])?;
  assert!(
    raw.len() < 255,
    "default degree must stay inside the inline value limit, got {} bytes",
    raw.len()
  );
  assert_eq!(decode_node_layers(&raw)?.layer_li, vec![neighbor_li]);

  // The codec sorts and deduplicates, so a merge can never persist a duplicate
  // back-edge.
  let unsorted = [9_u64, 3, 9, 1];
  let raw = encode_node_layers(false, &[&unsorted])?;
  assert_eq!(decode_node_layers(&raw)?.layer_li, vec![vec![1, 3, 9]]);

  // A row without neighbors is still a valid merged node row.
  let empty_row = encode_node_layers(false, &[&[]])?;
  assert_eq!(
    decode_node_layers(&empty_row)?.layer_li,
    vec![Vec::<u64>::new()]
  );

  // Multi-layer encoding packs tombstone and all layers into one flat row.
  let multi = encode_node_layers(true, &[&[3, 1], &[], &[9, 4]])?;
  let decoded = decode_node_layers(&multi)?;
  assert!(decoded.tombstone);
  assert_eq!(decoded.layer_li, vec![vec![1, 3], Vec::new(), vec![4, 9]]);
  Ok(())
}

#[test]
fn config_v4_and_state_v4_are_persisted() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = spec(101);
    let mut index = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 8)?;
    index
      .put_node(1, &[0.0, 1.0], &[], TimeoutBudget::empty())
      .await?;
    index.enqueue(1, TimeoutBudget::empty()).await?;
    assert_eq!(index.flush_delta(8, TimeoutBudget::empty()).await?, 1);

    let meta = kv
      .get(&spec.meta_key()?, None, None)
      .await?
      .ok_or(Error::CorruptEntry("missing config row"))?;
    assert_eq!(meta.first(), Some(&4), "config row must be version 4");
    assert_eq!(meta.len(), 18, "config row without quant tag is 18 bytes");

    let state = kv
      .get(&spec.state_key()?, None, None)
      .await?
      .ok_or(Error::CorruptEntry("missing state row"))?;
    assert_eq!(state.first(), Some(&4), "state row must be version 4");
    assert_eq!(state.len(), 30, "state row must be fixed 30 bytes");
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn level_assignment_is_frozen_splitmix64() {
  fn expected(id: u64, m: usize, max_level: usize) -> usize {
    let mut hash = anydb_base::splitmix64(id);
    let m = m.max(2) as u64;
    let mut level = 0;
    while level < max_level && hash != 0 && hash.is_multiple_of(m) {
      level += 1;
      hash /= m;
    }
    level
  }
  for id in [0_u64, 1, 2, 7, 63, 1024, 65_535, u64::MAX] {
    assert_eq!(KvHnsw::node_level(id, 16, 12), expected(id, 16, 12));
    assert_eq!(KvHnsw::node_level(id, 4, 6), expected(id, 4, 6));
  }
  // The frozen mapping still produces a layered graph, not a flat one.
  assert!((0..1_000_u64).any(|id| KvHnsw::node_level(id, 16, 12) > 0));
}

#[test]
fn handle_mapping_round_trips_both_ways() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let mut index = KvHnswIndex::new(kv, spec(102), VectorMetric::L2, 8)?;
    let budget = TimeoutBudget::empty();
    let handle = Handle::Common(vec![0x80_u8, 0x00, 0x01, 0x2A]);
    seed_mapping(&index, 7, &handle, budget).await?;
    assert_eq!(
      index.handle_of_node(7, budget).await?,
      Some(handle.encode_handle())
    );
    assert_eq!(index.node_of_handle(&handle, budget).await?, Some(7));
    assert_eq!(index.handle_of_node(8, budget).await?, None);

    // Unbinding is the merge cleanup: a tombstoned node drops both mapping
    // rows in the same commit that drops its graph rows.
    index.mark_tombstone(7, budget).await?;
    assert_eq!(index.flush_delta(8, budget).await?, 1);
    assert_eq!(index.handle_of_node(7, budget).await?, None);
    assert_eq!(index.node_of_handle(&handle, budget).await?, None);
    Ok::<(), anydb_index::Error>(())
  })?;
  Ok(())
}

#[test]
fn delete_epoch_advances_and_hides_the_tombstoned_node() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = spec(103);
    let mut index = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 16)?;
    for node in 0..4_u64 {
      index
        .put_node(node, &[node as f32, 0.0], &[], TimeoutBudget::empty())
        .await?;
      index.enqueue(node, TimeoutBudget::empty()).await?;
    }
    assert_eq!(index.flush_delta(16, TimeoutBudget::empty()).await?, 4);
    let before = kv
      .get(&spec.state_key()?, None, None)
      .await?
      .ok_or(Error::CorruptEntry("missing state row"))?;
    let before_epoch = u64::from_le_bytes(
      before
        .get(14..22)
        .and_then(|chunk| chunk.try_into().ok())
        .ok_or(Error::CorruptEntry("short state row"))?,
    );
    assert_eq!(before_epoch, 0);

    index.mark_tombstone(1, TimeoutBudget::empty()).await?;
    assert_eq!(index.flush_delta(16, TimeoutBudget::empty()).await?, 1);
    let after = kv
      .get(&spec.state_key()?, None, None)
      .await?
      .ok_or(Error::CorruptEntry("missing state row"))?;
    let after_epoch = u64::from_le_bytes(
      after
        .get(14..22)
        .and_then(|chunk| chunk.try_into().ok())
        .ok_or(Error::CorruptEntry("short state row"))?,
    );
    assert!(
      after_epoch > before_epoch,
      "a cleaned tombstone must advance the deletion frontier"
    );

    let found = index
      .search(&[1.0, 0.0], 3, 8, TimeoutBudget::empty())
      .await?;
    assert!(!found.iter().any(|(id, _)| *id == 1));
    Ok::<(), anydb_index::Error>(())
  })?;
  Ok(())
}

#[test]
fn merge_prunes_back_edges_in_batched_passes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = spec(104);
    let mut index =
      KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 64)?.with_hnsw_params(2, 4);
    for node in 0..8_u64 {
      index
        .put_node(node, &[node as f32, 0.0], &[], TimeoutBudget::empty())
        .await?;
      index.enqueue(node, TimeoutBudget::empty()).await?;
    }
    assert_eq!(index.flush_delta(16, TimeoutBudget::empty()).await?, 8);

    for node in 0..8_u64 {
      let Some(raw) = kv.get(&spec.adjacency_key(node)?, None, None).await? else {
        continue;
      };
      let decoded = decode_node_layers(&raw)?;
      assert!(!decoded.tombstone);
      for (level, neighbor_li) in decoded.layer_li.iter().enumerate() {
        let degree = if level == 0 { 4 } else { 2 };
        assert!(
          neighbor_li.len() <= degree,
          "node {node} level {level} kept {} neighbors",
          neighbor_li.len()
        );
      }
    }
    let found = index
      .search(&[3.0, 0.0], 2, 8, TimeoutBudget::empty())
      .await?;
    assert_eq!(found.first().map(|(id, _)| *id), Some(3));
    Ok::<(), anydb_index::Error>(())
  })?;
  Ok(())
}
