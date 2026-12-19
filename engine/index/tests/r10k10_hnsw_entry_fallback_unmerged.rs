//! HNSW entry recovery must ignore unmerged delta nodes while a merged graph
//! still has live vectors.

use std::{error, iter};

use anydb_base::{IndexId, TimeoutBudget};
use anydb_catalog::commit_mutation_li;
use anydb_index::{
  DEFAULT_HNSW_M, DEFAULT_HNSW_MAX_LEVEL, Error, KvHnsw, KvHnswIndex, VectorMetric,
  decode_adjacency, encode_adjacency,
};
use anydb_kv::MutationEntry;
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

fn level_nodes(start: u64, level: usize, count: usize) -> Vec<u64> {
  (start..)
    .filter(|node| KvHnsw::node_level(*node, DEFAULT_HNSW_M, DEFAULT_HNSW_MAX_LEVEL) == level)
    .take(count)
    .collect()
}

/// Extracts the persisted entry node from the raw state row.
fn state_entry(raw: &[u8]) -> Result<Option<u64>, Error> {
  match raw.get(13).copied() {
    Some(0) => Ok(None),
    Some(1) => raw
      .get(14..22)
      .and_then(|chunk| <[u8; 8]>::try_from(chunk).ok())
      .map(|chunk| Some(u64::from_be_bytes(chunk)))
      .ok_or(Error::CorruptEntry("hnsw state entry width")),
    _ => Err(Error::CorruptEntry("hnsw state entry flag")),
  }
}

async fn flush_all(index: &mut KvHnswIndex<MockTiKvClient>) -> Result<(), Error> {
  while index.flush_delta(256, TimeoutBudget::empty()).await? != 0 {}
  Ok(())
}

#[test]
fn r10k10_fallback_skips_unmerged_high_level_delta() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec.clone());
    let spec = spec(10101);
    let mut index = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 4)?;
    let budget = TimeoutBudget::empty();
    let node_li = level_nodes(0, 0, 105);
    for (offset, node) in node_li.iter().enumerate() {
      index
        .put_node(*node, &[offset as f32, 0.0, 0.0, 0.0], &[], budget)
        .await?;
      index.enqueue(*node, budget).await?;
    }
    flush_all(&mut index).await?;

    let ts = cluster.tso_one();
    let entry = cluster
      .get_value(&codec.pack_key(&spec.state_key()?), ts)
      .ok_or(Error::CorruptEntry("missing hnsw state row"))
      .and_then(|raw| state_entry(&raw))?
      .ok_or(Error::CorruptEntry("graph has no entry"))?;
    // Keep 100 merged live nodes and 4 extra nodes used only as the entry's
    // doomed neighbors, so deleting the entry and its neighborhood leaves 100.
    let extra_li: Vec<u64> = node_li
      .iter()
      .copied()
      .filter(|node| *node != entry)
      .take(4)
      .collect();
    let live_li: Vec<u64> = node_li
      .iter()
      .copied()
      .filter(|node| *node != entry && !extra_li.contains(node))
      .collect();
    assert_eq!(live_li.len(), 100);

    // Point the entry at nodes that will all be tombstoned in the same batch.
    let primary = spec.adjacency_key(0, entry)?;
    commit_mutation_li(
      &kv,
      vec![MutationEntry::put(
        &primary,
        &encode_adjacency(&extra_li),
      )],
      &primary,
      budget,
      "test",
    )
    .await?;
    // Drop the handle so no warm adjacency row hides the rewritten entry.
    drop(index);
    let mut index = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 4)?;
    for node in iter::once(entry).chain(extra_li.iter().copied()) {
      index.mark_tombstone(node, budget).await?;
    }

    // A high-level node persisted but never merged must not become the entry.
    let pending = (2000..)
      .find(|node| KvHnsw::node_level(*node, DEFAULT_HNSW_M, DEFAULT_HNSW_MAX_LEVEL) >= 1)
      .ok_or(Error::CorruptEntry("no high-level node id"))?;
    let pending_vector = [200.0_f32, 0.0, 0.0, 0.0];
    index.put_node(pending, &pending_vector, &[], budget).await?;
    index.enqueue(pending, budget).await?;

    let mut expected: Vec<u64> = live_li.clone();
    expected.push(pending);
    let probe = |results: &[(u64, f64)]| -> Vec<u64> {
      let mut found: Vec<u64> = results.iter().map(|(node, _)| *node).collect();
      found.sort_unstable();
      found
    };
    let mut expected_sorted = expected.clone();
    expected_sorted.sort_unstable();

    let before = index
      .search(&pending_vector, expected.len(), 512, budget)
      .await?;
    assert_eq!(probe(&before), expected_sorted);

    assert_eq!(index.flush_delta(128, budget).await?, 6);
    let ts = cluster.tso_one();
    let raw = cluster
      .get_value(&codec.pack_key(&spec.state_key()?), ts)
      .ok_or(Error::CorruptEntry("missing hnsw state row"))?;
    let new_entry = state_entry(&raw)?.ok_or(Error::CorruptEntry("entry was cleared"))?;
    assert!(
      live_li.contains(&new_entry) || new_entry == pending,
      "entry {new_entry} is not a live merged node"
    );

    let adjacency = cluster
      .get_value(&codec.pack_key(&spec.adjacency_key(0, pending)?), ts)
      .ok_or(Error::CorruptEntry("merged pending node has no adjacency row"))?;
    assert!(
      !decode_adjacency(&adjacency)?.is_empty(),
      "the merged pending node was not linked into the graph"
    );

    let after = index
      .search(&pending_vector, expected.len(), 512, budget)
      .await?;
    assert_eq!(probe(&after), expected_sorted);
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn r10k10_pending_only_graph_still_recovers_an_entry() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec.clone());
    let spec = spec(10102);
    let mut index = KvHnswIndex::new(kv, spec.clone(), VectorMetric::L2, 4)?;
    let budget = TimeoutBudget::empty();
    let old_entry = level_nodes(0, 0, 1)[0];
    index
      .put_node(old_entry, &[0.0, 0.0, 0.0, 0.0], &[], budget)
      .await?;
    index.enqueue(old_entry, budget).await?;
    flush_all(&mut index).await?;

    // The only merged node is tombstoned and the only live node is still
    // queued, so the fallback must promote that pending node instead of None.
    index.mark_tombstone(old_entry, budget).await?;
    let pending = (2000..)
      .find(|node| KvHnsw::node_level(*node, DEFAULT_HNSW_M, DEFAULT_HNSW_MAX_LEVEL) >= 1)
      .ok_or(Error::CorruptEntry("no high-level node id"))?;
    let vector = [1.0_f32, 0.0, 0.0, 0.0];
    index.put_node(pending, &vector, &[], budget).await?;
    index.enqueue(pending, budget).await?;

    let found = index.search(&vector, 1, 8, budget).await?;
    assert_eq!(found.first().map(|(node, _)| *node), Some(pending));
    assert_eq!(index.flush_delta(16, budget).await?, 2);
    let ts = cluster.tso_one();
    let raw = cluster
      .get_value(&codec.pack_key(&spec.state_key()?), ts)
      .ok_or(Error::CorruptEntry("missing hnsw state row"))?;
    assert_eq!(state_entry(&raw)?, Some(pending));
    Ok::<(), Error>(())
  })?;
  Ok(())
}
