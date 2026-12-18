//! HNSW entry recovery across tombstoned neighborhoods and delta visibility.

use std::error;

use anydb_base::{IndexId, TimeoutBudget};
use anydb_index::{Error, KvHnsw, KvHnswIndex, VectorMetric};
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

fn lcg_vector(seed: &mut u64, dim: usize) -> Vec<f32> {
  (0..dim)
    .map(|_| {
      *seed = seed
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(1_442_695_040_888_963_407);
      let value = (*seed >> 40) as f32 / (1_u32 << 24) as f32;
      value - 0.5
    })
    .collect()
}

fn squared_distance(left: &[f32], right: &[f32]) -> f64 {
  left
    .iter()
    .zip(right)
    .map(|(left, right)| {
      let diff = f64::from(*left) - f64::from(*right);
      diff * diff
    })
    .sum()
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
fn r9k9a_entry_recovers_after_tombstoning_entry_and_300_neighbors() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec.clone());
    let spec = spec(9111);
    let mut index = KvHnswIndex::new(kv, spec.clone(), VectorMetric::L2, 64)?;
    let budget = TimeoutBudget::empty();
    let mut seed = 19_u64;
    let dim = 4;
    let count = 340_u64;
    let mut vector_li = Vec::with_capacity(count as usize);
    for id in 0..count {
      let vector = lcg_vector(&mut seed, dim);
      index.put_node(id, &vector, &[], budget).await?;
      index.enqueue(id, budget).await?;
      vector_li.push(vector);
    }
    flush_all(&mut index).await?;

    let ts = cluster.tso_one();
    let raw = cluster
      .get_value(&codec.pack_key(&spec.state_key()?), ts)
      .ok_or(Error::CorruptEntry("missing hnsw state row"))?;
    let entry = state_entry(&raw)?.ok_or(Error::CorruptEntry("graph has no entry"))?;
    let entry_vector = &vector_li[entry as usize];

    // Tombstone the entry and its 300 nearest vectors so the old bounded
    // breadth-first fallback cannot reach a live node before its cap.
    let mut order: Vec<u64> = (0..count).collect();
    order.sort_by(|left, right| {
      squared_distance(entry_vector, &vector_li[*left as usize])
        .total_cmp(&squared_distance(entry_vector, &vector_li[*right as usize]))
    });
    let deleted: Vec<u64> = order.into_iter().take(301).collect();
    assert!(deleted.contains(&entry));
    for node in &deleted {
      index.mark_tombstone(*node, budget).await?;
    }
    flush_all(&mut index).await?;

    let ts = cluster.tso_one();
    let raw = cluster
      .get_value(&codec.pack_key(&spec.state_key()?), ts)
      .ok_or(Error::CorruptEntry("missing hnsw state row"))?;
    let new_entry = state_entry(&raw)?.ok_or(Error::CorruptEntry("entry was cleared"))?;
    assert!(!deleted.contains(&new_entry));

    let live = (0..count)
      .find(|node| !deleted.contains(node))
      .ok_or(Error::CorruptEntry("no live node left"))?;
    let query = &vector_li[live as usize];
    let found = index.search(query, 4, 16, budget).await?;
    assert!(!found.is_empty());
    assert!(found.iter().all(|(id, _)| !deleted.contains(id)));
    assert_eq!(found.first().map(|(id, _)| *id), Some(live));
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn r9k9a_unflushed_insert_visible_and_empty_state_clears_entry() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec.clone());
    let spec = spec(9112);
    let mut index = KvHnswIndex::new(kv, spec.clone(), VectorMetric::L2, 32)?;
    let budget = TimeoutBudget::empty();
    let base = [0.0_f32, 0.0, 0.0, 0.0];
    let fresh = [0.2_f32, 0.2, 0.2, 0.2];
    index.put_node(1, &base, &[], budget).await?;
    index.enqueue(1, budget).await?;
    flush_all(&mut index).await?;

    // Node 2 is persisted and queued but never merged into the graph.
    index.put_node(2, &fresh, &[], budget).await?;
    index.enqueue(2, budget).await?;
    let found = index.search(&fresh, 1, 8, budget).await?;
    assert_eq!(found.first().map(|(id, _)| *id), Some(2));

    index.mark_tombstone(1, budget).await?;
    index.mark_tombstone(2, budget).await?;
    flush_all(&mut index).await?;
    let ts = cluster.tso_one();
    let raw = cluster
      .get_value(&codec.pack_key(&spec.state_key()?), ts)
      .ok_or(Error::CorruptEntry("missing hnsw state row"))?;
    assert_eq!(state_entry(&raw)?, None);
    let found = index.search(&fresh, 1, 8, budget).await?;
    assert!(found.is_empty());
    Ok::<(), Error>(())
  })?;
  Ok(())
}
