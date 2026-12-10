//! KV-backed HNSW recall, update and tombstone tests.
use anydb_kv_mock::{MockCluster, MockTiKvClient};

use std::error;

use anydb_base::{IndexId, TimeoutBudget};
use anydb_index::{Error, KvHnsw, KvHnswIndex, VectorMetric};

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

async fn flush_all(index: &mut KvHnswIndex<MockTiKvClient>) -> Result<(), Error> {
  while index.flush_delta(256, TimeoutBudget::empty()).await? != 0 {}
  Ok(())
}

#[test]
fn hnsw_recall_match_brute_force_and_honour_tombstone() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster, codec);
    let mut seed = 7_u64;
    let dim = 12;
    let count = 240_u64;
    let mut vector_li = Vec::new();
    let mut index = KvHnswIndex::new(kv, spec(41), VectorMetric::L2, 256)?;
    for id in 0..count {
      let vector = lcg_vector(&mut seed, dim);
      index
        .put_node(id, &vector, &[], TimeoutBudget::empty())
        .await?;
      index.enqueue(id, TimeoutBudget::empty()).await?;
      vector_li.push(vector);
    }
    flush_all(&mut index).await?;
    let mut hit_n = 0;
    let mut total_n = 0;
    for id in 0..20_usize {
      let query = &vector_li[id];
      let found = index.search(query, 8, 64, TimeoutBudget::empty()).await?;
      let mut truth: Vec<(u64, f64)> = vector_li
        .iter()
        .enumerate()
        .map(|(index, vector)| (index as u64, squared_distance(query, vector)))
        .collect();
      truth.sort_by(|left, right| left.1.total_cmp(&right.1));
      truth.truncate(8);
      for (candidate, _) in &found {
        if truth.iter().any(|(id, _)| id == candidate) {
          hit_n += 1;
        }
      }
      total_n += 8;
    }
    let recall = hit_n as f64 / total_n as f64;
    assert!(recall >= 0.8, "recall too low: {recall}");

    let nearest = index
      .search(&vector_li[0], 1, 32, TimeoutBudget::empty())
      .await?;
    let removed = nearest
      .first()
      .ok_or(Error::CorruptEntry("no nearest neighbour"))?
      .0;
    index
      .mark_tombstone(removed, TimeoutBudget::empty())
      .await?;
    flush_all(&mut index).await?;
    let after = index
      .search(&vector_li[0], 4, 32, TimeoutBudget::empty())
      .await?;
    assert!(!after.iter().any(|(id, _)| *id == removed));
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn hnsw_reject_dimension_mismatch_and_relink_update() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster, codec);
    let mut index = KvHnswIndex::new(kv, spec(42), VectorMetric::L2, 32)?;
    index
      .put_node(1, &[0.1, 0.2, 0.3, 0.4], &[], TimeoutBudget::empty())
      .await?;
    index.enqueue(1, TimeoutBudget::empty()).await?;
    assert!(
      index
        .put_node(2, &[0.1, 0.2, 0.3], &[], TimeoutBudget::empty())
        .await
        .is_err()
    );
    assert!(
      index
        .put_node(3, &[], &[], TimeoutBudget::empty())
        .await
        .is_err()
    );
    assert!(
      index
        .search(&[0.1, 0.2, 0.3], 1, 8, TimeoutBudget::empty())
        .await
        .is_err()
    );

    index
      .put_node(2, &[0.9, 0.8, 0.7, 0.6], &[], TimeoutBudget::empty())
      .await?;
    index.enqueue(2, TimeoutBudget::empty()).await?;
    index
      .put_node(2, &[0.0, 0.0, 0.0, 0.1], &[], TimeoutBudget::empty())
      .await?;
    index.enqueue(2, TimeoutBudget::empty()).await?;
    flush_all(&mut index).await?;
    let found = index
      .search(&[0.0, 0.0, 0.0, 0.1], 8, 16, TimeoutBudget::empty())
      .await?;
    assert_eq!(found.first().map(|item| item.0), Some(2));
    assert_eq!(found.len(), 2);
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn hnsw_tombstone_past_ef_returns_live_neighbor() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster, codec);
    let mut index = KvHnswIndex::new(kv, spec(43), VectorMetric::L2, 32)?;
    for id in 0..30_u64 {
      let offset = id as f32 * 0.001;
      index
        .put_node(
          id,
          &[offset, offset, offset, offset],
          &[],
          TimeoutBudget::empty(),
        )
        .await?;
      index.enqueue(id, TimeoutBudget::empty()).await?;
    }
    flush_all(&mut index).await?;
    for id in 0..10_u64 {
      index.mark_tombstone(id, TimeoutBudget::empty()).await?;
    }
    flush_all(&mut index).await?;
    let found = index
      .search(&[0.0, 0.0, 0.0, 0.0], 3, 3, TimeoutBudget::empty())
      .await?;
    assert_eq!(found.len(), 3);
    assert!(found.iter().all(|(id, _)| *id >= 10));
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn cosine_zero_vector_does_not_poison_the_heap() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster, codec);
    let mut index = KvHnswIndex::new(kv, spec(44), VectorMetric::Cosine, 32)?;
    for (id, vector) in [
      (1_u64, vec![0.0, 0.0, 0.0]),
      (2, vec![1.0, 0.0, 0.0]),
      (3, vec![0.0, 1.0, 0.0]),
    ] {
      index
        .put_node(id, &vector, &[], TimeoutBudget::empty())
        .await?;
      index.enqueue(id, TimeoutBudget::empty()).await?;
    }
    flush_all(&mut index).await?;
    let found = index
      .search(&[1.0, 0.0, 0.0], 2, 8, TimeoutBudget::empty())
      .await?;
    assert!(!found.is_empty());
    assert_eq!(found.first().map(|item| item.0), Some(2));
    Ok::<(), Error>(())
  })?;
  Ok(())
}
