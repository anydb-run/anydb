//! In-memory HNSW graph recall, update and tombstone tests.

use std::error;

use anydb_index::{Hnsw, VectorMetric};

type TestResult = Result<(), Box<dyn error::Error>>;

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

#[test]
fn hnsw_recall_match_brute_force_and_honour_tombstone() -> TestResult {
  let mut seed = 7_u64;
  let dim = 12;
  let count = 240_u64;
  let mut vector_li = Vec::new();
  let mut graph = Hnsw::new(VectorMetric::L2, 16, 64, 6);
  for id in 0..count {
    let vector = lcg_vector(&mut seed, dim);
    graph.insert(id, vector.clone())?;
    vector_li.push(vector);
  }
  let mut hit_n = 0;
  let mut total_n = 0;
  for id in 0..20_usize {
    let query = &vector_li[id];
    let found = graph.search(query, 8, 64)?;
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

  let nearest = graph.search(&vector_li[0], 1, 32)?;
  let removed = nearest.first().ok_or("no nearest neighbour")?.0;
  graph.remove(removed);
  let after = graph.search(&vector_li[0], 4, 32)?;
  assert!(!after.iter().any(|(id, _)| *id == removed));
  Ok(())
}

#[test]
fn hnsw_reject_dimension_mismatch_and_relink_update() -> TestResult {
  let mut graph = Hnsw::new(VectorMetric::L2, 8, 32, 4);
  graph.insert(1, vec![0.1, 0.2, 0.3, 0.4])?;
  assert!(graph.insert(2, vec![0.1, 0.2, 0.3]).is_err());
  assert!(graph.insert(3, Vec::new()).is_err());
  assert!(graph.search(&[0.1, 0.2, 0.3], 1, 8).is_err());

  graph.insert(2, vec![0.9, 0.8, 0.7, 0.6])?;
  graph.insert(2, vec![0.0, 0.0, 0.0, 0.1])?;
  assert_eq!(graph.len(), 2);
  let found = graph.search(&[0.0, 0.0, 0.0, 0.1], 1, 8)?;
  assert_eq!(found.first().map(|item| item.0), Some(2));
  Ok(())
}

#[test]
fn hnsw_tombstone_past_ef_returns_live_neighbor() -> TestResult {
  let mut graph = Hnsw::new(VectorMetric::L2, 8, 16, 4);
  for id in 0..30_u64 {
    let offset = id as f32 * 0.001;
    graph.insert(id, vec![offset, offset, offset, offset])?;
  }
  for id in 0..10_u64 {
    graph.remove(id);
  }
  let found = graph.search(&[0.0, 0.0, 0.0, 0.0], 3, 3)?;
  assert_eq!(found.len(), 3);
  assert!(found.iter().all(|(id, _)| *id >= 10));
  Ok(())
}

#[test]
fn cosine_zero_vector_does_not_poison_the_heap() -> TestResult {
  let mut graph = Hnsw::new(VectorMetric::Cosine, 8, 16, 4);
  graph.insert(1, vec![0.0, 0.0, 0.0])?;
  graph.insert(2, vec![1.0, 0.0, 0.0])?;
  graph.insert(3, vec![0.0, 1.0, 0.0])?;
  let found = graph.search(&[1.0, 0.0, 0.0], 2, 8)?;
  assert!(!found.is_empty());
  assert_eq!(found.first().map(|item| item.0), Some(2));
  Ok(())
}
