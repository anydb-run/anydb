//! Tombstone visibility, bounded cleanup and entry recovery tests.

use anydb_base::{IndexId, TimeoutBudget, strinc};
use anydb_catalog::commit_mutation_li;
use anydb_index::{Error, KvHnsw, KvHnswIndex, VectorMetric, encode_adjacency, encode_vector};
use anydb_kv::MutationEntry;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

use super::{TestResult, state_entry_at};

#[test]
fn hnsw_tombstone_cleanup_removes_rows_and_migrates_entry() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec.clone());
    let spec = KvHnsw {
      phys_table_id: 1024,
      index_id: IndexId::new(22),
      scope_id: None,
    };
    let mut index = KvHnswIndex::new(kv, spec.clone(), VectorMetric::L2, 64)?;
    for node in 7..11_u64 {
      let offset = (node - 7) as f32 * 0.01;
      index
        .put_node(node, &[offset, offset], &[], TimeoutBudget::empty())
        .await?;
      index.enqueue(node, TimeoutBudget::empty()).await?;
    }
    assert_eq!(index.flush_delta(16, TimeoutBudget::empty()).await?, 4);
    let ts = cluster.tso_one();
    // The entry is the live node with the highest frozen level, not simply the
    // first inserted node.
    let removed = state_entry_at(&cluster, &codec, &spec, ts)?
      .ok_or(Error::CorruptEntry("missing graph entry"))?;
    assert!(
      cluster
        .get_value(&codec.pack_key(&spec.vector_key(removed)?), ts)
        .is_some()
    );

    index
      .mark_tombstone(removed, TimeoutBudget::empty())
      .await?;
    let ts = cluster.tso_one();
    assert!(
      cluster
        .get_value(&codec.pack_key(&spec.tombstone_key(removed)?), ts)
        .is_some()
    );
    assert_eq!(index.flush_delta(16, TimeoutBudget::empty()).await?, 1);
    let ts = cluster.tso_one();

    let base = spec.base_prefix()?;
    let end = strinc(&base).ok_or(Error::CorruptEntry("scope has no upper bound"))?;
    let packed = codec.pack_range(&base, &end);
    let pair_li = cluster.scan_range(&packed.start, &packed.end, ts, 1_000);
    let node_bytes = KvHnsw::scatter(removed).to_be_bytes();
    let leftover = pair_li.iter().any(|(physical, _)| {
      codec
        .strip_key(physical)
        .is_ok_and(|logical| logical.ends_with(&node_bytes))
    });
    assert!(!leftover, "tombstoned node rows were not cleaned");

    let entry = state_entry_at(&cluster, &codec, &spec, ts)?;
    assert_ne!(entry, Some(removed));
    assert!(entry.is_some(), "entry was not migrated to a live node");

    let found = index
      .search(&[0.0, 0.0], 3, 8, TimeoutBudget::empty())
      .await?;
    assert!(!found.iter().any(|(id, _)| *id == removed));
    assert!(!found.is_empty());
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn tombstone_cleanup_hides_removed_node_without_full_level_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let spec = KvHnsw {
      phys_table_id: 1024,
      index_id: IndexId::new(52),
      scope_id: None,
    };
    let mut index = KvHnswIndex::new(
      MockTiKvClient::new(cluster.clone(), codec.clone()),
      spec.clone(),
      VectorMetric::L2,
      16,
    )?;
    for node in 0..4_u64 {
      let offset = node as f32;
      index
        .put_node(node, &[offset, 0.0], &[], TimeoutBudget::empty())
        .await?;
      index.enqueue(node, TimeoutBudget::empty()).await?;
    }
    index.flush_delta(16, TimeoutBudget::empty()).await?;
    let removed = 1_u64;
    index
      .mark_tombstone(removed, TimeoutBudget::empty())
      .await?;
    let scan_before = cluster.scan_limit_li().len();
    index.flush_delta(16, TimeoutBudget::empty()).await?;
    let scan_li = cluster.scan_limit_li()[scan_before..].to_vec();
    assert!(
      scan_li.iter().all(|&limit| limit <= 16),
      "cleanup scanned beyond its delta batch: {scan_li:?}"
    );
    let ts = cluster.tso_one();
    assert!(
      cluster
        .get_value(&codec.pack_key(&spec.adjacency_key(0, removed)?), ts)
        .is_none(),
      "the removed node kept its adjacency row"
    );
    let found = index
      .search(&[removed as f32, 0.0], 4, 8, TimeoutBudget::empty())
      .await?;
    assert!(
      !found.iter().any(|(id, _)| *id == removed),
      "the removed node stayed visible"
    );
    assert!(found.iter().any(|(id, _)| *id != removed));
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn cached_rows_observe_a_cross_instance_tombstone() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let spec = KvHnsw {
      phys_table_id: 1024,
      index_id: IndexId::new(61),
      scope_id: None,
    };
    let mut left = KvHnswIndex::new(
      MockTiKvClient::new(cluster.clone(), codec.clone()),
      spec.clone(),
      VectorMetric::L2,
      16,
    )?;
    for node in 0..4_u64 {
      let offset = node as f32;
      left
        .put_node(node, &[offset, 0.0], &[], TimeoutBudget::empty())
        .await?;
      left.enqueue(node, TimeoutBudget::empty()).await?;
    }
    assert_eq!(left.flush_delta(16, TimeoutBudget::empty()).await?, 4);
    // Warm both read-through caches on the first writer.
    let found = left
      .search(&[0.0, 0.0], 4, 8, TimeoutBudget::empty())
      .await?;
    assert!(found.iter().any(|(id, _)| *id == 1));

    // A second writer commits the tombstone without merging it yet, so the
    // tombstone row is the only deletion signal visible to the first writer.
    let mut right = KvHnswIndex::new(
      MockTiKvClient::new(cluster.clone(), codec.clone()),
      spec.clone(),
      VectorMetric::L2,
      16,
    )?;
    right.mark_tombstone(1, TimeoutBudget::empty()).await?;
    let found = left
      .search(&[0.0, 0.0], 4, 8, TimeoutBudget::empty())
      .await?;
    assert!(
      !found.iter().any(|(id, _)| *id == 1),
      "a cached node ignored a tombstone committed by another writer"
    );
    assert!(found.iter().any(|(id, _)| *id == 0));
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn tombstone_is_invisible_and_queued_until_flush() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let spec = KvHnsw {
      phys_table_id: 1024,
      index_id: IndexId::new(62),
      scope_id: None,
    };
    let mut index = KvHnswIndex::new(
      MockTiKvClient::new(cluster.clone(), codec.clone()),
      spec.clone(),
      VectorMetric::L2,
      16,
    )?;
    for node in 0..3_u64 {
      let offset = node as f32;
      index
        .put_node(node, &[offset, 0.0], &[], TimeoutBudget::empty())
        .await?;
      index.enqueue(node, TimeoutBudget::empty()).await?;
    }
    assert_eq!(index.flush_delta(16, TimeoutBudget::empty()).await?, 3);
    let found = index
      .search(&[0.0, 0.0], 3, 8, TimeoutBudget::empty())
      .await?;
    assert!(found.iter().any(|(id, _)| *id == 1));

    index.mark_tombstone(1, TimeoutBudget::empty()).await?;
    assert_eq!(index.delta_len(), 1);
    let found = index
      .search(&[0.0, 0.0], 3, 8, TimeoutBudget::empty())
      .await?;
    assert!(
      !found.iter().any(|(id, _)| *id == 1),
      "a tombstoned node stayed visible behind the vector cache"
    );
    assert_eq!(index.flush_delta(16, TimeoutBudget::empty()).await?, 1);
    assert_eq!(index.delta_len(), 0);
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn merge_recovers_entry_through_tombstoned_neighbors() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec.clone());
    let spec = KvHnsw {
      phys_table_id: 1024,
      index_id: IndexId::new(31),
      scope_id: None,
    };

    // Persist two chains `0 - 1 - 3` and `0 - 2 - 4` by hand. The state entry
    // is 0 and both direct neighbors 1 and 2 are tombstoned, so the live
    // nodes 3 and 4 are only reachable two hops away from the entry.
    let mut mutation_li = Vec::new();
    for node in 0..5_u64 {
      let vector = [node as f32, 0.0];
      mutation_li.push(MutationEntry::put(
        &spec.vector_key(node)?,
        &encode_vector(&vector)?,
      ));
    }
    for (node, neighbor_li) in [
      (0_u64, vec![1_u64, 2]),
      (1, vec![3]),
      (2, vec![4]),
      (3, vec![1]),
      (4, vec![2]),
    ] {
      mutation_li.push(MutationEntry::put(
        &spec.adjacency_key(0, node)?,
        &encode_adjacency(&neighbor_li),
      ));
    }
    for node in 0..3_u64 {
      mutation_li.push(MutationEntry::put(
        &spec.tombstone_key(node)?,
        &1_u64.to_be_bytes(),
      ));
      mutation_li.push(MutationEntry::put(&spec.delta_key(node)?, &[1_u8]));
    }
    let state_key = spec.state_key()?;
    let mut state = vec![3_u8];
    state.extend_from_slice(&0_u32.to_le_bytes());
    state.extend_from_slice(&0_u64.to_be_bytes());
    state.push(1);
    state.extend_from_slice(&0_u64.to_be_bytes());
    state.extend_from_slice(&0_u64.to_be_bytes());
    mutation_li.push(MutationEntry::put(&state_key, &state));
    commit_mutation_li(&kv, mutation_li, &state_key, TimeoutBudget::empty(), "test").await?;

    let mut index = KvHnswIndex::new(kv, spec.clone(), VectorMetric::L2, 64)?;
    assert_eq!(index.flush_delta(16, TimeoutBudget::empty()).await?, 3);
    let entry = state_entry_at(&cluster, &codec, &spec, cluster.tso_one())?;
    assert!(
      matches!(entry, Some(3) | Some(4)),
      "state entry was not recovered: {entry:?}"
    );
    Ok::<(), Error>(())
  })?;
  Ok(())
}
