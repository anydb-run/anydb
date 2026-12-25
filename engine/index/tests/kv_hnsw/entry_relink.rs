//! Entry overwrite relinking and upper-level refresh tests.

use anydb_base::{IndexId, TimeoutBudget};
use anydb_index::{
  DEFAULT_HNSW_M, DEFAULT_HNSW_MAX_LEVEL, Error, KvHnsw, KvHnswIndex, NodeWrite, VectorMetric,
  decode_adjacency, decode_node_layers, decode_vector,
};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_spi_kv::KvStore;
use hio::MockRuntime;

use super::{CountingStore, TestResult, state_entry_at};

#[test]
fn entry_overwrite_relinks_and_refreshes_higher_levels() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let raw_kv = cluster.scoped_by_name("anydb")?;
    let kv = CountingStore::new(raw_kv.clone());
    let spec = KvHnsw {
      phys_table_id: 4096,
      index_id: IndexId::new(14),
    };
    let budget = TimeoutBudget::empty();
    let mut index = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 64)?;
    let entry = (0_u64..100_000)
      .find(|id| KvHnsw::node_level(*id, DEFAULT_HNSW_M, DEFAULT_HNSW_MAX_LEVEL) >= 2)
      .ok_or(Error::CorruptEntry("no level-2 node id"))?;
    let entry_level = KvHnsw::node_level(entry, DEFAULT_HNSW_M, DEFAULT_HNSW_MAX_LEVEL);
    let mut node_id_li = vec![entry];
    for id in 1_u64.. {
      if node_id_li.len() >= 32 {
        break;
      }
      if id != entry && KvHnsw::node_level(id, DEFAULT_HNSW_M, DEFAULT_HNSW_MAX_LEVEL) < 2 {
        node_id_li.push(id);
      }
    }
    let old_vector = [0.0_f32, 0.25, 0.0, 0.0];
    let new_vector = [7.0_f32, 0.0, 0.0, 0.0];
    let node_li: Vec<(u64, Vec<f32>)> = node_id_li
      .iter()
      .enumerate()
      .map(|(pos, &node)| {
        let vector = if node == entry {
          old_vector.to_vec()
        } else {
          vec![
            (pos as f32 * 0.5) - 4.0,
            ((pos as f32 * 7.0) % 5.0) - 2.0,
            1.0,
            0.0,
          ]
        };
        (node, vector)
      })
      .collect();
    let write_li: Vec<NodeWrite<'_>> = node_li
      .iter()
      .map(|(node, vector)| NodeWrite {
        node: *node,
        vector,
        neighbor_li: &[],
      })
      .collect();
    let txn_before = kv.commit_cnt();
    index.put_and_enqueue_batch(&write_li, budget).await?;
    assert_eq!(kv.commit_cnt() - txn_before, 1);
    assert_eq!(index.flush_delta(64, budget).await?, node_li.len());
    assert_eq!(state_entry_at(&raw_kv, &spec).await?, Some(entry));
    let old_level0 = decode_adjacency(
      &raw_kv
        .get(&spec.adjacency_key(entry)?, None, None)
        .await?
        .ok_or(Error::CorruptEntry("entry lost its level-0 row"))?,
    )?;
    assert!(
      !old_level0.is_empty(),
      "the entry must own level-0 neighbors before the overwrite"
    );

    let rewrite = [NodeWrite {
      node: entry,
      vector: &new_vector,
      neighbor_li: &[],
    }];
    let txn_before = kv.commit_cnt();
    index.put_and_enqueue_batch(&rewrite, budget).await?;
    assert_eq!(
      kv.commit_cnt() - txn_before,
      1,
      "an entry overwrite is one atomic transaction"
    );
    let adj_after_rewrite = raw_kv
      .get(&spec.adjacency_key(entry)?, None, None)
      .await?
      .ok_or(Error::CorruptEntry("entry adjacency row vanished"))?;
    let layers_after_rewrite = decode_node_layers(&adj_after_rewrite)?;
    assert_eq!(
      layers_after_rewrite
        .layer_li
        .first()
        .cloned()
        .unwrap_or_default(),
      old_level0,
      "the write must keep the existing level-0 adjacency for the merge"
    );
    assert_eq!(
      decode_vector(
        &raw_kv
          .get(&spec.vector_key(entry)?, None, None)
          .await?
          .ok_or(Error::CorruptEntry("entry vector row vanished"))?,
      )?,
      new_vector
    );
    assert!(
      !layers_after_rewrite.tombstone,
      "an overwrite must leave the node live"
    );
    assert!(
      layers_after_rewrite.layer_li.len() > entry_level,
      "merged row must keep all layers 0..={entry_level}"
    );
    let cached = index
      .upper()
      .get(0, entry)
      .ok_or(Error::CorruptEntry("level-0 cache missed"))?;
    assert_eq!(cached.as_ref(), old_level0.as_slice());
    assert!(
      index.upper().get(1, entry).is_none(),
      "an overwrite must drop stale cached upper levels"
    );

    assert_eq!(index.flush_delta(64, budget).await?, 1);
    assert_eq!(state_entry_at(&raw_kv, &spec).await?, Some(entry));
    let merged_raw = raw_kv
      .get(&spec.adjacency_key(entry)?, None, None)
      .await?
      .ok_or(Error::CorruptEntry(
        "entry lost its adjacency row after merge",
      ))?;
    let merged_layers = decode_node_layers(&merged_raw)?;
    assert!(
      !merged_layers.layer_li.first().is_none_or(Vec::is_empty),
      "the merge must relink the overwritten entry"
    );
    assert!(
      merged_layers.layer_li.len() > entry_level,
      "merged row must keep upper layers 0..={entry_level}"
    );
    let found = index.search(&new_vector, 4, 32, budget).await?;
    assert_eq!(found.first().map(|(id, _)| *id), Some(entry));
    for (node, vector) in &node_li {
      if *node == entry {
        continue;
      }
      let found = index.search(vector, 4, 32, budget).await?;
      assert!(
        found.iter().any(|(id, _)| id == node),
        "node {node} missing from search result {found:?}"
      );
    }

    // The single-node write path keeps the same invariants before and after
    // the merge, so `put_node` followed by `enqueue` also relinks the entry.
    let third_vector = [0.0_f32, 9.0, 0.0, 0.0];
    index.put_node(entry, &third_vector, &[], budget).await?;
    let put_raw = raw_kv
      .get(&spec.adjacency_key(entry)?, None, None)
      .await?
      .ok_or(Error::CorruptEntry(
        "entry lost its adjacency row after put_node",
      ))?;
    let put_layers = decode_node_layers(&put_raw)?;
    assert!(
      !put_layers.layer_li.first().is_none_or(Vec::is_empty),
      "put_node must keep the existing level-0 adjacency"
    );
    assert!(index.upper().get(1, entry).is_none());
    assert!(
      put_layers.layer_li.len() > entry_level,
      "put_node must keep upper layers 0..={entry_level}"
    );
    index.enqueue(entry, budget).await?;
    assert_eq!(index.flush_delta(64, budget).await?, 1);
    let found = index.search(&third_vector, 4, 32, budget).await?;
    assert_eq!(found.first().map(|(id, _)| *id), Some(entry));
    Ok::<(), Error>(())
  })?;
  Ok(())
}
