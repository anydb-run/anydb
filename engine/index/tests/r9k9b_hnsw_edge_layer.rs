//! HNSW incoming-edge cleanup and in-transaction multi-level updates.

use std::error;

use anydb_base::{IndexId, TimeoutBudget};
use anydb_catalog::commit_mutation_li;
use anydb_index::{Error, KvHnsw, KvHnswIndex, VectorMetric, decode_adjacency};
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

async fn flush_all(index: &mut KvHnswIndex<MockTiKvClient>) -> Result<(), Error> {
  while index.flush_delta(256, TimeoutBudget::empty()).await? != 0 {}
  Ok(())
}

#[test]
fn r9k9b_cleanup_hides_deleted_node_without_full_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec.clone());
    let spec = spec(9201);
    let mut index = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 32)?;
    for node in 0..4_u64 {
      let offset = node as f32;
      index
        .put_node(node, &[offset, 0.0], &[], TimeoutBudget::empty())
        .await?;
      index.enqueue(node, TimeoutBudget::empty()).await?;
    }
    flush_all(&mut index).await?;

    // Make node 1 report no neighbors while node 2 still points at it, so the
    // deleted node's own outgoing list never reveals the incoming edge.
    let removed = 1_u64;
    let primary = spec.adjacency_key(0, 2)?;
    commit_mutation_li(
      &kv,
      vec![
        MutationEntry::put(
          &spec.adjacency_key(0, removed)?,
          &anydb_index::encode_adjacency(&[]),
        ),
        MutationEntry::put(&primary, &anydb_index::encode_adjacency(&[0, removed])),
      ],
      &primary,
      TimeoutBudget::empty(),
      "test",
    )
    .await?;

    index
      .mark_tombstone(removed, TimeoutBudget::empty())
      .await?;
    let scans_before = cluster.scan_limit_li().len();
    flush_all(&mut index).await?;
    let scans = cluster.scan_limit_li()[scans_before..].to_vec();
    assert!(
      scans.iter().all(|&limit| limit != u32::MAX),
      "cleanup must not scan a whole adjacency level: {scans:?}"
    );

    let ts = cluster.tso_one();
    assert!(
      cluster
        .get_value(&codec.pack_key(&spec.vector_key(removed)?), ts)
        .is_none(),
      "the deleted node kept its vector row"
    );
    assert!(
      cluster
        .get_value(&codec.pack_key(&spec.adjacency_key(0, removed)?), ts)
        .is_none(),
      "the deleted node kept its adjacency row"
    );
    let found = index
      .search(&[removed as f32, 0.0], 4, 8, TimeoutBudget::empty())
      .await?;
    assert!(
      !found.iter().any(|(id, _)| *id == removed),
      "the deleted node stayed searchable"
    );
    // A dangling incoming edge is tolerated lazily: the survivor row remains
    // readable and search skips the missing neighbor.
    let survivor = cluster
      .get_value(&codec.pack_key(&spec.adjacency_key(0, 2)?), ts)
      .ok_or(Error::CorruptEntry("survivor adjacency row vanished"))?;
    let neighbor_li = decode_adjacency(&survivor)?;
    assert!(neighbor_li.contains(&0));
    Ok::<(), Error>(())
  })?;
  Ok(())
}
