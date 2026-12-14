//! HNSW mapping backfill and the no-silent-reuse policy for pre-mapping
//! graphs: resumable adoption, dual-prefix consistency, tombstone and foreign
//! reverse skipping, and the integer adoption of [`bind_node`].

use std::error;

use anydb_base::{IndexId, SQLSTATE_SERIALIZATION_FAILURE, TimeoutBudget};
use anydb_catalog::commit_mutation_li;
use anydb_index::{
  BACKFILL_TAG, Error, Handle, HandleSpace, KvHnsw, KvHnswIndex, NODE_PROBE_MAX, REVERSE_TAG,
  VectorMetric, probe_node_id,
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

/// Plants one pre-mapping graph node: graph rows exist, mapping rows do not.
///
/// The vector value is `[node, 1]`, so a surviving legacy row keeps an
/// identifiable payload in every assertion that guards it.
async fn plant_legacy_node(
  index: &mut KvHnswIndex<MockTiKvClient>,
  node: u64,
  budget: TimeoutBudget,
) -> Result<(), Error> {
  index.put_node(node, &[node as f32, 1.0], &[], budget).await
}

/// Reverse mapping key of one integer handle, built from the persisted layout.
fn int_reverse_key(sp: &KvHnsw, value: i64) -> Result<Vec<u8>, Error> {
  let mut key = sp.base_prefix()?;
  key.push(REVERSE_TAG);
  key.push(0);
  key.extend_from_slice(&Handle::Int(value).encode_handle());
  Ok(key)
}

#[test]
fn backfill_adopts_a_legacy_graph_resumably_and_stays_consistent() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec.clone());
    let sp = spec(201);
    let mut index = KvHnswIndex::new(kv, sp.clone(), VectorMetric::L2, 16)?;
    let budget = TimeoutBudget::empty();
    // A negative primary key locks the bit-pattern round trip of the handle.
    let node_li = [11_u64, 22, (-3_i64) as u64];
    for node in node_li {
      plant_legacy_node(&mut index, node, budget).await?;
    }

    // One page of two nodes commits, so the next call resumes the remainder
    // instead of rewriting the first page.
    let progress = index.backfill_mapping(HandleSpace::Int, 2, budget).await?;
    assert_eq!(progress.scanned_n, 2);
    assert_eq!(progress.adopted_n, 2);
    assert!(!progress.done);

    let progress = index.backfill_mapping(HandleSpace::Int, 2, budget).await?;
    assert_eq!(progress.scanned_n, 1);
    assert_eq!(progress.adopted_n, 1);
    assert!(progress.done);

    // Every legacy node resolves through both prefixes, and the values agree.
    for node in node_li {
      let raw = Handle::Int(node as i64).encode_handle();
      assert_eq!(index.handle_of_node(node, budget).await?, Some(raw));
      assert_eq!(
        index
          .node_of_handle(&Handle::Int(node as i64), budget)
          .await?,
        Some(node)
      );
    }

    // A finished marker makes the next pass, even of a fresh writer, skip the
    // whole scan without writing anything twice.
    let mut resumed = KvHnswIndex::new(
      MockTiKvClient::new(cluster.clone(), codec),
      sp,
      VectorMetric::L2,
      16,
    )?;
    let progress = resumed
      .backfill_mapping(HandleSpace::Int, 8, budget)
      .await?;
    assert_eq!(progress.adopted_n, 0);
    assert!(progress.done);
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn backfill_skips_tombstoned_mapped_and_foreign_bound_nodes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec.clone());
    let sp = spec(202);
    let mut index = KvHnswIndex::new(kv.clone(), sp.clone(), VectorMetric::L2, 16)?;
    let budget = TimeoutBudget::empty();
    for node in [5_u64, 6, 7, 8] {
      plant_legacy_node(&mut index, node, budget).await?;
    }
    // A pending cleanup keeps its tombstone row, so the pass must not bind it.
    index.mark_tombstone(6, budget).await?;
    // An already bound node keeps its mapping, and a reverse row naming
    // another node is a foreign binding the pass must not fight.
    index.put_handle(7, &Handle::Int(7), budget).await?;
    let foreign_key = int_reverse_key(&sp, 8)?;
    commit_mutation_li(
      &kv,
      vec![MutationEntry::put(&foreign_key, &99_u64.to_be_bytes())],
      &foreign_key,
      budget,
      "test",
    )
    .await?;

    let progress = index.backfill_mapping(HandleSpace::Int, 8, budget).await?;
    assert_eq!(progress.scanned_n, 4);
    assert_eq!(progress.adopted_n, 1);
    assert!(progress.done);
    assert_eq!(
      index.handle_of_node(5, budget).await?,
      Some(Handle::Int(5).encode_handle())
    );
    assert_eq!(index.handle_of_node(6, budget).await?, None);
    assert_eq!(
      index.handle_of_node(7, budget).await?,
      Some(Handle::Int(7).encode_handle())
    );
    assert_eq!(index.handle_of_node(8, budget).await?, None);
    // The foreign binding stays authoritative for the handle.
    assert_eq!(
      index.node_of_handle(&Handle::Int(8), budget).await?,
      Some(99)
    );
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn bind_never_reuses_a_legacy_node_without_a_mapping() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec.clone());
    let sp = spec(203);
    let mut index = KvHnswIndex::new(kv, sp.clone(), VectorMetric::L2, 16)?;
    let budget = TimeoutBudget::empty();
    let handle = Handle::Common(vec![0x80, 0, 0, 0, 0, 0, 0, 0x71]);
    let legacy = probe_node_id(&handle, 0);
    let next = probe_node_id(&handle, 1);
    assert_ne!(legacy, next);
    plant_legacy_node(&mut index, legacy, budget).await?;

    // The colliding hint carries graph rows but no mapping, so the candidate
    // is skipped and the legacy row keeps its node untouched.
    let node = index.bind_node(&handle, budget).await?;
    assert_eq!(node, next);
    assert_eq!(index.handle_of_node(legacy, budget).await?, None);
    assert_eq!(index.node_of_handle(&handle, budget).await?, Some(next));
    let ts = cluster.tso_one();
    let legacy_vector = sp.vector_key(legacy)?;
    assert!(
      cluster
        .get_value(&codec.pack_key(&legacy_vector), ts)
        .is_some()
    );

    // An integer handle adopts its own legacy address: the bit pattern names
    // the same row in every era, so the bind keeps the node and writes the
    // mapping around the surviving rows.
    plant_legacy_node(&mut index, 42, budget).await?;
    assert_eq!(index.bind_node(&Handle::Int(42), budget).await?, 42);
    assert_eq!(
      index.handle_of_node(42, budget).await?,
      Some(Handle::Int(42).encode_handle())
    );
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn bind_reports_recoverable_exhaustion_on_a_fully_legacy_hint() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster, codec);
    let mut index = KvHnswIndex::new(kv, spec(204), VectorMetric::L2, 16)?;
    let budget = TimeoutBudget::empty();
    let handle = Handle::Common(vec![0x80, 0, 0, 0, 0, 0, 0, 0x81]);
    for salt in 0..NODE_PROBE_MAX {
      plant_legacy_node(&mut index, probe_node_id(&handle, salt), budget).await?;
    }
    let err = index
      .bind_node(&handle, budget)
      .await
      .expect_err("every probe candidate was a legacy graph node");
    assert!(matches!(
      err,
      Error::NodeProbeExhausted { probe_n } if probe_n == NODE_PROBE_MAX
    ));
    assert_eq!(err.sqlstate(), SQLSTATE_SERIALIZATION_FAILURE);
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn common_space_backfill_publishes_only_the_done_marker() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec.clone());
    let sp = spec(205);
    let mut index = KvHnswIndex::new(kv, sp.clone(), VectorMetric::L2, 16)?;
    let budget = TimeoutBudget::empty();
    plant_legacy_node(&mut index, 13, budget).await?;

    // A common handle cannot be derived from its node hash, so the
    // index-layer pass adopts nothing and only records that it completed.
    let progress = index
      .backfill_mapping(HandleSpace::Common, 8, budget)
      .await?;
    assert_eq!(progress.scanned_n, 0);
    assert_eq!(progress.adopted_n, 0);
    assert!(progress.done);
    assert_eq!(index.handle_of_node(13, budget).await?, None);

    let mut marker = sp.base_prefix()?;
    marker.push(BACKFILL_TAG);
    let ts = cluster.tso_one();
    assert_eq!(
      cluster.get_value(&codec.pack_key(&marker), ts),
      Some(vec![1_u8])
    );

    // The finished marker makes the repeat pass a no-op.
    let progress = index
      .backfill_mapping(HandleSpace::Common, 8, budget)
      .await?;
    assert!(progress.done);
    Ok::<(), Error>(())
  })?;
  Ok(())
}
