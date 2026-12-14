//! Vector index guards: collision-free node binding, quantization safety, a
//! live graph entry after tombstone cleanup and global-value frame handling.

use std::error;

use anydb_base::{IndexId, SQLSTATE_SERIALIZATION_FAILURE, TimeoutBudget};
use anydb_catalog::commit_mutation_li;
use anydb_index::{
  Error, Handle, KvHnsw, KvHnswIndex, NODE_PROBE_MAX, QuantKind, REVERSE_TAG, VectorMetric,
  encode_adjacency, encode_vector, hnsw_node_id, probe_node_id,
};
use anydb_kv::{KeyspaceCodec, MutationEntry};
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

/// Reads the persisted entry point of one graph.
fn state_entry(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  spec: &KvHnsw,
  ts: u64,
) -> Result<Option<u64>, Error> {
  let key = codec.pack_key(&spec.state_key()?);
  let Some(raw) = cluster.get_value(&key, ts) else {
    return Ok(None);
  };
  if raw.get(13) != Some(&1) {
    return Ok(None);
  }
  let bytes: [u8; 8] = raw
    .get(14..22)
    .and_then(|slice| slice.try_into().ok())
    .ok_or(Error::CorruptEntry("state row entry width"))?;
  Ok(Some(u64::from_be_bytes(bytes)))
}

/// Writes one state row that names `entry` at level zero.
fn state_row(entry: u64) -> Vec<u8> {
  let mut state = vec![2_u8];
  state.extend_from_slice(&0_u32.to_le_bytes());
  state.extend_from_slice(&0_u64.to_be_bytes());
  state.push(1);
  state.extend_from_slice(&entry.to_be_bytes());
  state
}

/// Reads the leading `f32` scale of a quantized node row of three elements.
///
/// Layout: version, flags, codec code, one-byte dimension, then the scale.
fn row_scale(raw: &[u8]) -> Result<f32, Error> {
  let scale = raw
    .get(4..8)
    .and_then(|chunk| <[u8; 4]>::try_from(chunk).ok())
    .ok_or(Error::CorruptEntry("quant scale offset"))?;
  Ok(f32::from_le_bytes(scale))
}

/// Builds one reverse-mapping row key for a common handle.
fn reverse_key(spec: &KvHnsw, handle: &Handle) -> Result<Vec<u8>, Error> {
  let mut key = spec.base_prefix()?;
  key.push(REVERSE_TAG);
  // Space byte of a common handle, matching the persisted mapping layout.
  key.push(1);
  key.extend_from_slice(&handle.encode_handle());
  Ok(key)
}

#[test]
fn common_handle_binding_never_steals_another_row_node() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster, codec);
    let mut index = KvHnswIndex::new(kv, spec(51), VectorMetric::L2, 16)?;
    let budget = TimeoutBudget::empty();
    let handle_a = Handle::Common(vec![0x80, 0, 0, 0, 0, 0, 0, 1]);
    let handle_b = Handle::Common(vec![0x80, 0, 0, 0, 0, 0, 0, 2]);

    // Pin handle A on the hash hint handle B would derive, which is exactly the
    // collision a bare 64-bit hash produces for two real rows.
    let hint_b = hnsw_node_id(&handle_b);
    index.put_handle(hint_b, &handle_a, budget).await?;

    let node_b = index.bind_node(&handle_b, budget).await?;
    assert_ne!(node_b, hint_b, "the colliding hint was reused");
    assert_eq!(
      index.handle_of_node(node_b, budget).await?,
      Some(handle_b.encode_handle())
    );
    assert_eq!(index.node_of_handle(&handle_b, budget).await?, Some(node_b));
    // The pinned mapping of handle A is untouched.
    assert_eq!(
      index.handle_of_node(hint_b, budget).await?,
      Some(handle_a.encode_handle())
    );
    // Binding is idempotent, so an update or delete of the same row reaches the
    // same graph node across restarts.
    assert_eq!(index.bind_node(&handle_b, budget).await?, node_b);
    // An integer handle keeps its primary-key bit pattern.
    assert_eq!(index.bind_node(&Handle::Int(42), budget).await?, 42);

    let err = index
      .put_handle(node_b, &handle_a, budget)
      .await
      .expect_err("a mapping write must not steal another handle's node");
    assert!(matches!(err, Error::NodeCollision));
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn integer_and_common_handle_space_never_alias_one_node() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster, codec);
    let mut index = KvHnswIndex::new(kv, spec(54), VectorMetric::L2, 16)?;
    let budget = TimeoutBudget::empty();
    let int_handle = Handle::Int(7);
    // A single-column integer common handle uses exactly the same comparable
    // bytes as an integer handle, so only the recorded space keeps the two
    // identities apart.
    let common_handle = Handle::Common(int_handle.encode_handle());
    assert_eq!(index.bind_node(&int_handle, budget).await?, 7);
    let common_node = index.bind_node(&common_handle, budget).await?;
    assert_ne!(
      common_node, 7,
      "the integer node was reused for a common row"
    );
    assert_eq!(index.node_of_handle(&int_handle, budget).await?, Some(7));
    assert_eq!(
      index.node_of_handle(&common_handle, budget).await?,
      Some(common_node)
    );
    assert_eq!(
      index.handle_of_node(7, budget).await?,
      Some(int_handle.encode_handle())
    );
    assert_eq!(
      index.handle_of_node(common_node, budget).await?,
      Some(int_handle.encode_handle())
    );
    // The two rows share bytes but not nodes; stealing either is refused.
    let err = index
      .put_handle(7, &common_handle, budget)
      .await
      .expect_err("a common handle must not claim an integer node");
    assert!(matches!(err, Error::NodeCollision));
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn common_probe_skips_a_node_claimed_by_an_integer_handle() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster, codec);
    let mut index = KvHnswIndex::new(kv, spec(55), VectorMetric::L2, 16)?;
    let budget = TimeoutBudget::empty();
    let handle = Handle::Common(vec![0x80, 0, 0, 0, 0, 0, 0, 9]);
    let first = probe_node_id(&handle, 0);
    let second = probe_node_id(&handle, 1);
    assert_ne!(first, second);
    // The first candidate is the bit pattern of an integer row, which can never
    // be re-hashed, so the common handle must move to its next salt.
    index
      .put_handle(first, &Handle::Int(first as i64), budget)
      .await?;
    assert_eq!(index.bind_node(&handle, budget).await?, second);
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn probe_exhaustion_is_recoverable_and_counted() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster, codec);
    let mut index = KvHnswIndex::new(kv, spec(56), VectorMetric::L2, 16)?;
    let budget = TimeoutBudget::empty();
    let handle = Handle::Common(vec![0x80, 0, 0, 0, 0, 0, 0, 11]);
    for salt in 0..NODE_PROBE_MAX {
      let node = probe_node_id(&handle, salt);
      index
        .put_handle(node, &Handle::Int(node as i64), budget)
        .await?;
    }
    let err = index
      .bind_node(&handle, budget)
      .await
      .expect_err("every probe candidate was claimed");
    assert_eq!(err.sqlstate(), SQLSTATE_SERIALIZATION_FAILURE);
    assert!(matches!(
      err,
      Error::NodeProbeExhausted { probe_n } if probe_n == NODE_PROBE_MAX
    ));
    assert_eq!(index.probe_exhausted_n(), 1);
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn bind_repairs_a_half_written_pair_and_rejects_a_foreign_forward_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec);
    let spec = spec(57);
    let mut index = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 16)?;
    let budget = TimeoutBudget::empty();
    let handle_a = Handle::Common(vec![0x80, 0, 0, 0, 0, 0, 0, 0x21]);
    let handle_b = Handle::Common(vec![0x80, 0, 0, 0, 0, 0, 0, 0x22]);
    let handle_c = Handle::Common(vec![0x80, 0, 0, 0, 0, 0, 0, 0x23]);
    index.put_handle(7, &handle_a, budget).await?;

    // A reverse row that names node 7 while node 7 already belongs to handle A
    // is a genuine conflict and must not be overwritten.
    let key_b = reverse_key(&spec, &handle_b)?;
    commit_mutation_li(
      &kv,
      vec![MutationEntry::put(&key_b, &7_u64.to_be_bytes())],
      &key_b,
      budget,
      "test",
    )
    .await?;
    let err = index
      .bind_node(&handle_b, budget)
      .await
      .expect_err("a foreign forward row was accepted");
    assert!(matches!(err, Error::NodeCollision));

    // A reverse row without a forward row is a half-written pair: the reverse
    // row is authoritative, so the bind repairs the node instead of allocating
    // a second one.
    let key_c = reverse_key(&spec, &handle_c)?;
    commit_mutation_li(
      &kv,
      vec![MutationEntry::put(&key_c, &8_u64.to_be_bytes())],
      &key_c,
      budget,
      "test",
    )
    .await?;
    assert_eq!(index.bind_node(&handle_c, budget).await?, 8);
    assert_eq!(
      index.handle_of_node(8, budget).await?,
      Some(handle_c.encode_handle())
    );
    assert_eq!(index.node_of_handle(&handle_c, budget).await?, Some(8));
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn probe_reports_graph_rows_without_mapping() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster, codec);
    let mut index = KvHnswIndex::new(kv, spec(58), VectorMetric::L2, 16)?;
    let budget = TimeoutBudget::empty();
    let handle = Handle::Int(9);
    index.put_node(9, &[1.0, 2.0], &[], budget).await?;
    let probe = index.probe_mapping(9, &handle, budget).await?;
    assert!(probe.graph_row);
    assert_eq!(probe.handle, None);
    assert_eq!(probe.reverse, None);
    assert!(probe.graph_without_mapping());
    assert!(
      !index
        .probe_mapping(10, &Handle::Int(10), budget)
        .await?
        .graph_row
    );

    index.put_handle(9, &handle, budget).await?;
    let probe = index.probe_mapping(9, &handle, budget).await?;
    assert!(!probe.graph_without_mapping());
    assert_eq!(probe.reverse, Some(9));
    assert_eq!(probe.handle, Some(handle.encode_handle()));
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn tiny_nonzero_vector_keeps_a_positive_scale() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    // Largest magnitude below 8.9e-44, so `max / 127.0` underflows to zero and
    // only the clamp keeps the persisted scale positive.
    let tiny = [1.0e-44_f32, -2.0e-44, 0.0];
    let max = tiny.iter().fold(0.0_f32, |acc, item| acc.max(item.abs()));
    assert!(max < 8.9e-44);
    assert_eq!(max / 127.0, 0.0);

    for kind in [QuantKind::Sq8, QuantKind::Bq] {
      let raw = KvHnsw::node_row_with_quant(kind, &[1, 2], false, &tiny)?;
      // The clamp is observable: the persisted scale is the smallest positive
      // normal, not the zero a plain division would have written.
      assert_eq!(row_scale(&raw)?, f32::MIN_POSITIVE);
      let (neighbor_li, deleted, vector) = KvHnsw::node_row(&raw)?;
      assert_eq!(neighbor_li, vec![1, 2]);
      assert!(!deleted);
      let vector = vector.ok_or(Error::CorruptEntry("missing quantized vector"))?;
      assert_eq!(vector.len(), tiny.len());
      assert!(vector.iter().all(|value| value.is_finite()));
    }

    // The unclamped payload the clamp protects against is rejected forever.
    let mut broken = vec![1_u8, 2, 2, tiny.len() as u8];
    broken.extend_from_slice(&0.0_f32.to_le_bytes());
    broken.extend_from_slice(&[0, 0, 0]);
    broken.push(0);
    assert!(matches!(
      KvHnsw::node_row(&broken),
      Err(Error::CorruptEntry(_))
    ));

    // A non-finite element is rejected before anything reaches TiKV.
    let err = KvHnsw::node_row_with_quant(QuantKind::Bq, &[], false, &[f32::NAN])
      .expect_err("NaN must not be quantized");
    assert!(matches!(err, Error::InvalidVector));

    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec.clone());
    let spec = spec(52);
    let mut index = KvHnswIndex::new(kv, spec.clone(), VectorMetric::L2, 16)?;
    let budget = TimeoutBudget::empty();
    let err = index
      .put_node(9, &[f32::NAN, 1.0], &[], budget)
      .await
      .expect_err("a non-finite vector must be rejected");
    assert!(matches!(err, Error::InvalidVector));
    assert!(
      cluster
        .get_value(&codec.pack_key(&spec.vector_key(9)?), cluster.tso_one())
        .is_none(),
      "rejected vector was persisted"
    );

    // The persisted `SQ8` row of a tiny vector stays readable end to end.
    index.put_node(7, &tiny, &[], budget).await?;
    index.enqueue(7, budget).await?;
    while index.flush_delta(8, budget).await? > 0 {}
    let found = index.search(&tiny, 1, 8, budget).await?;
    assert_eq!(found.first().map(|(node, _)| *node), Some(7));
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn flush_delta_promotes_a_live_pending_node_without_an_entry() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec.clone());
    let spec = spec(59);
    // The persisted entry is the only node and already tombstoned, so migrating
    // it resolves to nothing. The single live pending node must become the new
    // entry; without that promotion the state row would be cleared and every
    // search would return no row.
    let state_key = spec.state_key()?;
    let mutation_li = vec![
      MutationEntry::put(&spec.vector_key(5)?, &encode_vector(&[0.0, 0.0])?),
      MutationEntry::put(&spec.tombstone_key(0)?, &1_u64.to_be_bytes()),
      MutationEntry::put(&spec.delta_key(0)?, &[1_u8]),
      MutationEntry::put(&spec.delta_key(5)?, &[1_u8]),
      MutationEntry::put(&state_key, &state_row(0)),
    ];
    commit_mutation_li(&kv, mutation_li, &state_key, TimeoutBudget::empty(), "test").await?;

    let mut index = KvHnswIndex::new(kv, spec.clone(), VectorMetric::L2, 64)?;
    assert_eq!(index.flush_delta(16, TimeoutBudget::empty()).await?, 2);
    let ts = cluster.tso_one();
    assert_eq!(state_entry(&cluster, &codec, &spec, ts)?, Some(5));
    assert!(
      cluster
        .get_value(&codec.pack_key(&spec.delta_key(0)?), ts)
        .is_none(),
      "the cleaned tombstone kept its queue row"
    );
    assert!(
      cluster
        .get_value(&codec.pack_key(&spec.delta_key(5)?), ts)
        .is_none(),
      "the live node kept its queue row"
    );
    let found = index
      .search(&[0.0, 0.0], 1, 4, TimeoutBudget::empty())
      .await?;
    assert_eq!(found.first().map(|(node, _)| *node), Some(5));
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn flush_delta_migrates_a_tombstoned_entry_two_hops_away() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec.clone());
    let spec = spec(53);

    // Two chains `0 - 1 - 3` and `0 - 2 - 4`. The entry is 0 and both direct
    // neighbors are tombstoned, so 0 has to migrate two hops away while the
    // same batch also merges the fresh node 5.
    let mut mutation_li = Vec::new();
    for node in 0..6_u64 {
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
    mutation_li.push(MutationEntry::put(&spec.delta_key(5)?, &[1_u8]));
    let state_key = spec.state_key()?;
    mutation_li.push(MutationEntry::put(&state_key, &state_row(0)));
    commit_mutation_li(&kv, mutation_li, &state_key, TimeoutBudget::empty(), "test").await?;

    let mut index = KvHnswIndex::new(kv, spec.clone(), VectorMetric::L2, 64)?;
    assert_eq!(index.flush_delta(16, TimeoutBudget::empty()).await?, 4);
    let ts = cluster.tso_one();
    let entry = state_entry(&cluster, &codec, &spec, ts)?
      .ok_or(Error::CorruptEntry("a live graph lost its entry"))?;
    assert_ne!(entry, 0, "entry still names a deleted node");
    assert!(
      cluster
        .get_value(&codec.pack_key(&spec.vector_key(entry)?), ts)
        .is_some(),
      "entry {entry} has no live vector row"
    );
    assert!(
      cluster
        .get_value(&codec.pack_key(&spec.tombstone_key(entry)?), ts)
        .is_none(),
      "entry {entry} is tombstoned"
    );

    let found = index
      .search(&[0.0, 0.0], 3, 8, TimeoutBudget::empty())
      .await?;
    assert!(found.iter().any(|(node, _)| *node == entry));
    assert!(found.iter().all(|(node, _)| *node >= 3));
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn flush_delta_drops_a_pending_node_of_the_wrong_width() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec.clone());
    let spec = spec(60);
    let mut index = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 16)?;
    let budget = TimeoutBudget::empty();
    // Establish a two-element graph, then queue a three-element vector directly:
    // the write API rejects it, so only a raw row can simulate a stale width.
    index.put_node(0, &[0.0, 0.0], &[], budget).await?;
    index.enqueue(0, budget).await?;
    while index.flush_delta(8, budget).await? > 0 {}
    let mutation_li = vec![
      MutationEntry::put(&spec.vector_key(4)?, &encode_vector(&[1.0, 2.0, 3.0])?),
      MutationEntry::put(&spec.delta_key(4)?, &[1_u8]),
    ];
    let primary = mutation_li[0].key.clone();
    commit_mutation_li(&kv, mutation_li, &primary, budget, "test").await?;

    assert_eq!(index.flush_delta(8, budget).await?, 1);
    let ts = cluster.tso_one();
    assert!(
      cluster
        .get_value(&codec.pack_key(&spec.delta_key(4)?), ts)
        .is_none(),
      "the unusable node kept its queue row"
    );
    assert!(
      cluster
        .get_value(&codec.pack_key(&spec.vector_key(4)?), ts)
        .is_none(),
      "the unusable node kept its vector row"
    );
    let entry = state_entry(&cluster, &codec, &spec, ts)?;
    assert_eq!(entry, Some(0));
    Ok::<(), Error>(())
  })?;
  Ok(())
}
