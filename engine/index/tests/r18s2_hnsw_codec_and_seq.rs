//! r18s2: HNSW canonical varint, duplicate neighbor, node width and index-scoped seq key.

use std::error::Error as StdError;

use anydb_base::{IndexId, TimeoutBudget};
use anydb_catalog::{autoid_key, commit_mutation_li};
use anydb_index::{
  DELTA_TAG, Error, Handle, KvHnsw, KvHnswIndex, VectorMetric, decode_adjacency, encode_adjacency,
};
use anydb_kv::MutationEntry;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_tuple::Error as TupleError;
use hio::MockRuntime;
use ihash::hash64;

type TestResult = Result<(), Box<dyn StdError>>;

fn spec(index_id: u64) -> KvHnsw {
  KvHnsw {
    phys_table_id: 1024,
    index_id: IndexId::new(index_id),
    scope_id: None,
  }
}

#[test]
fn decode_adjacency_rejects_non_canonical_varint_and_duplicate_delta() -> TestResult {
  // Version 2, count 1, value 0 encoded redundantly as [0x80, 0x00].
  let redundant_varint = [2_u8, 1, 0x80, 0x00];
  let err = decode_adjacency(&redundant_varint).expect_err("redundant varint must fail");
  assert!(matches!(err, Error::Tuple(TupleError::VarInt)));

  // Version 2, count 2, first node 5, second delta 0 (duplicate neighbor).
  let duplicate_neighbor = [2_u8, 2, 5, 0];
  let err = decode_adjacency(&duplicate_neighbor).expect_err("delta == 0 must fail");
  assert!(matches!(err, Error::CorruptEntry(_)));

  // Valid round-trip remains unaffected.
  let raw = encode_adjacency(&[1, 5, 9]);
  assert_eq!(decode_adjacency(&raw)?, vec![1, 5, 9]);
  Ok(())
}

#[test]
fn node_of_rejects_trailing_bytes_on_delta_key() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster, codec);
    let spec = spec(18201);
    let budget = TimeoutBudget::empty();
    let mut index = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 8)?;

    let mut bad_key = spec.base_prefix()?;
    bad_key.push(DELTA_TAG);
    bad_key.extend_from_slice(&KvHnsw::scatter(1).to_be_bytes());
    bad_key.push(0xAA);
    commit_mutation_li(
      &kv,
      vec![MutationEntry::put(&bad_key, &[1])],
      &bad_key,
      budget,
      "test",
    )
    .await?;

    let err = index
      .flush_delta(8, budget)
      .await
      .expect_err("9-byte delta node tail must fail");
    assert!(matches!(err, Error::CorruptEntry(_)));
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn config_rejects_legacy_version_3() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster, codec);
    let spec = spec(18202);
    let budget = TimeoutBudget::empty();
    let mut index = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 8)?;

    // Legacy 19-byte version-3 config row with quant tag at byte 2.
    let mut legacy = Vec::with_capacity(19);
    legacy.push(3);
    legacy.push(0);
    legacy.push(2);
    for value in [16_u32, 64, 12, 2] {
      legacy.extend_from_slice(&value.to_le_bytes());
    }
    let meta_key = spec.meta_key()?;
    commit_mutation_li(
      &kv,
      vec![MutationEntry::put(&meta_key, &legacy)],
      &meta_key,
      budget,
      "test",
    )
    .await?;

    let err = index
      .put_node(1, &[1.0, 2.0], &[], budget)
      .await
      .expect_err("legacy v3 config must fail");
    assert!(matches!(err, Error::CorruptEntry(_)));
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn node_seq_key_lives_under_index_prefix_not_global_autoid() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec.clone());
    let spec = spec(18203);
    let budget = TimeoutBudget::empty();
    let mut index = KvHnswIndex::new(kv, spec.clone(), VectorMetric::L2, 8)?;
    let handle = Handle::Common(vec![0x80, 0, 0, 0, 0, 0, 0, 0x55]);

    let node = index.bind_node(&handle, budget).await?;
    assert_eq!(node, 1);

    let ts = cluster.tso_one();
    let seq_key = spec.seq_key()?;
    assert!(seq_key.starts_with(&spec.base_prefix()?));
    assert!(
      cluster.get_value(&codec.pack_key(&seq_key), ts).is_some(),
      "sequence watermark must live under the index prefix"
    );

    let legacy_key = autoid_key(
      0,
      0,
      0xF0,
      spec.phys_table_id as u64,
      hash64(&spec.base_prefix()?),
    );
    assert!(
      cluster
        .get_value(&codec.pack_key(&legacy_key), ts)
        .is_none(),
      "legacy (0, 0, 0xF0) global autoid key must not be written"
    );

    // Deleting the index prefix removes every key including the sequence row.
    let prefix = codec.pack_key(&spec.base_prefix()?);
    let mut end = prefix.clone();
    if let Some(last) = end.last_mut() {
      *last = last.wrapping_add(1);
    }
    let remaining: Vec<_> = cluster
      .scan_range(&prefix, &end, ts, 64)
      .into_iter()
      .map(|(key, _)| key)
      .filter(|key| key.starts_with(&prefix))
      .collect();
    assert_eq!(remaining, vec![codec.pack_key(&seq_key)]);
    Ok::<(), Error>(())
  })?;
  Ok(())
}
