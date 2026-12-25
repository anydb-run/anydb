//! r18s2: HNSW canonical varint, duplicate neighbor, node width and index-scoped seq key.

use std::error::Error as StdError;

use anydb_base::{IndexId, TimeoutBudget};
use anydb_catalog::{CatalogMutation, autoid_key, commit_mutation_li};
use anydb_index::{
  DELTA_TAG, Error, Handle, KvHnsw, KvHnswIndex, VectorMetric, decode_node_layers,
  encode_node_layers,
};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_tuple::Error as TupleError;
use hio::MockRuntime;
use ihash::hash64;

type TestResult = Result<(), Box<dyn StdError>>;

fn spec(index_id: u64) -> KvHnsw {
  KvHnsw {
    phys_table_id: 4096,
    index_id: IndexId::new(index_id),
  }
}

#[test]
fn decode_node_layers_rejects_non_canonical_varint_and_duplicate_delta() -> TestResult {
  // Flags 0, 1 layer, offset 3, count 1, value 0 encoded redundantly as [0x80, 0x00].
  let redundant_varint = [0_u8, 1, 3, 0, 1, 0x80, 0x00];
  let err = decode_node_layers(&redundant_varint).expect_err("redundant varint must fail");
  assert!(matches!(err, Error::Tuple(TupleError::VarInt)));

  // Flags 0, 1 layer, offset 3, count 2, first node 5, second delta 0 (duplicate neighbor).
  let duplicate_neighbor = [0_u8, 1, 3, 0, 2, 5, 0];
  let err = decode_node_layers(&duplicate_neighbor).expect_err("delta == 0 must fail");
  assert!(matches!(err, Error::CorruptEntry(_)));

  // Valid round-trip remains unaffected.
  let raw = encode_node_layers(false, &[&[1, 5, 9]])?;
  assert_eq!(decode_node_layers(&raw)?.layer_li, vec![vec![1, 5, 9]]);
  Ok(())
}

#[test]
fn node_of_rejects_trailing_bytes_on_delta_key() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = spec(18201);
    let budget = TimeoutBudget::empty();
    let mut index = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 8)?;

    let mut bad_key = spec.base_prefix()?;
    bad_key.push(DELTA_TAG);
    bad_key.extend_from_slice(&1_u64.to_be_bytes());
    bad_key.push(0xAA);
    commit_mutation_li(&kv, vec![CatalogMutation::put(&bad_key, &[1])], budget).await?;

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
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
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
    commit_mutation_li(&kv, vec![CatalogMutation::put(&meta_key, &legacy)], budget).await?;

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
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = spec(18203);
    let budget = TimeoutBudget::empty();
    let mut index = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 8)?;
    let handle = Handle::Common(vec![0x80, 0, 0, 0, 0, 0, 0, 0x55]);

    let node = index.bind_node(&handle, budget).await?;
    assert_eq!(node, 1);

    let seq_key = spec.seq_key()?;
    assert!(seq_key.starts_with(&spec.base_prefix()?));
    let seq_raw = kv
      .get(&seq_key, None, None)
      .await?
      .expect("sequence watermark must live under the index prefix");
    assert!(!seq_raw.is_empty());

    let legacy_key = autoid_key(
      0,
      0,
      0xF0,
      spec.phys_table_id as u64,
      hash64(&spec.base_prefix()?),
    );
    assert!(
      kv.get(&legacy_key, None, None).await?.is_none(),
      "legacy (0, 0, 0xF0) global autoid key must not be written"
    );

    // Deleting the index prefix removes every key including the sequence row.
    let prefix = spec.base_prefix()?;
    let mut end = prefix.clone();
    if let Some(last) = end.last_mut() {
      *last = last.wrapping_add(1);
    }
    let remaining: Vec<_> = kv
      .scan(&KeyRange::forward(prefix.clone(), end, 64), None, None)
      .await?
      .into_iter()
      .map(|pair| pair.key)
      .filter(|key| key.starts_with(&prefix))
      .collect();
    assert_eq!(remaining, vec![seq_key]);
    Ok::<(), Error>(())
  })?;
  Ok(())
}
