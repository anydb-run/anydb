//! r18s2: HNSW canonical varint, duplicate neighbor, node width and index-scoped seq key.

use std::error::Error as StdError;

#[cfg(feature = "expr-index")]
use anydb_base::{ColId, OwnedDatum};
use anydb_base::{IndexId, TimeoutBudget};
use anydb_catalog::{CatalogMutation, autoid_key, commit_mutation_li};
#[cfg(feature = "expr-index")]
use anydb_expr::{BinaryOp, ExprId, ExprNode, FuncId, UnaryOp};
use anydb_index::{
  DELTA_TAG, Error, Handle, HnswKindConfig, KvHnsw, KvHnswIndex, META_TAG, VectorMetric,
  decode_hnsw_kind_raw, decode_node_layer, decode_node_layers, encode_node_layers,
  try_encode_hnsw_kind_raw,
};
#[cfg(feature = "expr-index")]
use anydb_index::{Row, compile_expr, encode_expr_with_params, is_binary_expr};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_spi_kv::{KeyRange, KvStore};
#[cfg(feature = "expr-index")]
use anydb_spi_type::SqlType;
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
  // Flags 0, 1 layer, u32 offset 3, count 1, value 0 encoded redundantly as [0x80, 0x00].
  let redundant_varint = [0_u8, 1, 3, 0, 0, 0, 1, 0x80, 0x00];
  let err = decode_node_layers(&redundant_varint).expect_err("redundant varint must fail");
  assert!(matches!(err, Error::CorruptEntry("hnsw row varint")));

  // Flags 0, 1 layer, u32 offset 3, count 2, first node 5, second delta 0 (duplicate neighbor).
  let duplicate_neighbor = [0_u8, 1, 3, 0, 0, 0, 2, 5, 0];
  let err = decode_node_layers(&duplicate_neighbor).expect_err("delta == 0 must fail");
  assert!(matches!(err, Error::CorruptEntry(_)));

  // Valid round-trip remains unaffected.
  let raw = encode_node_layers(false, &[&[1, 5, 9]])?;
  assert_eq!(decode_node_layers(&raw)?.layer_li, vec![vec![1, 5, 9]]);
  Ok(())
}

#[test]
fn gv7_29_encode_node_layers_supports_over_64kb_dispersed_neighbors() -> TestResult {
  // 8,192 dispersed u64 neighbors (~73 KiB delta-varint) exceeded the former u16 layer_offsets cap.
  let dispersed: Vec<u64> = (1_u64..=8_192)
    .map(|i| i.saturating_mul(1_u64 << 50))
    .collect();
  let raw = encode_node_layers(false, &[&dispersed])?;
  assert!(raw.len() > usize::from(u16::MAX));
  let decoded = decode_node_layers(&raw)?;
  assert_eq!(decoded.layer_li, vec![dispersed]);
  Ok(())
}

#[test]
fn node_of_rejects_trailing_bytes_on_delta_key() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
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
  }))?;
  Ok(())
}

#[test]
fn config_rejects_legacy_versions() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec_cfg = spec(18202);
    let budget = TimeoutBudget::empty();
    let mut index = KvHnswIndex::new(kv.clone(), spec_cfg.clone(), VectorMetric::L2, 8)?;

    // Legacy 19-byte version-3, 18-byte version-4, and truncated 16-byte config rows
    // must all fail across 3 attempts without publishing vector or delta rows.
    for len in [19_usize, 18, 16] {
      let mut legacy = vec![0_u8; len];
      if len >= 18 {
        legacy[0] = if len == 19 { 3 } else { 4 };
      }
      let meta_key = spec_cfg.meta_key()?;
      commit_mutation_li(&kv, vec![CatalogMutation::put(&meta_key, &legacy)], budget).await?;

      for _ in 0..3 {
        let err = index
          .put_node(1, &[1.0, 2.0], &[], budget)
          .await
          .expect_err("legacy or truncated config row must fail");
        assert!(matches!(err, Error::CorruptEntry(_)));
        assert!(
          kv.get(&spec_cfg.vector_key(1)?, None, None)
            .await?
            .is_none()
        );
        assert!(kv.get(&spec_cfg.delta_key(1)?, None, None).await?.is_none());
      }
    }

    // Legacy 30-byte and truncated 28-byte state rows are rejected across 3 rounds
    // without publishing a new node.
    let spec_state = spec(18204);
    let mut index_state = KvHnswIndex::new(kv.clone(), spec_state.clone(), VectorMetric::L2, 8)?;
    index_state.put_node(1, &[1.0, 2.0], &[], budget).await?;
    for len in [30_usize, 28] {
      let mut legacy_state = vec![0_u8; len];
      if len == 30 {
        legacy_state[0] = 4;
      }
      commit_mutation_li(
        &kv,
        vec![CatalogMutation::put(
          &spec_state.state_key()?,
          &legacy_state,
        )],
        budget,
      )
      .await?;
      for _ in 0..3 {
        let err = index_state
          .put_node(2, &[3.0, 4.0], &[1], budget)
          .await
          .expect_err("legacy or truncated state row must fail");
        assert!(matches!(err, Error::CorruptEntry(_)));
        assert!(
          kv.get(&spec_state.vector_key(2)?, None, None)
            .await?
            .is_none()
        );
        assert!(
          kv.get(&spec_state.delta_key(2)?, None, None)
            .await?
            .is_none()
        );
      }
    }
    Ok::<(), Error>(())
  }))?;
  Ok(())
}

#[test]
fn hnsw_zero_and_full_neighbor_pages_roundtrip_three_rounds() -> TestResult {
  // Zero-neighbor pages (live multi-layer and tombstoned 0-layer) stay stable over 3 rounds.
  for (tombstone, empty_layers) in [
    (false, vec![Vec::<u64>::new(); 3]),
    (true, Vec::<Vec<u64>>::new()),
  ] {
    let mut prev_wire: Option<Vec<u8>> = None;
    for _ in 0..3 {
      let refs: Vec<&[u64]> = empty_layers.iter().map(Vec::as_slice).collect();
      let raw = encode_node_layers(tombstone, &refs)?;
      let decoded = decode_node_layers(&raw)?;
      assert_eq!(decoded.tombstone, tombstone);
      assert_eq!(decoded.layer_li, empty_layers);
      if let Some(prev) = &prev_wire {
        assert_eq!(&raw, prev);
      }
      prev_wire = Some(raw);
    }
  }

  // Full-neighbor multi-layer page with unsorted duplicates normalizes stably across 3 rounds.
  let mut l0_in: Vec<u64> = (1..=64).rev().collect();
  l0_in.extend([64, 1, 32]);
  let l1_in: Vec<u64> = (100..=115).rev().collect();
  let l0_expected: Vec<u64> = (1..=64).collect();
  let l1_expected: Vec<u64> = (100..=115).collect();

  let canonical_raw = encode_node_layers(false, &[&l0_in, &l1_in, &[]])?;
  let mut current = canonical_raw.clone();
  for _ in 0..3 {
    let decoded = decode_node_layers(&current)?;
    assert!(!decoded.tombstone);
    assert_eq!(
      decoded.layer_li,
      vec![l0_expected.clone(), l1_expected.clone(), Vec::new()]
    );
    let refs: Vec<&[u64]> = decoded.layer_li.iter().map(Vec::as_slice).collect();
    current = encode_node_layers(decoded.tombstone, &refs)?;
    assert_eq!(current, canonical_raw);
  }
  assert_eq!(
    decode_node_layer(&canonical_raw, 0)?,
    (false, Some(l0_expected))
  );
  assert_eq!(
    decode_node_layer(&canonical_raw, 1)?,
    (false, Some(l1_expected))
  );
  assert_eq!(
    decode_node_layer(&canonical_raw, 2)?,
    (false, Some(Vec::new()))
  );
  assert_eq!(decode_node_layer(&canonical_raw, 3)?, (false, None));
  Ok(())
}

#[test]
#[cfg(feature = "expr-index")]
fn nested_expr_roundtrip_three_rounds_and_rejects_every_truncation() -> TestResult {
  let node_li = [
    ExprNode::Column(3),
    ExprNode::Unary {
      op: UnaryOp::Neg,
      arg: ExprId(0),
    },
    ExprNode::Int8(5),
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: ExprId(1),
      right: ExprId(2),
    },
    ExprNode::Cast {
      arg: ExprId(3),
      to: SqlType::Text,
      type_mod: -1,
    },
    ExprNode::Param(0),
    ExprNode::FuncCall {
      id: FuncId::Concat,
      arg_li: 0..2,
    },
  ];
  let arg_li = [ExprId(4), ExprId(5)];
  let param_li = [OwnedDatum::Text(":tag".into())];
  let row = Row::new().with_field(ColId::new(3), OwnedDatum::Int8(-47));

  let baseline = encode_expr_with_params(&node_li, &arg_li, ExprId(6), &param_li)?;
  assert!(is_binary_expr(&baseline));
  for _ in 0..3 {
    let encoded = encode_expr_with_params(&node_li, &arg_li, ExprId(6), &param_li)?;
    assert_eq!(encoded, baseline);
    let plan = compile_expr(&encoded, vec![ColId::new(3)])?;
    assert_eq!(plan.eval(&row)?, OwnedDatum::Text("52:tag".into()));
  }

  for cut in 0..baseline.len() {
    assert!(matches!(
      compile_expr(&baseline[..cut], vec![ColId::new(3)]),
      Err(Error::BadExprRaw)
    ));
  }

  let legacy_v3 = [0x58_u8, 0x45, 3, 1, 0, 0, 0, 0, 0, 0, 0, 17, 1, 0, 0, 0];
  assert!(!is_binary_expr(&legacy_v3));
  assert!(matches!(
    compile_expr(&legacy_v3, vec![ColId::new(3)]),
    Err(Error::BadExprRaw)
  ));
  Ok(())
}

#[test]
fn node_seq_key_lives_under_index_prefix_not_global_autoid() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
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
  }))?;
  Ok(())
}

#[test]
fn gv7_76_try_encode_hnsw_kind_raw_validates_bounds_and_roundtrips() -> TestResult {
  let valid = HnswKindConfig::new(VectorMetric::Cosine, 16, 64);
  let raw = try_encode_hnsw_kind_raw(valid, true)?;
  let decoded = decode_hnsw_kind_raw(&raw)?;
  assert_eq!(decoded.config, valid);
  assert!(decoded.registrable);

  for bad in [
    HnswKindConfig::new(VectorMetric::L2, 1, 64),
    HnswKindConfig::new(VectorMetric::L2, 101, 64),
    HnswKindConfig::new(VectorMetric::L2, 16, 3),
    HnswKindConfig::new(VectorMetric::L2, 16, 1001),
    HnswKindConfig::new(VectorMetric::L2, usize::MAX, 64),
  ] {
    assert!(matches!(
      try_encode_hnsw_kind_raw(bad, false),
      Err(Error::CorruptEntry("hnsw kind parameters"))
    ));
  }
  Ok(())
}

#[test]
fn gv7_29_config_and_state_reject_out_of_range_bounds() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let budget = TimeoutBudget::empty();

    // 1. 17B config with dim == 0 or m > HNSW_M_MAX or ef > HNSW_EF_CONSTRUCTION_MAX must fail.
    for (idx_id, m, ef, dim) in [
      (18210, 16_u32, 64_u32, 0_u32),
      (18211, 101, 200, 2),
      (18212, 16, 1001, 2),
    ] {
      let s = spec(idx_id);
      let mut idx = KvHnswIndex::new(kv.clone(), s.clone(), VectorMetric::L2, 8)?;
      let mut raw_cfg = [0_u8; 17];
      raw_cfg[0] = 0; // VectorMetric::L2
      raw_cfg[1..5].copy_from_slice(&m.to_le_bytes());
      raw_cfg[5..9].copy_from_slice(&ef.to_le_bytes());
      raw_cfg[9..13].copy_from_slice(&16_u32.to_le_bytes());
      raw_cfg[13..17].copy_from_slice(&dim.to_le_bytes());
      let mut meta_key = s.base_prefix()?;
      meta_key.push(META_TAG);
      commit_mutation_li(&kv, vec![CatalogMutation::put(&meta_key, &raw_cfg)], budget).await?;
      let err = idx
        .put_node(1, &[1.0, 2.0], &[], budget)
        .await
        .expect_err("out-of-range HnswConfig must fail");
      assert!(matches!(err, Error::CorruptEntry("hnsw config parameters")));
    }

    // 2. 29B state with top_level > MAX_LEVEL_CAP or absent entry with non-zero top_level must fail.
    for (idx_id, flags, top_level, entry) in [
      (18213, 0x01_u8, 65_u32, 1_u64),
      (18214, 0x00_u8, 1_u32, 0_u64),
    ] {
      let s = spec(idx_id);
      let mut idx = KvHnswIndex::new(kv.clone(), s.clone(), VectorMetric::L2, 8)?;
      let mut raw_state = [0_u8; 29];
      raw_state[0] = flags;
      raw_state[1..5].copy_from_slice(&top_level.to_le_bytes());
      raw_state[5..13].copy_from_slice(&entry.to_le_bytes());
      commit_mutation_li(
        &kv,
        vec![CatalogMutation::put(&s.state_key()?, &raw_state)],
        budget,
      )
      .await?;
      let err = idx
        .put_node(1, &[1.0, 2.0], &[], budget)
        .await
        .expect_err("out-of-range HnswState must fail");
      assert!(matches!(err, Error::CorruptEntry("hnsw state parameters")));
    }
    Ok::<(), Error>(())
  }))?;
  Ok(())
}
