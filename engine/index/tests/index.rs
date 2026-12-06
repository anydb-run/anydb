//! Index codec, uniqueness, covering, expression, vector and backfill tests.

use std::error;

use anydb_base::{
  ColId, Datum, IndexId, KeyBound, OwnedDatum, ScopeId, SqlType, TenantId, TimeoutBudget, strinc,
};
use anydb_catalog::{IndexKeyAttr, IndexMeta, IndexState};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_index::{
  Error, Handle, Hnsw, IndexEntry, IndexSpec, KvHnsw, KvHnswIndex, KvMutation, Maintainer, Row,
  ScalarValue, VectorMetric, admin_check_index, compile_expr, decode_adjacency, decode_index_tail,
  decode_unique_value, decode_vector, encode_adjacency, encode_expr, encode_unique_value,
  encode_vector, is_tikv_index_wire, supports_tikv_index_pushdown_type_li, write_reorg_batch,
};
use anydb_kv::{KvError, MockCluster, MockTiKvClient};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn row(_pk: &[u8], id: i64, name: &'static str) -> Row {
  Row::new()
    .with_field(ColId::new(1), OwnedDatum::Int8(id))
    .with_field(ColId::new(2), OwnedDatum::Text(name.into()))
}

fn unique_spec(nulls_not_distinct: bool) -> IndexSpec {
  IndexSpec::new(
    TenantId::new(1),
    1024,
    None,
    IndexId::new(7),
    vec![ColId::new(1)],
  )
  .with_unique(true)
  .with_nulls_not_distinct(nulls_not_distinct)
}

#[test]
fn reorg_batch_one_pc_skips_the_commit_rpc() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    cluster.set_one_pc(true);
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec.clone());
    let spec = IndexSpec::new(
      TenantId::new(1),
      1024,
      None,
      IndexId::new(7),
      vec![ColId::new(1)],
    );
    let mutation_li = vec![
      KvMutation::put(b"idx-a".to_vec(), b"a".to_vec()),
      KvMutation::put(b"idx-b".to_vec(), b"b".to_vec()),
    ];
    let start_ts = cluster.tso_one();
    let written =
      write_reorg_batch(&kv, start_ts, &mutation_li, &spec, TimeoutBudget::empty()).await?;
    assert_eq!(written, 2);
    assert_eq!(cluster.commit_call_cnt(), 0);
    assert_eq!(cluster.prewrite_call_cnt(), 1);
    let ts = cluster.tso_one();
    assert!(cluster.get_value(&codec.pack_key(b"idx-a"), ts).is_some());
    Ok(())
  })
}

#[test]
fn clustered_value_roundtrip_for_every_handle_width() -> TestResult {
  let int_value = encode_unique_value(&Handle::Int(42))?;
  assert_eq!(int_value.len(), 8);
  assert_eq!(decode_unique_value(&int_value)?, Handle::Int(42));

  for width in 4..=9 {
    let raw: Vec<u8> = (0..width).map(|index| index as u8 + 1).collect();
    let value = encode_unique_value(&Handle::Common(raw.clone()))?;
    assert!(value.starts_with(&[0, 125, 1, 127]));
    assert_eq!(value.len(), 6 + width);
    assert_eq!(decode_unique_value(&value)?, Handle::Common(raw));
  }
  let too_short = encode_unique_value(&Handle::Common(vec![1, 2, 3]));
  assert!(too_short.is_err());
  Ok(())
}

#[test]
fn null_distinct_allow_repeat_null_while_not_distinct_conflict() -> TestResult {
  let distinct = unique_spec(false);
  let first_row = Row::new().with_field(ColId::new(1), OwnedDatum::Null);
  let second_row = Row::new().with_field(ColId::new(1), OwnedDatum::Null);
  let first = distinct
    .entry(&first_row, &Handle::Int(1))?
    .ok_or("missing entry")?;
  let second = distinct
    .entry(&second_row, &Handle::Int(2))?
    .ok_or("missing entry")?;
  assert_ne!(first.key, second.key);
  assert_eq!(first.value, vec![0x01]);
  assert_eq!(distinct.decode(&first)?.handle, Handle::Int(1));
  assert_eq!(distinct.decode(&second)?.handle, Handle::Int(2));

  let not_distinct = unique_spec(true);
  let first = not_distinct
    .entry(&first_row, &Handle::Int(1))?
    .ok_or("missing entry")?;
  let second = not_distinct
    .entry(&second_row, &Handle::Int(2))?
    .ok_or("missing entry")?;
  assert_eq!(first.key, second.key);
  assert_eq!(not_distinct.decode(&first)?.handle, Handle::Int(1));
  assert_eq!(not_distinct.decode(&second)?.handle, Handle::Int(2));
  Ok(())
}

#[test]
fn unique_null_distinct_with_include_preserves_payload() -> TestResult {
  let spec = unique_spec(false).with_include(vec![ColId::new(2)]);
  let first_row = Row::new()
    .with_field(ColId::new(1), OwnedDatum::Null)
    .with_field(ColId::new(2), OwnedDatum::Text("left".into()));
  let second_row = Row::new()
    .with_field(ColId::new(1), OwnedDatum::Null)
    .with_field(ColId::new(2), OwnedDatum::Text("right".into()));
  let first = spec
    .entry(&first_row, &Handle::Int(1))?
    .ok_or("missing entry")?;
  let second = spec
    .entry(&second_row, &Handle::Int(2))?
    .ok_or("missing entry")?;
  assert_ne!(first.key, second.key);
  assert_eq!(first.value.first(), Some(&0x02));
  let decoded = spec.decode(&first)?;
  assert_eq!(decoded.include_li, vec![ScalarValue::Raw(b"left".to_vec())]);
  assert_eq!(decoded.handle, Handle::Int(1));
  Ok(())
}

#[test]
fn handle_int_roundtrips_native_big_endian_and_avoids_clustered_header() -> TestResult {
  // These eight bytes start with the clustered v1 prefix `[0, 125, 1, 127]`;
  // TiKV still decodes them as a raw `IntHandle` because the payload is only
  // eight bytes long.
  let value = i64::from_be_bytes([0x00, 0x7d, 0x01, 0x7f, 0x11, 0x22, 0x33, 0x44]);
  let encoded = encode_unique_value(&Handle::Int(value))?;
  assert_eq!(encoded, value.to_be_bytes());
  assert_eq!(decode_unique_value(&encoded)?, Handle::Int(value));

  let spec = unique_spec(false);
  let base = row(b"pk", 7, "x");
  let entry = spec
    .entry(&base, &Handle::Int(value))?
    .ok_or("missing entry")?;
  assert_eq!(spec.decode(&entry)?.handle, Handle::Int(value));
  Ok(())
}

#[test]
fn include_col_decode_without_table_lookup() -> TestResult {
  let spec = IndexSpec::new(
    TenantId::new(1),
    2048,
    None,
    IndexId::new(3),
    vec![ColId::new(1)],
  )
  .with_include(vec![ColId::new(2)]);
  let base = row(b"pk", 5, "abc");
  let entry = spec.entry(&base, &Handle::Int(5))?.ok_or("missing entry")?;
  assert_eq!(entry.value.first(), Some(&0x02));
  let decoded = spec.decode(&entry)?;
  assert_eq!(decoded.key_li, vec![ScalarValue::Int(5)]);
  assert_eq!(decoded.include_li, vec![ScalarValue::Raw(b"abc".to_vec())]);
  assert_eq!(decoded.handle, Handle::Int(5));

  let mut meta = IndexMeta::new(IndexId::new(3), "cover", 16_384, vec![ColId::new(1)]);
  meta.include_col_li = vec![ColId::new(2)];
  assert!(!supports_tikv_index_pushdown_type_li(
    &meta,
    &[SqlType::Int8]
  ));
  meta.include_col_li.clear();
  assert!(supports_tikv_index_pushdown_type_li(
    &meta,
    &[SqlType::Int8]
  ));
  Ok(())
}

#[test]
fn partial_and_expression_index_handle_update_transition() -> TestResult {
  let predicate_node = [
    ExprNode::Column(0),
    ExprNode::Int8(10),
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let predicate = compile_expr(
    &encode_expr(&predicate_node, &[], ExprId(2))?,
    vec![ColId::new(1)],
  )?;
  let spec = IndexSpec::new(
    TenantId::new(1),
    2048,
    None,
    IndexId::new(4),
    vec![ColId::new(1)],
  )
  .with_state(IndexState::WriteOnly)
  .with_predicate(predicate);
  let maintainer = Maintainer::new(&spec);

  let small = row(b"a", 5, "x");
  let large = row(b"b", 11, "y");
  let become_visible = maintainer.on_update(&small, &Handle::Int(5), &large, &Handle::Int(11))?;
  assert_eq!(become_visible.len(), 1);
  assert!(become_visible[0].value.is_some());
  let become_hidden = maintainer.on_update(&large, &Handle::Int(11), &small, &Handle::Int(5))?;
  assert_eq!(become_hidden.len(), 1);
  assert!(become_hidden[0].value.is_none());

  let expr_node = [
    ExprNode::Column(0),
    ExprNode::Int8(1),
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let expr = compile_expr(
    &encode_expr(&expr_node, &[], ExprId(2))?,
    vec![ColId::new(1)],
  )?;
  let expr_spec = IndexSpec::new(TenantId::new(1), 2048, None, IndexId::new(5), Vec::new())
    .with_unique(true)
    .with_expression(expr);
  let entry = expr_spec
    .entry(&small, &Handle::Int(5))?
    .ok_or("missing expression entry")?;
  assert_eq!(expr_spec.decode(&entry)?.key_li, vec![ScalarValue::Int(6)]);
  Ok(())
}

#[test]
fn expression_text_literal_roundtrip_via_param_arena() -> TestResult {
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Text("ACTIVE"),
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let plan = compile_expr(&encode_expr(&node_li, &[], ExprId(2))?, vec![ColId::new(2)])?;
  let base = row(b"pk", 1, "ACTIVE");
  assert!(plan.matches(&base)?);
  let other = row(b"pk", 1, "inactive");
  assert!(!plan.matches(&other)?);
  Ok(())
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
fn admin_check_flag_duplicate_unique() -> TestResult {
  let spec = unique_spec(false);
  let first_row = row(b"a", 7, "x");
  let second_row = row(b"b", 7, "y");
  let second = spec
    .entry(&second_row, &Handle::Int(2))?
    .ok_or("missing entry")?;
  let entry_li = vec![(second.key, second.value)];
  let row_li = vec![(first_row, Handle::Int(1)), (second_row, Handle::Int(2))];
  let report = admin_check_index(&spec, &row_li, &entry_li)?;
  assert_eq!(report.mismatch_n, 1);
  assert!(!report.is_clean());
  Ok(())
}

#[test]
fn online_backfill_and_admin_check_agree_against_mock_cluster() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec.clone());

    let mut state = IndexState::Absent;
    let expected = [
      IndexState::DeleteOnly,
      IndexState::WriteOnly,
      IndexState::WriteReorg,
      IndexState::Public,
    ];
    for next in expected {
      state = state.next().ok_or(Error::InvalidState { state })?;
      assert_eq!(state, next);
    }

    let spec = IndexSpec::new(
      TenantId::new(1),
      4096,
      None,
      IndexId::new(9),
      vec![ColId::new(1)],
    )
    .with_state(IndexState::WriteReorg);

    let row_li: Vec<(Row, Handle)> = (0..8_i64)
      .map(|id| {
        let row = row(&id.to_be_bytes(), id, "name");
        (row, Handle::Int(id))
      })
      .collect();
    let maintainer = Maintainer::new(&spec);
    assert!(!maintainer.is_visible());
    let mut mutation_li = Vec::new();
    for (row, handle) in &row_li {
      if let Some(mutation) = maintainer.backfill(row, handle)? {
        mutation_li.push(mutation);
      }
    }
    assert_eq!(mutation_li.len(), row_li.len());
    let start_ts = cluster.tso_one();
    let written =
      write_reorg_batch(&kv, start_ts, &mutation_li, &spec, TimeoutBudget::empty()).await?;
    assert_eq!(written, row_li.len());

    let range = spec.range()?;
    let (begin, end) = match (&range.begin, &range.end) {
      (KeyBound::Included(begin), KeyBound::Excluded(end)) => (begin.clone(), end.clone()),
      _ => return Err(Error::CorruptEntry("unexpected index range")),
    };
    let packed = codec.pack_range(&begin, &end);
    let ts = cluster.tso_one();
    let pair_li = cluster.scan_range(&packed.start, &packed.end, ts, 100);
    let entry_li: Vec<anydb_index::EntryPair> = pair_li
      .into_iter()
      .map(|(physical, value)| Ok((codec.strip_key(&physical)?.to_vec(), value)))
      .collect::<Result<_, anydb_kv::KvError>>()?;
    assert_eq!(entry_li.len(), row_li.len());

    let report = admin_check_index(&spec, &row_li, &entry_li)?;
    assert!(report.is_clean(), "unexpected index drift");

    let mut missing_li = entry_li.clone();
    missing_li.pop();
    let report = admin_check_index(&spec, &row_li, &missing_li)?;
    assert_eq!(report.missing_n, 1);
    assert!(!report.is_clean());

    let mut orphan_li = entry_li;
    orphan_li.push((vec![b't', b'x'], vec![0x01]));
    let report = admin_check_index(&spec, &row_li, &orphan_li)?;
    assert_eq!(report.orphan_n, 1);

    let public = spec.clone().with_state(IndexState::Public);
    assert!(Maintainer::new(&public).is_visible());
    let insert = Maintainer::new(&public).on_insert(&row_li[0].0, &row_li[0].1)?;
    assert!(insert.is_some());
    let delete = Maintainer::new(&public)
      .on_delete(&row_li[0].0, &row_li[0].1)?
      .ok_or(Error::CorruptEntry("missing delete mutation"))?;
    assert_eq!(delete.value, None);
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn kv_hnsw_scope_isolation_and_vector_wire_roundtrip() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let left = KvHnsw {
      phys_table_id: 1024,
      index_id: IndexId::new(3),
      scope_id: Some(ScopeId::new(1)),
    };
    let right = KvHnsw {
      phys_table_id: 1024,
      index_id: IndexId::new(3),
      scope_id: Some(ScopeId::new(2)),
    };
    assert_ne!(left.adjacency_key(0, 9)?, right.adjacency_key(0, 9)?);
    assert_ne!(left.tombstone_key(9)?, right.tombstone_key(9)?);
    assert_ne!(left.meta_key()?, right.meta_key()?);
    assert_ne!(left.state_key()?, right.state_key()?);
    let range = left.adjacency_range(0)?;
    let foreign = right.adjacency_key(0, 9)?;
    match (&range.begin, &range.end) {
      (KeyBound::Included(begin), KeyBound::Excluded(end)) => {
        assert!(foreign.as_slice() < begin.as_slice() || foreign.as_slice() >= end.as_slice());
      }
      _ => return Err(Error::CorruptEntry("unexpected adjacency range")),
    }

    let vector = vec![0.125_f32, -0.25, 0.5, 1.0];
    let raw = encode_vector(&vector)?;
    assert_eq!(decode_vector(&raw)?, vector);
    let neighbor_li = vec![1_u64, 2, 3];
    assert_eq!(
      decode_adjacency(&encode_adjacency(&neighbor_li))?,
      neighbor_li
    );
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn kv_hnsw_index_flush_and_search() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec);
    let spec = KvHnsw {
      phys_table_id: 1024,
      index_id: IndexId::new(5),
      scope_id: Some(ScopeId::new(9)),
    };
    let mut index = KvHnswIndex::new(kv, spec, VectorMetric::L2, 32)?;
    index
      .put_node(1, &[0.0, 0.0, 0.0, 0.0], &[2, 3], TimeoutBudget::empty())
      .await?;
    index
      .put_node(2, &[0.1, 0.0, 0.0, 0.0], &[1], TimeoutBudget::empty())
      .await?;
    index
      .put_node(3, &[9.0, 9.0, 9.0, 9.0], &[1], TimeoutBudget::empty())
      .await?;
    index.enqueue(1, TimeoutBudget::empty()).await?;
    index.enqueue(2, TimeoutBudget::empty()).await?;
    index.enqueue(3, TimeoutBudget::empty()).await?;
    assert_eq!(index.flush_delta(10, TimeoutBudget::empty()).await?, 3);
    assert_eq!(index.delta_len(), 0);

    let found = index
      .search(&[0.0, 0.0, 0.0, 0.0], 2, 8, TimeoutBudget::empty())
      .await?;
    assert_eq!(found.first().map(|item| item.0), Some(1));
    index.mark_tombstone(2, TimeoutBudget::empty()).await?;
    let found = index
      .search(&[0.1, 0.0, 0.0, 0.0], 2, 8, TimeoutBudget::empty())
      .await?;
    assert!(!found.iter().any(|(id, _)| *id == 2));
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn kv_hnsw_reject_invalid_layout() -> TestResult {
  assert!(
    KvHnsw {
      phys_table_id: 1,
      index_id: IndexId::new(1),
      scope_id: None,
    }
    .validate()
    .is_err()
  );
  assert!(
    KvHnsw {
      phys_table_id: 1024,
      index_id: IndexId::new(1),
      scope_id: Some(ScopeId::new(0)),
    }
    .validate()
    .is_err()
  );
  Ok(())
}

#[test]
fn mode_a_scope_change_index_prefix() -> TestResult {
  let scoped = IndexSpec::new(
    TenantId::new(1),
    1024,
    Some(ScopeId::new(55)),
    IndexId::new(2),
    vec![ColId::new(1)],
  );
  let other = IndexSpec::new(
    TenantId::new(1),
    1024,
    Some(ScopeId::new(56)),
    IndexId::new(2),
    vec![ColId::new(1)],
  );
  let base = row(b"pk", 1, "x");
  let left = scoped
    .entry(&base, &Handle::Common(b"handle".to_vec()))?
    .ok_or("missing")?;
  let right = other
    .entry(&base, &Handle::Common(b"handle".to_vec()))?
    .ok_or("missing")?;
  assert_ne!(left.key, right.key);
  assert!(left.key.starts_with(&scoped.prefix()?));
  assert!(!left.key.starts_with(&other.prefix()?));
  Ok(())
}

#[test]
fn key_datum_orders_int128_and_uint128() -> TestResult {
  let i128_spec = IndexSpec::new(
    TenantId::new(1),
    1024,
    None,
    IndexId::new(5),
    vec![ColId::new(3)],
  );
  let ordered_i128 = [i128::MIN, -1_i128, 0_i128, 1_i128, i128::MAX];
  let mut enc_i128 = Vec::new();
  for val in ordered_i128 {
    let row_val = row(b"k", 1, "x").with_field(ColId::new(3), OwnedDatum::Int128(val));
    let entry = i128_spec
      .entry(&row_val, &Handle::Int(1))?
      .ok_or("missing i128 entry")?;
    enc_i128.push(entry.key);
  }
  for pair in enc_i128.windows(2) {
    assert!(pair[0] < pair[1], "Int128 key ordering failed");
  }

  let ordered_u128 = [0_u128, 1_u128, i128::MAX as u128 + 1, u128::MAX];
  let mut enc_u128 = Vec::new();
  for val in ordered_u128 {
    let row_val = row(b"k", 1, "x").with_field(ColId::new(3), OwnedDatum::Uint128(val));
    let entry = i128_spec
      .entry(&row_val, &Handle::Int(1))?
      .ok_or("missing u128 entry")?;
    enc_u128.push(entry.key);
  }
  for pair in enc_u128.windows(2) {
    assert!(pair[0] < pair[1], "Uint128 key ordering failed");
  }
  Ok(())
}

#[test]
fn numeric_inet_and_jsonb_keys_are_ordered_and_canonical() -> TestResult {
  let spec = IndexSpec::new(
    TenantId::new(1),
    1024,
    None,
    IndexId::new(9),
    vec![ColId::new(1)],
  );
  let key = |value: OwnedDatum| -> Result<Vec<u8>, Error> {
    let row = Row::new().with_field(ColId::new(1), value);
    spec
      .key_of(&row, &Handle::Int(1))?
      .ok_or(Error::InvalidSpec("missing key"))
  };
  let numeric = |text: &str| key(OwnedDatum::Numeric(text.parse().unwrap())).unwrap();
  assert_eq!(numeric("1.5"), numeric("1.50"));
  assert_eq!(numeric("0"), numeric("-0"));
  assert!(numeric("-2") < numeric("-1"));
  assert!(numeric("-1") < numeric("0"));
  assert!(numeric("0") < numeric("1"));
  assert!(numeric("1.5") < numeric("1.51"));
  assert!(numeric("9") < numeric("10"));

  let inet = |text: &str| key(OwnedDatum::Inet(text.parse().unwrap())).unwrap();
  assert_eq!(inet("10.0.0.1/24"), inet("10.0.0.1/24"));
  assert!(inet("10.0.0.0/8") < inet("10.1.0.0/16"));
  assert!(inet("10.0.0.1/8") < inet("10.0.0.0/32"));

  let jsonb = |text: &'static [u8]| key(Datum::Jsonb(text).into_owned()).unwrap();
  assert_eq!(jsonb(b"{\"a\":1}"), jsonb(b"{\"a\":1}"));
  assert_ne!(jsonb(b"{\"a\":1}"), jsonb(b"{\"a\":2}"));
  Ok(())
}

#[test]
fn every_binary_and_unary_operator_roundtrips_through_the_stable_wire_code() -> TestResult {
  use anydb_expr::UnaryOp;

  let binary_li = [
    BinaryOp::Add,
    BinaryOp::Sub,
    BinaryOp::Mul,
    BinaryOp::Div,
    BinaryOp::Mod,
    BinaryOp::BitAnd,
    BinaryOp::BitOr,
    BinaryOp::BitXor,
    BinaryOp::Shl,
    BinaryOp::Shr,
    BinaryOp::Concat,
    BinaryOp::Eq,
    BinaryOp::Ne,
    BinaryOp::Lt,
    BinaryOp::Le,
    BinaryOp::Gt,
    BinaryOp::Ge,
    BinaryOp::Like,
    BinaryOp::LikeInsensitive,
    BinaryOp::SimilarTo,
    BinaryOp::RegexMatch,
    BinaryOp::RegexMatchInsensitive,
  ];
  for op in binary_li {
    let node_li = [
      ExprNode::Int8(1),
      ExprNode::Int8(2),
      ExprNode::Binary {
        op,
        left: ExprId(0),
        right: ExprId(1),
      },
    ];
    let plan = compile_expr(&encode_expr(&node_li, &[], ExprId(2))?, Vec::new())?;
    match &plan.node_li()[2] {
      ExprNode::Binary { op: decoded, .. } => assert_eq!(*decoded, op),
      other => return Err(format!("unexpected node {other:?}").into()),
    }
  }
  let unary_li = [
    UnaryOp::Neg,
    UnaryOp::Not,
    UnaryOp::BitNot,
    UnaryOp::Abs,
    UnaryOp::IsNull,
    UnaryOp::IsNotNull,
    UnaryOp::IsTrue,
    UnaryOp::IsFalse,
    UnaryOp::IsUnknown,
  ];
  for op in unary_li {
    let node_li = [ExprNode::Int8(1), ExprNode::Unary { op, arg: ExprId(0) }];
    let plan = compile_expr(&encode_expr(&node_li, &[], ExprId(1))?, Vec::new())?;
    match &plan.node_li()[1] {
      ExprNode::Unary { op: decoded, .. } => assert_eq!(*decoded, op),
      other => return Err(format!("unexpected node {other:?}").into()),
    }
  }
  Ok(())
}

#[test]
fn case_with_odd_branch_count_is_rejected() -> TestResult {
  let node_li = [
    ExprNode::Bool(true),
    ExprNode::Int8(1),
    ExprNode::Case {
      when_li: 0..1,
      default: ExprId(1),
    },
  ];
  let err = compile_expr(&encode_expr(&node_li, &[ExprId(0)], ExprId(2))?, Vec::new()).err();
  assert!(err.is_some());
  Ok(())
}

#[test]
fn non_unique_integer_handle_tail_carries_the_tikv_int_tag() -> TestResult {
  let spec = IndexSpec::new(
    TenantId::new(1),
    1024,
    None,
    IndexId::new(7),
    vec![ColId::new(1)],
  );
  let base = row(b"pk", 42, "x");
  let entry = spec
    .entry(&base, &Handle::Int(42))?
    .ok_or("missing non-unique entry")?;
  let tail = &entry.key[entry.key.len() - 9..];
  assert_eq!(tail[0], 0x03);
  assert_eq!(spec.decode(&entry)?.handle, Handle::Int(42));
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

#[test]
fn backfill_batch_rejects_duplicate_and_unique_conflicts() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec);
    let plain = IndexSpec::new(
      TenantId::new(1),
      1024,
      None,
      IndexId::new(7),
      vec![ColId::new(1)],
    );
    let unique = plain.clone().with_unique(true);
    let duplicate_li = vec![
      KvMutation::put(b"idx-a".to_vec(), b"a".to_vec()),
      KvMutation::put(b"idx-a".to_vec(), b"b".to_vec()),
    ];
    let start_ts = cluster.tso_one();
    let err = write_reorg_batch(
      &kv,
      start_ts,
      &duplicate_li,
      &unique,
      TimeoutBudget::empty(),
    )
    .await
    .err()
    .ok_or(Error::InvalidSpec("duplicate key was accepted"))?;
    assert!(matches!(&err, Error::UniqueViolation(_)));
    assert_eq!(err.sqlstate(), anydb_base::SQLSTATE_UNIQUE_VIOLATION);
    assert!(
      write_reorg_batch(&kv, start_ts, &duplicate_li, &plain, TimeoutBudget::empty())
        .await
        .is_err()
    );

    let first_li = vec![KvMutation::put(b"idx-b".to_vec(), b"b".to_vec())];
    write_reorg_batch(&kv, start_ts, &first_li, &plain, TimeoutBudget::empty()).await?;
    let second_li = vec![KvMutation::put(b"idx-b".to_vec(), b"c".to_vec())];
    let later_ts = cluster.tso_one();
    assert!(
      write_reorg_batch(&kv, later_ts, &second_li, &unique, TimeoutBudget::empty())
        .await
        .is_err()
    );
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn evicted_cache_still_serves_search_from_the_same_snapshot() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec);
    let spec = KvHnsw {
      phys_table_id: 1024,
      index_id: IndexId::new(11),
      scope_id: None,
    };
    let mut index = KvHnswIndex::new(kv, spec, VectorMetric::L2, 1)?;
    for node in 0..16_u64 {
      let offset = node as f32 * 0.01;
      index
        .put_node(node, &[offset, offset], &[], TimeoutBudget::empty())
        .await?;
      index.enqueue(node, TimeoutBudget::empty()).await?;
    }
    assert_eq!(index.flush_delta(32, TimeoutBudget::empty()).await?, 16);
    let found = index
      .search(&[0.05, 0.05], 3, 8, TimeoutBudget::empty())
      .await?;
    assert_eq!(found.len(), 3);
    assert!(found.iter().any(|(id, _)| *id == 5));
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn index_pushdown_rejects_non_wire_key_types_and_index_shapes() -> TestResult {
  use anydb_base::SqlType;
  use anydb_catalog::IndexKeyAttr;

  let mut meta = IndexMeta::new(IndexId::new(3), "cover", 16_384, vec![ColId::new(1)]);
  assert!(supports_tikv_index_pushdown_type_li(
    &meta,
    &[SqlType::Int8]
  ));
  assert!(!supports_tikv_index_pushdown_type_li(
    &meta,
    &[SqlType::Int8, SqlType::Text]
  ));
  assert!(is_tikv_index_wire(SqlType::Uuid));
  // Temporal, decimal, network and container encodings stay on the local path.
  for kind in [
    SqlType::Date,
    SqlType::Time,
    SqlType::Timestamp,
    SqlType::Numeric,
    SqlType::Jsonb,
    SqlType::Inet,
    SqlType::Int128,
    SqlType::Int4Array,
  ] {
    assert!(!is_tikv_index_wire(kind), "{kind:?}");
    assert!(!supports_tikv_index_pushdown_type_li(&meta, &[kind]));
  }

  meta.state = IndexState::WriteOnly;
  assert!(!supports_tikv_index_pushdown_type_li(
    &meta,
    &[SqlType::Int8]
  ));
  meta.state = IndexState::Public;
  meta.key_attr_li.push(IndexKeyAttr::new("c", ""));
  assert!(!supports_tikv_index_pushdown_type_li(
    &meta,
    &[SqlType::Int8]
  ));
  meta.key_attr_li.clear();
  meta.expr_raw = Some(vec![0x58, 0x45]);
  assert!(!supports_tikv_index_pushdown_type_li(
    &meta,
    &[SqlType::Int8]
  ));
  meta.expr_raw = None;
  meta.include_col_li.push(ColId::new(2));
  assert!(!supports_tikv_index_pushdown_type_li(
    &meta,
    &[SqlType::Int8]
  ));
  meta.include_col_li.clear();
  assert!(!supports_tikv_index_pushdown_type_li(&meta, &[]));
  assert!(!supports_tikv_index_pushdown_type_li(
    &meta,
    &[SqlType::Int8, SqlType::Text]
  ));

  let meta_empty = IndexMeta::new(IndexId::new(4), "empty", 16_384, Vec::new());
  assert!(!supports_tikv_index_pushdown_type_li(
    &meta_empty,
    &[SqlType::Int8]
  ));
  assert!(!supports_tikv_index_pushdown_type_li(&meta_empty, &[]));
  Ok(())
}

/// Reads the persisted entry point from the mutable state row.
fn state_entry_at(
  cluster: &MockCluster,
  codec: &anydb_kv::KeyspaceCodec,
  spec: &KvHnsw,
  ts: u64,
) -> StateResult<Option<u64>> {
  let key = codec.pack_key(&spec.state_key()?);
  let Some(raw) = cluster.get_value(&key, ts) else {
    return Ok(None);
  };
  if raw.get(5) != Some(&1) {
    return Ok(None);
  }
  let bytes: [u8; 8] = raw
    .get(6..14)
    .and_then(|slice| slice.try_into().ok())
    .ok_or(Error::CorruptEntry("state row entry width"))?;
  Ok(Some(u64::from_be_bytes(bytes)))
}

type StateResult<T> = Result<T, Error>;

#[test]
fn hnsw_flush_merges_in_batches_and_keeps_graph_searchable() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec);
    let spec = KvHnsw {
      phys_table_id: 1024,
      index_id: IndexId::new(21),
      scope_id: None,
    };
    let mut index = KvHnswIndex::new(kv, spec, VectorMetric::L2, 64)?;
    for node in 0..5_u64 {
      let offset = node as f32 * 0.01;
      index
        .put_node(node, &[offset, offset], &[], TimeoutBudget::empty())
        .await?;
      index.enqueue(node, TimeoutBudget::empty()).await?;
    }
    assert_eq!(index.flush_delta(2, TimeoutBudget::empty()).await?, 2);
    assert_eq!(index.flush_delta(2, TimeoutBudget::empty()).await?, 2);
    assert_eq!(index.flush_delta(2, TimeoutBudget::empty()).await?, 1);
    assert_eq!(index.flush_delta(2, TimeoutBudget::empty()).await?, 0);
    let found = index
      .search(&[0.0, 0.0], 3, 8, TimeoutBudget::empty())
      .await?;
    assert_eq!(found.len(), 3);
    assert_eq!(found.first().map(|(id, _)| *id), Some(0));
    Ok::<(), Error>(())
  })?;
  Ok(())
}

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
    assert_eq!(state_entry_at(&cluster, &codec, &spec, ts)?, Some(7));
    assert!(
      cluster
        .get_value(&codec.pack_key(&spec.vector_key(7)?), ts)
        .is_some()
    );

    index.mark_tombstone(7, TimeoutBudget::empty()).await?;
    let ts = cluster.tso_one();
    assert!(
      cluster
        .get_value(&codec.pack_key(&spec.tombstone_key(7)?), ts)
        .is_some()
    );
    assert_eq!(index.flush_delta(16, TimeoutBudget::empty()).await?, 1);
    let ts = cluster.tso_one();

    let base = spec.base_prefix()?;
    let end = strinc(&base).ok_or(Error::CorruptEntry("scope has no upper bound"))?;
    let packed = codec.pack_range(&base, &end);
    let pair_li = cluster.scan_range(&packed.start, &packed.end, ts, 1_000);
    let node_bytes = 7_u64.to_be_bytes();
    let leftover = pair_li.iter().any(|(physical, _)| {
      codec
        .strip_key(physical)
        .is_ok_and(|logical| logical.ends_with(&node_bytes))
    });
    assert!(!leftover, "tombstoned node rows were not cleaned");

    let entry = state_entry_at(&cluster, &codec, &spec, ts)?;
    assert_ne!(entry, Some(7));
    assert!(entry.is_some(), "entry was not migrated to a live node");

    let found = index
      .search(&[0.0, 0.0], 3, 8, TimeoutBudget::empty())
      .await?;
    assert!(!found.iter().any(|(id, _)| *id == 7));
    assert!(!found.is_empty());
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn hnsw_independent_writers_share_state_without_losing_the_entry() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let spec = KvHnsw {
      phys_table_id: 1024,
      index_id: IndexId::new(23),
      scope_id: None,
    };
    let mut left = KvHnswIndex::new(
      MockTiKvClient::new(cluster.clone(), codec.clone()),
      spec.clone(),
      VectorMetric::L2,
      32,
    )?;
    let mut right = KvHnswIndex::new(
      MockTiKvClient::new(cluster.clone(), codec.clone()),
      spec.clone(),
      VectorMetric::L2,
      32,
    )?;
    left
      .put_node(1, &[0.0, 0.0], &[], TimeoutBudget::empty())
      .await?;
    left.enqueue(1, TimeoutBudget::empty()).await?;
    assert_eq!(left.flush_delta(8, TimeoutBudget::empty()).await?, 1);
    let entry = state_entry_at(&cluster, &codec, &spec, cluster.tso_one())?;
    assert_eq!(entry, Some(1));

    // A second writer persists a vector without touching the mutable state row.
    right
      .put_node(2, &[1.0, 1.0], &[], TimeoutBudget::empty())
      .await?;
    assert_eq!(
      state_entry_at(&cluster, &codec, &spec, cluster.tso_one())?,
      entry
    );
    right.enqueue(2, TimeoutBudget::empty()).await?;
    assert_eq!(right.flush_delta(8, TimeoutBudget::empty()).await?, 1);

    let found = right
      .search(&[0.0, 0.0], 2, 8, TimeoutBudget::empty())
      .await?;
    assert!(found.iter().any(|(id, _)| *id == 1));
    assert!(found.iter().any(|(id, _)| *id == 2));
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn decode_index_tail_rejects_truncated_int_tag() -> TestResult {
  assert!(decode_index_tail(&[0x03, 1, 2]).is_err());
  let int_tail = Handle::Int(7).encode_index_tail();
  assert_eq!(int_tail.len(), 9);
  assert_eq!(decode_index_tail(&int_tail)?, Handle::Int(7));
  assert_eq!(
    decode_index_tail(b"common-handle")?,
    Handle::Common(b"common-handle".to_vec())
  );
  Ok(())
}

#[test]
fn unique_decode_rejects_handle_tail_without_a_null_key() -> TestResult {
  let spec = unique_spec(false);
  let base = row(b"pk", 9, "x");
  let entry = spec.entry(&base, &Handle::Int(9))?.ok_or("missing entry")?;
  let mut corrupt = IndexEntry {
    key: entry.key.clone(),
    value: entry.value.clone(),
  };
  corrupt.key.push(0x03);
  corrupt.key.extend_from_slice(&9_i64.to_be_bytes());
  assert!(spec.decode(&corrupt).is_err());

  let not_distinct = unique_spec(true);
  let null_row = Row::new().with_field(ColId::new(1), OwnedDatum::Null);
  let entry = not_distinct
    .entry(&null_row, &Handle::Int(1))?
    .ok_or("missing null entry")?;
  let mut corrupt = IndexEntry {
    key: entry.key,
    value: entry.value,
  };
  corrupt.key.push(0x03);
  corrupt.key.extend_from_slice(&1_i64.to_be_bytes());
  assert!(not_distinct.decode(&corrupt).is_err());
  Ok(())
}

#[test]
fn index_spec_preserves_and_validates_key_attributes() -> TestResult {
  let mut meta = IndexMeta::new(IndexId::new(3), "attr", 16_384, vec![ColId::new(1)]);
  meta.key_attr_li = vec![IndexKeyAttr::new("c", "")];
  let spec = IndexSpec::from_meta(TenantId::new(1), 1024, None, &meta, None, None)?;
  assert_eq!(spec.key_attr_li.len(), 1);
  assert_eq!(spec.key_attr_li[0].collation.as_str(), "c");

  meta.key_attr_li = vec![IndexKeyAttr::new("c", ""), IndexKeyAttr::new("d", "")];
  assert!(
    IndexSpec::from_meta(TenantId::new(1), 1024, None, &meta, None, None).is_err(),
    "misaligned key attributes were accepted"
  );

  let mut expr_meta = IndexMeta::new(IndexId::new(4), "expr", 16_384, Vec::new());
  expr_meta.expr_raw = Some(vec![0x58, 0x45]);
  expr_meta.key_attr_li = vec![IndexKeyAttr::new("c", "")];
  let expr_node = [
    ExprNode::Column(0),
    ExprNode::Int8(1),
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let expr = compile_expr(
    &encode_expr(&expr_node, &[], ExprId(2))?,
    vec![ColId::new(1)],
  )?;
  assert!(
    IndexSpec::from_meta(TenantId::new(1), 1024, None, &expr_meta, None, Some(expr)).is_err(),
    "expression index accepted key attributes"
  );
  Ok(())
}

#[test]
fn admin_check_flags_duplicate_stored_entries() -> TestResult {
  let spec = unique_spec(false);
  let base = row(b"a", 7, "x");
  let entry = spec.entry(&base, &Handle::Int(1))?.ok_or("missing entry")?;
  let entry_li = vec![
    (entry.key.clone(), entry.value.clone()),
    (entry.key, entry.value),
  ];
  let row_li = vec![(base, Handle::Int(1))];
  let report = admin_check_index(&spec, &row_li, &entry_li)?;
  assert_eq!(report.mismatch_n, 1);
  assert!(!report.is_clean());
  Ok(())
}

#[test]
fn hnsw_flush_conflict_keeps_the_queue_for_retry() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec);
    let spec = KvHnsw {
      phys_table_id: 1024,
      index_id: IndexId::new(24),
      scope_id: None,
    };
    let mut index = KvHnswIndex::new(kv, spec, VectorMetric::L2, 32)?;
    for node in 0..2_u64 {
      let offset = node as f32 * 0.01;
      index
        .put_node(node, &[offset, offset], &[], TimeoutBudget::empty())
        .await?;
      index.enqueue(node, TimeoutBudget::empty()).await?;
    }
    cluster.inject_prewrite_conflict();
    let err = index.flush_delta(8, TimeoutBudget::empty()).await;
    assert!(matches!(err, Err(Error::Kv(KvError::Conflict))));

    // The conflict rolled the batch back, so the queue still drains on retry.
    assert_eq!(index.flush_delta(8, TimeoutBudget::empty()).await?, 2);
    let found = index
      .search(&[0.0, 0.0], 2, 8, TimeoutBudget::empty())
      .await?;
    assert_eq!(found.len(), 2);
    Ok::<(), Error>(())
  })?;
  Ok(())
}
