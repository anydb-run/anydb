//! Secondary-index equality probes and the ordered nested-loop join.

use std::error;

use anydb_base::{ColId, Datum, IndexId, KeyBound, OwnedDatum, TenantId, TimeoutBudget};
use anydb_catalog::IndexState;
use anydb_index::{
  Handle, IndexEntry, IndexJoinRow, IndexNestedLoopJoin, IndexSpec, Maintainer, Row, ScalarValue,
  write_reorg_batch,
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

mod support;

use support::{row, unique_spec};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Two-column non-unique index used by the join tests.
fn composite_spec() -> IndexSpec {
  IndexSpec::new(
    TenantId::new(1),
    2048,
    None,
    IndexId::new(9),
    vec![ColId::new(1), ColId::new(2)],
  )
}

/// Row carrying the two key columns of [`composite_spec`].
fn composite_row(id: i64, name: &'static str) -> Row {
  Row::new()
    .with_field(ColId::new(1), OwnedDatum::Int8(id))
    .with_field(ColId::new(2), OwnedDatum::Text(name.into()))
}

/// Encodes one row of `spec` as an inner join row.
fn join_row(
  spec: &IndexSpec,
  id: i64,
  name: &'static str,
  handle: i64,
) -> Result<IndexJoinRow, Box<dyn error::Error>> {
  let entry = spec
    .entry(&composite_row(id, name), &Handle::Int(handle))?
    .ok_or("missing entry")?;
  Ok(IndexJoinRow::from_entry(spec, entry)?)
}

#[test]
fn equality_range_covers_only_the_probe_prefix() -> TestResult {
  let spec = composite_spec();
  let prefix = spec
    .equality_prefix(&[Datum::Int8(7), Datum::Text("alpha")])?
    .ok_or("missing prefix")?;
  assert!(prefix.starts_with(&spec.prefix()?));

  let range = spec
    .equality_range(&[Datum::Int8(7), Datum::Text("alpha")])?
    .ok_or("missing range")?;
  let alpha = spec
    .entry(&composite_row(7, "alpha"), &Handle::Int(1))?
    .ok_or("missing alpha")?;
  let beta = spec
    .entry(&composite_row(7, "beta"), &Handle::Int(2))?
    .ok_or("missing beta")?;
  let other_id = spec
    .entry(&composite_row(8, "alpha"), &Handle::Int(3))?
    .ok_or("missing other")?;
  assert!(range.contains(&alpha.key));
  assert!(!range.contains(&beta.key));
  assert!(!range.contains(&other_id.key));
  // A probe range is strictly narrower than the whole index.
  assert_ne!(range, spec.range()?);

  let first_col = spec
    .equality_range(&[Datum::Int8(7)])?
    .ok_or("missing range")?;
  assert!(first_col.contains(&alpha.key));
  assert!(first_col.contains(&beta.key));
  assert!(!first_col.contains(&other_id.key));
  Ok(())
}

#[test]
fn equality_probe_rejects_empty_width_and_returns_none_for_null() -> TestResult {
  let spec = composite_spec();
  assert!(spec.equality_prefix(&[]).is_err());
  assert!(
    spec
      .equality_prefix(&[Datum::Int8(1), Datum::Text("a"), Datum::Int8(2)])
      .is_err()
  );
  assert!(spec.equality_prefix(&[Datum::Null])?.is_none());
  assert!(
    spec
      .equality_prefix(&[Datum::Int8(1), Datum::Null])?
      .is_none()
  );
  Ok(())
}

#[test]
fn nested_loop_join_probes_only_matching_handles() -> TestResult {
  let spec = composite_spec();
  // Insertion order is deliberately different from key order.
  let row_li = vec![
    join_row(&spec, 8, "alpha", 3)?,
    join_row(&spec, 7, "beta", 2)?,
    join_row(&spec, 7, "alpha", 1)?,
  ];
  let join = IndexNestedLoopJoin::new(&spec, row_li)?;

  let matched = join.probe(&[Datum::Int8(7), Datum::Text("alpha")])?;
  assert_eq!(matched.len(), 1);
  assert_eq!(matched[0].handle, Handle::Int(1));

  let seven = join.handle_li(&[Datum::Int8(7)])?;
  assert_eq!(seven, [&Handle::Int(1), &Handle::Int(2)]);
  assert!(join.probe(&[Datum::Int8(99)])?.is_empty());
  assert!(join.probe(&[Datum::Null])?.is_empty());
  assert!(join.probe(&[]).is_err());

  let outer_li = vec![
    vec![OwnedDatum::Int8(7)],
    vec![OwnedDatum::Int8(8)],
    vec![OwnedDatum::Null],
  ];
  let paired = join.join(&outer_li)?;
  assert_eq!(
    paired.iter().map(|(outer, _)| *outer).collect::<Vec<_>>(),
    vec![0, 0, 1]
  );
  assert_eq!(paired[0].1, &Handle::Int(1));
  assert_eq!(paired[1].1, &Handle::Int(2));
  assert_eq!(paired[2].1, &Handle::Int(3));
  Ok(())
}

#[test]
fn unique_equality_point_lookup_returns_one_handle() -> TestResult {
  let spec = unique_spec(false);
  let first = spec
    .entry(&row(b"pk", 10, "a"), &Handle::Int(10))?
    .ok_or("missing entry")?;
  let second = spec
    .entry(&row(b"pk", 11, "b"), &Handle::Int(11))?
    .ok_or("missing entry")?;
  let row_li = vec![
    IndexJoinRow::from_entry(&spec, first)?,
    IndexJoinRow::from_entry(&spec, second)?,
  ];
  let join = IndexNestedLoopJoin::new(&spec, row_li)?;
  let matched = join.probe(&[Datum::Int8(10)])?;
  assert_eq!(matched.len(), 1);
  assert_eq!(matched[0].handle, Handle::Int(10));
  assert!(join.probe(&[Datum::Int8(12)])?.is_empty());
  Ok(())
}

#[test]
fn join_rejects_rows_outside_the_index_prefix() {
  let spec = composite_spec();
  let row_li = vec![IndexJoinRow::new(vec![0xff], Handle::Int(1))];
  assert!(IndexNestedLoopJoin::new(&spec, row_li).is_err());
}

#[test]
fn equality_range_scans_only_matching_entries_in_kv() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec.clone());
    let spec = composite_spec().with_state(IndexState::WriteReorg);
    let maintainer = Maintainer::new(&spec);
    let mut mutation_li = Vec::new();
    for (id, name, handle) in [
      (7_i64, "alpha", 1_i64),
      (7, "beta", 2),
      (8, "alpha", 3),
      (8, "beta", 4),
    ] {
      let mutation = maintainer
        .backfill(&composite_row(id, name), &Handle::Int(handle))?
        .ok_or(anydb_index::Error::CorruptEntry("missing mutation"))?;
      mutation_li.push(mutation);
    }
    let start_ts = cluster.tso_one();
    write_reorg_batch(&kv, start_ts, &mutation_li, &spec, TimeoutBudget::empty()).await?;

    let range = spec
      .equality_range(&[Datum::Int8(7)])?
      .ok_or(anydb_index::Error::CorruptEntry("missing range"))?;
    let (begin, end) = match (&range.begin, &range.end) {
      (KeyBound::Included(begin), KeyBound::Excluded(end)) => (begin.clone(), end.clone()),
      _ => {
        return Err(anydb_index::Error::CorruptEntry(
          "unexpected equality range",
        ));
      }
    };
    let packed = codec.pack_range(&begin, &end);
    let pair_li = cluster.scan_range(&packed.start, &packed.end, cluster.tso_one(), 100);
    let mut handle_li = Vec::new();
    for (physical, value) in pair_li {
      let entry = IndexEntry {
        key: codec.strip_key(&physical)?.to_vec(),
        value,
      };
      let decoded = spec.decode(&entry)?;
      assert_eq!(decoded.key_li.first(), Some(&ScalarValue::Int(7)));
      handle_li.push(decoded.handle);
    }
    assert_eq!(handle_li.len(), 2);
    assert!(handle_li.contains(&Handle::Int(1)));
    assert!(handle_li.contains(&Handle::Int(2)));
    Ok::<(), anydb_index::Error>(())
  })?;
  Ok(())
}
