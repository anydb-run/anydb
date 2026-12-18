//! Secondary-index equality probes and ordered equality-key ranges.

use std::error;

use anydb_base::{ColId, Datum, IndexId, KeyBound, OrgId, OwnedDatum, TimeoutBudget};
use anydb_catalog::IndexState;
use anydb_index::{
  Error, Handle, IndexEntry, IndexSpec, Maintainer, Row, ScalarValue, write_reorg_batch,
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Two-column non-unique index used by the equality tests.
fn composite_spec() -> IndexSpec {
  IndexSpec::new(
    OrgId::new(1),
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
        .ok_or(Error::CorruptEntry("missing mutation"))?;
      mutation_li.push(mutation);
    }
    let start_ts = cluster.tso_one();
    write_reorg_batch(&kv, start_ts, &mutation_li, &spec, TimeoutBudget::empty()).await?;

    let range = spec
      .equality_range(&[Datum::Int8(7)])?
      .ok_or(Error::CorruptEntry("missing range"))?;
    let (begin, end) = match (&range.begin, &range.end) {
      (KeyBound::Included(begin), KeyBound::Excluded(end)) => (begin.clone(), end.clone()),
      _ => {
        return Err(Error::CorruptEntry("unexpected equality range"));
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
