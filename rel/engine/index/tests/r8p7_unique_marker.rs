//! Unique marker layout regression tests (`r8p7`).
//!
//! A unique integer handle value may start with any byte, including the local
//! `INCLUDE` tags, so uniqueness must be derived from the declared index layout
//! rather than from the first byte of the value.

use std::error;

use anydb_base::{ColId, HandleKind, IndexId, OrgId, OwnedDatum, TimeoutBudget};
use anydb_index::{Error, Handle, IndexSpec, KvMutation, Maintainer, Row, write_reorg_batch};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_spi_rel::IndexState;
use hio::MockRuntime;

mod support;

use support::{row, unique_spec};

type TestResult = Result<(), Box<dyn error::Error>>;

fn int_handle(first: u8) -> Handle {
  Handle::Int(i64::from_be_bytes([first, 0, 0, 0, 0, 0, 0, 1]))
}

fn two_col_row(id: i64, name: OwnedDatum) -> Row {
  Row::new()
    .with_field(ColId::new(1), OwnedDatum::Int8(id))
    .with_field(ColId::new(2), name)
}

#[test]
fn r8p7_unique_value_first_byte_matrix_is_strict() -> TestResult {
  let base = unique_spec(false);
  let covered = base.clone().with_include(vec![ColId::new(2)]);
  let not_distinct = unique_spec(true);
  let not_distinct_covered = not_distinct.clone().with_include(vec![ColId::new(2)]);
  let r = row(b"pk", 5, "payload");

  for first in [0x00_u8, 0x01, 0x02, 0x03, 0xff] {
    let handle = int_handle(first);
    let strict = base
      .entry(&r, &handle)?
      .ok_or(Error::CorruptEntry("missing entry"))?;
    assert_eq!(strict.value.first().copied(), Some(first));
    assert!(base.value_is_strict_unique(&strict.value)?);
    assert_eq!(
      base.key_of(&r, &handle)?.as_deref(),
      Some(strict.key.as_slice())
    );

    let strict_covered = covered
      .entry(&r, &handle)?
      .ok_or(Error::CorruptEntry("missing covered entry"))?;
    assert_eq!(strict_covered.value.first().copied(), Some(0x04));
    assert!(covered.value_is_strict_unique(&strict_covered.value)?);
    assert_eq!(
      covered.key_of(&r, &handle)?.as_deref(),
      Some(strict_covered.key.as_slice())
    );

    for spec in [&not_distinct, &not_distinct_covered] {
      let entry = spec
        .entry(&r, &handle)?
        .ok_or(Error::CorruptEntry("missing entry"))?;
      assert!(spec.value_is_strict_unique(&entry.value)?);
    }
  }

  for spec in [base.clone(), covered.clone()] {
    let null_row = Row::new()
      .with_field(ColId::new(1), OwnedDatum::Null)
      .with_field(ColId::new(2), OwnedDatum::Int8(5));
    let handle = int_handle(0x02);
    let entry = spec
      .entry(&null_row, &handle)?
      .ok_or(Error::CorruptEntry("missing demoted entry"))?;
    assert!(!spec.value_is_strict_unique(&entry.value)?);
    assert_eq!(
      spec.key_of(&null_row, &handle)?.as_deref(),
      Some(entry.key.as_slice())
    );
  }

  for spec in [not_distinct, not_distinct_covered] {
    let null_row = Row::new()
      .with_field(ColId::new(1), OwnedDatum::Null)
      .with_field(ColId::new(2), OwnedDatum::Int8(5));
    let entry = spec
      .entry(&null_row, &int_handle(0x02))?
      .ok_or(Error::CorruptEntry("missing not-distinct entry"))?;
    assert!(spec.value_is_strict_unique(&entry.value)?);
  }
  Ok(())
}

#[test]
fn r8p7_composite_common_handle_and_include_layouts() -> TestResult {
  let composite = IndexSpec::new(
    OrgId::new(1),
    4096,
    IndexId::new(8),
    vec![ColId::new(1), ColId::new(2)],
  )
  .with_unique(true)
  .with_handle_kind(HandleKind::CommonHandle);
  let row = two_col_row(2, OwnedDatum::Int8(2));
  let handle = Handle::Common(vec![0x00, 0x02, 0xff, 0x03]);
  let entry = composite
    .entry(&row, &handle)?
    .ok_or(Error::CorruptEntry("missing entry"))?;
  assert!(composite.value_is_strict_unique(&entry.value)?);
  assert_eq!(composite.decode(&entry)?.handle, handle);

  let covered = composite.clone().with_include(vec![ColId::new(2)]);
  let entry = covered
    .entry(&row, &handle)?
    .ok_or(Error::CorruptEntry("missing covered entry"))?;
  assert_eq!(entry.value.first().copied(), Some(0x04));
  assert!(covered.value_is_strict_unique(&entry.value)?);
  assert_eq!(covered.decode(&entry)?.handle, handle);

  let null_row = two_col_row(2, OwnedDatum::Null);
  let demoted = covered
    .entry(&null_row, &handle)?
    .ok_or(Error::CorruptEntry("missing demoted entry"))?;
  assert_eq!(demoted.value.first().copied(), Some(0x02));
  assert!(!covered.value_is_strict_unique(&demoted.value)?);
  Ok(())
}

#[test]
fn r8p7_persisted_value_layout_is_validated_not_guessed() -> TestResult {
  let spec = unique_spec(false);
  // Eight raw big-endian bytes are a strict integer unique value even when the
  // leading byte is `0x01`, `0x02`, or `0x03`.
  for first in [0x00_u8, 0x01, 0x02, 0x03, 0xff] {
    assert!(spec.value_is_strict_unique(&[first; 8])?);
  }
  assert!(!spec.value_is_strict_unique(&[0x01])?);
  assert!(matches!(
    spec.value_is_strict_unique(&[0x02]),
    Err(Error::CorruptEntry(_))
  ));

  let covered = spec.clone().with_include(vec![ColId::new(2)]);
  let strict = covered
    .entry(&row(b"pk", 1, "x"), &Handle::Int(1))?
    .ok_or(Error::CorruptEntry("missing entry"))?;
  assert!(covered.value_is_strict_unique(&strict.value)?);
  assert!(matches!(
    covered.value_is_strict_unique(&[0x03, 0x00]),
    Err(Error::CorruptEntry(_))
  ));
  assert!(matches!(
    covered.value_is_strict_unique(&[0x04, 0x00]),
    Err(Error::CorruptEntry(_))
  ));
  let mut truncated = strict.value.clone();
  truncated.truncate(4);
  assert!(matches!(
    covered.value_is_strict_unique(&truncated),
    Err(Error::CorruptEntry(_))
  ));

  // A legacy partition-framed value is never guessed back into a local layout.
  let framed = [vec![1_u8, 126], vec![0x02; 8]].concat();
  assert!(matches!(
    spec.value_is_strict_unique(&framed),
    Err(Error::CorruptEntry(_))
  ));
  Ok(())
}

#[test]
fn r8p7_online_backfill_asserts_first_byte_02_unique_key() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = unique_spec(false).with_state(IndexState::WriteReorg);
    let first_row = row(b"pk", 9, "first");
    let second_row = row(b"pk", 9, "second");
    let first = Maintainer::new(&spec)
      .backfill(&first_row, &Handle::Int(144_115_188_075_855_872))?
      .ok_or(Error::CorruptEntry("missing first mutation"))?;
    let second = Maintainer::new(&spec)
      .backfill(&second_row, &Handle::Int(144_115_188_075_855_873))?
      .ok_or(Error::CorruptEntry("missing second mutation"))?;
    assert_eq!(first.value.as_deref().and_then(|v| v.first()), Some(&0x02));
    assert_eq!(second.value.as_deref().and_then(|v| v.first()), Some(&0x02));
    write_reorg_batch(&kv, &[first], &spec, TimeoutBudget::empty()).await?;
    let err = write_reorg_batch(
      &kv,
      &[KvMutation::put(
        second.key,
        second.value.ok_or(Error::CorruptEntry("missing value"))?,
      )],
      &spec,
      TimeoutBudget::empty(),
    )
    .await
    .expect_err("a second strict unique key must assert IfAbsent");
    assert!(matches!(err, Error::Kv(_)), "unexpected failure: {err}");
    Ok::<(), Error>(())
  }))?;
  Ok(())
}
