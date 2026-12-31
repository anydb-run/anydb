//! Online backfill, reorg batching and admin reconciliation tests.
use std::error;

use anydb_base::{ColId, IndexId, KeyBound, OrgId, OwnedDatum, TimeoutBudget};
use anydb_index::{Error, Handle, IndexSpec, KvMutation, Maintainer, Row, write_reorg_batch};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_rel::IndexState;
use hio::MockRuntime;

mod support;

#[path = "support/admin.rs"]
mod admin;

use admin::{EntryPair, admin_check};
use support::{row, unique_spec};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn nulls_distinct_backfill_never_asserts_the_demoted_key() -> TestResult {
  let rt = MockRuntime::new()?;
  let written_total = rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = unique_spec(false).with_state(IndexState::WriteReorg);
    let row = Row::new()
      .with_field(ColId::new(1), OwnedDatum::Null)
      .with_field(ColId::new(2), OwnedDatum::Text("n".into()));
    let handle = Handle::Int(1);
    let mutation = Maintainer::new(&spec)
      .backfill(&row, &handle)?
      .ok_or(Error::CorruptEntry("missing backfill mutation"))?;
    let expected_key = mutation.key.clone();
    let expected_val = mutation.value.clone();
    let mutation_li = vec![mutation];
    // A `NULLS DISTINCT` entry is demoted to a non-unique key: replaying the
    // same backfill must not trip an `IfAbsent` precondition.
    let mut written_total = 0usize;
    for _ in 0..2 {
      let written = write_reorg_batch(&kv, &mutation_li, &spec, TimeoutBudget::empty()).await?;
      assert_eq!(written, 1);
      written_total += written;
    }
    let stored = kv.get(&expected_key, None, None).await?;
    assert_eq!(stored, expected_val);
    Ok::<usize, Error>(written_total)
  }))?;
  assert_eq!(written_total, 2);
  Ok(())
}

#[test]
fn reorg_batch_writes_and_commits_entries() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = IndexSpec::new(OrgId::new(1), 4096, IndexId::new(7), vec![ColId::new(1)]);
    let mutation_li = vec![
      KvMutation::put(b"idx-a".to_vec(), b"a".to_vec()),
      KvMutation::put(b"idx-b".to_vec(), b"b".to_vec()),
    ];
    let written = write_reorg_batch(&kv, &mutation_li, &spec, TimeoutBudget::empty()).await?;
    assert_eq!(written, 2);
    assert_eq!(
      kv.get(b"idx-a", None, None).await?.as_deref(),
      Some(b"a".as_slice())
    );
    assert_eq!(
      kv.get(b"idx-b", None, None).await?.as_deref(),
      Some(b"b".as_slice())
    );
    Ok::<(), Error>(())
  }))?;
  Ok(())
}

#[test]
fn online_backfill_and_admin_check_agree_against_mock_cluster() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;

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

    let spec = IndexSpec::new(OrgId::new(1), 4096, IndexId::new(9), vec![ColId::new(1)])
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
    let written = write_reorg_batch(&kv, &mutation_li, &spec, TimeoutBudget::empty()).await?;
    assert_eq!(written, row_li.len());

    let range = spec.range()?;
    let (begin, end) = match (&range.begin, &range.end) {
      (KeyBound::Included(begin), KeyBound::Excluded(end)) => (begin.clone(), end.clone()),
      _ => return Err(Error::CorruptEntry("unexpected index range")),
    };
    let pair_li = kv
      .scan(&KeyRange::forward(begin, end, 100), None, None)
      .await?;
    let entry_li: Vec<EntryPair> = pair_li
      .into_iter()
      .map(|pair| (pair.key, pair.val))
      .collect();
    assert_eq!(entry_li.len(), row_li.len());

    let report = admin_check(&spec, &row_li, &entry_li)?;
    assert!(report.is_clean(), "unexpected index drift");

    let mut missing_li = entry_li.clone();
    missing_li.pop();
    let report = admin_check(&spec, &row_li, &missing_li)?;
    assert_eq!(report.missing_n, 1);
    assert!(!report.is_clean());

    let mut orphan_li = entry_li;
    orphan_li.push((vec![b't', b'x'], vec![0x01]));
    let report = admin_check(&spec, &row_li, &orphan_li)?;
    assert_eq!(report.orphan_n, 1);

    let public = spec.clone().with_state(IndexState::Public);
    assert!(Maintainer::new(&public).is_visible());
    let insert = Maintainer::new(&public)
      .on_insert(&row_li[0].0, &row_li[0].1)?
      .ok_or(Error::CorruptEntry("missing insert mutation"))?;
    assert_eq!(
      insert.key,
      spec
        .entry(&row_li[0].0, &row_li[0].1)?
        .ok_or(Error::CorruptEntry("missing entry"))?
        .key
    );
    assert!(insert.value.is_some_and(|v| !v.is_empty()));
    let delete = Maintainer::new(&public)
      .on_delete(&row_li[0].0, &row_li[0].1)?
      .ok_or(Error::CorruptEntry("missing delete mutation"))?;
    assert_eq!(delete.value, None);
    Ok::<(), Error>(())
  }))?;
  Ok(())
}

#[test]
fn backfill_batch_rejects_duplicate_and_unique_conflicts() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let unique = unique_spec(false);
    let plain = unique.clone().with_unique(false);
    let duplicate_li = vec![
      KvMutation::put(b"idx-a".to_vec(), b"a".to_vec()),
      KvMutation::put(b"idx-a".to_vec(), b"b".to_vec()),
    ];
    let err = write_reorg_batch(&kv, &duplicate_li, &unique, TimeoutBudget::empty())
      .await
      .err()
      .ok_or(Error::InvalidSpec("duplicate key was accepted"))?;
    assert!(matches!(&err, Error::UniqueViolation(_)));
    assert_eq!(err.sqlstate(), anydb_base::SQLSTATE_UNIQUE_VIOLATION);
    assert!(matches!(
      write_reorg_batch(&kv, &duplicate_li, &plain, TimeoutBudget::empty()).await,
      Err(Error::InvalidSpec(_))
    ));

    let first_li = vec![KvMutation::put(b"idx-b".to_vec(), b"b".to_vec())];
    write_reorg_batch(&kv, &first_li, &plain, TimeoutBudget::empty()).await?;
    let second_li = vec![KvMutation::put(
      b"idx-b".to_vec(),
      Handle::Int(2).encode_handle(),
    )];
    assert!(matches!(
      write_reorg_batch(&kv, &second_li, &unique, TimeoutBudget::empty()).await,
      Err(Error::Kv(_))
    ));
    Ok::<(), Error>(())
  }))?;
  Ok(())
}
