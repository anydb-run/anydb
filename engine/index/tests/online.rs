//! Online backfill, reorg batching and admin reconciliation tests.
use std::error;

use anydb_base::{ColId, IndexId, KeyBound, OwnedDatum, TenantId, TimeoutBudget};
use anydb_catalog::IndexState;
use anydb_index::{Error, Handle, IndexSpec, KvMutation, Maintainer, Row, write_reorg_batch};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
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
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec);
    let spec = unique_spec(false).with_state(IndexState::WriteReorg);
    let row = Row::new()
      .with_field(ColId::new(1), OwnedDatum::Null)
      .with_field(ColId::new(2), OwnedDatum::Text("n".into()));
    let handle = Handle::Int(1);
    let mutation = Maintainer::new(&spec)
      .backfill(&row, &handle)?
      .ok_or(Error::CorruptEntry("missing backfill mutation"))?;
    let mutation_li = vec![mutation];
    // A `NULLS DISTINCT` entry is demoted to a non-unique key: replaying the
    // same backfill must not trip a `NotExist` assertion.
    for _ in 0..2 {
      let start_ts = cluster.tso_one();
      write_reorg_batch(&kv, start_ts, &mutation_li, &spec, TimeoutBudget::empty()).await?;
    }
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn global_frame_does_not_hide_nulls_distinct_demotion() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec);
    let budget = TimeoutBudget::empty();
    let global = unique_spec(false)
      .with_state(IndexState::WriteReorg)
      .with_global_partition(true);

    // A strict unique framed entry keeps its `NotExist` assertion.
    let strict_row = row(b"pk", 5, "strict");
    let strict = global
      .entry_for_partition(&strict_row, &Handle::Int(5), 1102)?
      .ok_or(Error::CorruptEntry("missing strict entry"))?;
    let strict_li = vec![KvMutation::put(strict.key, strict.value)];
    let start_ts = cluster.tso_one();
    write_reorg_batch(&kv, start_ts, &strict_li, &global, budget).await?;
    let later_ts = cluster.tso_one();
    let err = write_reorg_batch(&kv, later_ts, &strict_li, &global, budget)
      .await
      .expect_err("a framed strict unique entry was replayed without an assertion");
    assert!(matches!(err, Error::Kv(_)));

    // A demoted `NULLS DISTINCT` entry is framed too, but the frame version
    // byte must never be mistaken for the uniqueness marker: replaying it is
    // not a constraint violation.
    let null_row = Row::new().with_field(ColId::new(1), OwnedDatum::Null);
    let demoted = global
      .entry_for_partition(&null_row, &Handle::Int(1), 1102)?
      .ok_or(Error::CorruptEntry("missing demoted entry"))?;
    let demoted_li = vec![KvMutation::put(demoted.key, demoted.value)];
    for _ in 0..2 {
      let start_ts = cluster.tso_one();
      write_reorg_batch(&kv, start_ts, &demoted_li, &global, budget).await?;
    }

    // The covered demoted layout frames a non-unique include payload and is
    // equally replayable.
    let covered = global.clone().with_include(vec![ColId::new(2)]);
    let null_row = Row::new()
      .with_field(ColId::new(1), OwnedDatum::Null)
      .with_field(ColId::new(2), OwnedDatum::Text("n".into()));
    let demoted = covered
      .entry_for_partition(&null_row, &Handle::Int(2), 1102)?
      .ok_or(Error::CorruptEntry("missing covered demoted entry"))?;
    let demoted_li = vec![KvMutation::put(demoted.key, demoted.value)];
    for _ in 0..2 {
      let start_ts = cluster.tso_one();
      write_reorg_batch(&kv, start_ts, &demoted_li, &covered, budget).await?;
    }
    Ok::<(), Error>(())
  })?;
  Ok(())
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
    let entry_li: Vec<EntryPair> = pair_li
      .into_iter()
      .map(|(physical, value)| Ok((codec.strip_key(&physical)?.to_vec(), value)))
      .collect::<Result<_, anydb_kv::KvError>>()?;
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
fn backfill_batch_rejects_duplicate_and_unique_conflicts() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec);
    let unique = unique_spec(false);
    let plain = unique.clone().with_unique(false);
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
