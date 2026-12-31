use std::error;

use anydb_base::{ColId, OwnedDatum, TimeoutBudget};
use anydb_exec::{ExecContext, IndexLookUpExec, PhysExec, Result as ExecResult, ScanExec};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::{SqlTxnOwner, TableStore};
use hio::MockRuntime;

use super::{TestResult, begin, lookup_local, table_meta};

/// Commits `(id, name)` rows into the shared KV snapshot.
pub(super) async fn commit_snapshot(
  cluster: &MockKvCluster,
  row_li: &[(i64, &str)],
) -> Result<(), Box<dyn error::Error>> {
  let store = TableStore::new(table_meta(vec![ColId::new(1)]), ColId::new(1))?;
  let mut txn = begin(cluster).await?;
  for &(id, name) in row_li {
    store.insert(
      &mut txn,
      &Handle::Int(id),
      &[
        (ColId::new(1), OwnedDatum::Int8(id)),
        (ColId::new(2), OwnedDatum::Text(name.into())),
      ],
    )?;
  }
  txn.commit().await?;
  Ok(())
}

pub(super) async fn run_names(exec: IndexLookUpExec<ScopedMemKvStore>) -> ExecResult<Vec<String>> {
  let mut exec = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(exec)));
  let mut ctx =
    ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    for row in chunk.row_iter() {
      if let Some(OwnedDatum::Text(name)) = row.first() {
        out.push(name.to_string());
      }
    }
  }
  Ok(out)
}

#[test]
fn index_scan_merges_an_updated_key_across_pages() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let names: Vec<String> = (0..300).map(|idx| format!("n{idx:03}")).collect();
    let row_li: Vec<(i64, &str)> = names
      .iter()
      .enumerate()
      .map(|(idx, name)| (i64::try_from(idx).unwrap_or(i64::MAX), name.as_str()))
      .collect();
    commit_snapshot(&cluster, &row_li).await?;

    let store = TableStore::new(table_meta(vec![ColId::new(1)]), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    store
      .update(
        &mut txn,
        &Handle::Int(150),
        &[
          (ColId::new(1), OwnedDatum::Int8(150)),
          (ColId::new(2), OwnedDatum::Text("z150".into())),
        ],
      )
      .await?;
    let exec = lookup_local(store, SqlTxnOwner::new(txn).handle())?;
    let got = run_names(exec).await?;
    assert_eq!(got.len(), 300);
    assert!(!got.iter().any(|name| name == "n150"));
    assert_eq!(got.last().map(String::as_str), Some("z150"));
    let mut unique = got.clone();
    unique.dedup();
    assert_eq!(unique.len(), got.len());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn index_scan_merges_deletes_with_reverse_and_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let names: Vec<String> = (0..300).map(|idx| format!("n{idx:03}")).collect();
    let row_li: Vec<(i64, &str)> = names
      .iter()
      .enumerate()
      .map(|(idx, name)| (i64::try_from(idx).unwrap_or(i64::MAX), name.as_str()))
      .collect();
    commit_snapshot(&cluster, &row_li).await?;

    let store = TableStore::new(table_meta(vec![ColId::new(1)]), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    assert!(store.delete(&mut txn, &Handle::Int(0)).await?);
    assert!(store.delete(&mut txn, &Handle::Int(299)).await?);
    let txn = SqlTxnOwner::new(txn);

    let forward = run_names(lookup_local(store, txn.handle())?.with_limit(5)).await?;
    assert_eq!(forward, vec!["n001", "n002", "n003", "n004", "n005"]);

    let store = TableStore::new(table_meta(vec![ColId::new(1)]), ColId::new(1))?;
    let reverse = run_names(
      lookup_local(store, txn.handle())?
        .with_reverse(true)
        .with_limit(5),
    )
    .await?;
    assert_eq!(reverse, vec!["n298", "n297", "n296", "n295", "n294"]);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn index_scan_merges_savepoint_rollback() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(vec![ColId::new(1)]), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    store.insert(
      &mut txn,
      &Handle::Int(1),
      &[
        (ColId::new(1), OwnedDatum::Int8(1)),
        (ColId::new(2), OwnedDatum::Text("a".into())),
      ],
    )?;
    txn.savepoint("sp")?;
    store.insert(
      &mut txn,
      &Handle::Int(2),
      &[
        (ColId::new(1), OwnedDatum::Int8(2)),
        (ColId::new(2), OwnedDatum::Text("b".into())),
      ],
    )?;
    txn.rollback_to_savepoint("sp").await?;
    let exec = lookup_local(store, SqlTxnOwner::new(txn).handle())?;
    assert_eq!(run_names(exec).await?, vec!["a"]);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn index_scan_keeps_uncommitted_local_writes_private() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    commit_snapshot(&cluster, &[(1, "a")]).await?;

    let store = TableStore::new(table_meta(vec![ColId::new(1)]), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    store.insert(
      &mut txn,
      &Handle::Int(2),
      &[
        (ColId::new(1), OwnedDatum::Int8(2)),
        (ColId::new(2), OwnedDatum::Text("b".into())),
      ],
    )?;
    store
      .update(
        &mut txn,
        &Handle::Int(1),
        &[
          (ColId::new(1), OwnedDatum::Int8(1)),
          (ColId::new(2), OwnedDatum::Text("c".into())),
        ],
      )
      .await?;

    let own = run_names(lookup_local(
      TableStore::new(table_meta(vec![ColId::new(1)]), ColId::new(1))?,
      SqlTxnOwner::new(txn).handle(),
    )?)
    .await?;
    assert_eq!(own, vec!["b", "c"]);

    let peer_txn = begin(&cluster).await?;
    let peer = run_names(lookup_local(
      TableStore::new(table_meta(vec![ColId::new(1)]), ColId::new(1))?,
      SqlTxnOwner::new(peer_txn).handle(),
    )?)
    .await?;
    assert_eq!(peer, vec!["a"]);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn index_scan_overlay_merges_updates_deletes_and_limits() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let names: Vec<String> = (0..40).map(|idx| format!("n{idx:03}")).collect();
    let row_li: Vec<(i64, &str)> = names
      .iter()
      .enumerate()
      .map(|(idx, name)| (i64::try_from(idx).unwrap_or(i64::MAX), name.as_str()))
      .collect();
    commit_snapshot(&cluster, &row_li).await?;

    let store = TableStore::new(table_meta(vec![ColId::new(1)]), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    assert!(store.delete(&mut txn, &Handle::Int(0)).await?);
    assert!(store.delete(&mut txn, &Handle::Int(39)).await?);
    store
      .update(
        &mut txn,
        &Handle::Int(5),
        &[
          (ColId::new(1), OwnedDatum::Int8(5)),
          (ColId::new(2), OwnedDatum::Text("a005".into())),
        ],
      )
      .await?;
    store
      .update(
        &mut txn,
        &Handle::Int(20),
        &[
          (ColId::new(1), OwnedDatum::Int8(20)),
          (ColId::new(2), OwnedDatum::Text("z020".into())),
        ],
      )
      .await?;
    store.insert(
      &mut txn,
      &Handle::Int(100),
      &[
        (ColId::new(1), OwnedDatum::Int8(100)),
        (ColId::new(2), OwnedDatum::Text("n015a".into())),
      ],
    )?;
    let txn = SqlTxnOwner::new(txn);

    for (reverse, limit) in [
      (false, None),
      (true, None),
      (false, Some(7)),
      (true, Some(7)),
    ] {
      let store = TableStore::new(table_meta(vec![ColId::new(1)]), ColId::new(1))?;
      let mut local = lookup_local(store, txn.handle())?;
      if reverse {
        local = local.with_reverse(true);
      }
      if let Some(limit) = limit {
        local = local.with_limit(limit);
      }
      let local_row_li = run_names(local).await?;
      if let Some(limit) = limit {
        assert_eq!(local_row_li.len(), limit as usize);
      }
    }

    let store = TableStore::new(table_meta(vec![ColId::new(1)]), ColId::new(1))?;
    let full = run_names(lookup_local(store, txn.handle())?).await?;
    assert_eq!(full.len(), 39);
    assert!(full.contains(&String::from("a005")));
    assert!(full.contains(&String::from("n015a")));
    assert!(full.contains(&String::from("z020")));
    assert!(!full.contains(&String::from("n005")));
    assert!(!full.contains(&String::from("n020")));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
