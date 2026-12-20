use anydb_base::{ColId, OwnedDatum, TimeoutBudget};
use anydb_exec::{ExecContext, IndexLookUpExec, PhysExec, Result as ExecResult, ScanExec};
use anydb_index::{Handle, IndexSpec, Row};
use anydb_kv::CoprValue;
use anydb_kv_mock::{CoprRow, MockCluster, MockTiKvClient};
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::TableStore;
use hio::{MockRuntime, sync::Mutex};
use std::{error, rc::Rc};

use super::{TestResult, SnapshotRowLi, table_meta, begin, lookup_local, lookup};

fn snapshot_row_li(row_li: &[(i64, &str)]) -> Result<SnapshotRowLi, Box<dyn error::Error>> {
  let table = table_meta(vec![ColId::new(1)], None);
  let spec = IndexSpec::from_meta(
    table.org_id,
    table.phys_table_id,
    table.scope_id,
    &table.index_li[0],
    None,
    None,
  )?;
  let mut copr_li = Vec::with_capacity(row_li.len());
  let mut key_li = Vec::with_capacity(row_li.len());
  for &(id, name) in row_li {
    let index_row = Row::new()
      .with_field(ColId::new(1), OwnedDatum::Int8(id))
      .with_field(ColId::new(2), OwnedDatum::Text(name.into()));
    let entry = spec
      .entry(&index_row, &Handle::Int(id))?
      .ok_or("missing index entry")?;
    key_li.push(entry.key.clone());
    copr_li.push(CoprRow::new(
      entry.key,
      vec![CoprValue::Text(name.into()), CoprValue::Int(id)],
    ));
  }
  Ok((copr_li, key_li))
}

/// Seeds the mock coprocessor with committed `(id, name)` index rows.
fn seed_snapshot(
  cluster: &MockCluster,
  row_li: &[(i64, &str)],
) -> Result<(), Box<dyn error::Error>> {
  let (copr_li, _) = snapshot_row_li(row_li)?;
  cluster.seed_table(1024, copr_li);
  Ok(())
}

/// Commits `(id, name)` rows and splits the pushed index snapshot every
/// `split_every` entries.
async fn commit_snapshot_split(
  cluster: &MockCluster,
  row_li: &[(i64, &str)],
  split_every: usize,
) -> Result<(), Box<dyn error::Error>> {
  let store = TableStore::new(table_meta(vec![ColId::new(1)], None), ColId::new(1))?;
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
  let (copr_li, key_li) = snapshot_row_li(row_li)?;
  let codec = cluster.codec("anydb")?;
  if split_every > 0 {
    for (pos, key) in key_li.iter().enumerate() {
      if pos > 0 && pos % split_every == 0 {
        let mut split_key = key.clone();
        split_key.push(0);
        cluster.split_region(&codec.pack_key(&split_key));
      }
    }
  }
  cluster.seed_table(1024, copr_li);
  Ok(())
}

/// Commits `(id, name)` rows and seeds the matching pushed index snapshot.
pub(super) async fn commit_snapshot(
  cluster: &MockCluster,
  row_li: &[(i64, &str)],
) -> Result<(), Box<dyn error::Error>> {
  let store = TableStore::new(table_meta(vec![ColId::new(1)], None), ColId::new(1))?;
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
  seed_snapshot(cluster, row_li)
}

pub(super) async fn run_names(exec: IndexLookUpExec<MockTiKvClient>) -> ExecResult<Vec<String>> {
  let mut exec = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(exec)));
  let mut ctx = ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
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
fn pushed_index_scan_merges_an_updated_key_across_pages() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let names: Vec<String> = (0..300).map(|idx| format!("n{idx:03}")).collect();
    let row_li: Vec<(i64, &str)> = names
      .iter()
      .enumerate()
      .map(|(idx, name)| (i64::try_from(idx).unwrap_or(i64::MAX), name.as_str()))
      .collect();
    commit_snapshot(&cluster, &row_li).await?;

    let store = TableStore::new(table_meta(vec![ColId::new(1)], None), ColId::new(1))?;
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
    let exec = lookup(store, Rc::new(Mutex::new(txn)), &cluster)?;
    let got = run_names(exec).await?;
    assert_eq!(got.len(), 300);
    assert!(!got.iter().any(|name| name == "n150"));
    assert_eq!(got.last().map(String::as_str), Some("z150"));
    let mut unique = got.clone();
    unique.dedup();
    assert_eq!(unique.len(), got.len());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn pushed_index_scan_merges_deletes_with_reverse_and_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let names: Vec<String> = (0..300).map(|idx| format!("n{idx:03}")).collect();
    let row_li: Vec<(i64, &str)> = names
      .iter()
      .enumerate()
      .map(|(idx, name)| (i64::try_from(idx).unwrap_or(i64::MAX), name.as_str()))
      .collect();
    commit_snapshot(&cluster, &row_li).await?;

    let store = TableStore::new(table_meta(vec![ColId::new(1)], None), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    assert!(store.delete(&mut txn, &Handle::Int(0)).await?);
    assert!(store.delete(&mut txn, &Handle::Int(299)).await?);
    let txn = Rc::new(Mutex::new(txn));

    let forward = run_names(lookup(store, Rc::clone(&txn), &cluster)?.with_limit(5)).await?;
    assert_eq!(forward, vec!["n001", "n002", "n003", "n004", "n005"]);

    let store = TableStore::new(table_meta(vec![ColId::new(1)], None), ColId::new(1))?;
    let reverse = run_names(
      lookup(store, txn, &cluster)?
        .with_reverse(true)
        .with_limit(5),
    )
    .await?;
    assert_eq!(reverse, vec!["n298", "n297", "n296", "n295", "n294"]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn pushed_index_scan_merges_savepoint_rollback() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(vec![ColId::new(1)], None), ColId::new(1))?;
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
    let exec = lookup(store, Rc::new(Mutex::new(txn)), &cluster)?;
    assert_eq!(run_names(exec).await?, vec!["a"]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn pushed_index_scan_keeps_uncommitted_local_writes_private() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    commit_snapshot(&cluster, &[(1, "a")]).await?;

    let store = TableStore::new(table_meta(vec![ColId::new(1)], None), ColId::new(1))?;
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

    let own = run_names(lookup(
      TableStore::new(table_meta(vec![ColId::new(1)], None), ColId::new(1))?,
      Rc::new(Mutex::new(txn)),
      &cluster,
    )?)
    .await?;
    assert_eq!(own, vec!["b", "c"]);

    let peer_txn = begin(&cluster).await?;
    let peer = run_names(lookup(
      TableStore::new(table_meta(vec![ColId::new(1)], None), ColId::new(1))?,
      Rc::new(Mutex::new(peer_txn)),
      &cluster,
    )?)
    .await?;
    assert_eq!(peer, vec!["a"]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn pushed_prefetch_index_scan_matches_local_merge_across_regions() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let names: Vec<String> = (0..40).map(|idx| format!("n{idx:03}")).collect();
    let row_li: Vec<(i64, &str)> = names
      .iter()
      .enumerate()
      .map(|(idx, name)| (i64::try_from(idx).unwrap_or(i64::MAX), name.as_str()))
      .collect();
    commit_snapshot_split(&cluster, &row_li, 5).await?;

    let store = TableStore::new(table_meta(vec![ColId::new(1)], None), ColId::new(1))?;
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
    let txn = Rc::new(Mutex::new(txn));

    for (reverse, limit) in [
      (false, None),
      (true, None),
      (false, Some(7)),
      (true, Some(7)),
    ] {
      let store = TableStore::new(table_meta(vec![ColId::new(1)], None), ColId::new(1))?;
      let mut pushed = lookup(store, Rc::clone(&txn), &cluster)?;
      if reverse {
        pushed = pushed.with_reverse(true);
      }
      if let Some(limit) = limit {
        pushed = pushed.with_limit(limit);
      }
      let pushed_row_li = run_names(pushed).await?;

      let store = TableStore::new(table_meta(vec![ColId::new(1)], None), ColId::new(1))?;
      let mut local = lookup_local(store, Rc::clone(&txn))?;
      if reverse {
        local = local.with_reverse(true);
      }
      if let Some(limit) = limit {
        local = local.with_limit(limit);
      }
      let local_row_li = run_names(local).await?;
      assert_eq!(
        pushed_row_li, local_row_li,
        "reverse={reverse} limit={limit:?}"
      );
      if let Some(limit) = limit {
        assert_eq!(pushed_row_li.len(), limit as usize);
      }
    }

    let store = TableStore::new(table_meta(vec![ColId::new(1)], None), ColId::new(1))?;
    let full = run_names(lookup(store, txn, &cluster)?).await?;
    assert_eq!(full.len(), 39);
    assert!(full.contains(&String::from("a005")));
    assert!(full.contains(&String::from("n015a")));
    assert!(full.contains(&String::from("z020")));
    assert!(!full.contains(&String::from("n005")));
    assert!(!full.contains(&String::from("n020")));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
