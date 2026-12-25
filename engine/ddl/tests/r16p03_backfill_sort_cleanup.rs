//! Regression tests for `RV16_03`: `BackfillSorter` conflict and future-drop
//! spill cleanup plus cooperative non-blocking execution.

use core::{cell::Cell, future::poll_fn, pin::pin, task::Poll};
use std::{collections::BTreeSet, env, error, fs, io::ErrorKind, path::PathBuf, process, rc::Rc};

use anydb_base::{
  ColId, DatabaseId, Error as BaseError, IndexId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType,
  TableId, TierPolicy, TimeoutBudget,
};
use anydb_catalog::{
  Catalog, ColumnMeta, DatabaseMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, IndexMeta, ReplicaIdentity,
  TableMeta, db_key, schema_key,
};
use anydb_ddl::{
  DEFAULT_DDL_SHARD_CNT, DdlCall, DdlExecutor, Error as DdlError, SafePointReq, SafePointSet,
};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore};
use hio::{MockRuntime, yield_now};
use hio_sync::AbortSource;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

const ORG_ID: u64 = 1;
const DB_ID: u64 = 2;
const SCHEMA_ID: u64 = 3;

fn pid_spill_prefix() -> String {
  format!("anydb-backfill-{}-", process::id())
}

fn list_pid_spill_dirs() -> TestResult<BTreeSet<PathBuf>> {
  let prefix = pid_spill_prefix();
  let mut out = BTreeSet::new();
  for entry in fs::read_dir(env::temp_dir())? {
    let entry = entry?;
    let name = entry.file_name();
    if name.to_string_lossy().starts_with(&prefix) {
      out.insert(entry.path());
    }
  }
  Ok(out)
}

fn find_finished_spill_run(before: &BTreeSet<PathBuf>) -> Option<PathBuf> {
  let current = list_pid_spill_dirs().ok()?;
  for dir in current.difference(before) {
    let mut bins: Vec<PathBuf> = fs::read_dir(dir)
      .ok()?
      .filter_map(|e| e.ok().map(|item| item.path()))
      .filter(|p| p.extension().is_some_and(|ext| ext == "bin"))
      .collect();
    bins.sort();
    // Wait until at least two runs exist so the first run is completely written and closed.
    if bins.len() >= 2 {
      return bins.into_iter().next();
    }
  }
  None
}

fn table_meta(table_id: u64, phys_table_id: i64) -> TableMeta {
  TableMeta {
    org_id: OrgId::new(ORG_ID),
    db_id: DatabaseId::new(DB_ID),
    schema_id: SchemaId::new(SCHEMA_ID),
    table_id: TableId::new(table_id),
    name: format!("t_{table_id}").into(),
    pg_oid: FIRST_USER_OID + table_id as u32,
    phys_table_id,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "val", SqlType::Text),
    ],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

async fn seed_rows(
  kv: &ScopedMemKvStore,
  meta: &TableMeta,
  rows: Vec<(i64, String)>,
) -> TestResult {
  let catalog = Catalog::new(kv.clone())?;
  let budget = TimeoutBudget::empty();
  let database = DatabaseMeta {
    db_id: DatabaseId::new(DB_ID),
    name: "db".into(),
    ..DatabaseMeta::default()
  };
  catalog
    .put_raw(&db_key(ORG_ID, DB_ID), &database.encode()?, budget)
    .await?;
  catalog
    .put_raw(&schema_key(ORG_ID, DB_ID, SCHEMA_ID), b"schema", budget)
    .await?;

  let store = TableStore::new(meta.clone(), ColId::new(1))?;
  let mut txn = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  for (handle, val) in rows {
    store.insert(
      &mut txn,
      &Handle::Int(handle),
      &[
        (ColId::new(1), OwnedDatum::Int8(handle)),
        (ColId::new(2), OwnedDatum::Text(val.into())),
      ],
    )?;
  }
  txn.commit().await?;
  Ok(())
}

#[test]
fn spill_conflict_and_dropped_future_reclaim_all_temp_dirs() -> TestResult {
  spill_conflict_cleans_all_temp_directories()?;
  dropped_backfill_future_reclaims_spill_dir_without_blocking()?;
  spill_single_byte_tamper_fails_with_crc_error()
}

fn spill_conflict_cleans_all_temp_directories() -> TestResult {
  let before = list_pid_spill_dirs()?;

  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let safe_point = SafePointSet::new();
    safe_point.register(kv.codec().id().get());

    let meta = table_meta(210, 120_100);
    let mut rows = Vec::with_capacity(48);
    for id in 1..=48_i64 {
      // Trigger spill runs with unique values, then emit a duplicate on the tail batch.
      let val = if id == 1 || id == 48 {
        String::from("dup-tail-key")
      } else {
        format!("unique-payload-{id:04}")
      };
      rows.push((id, val));
    }
    seed_rows(&kv, &meta, rows).await?;

    let index_id = IndexId::new(210);
    let mut index = IndexMeta::new(
      index_id,
      "idx_spill_dup",
      FIRST_USER_OID + 210,
      vec![ColId::new(2)],
    );
    index.unique = true;

    let executor = DdlExecutor::new(kv, DEFAULT_DDL_SHARD_CNT, 1)?
      .with_backfill_concurrency(1)
      .with_backfill_sort_byte(32);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;

    let abort = AbortSource::new().token();
    let err = executor
      .create_index(
        &meta,
        index,
        ColId::new(1),
        4,
        SafePointReq {
          safe_point: &safe_point,
          req: DdlCall {
            budget: TimeoutBudget::empty(),
            abort: &abort,
          },
        },
      )
      .await
      .err()
      .ok_or("expected duplicate unique violation")?;
    assert!(matches!(err, DdlError::UniqueViolation(id) if id == index_id.get()));

    let after = list_pid_spill_dirs()?;
    assert_eq!(
      after.difference(&before).count(),
      0,
      "conflict error path leaked spill directories: {:?}",
      after.difference(&before).collect::<Vec<_>>()
    );
    Ok::<_, Box<dyn error::Error>>(())
  })?;
  Ok(())
}

fn dropped_backfill_future_reclaims_spill_dir_without_blocking() -> TestResult {
  let before = list_pid_spill_dirs()?;

  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let safe_point = SafePointSet::new();
    safe_point.register(kv.codec().id().get());

    let meta = table_meta(211, 121_100);
    let rows: Vec<_> = (1..=48_i64)
      .map(|id| (id, format!("cancel-payload-{id:04}")))
      .collect();
    seed_rows(&kv, &meta, rows).await?;

    let mut index = IndexMeta::new(
      IndexId::new(211),
      "idx_spill_cancel",
      FIRST_USER_OID + 211,
      vec![ColId::new(2)],
    );
    index.unique = true;

    let executor = DdlExecutor::new(kv, DEFAULT_DDL_SHARD_CNT, 1)?
      .with_backfill_concurrency(1)
      .with_backfill_sort_byte(32);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;

    let ticks = Rc::new(Cell::new(0_u32));
    let ticks_bg = Rc::clone(&ticks);
    let peer = rt.spawn(async move {
      for _ in 0..16 {
        ticks_bg.set(ticks_bg.get() + 1);
        yield_now().await;
      }
    });

    let abort = AbortSource::new().token();
    let saw_spill = {
      let mut fut = pin!(executor.create_index(
        &meta,
        index,
        ColId::new(1),
        4,
        SafePointReq {
          safe_point: &safe_point,
          req: DdlCall {
            budget: TimeoutBudget::empty(),
            abort: &abort,
          },
        },
      ));
      let mut triggered_spill = false;
      poll_fn(|cx| match fut.as_mut().poll(cx) {
        Poll::Ready(_) => Poll::Ready(()),
        Poll::Pending => {
          if find_finished_spill_run(&before).is_some() {
            triggered_spill = true;
            return Poll::Ready(());
          }
          Poll::Pending
        }
      })
      .await;
      triggered_spill
    };
    assert!(
      saw_spill,
      "future must spill at least one run before cancellation"
    );

    peer.await.map_err(|e| format!("peer failed: {e}"))?;
    assert_eq!(ticks.get(), 16);

    for _ in 0..256 {
      let after = list_pid_spill_dirs()?;
      if after.difference(&before).count() == 0 {
        return Ok::<_, Box<dyn error::Error>>(());
      }
      yield_now().await;
    }
    let leaked: Vec<_> = list_pid_spill_dirs()?
      .difference(&before)
      .cloned()
      .collect();
    Err(format!("dropped future leaked spill directories: {leaked:?}").into())
  })?;
  Ok(())
}

fn spill_single_byte_tamper_fails_with_crc_error() -> TestResult {
  let before = list_pid_spill_dirs()?;

  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let safe_point = SafePointSet::new();
    safe_point.register(kv.codec().id().get());

    let meta = table_meta(212, 122_100);
    let rows: Vec<_> = (1..=48_i64)
      .map(|id| (id, format!("crc-tamper-payload-{id:04}")))
      .collect();
    seed_rows(&kv, &meta, rows).await?;

    let index = IndexMeta::new(
      IndexId::new(212),
      "idx_spill_crc",
      FIRST_USER_OID + 212,
      vec![ColId::new(2)],
    );

    let executor = DdlExecutor::new(kv, DEFAULT_DDL_SHARD_CNT, 1)?
      .with_backfill_concurrency(1)
      .with_backfill_sort_byte(32);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;

    let abort = AbortSource::new().token();
    let mut fut = pin!(executor.create_index(
      &meta,
      index,
      ColId::new(1),
      4,
      SafePointReq {
        safe_point: &safe_point,
        req: DdlCall {
          budget: TimeoutBudget::empty(),
          abort: &abort,
        },
      },
    ));
    let mut tampered = false;
    let mut outcome = None;
    poll_fn(|cx| match fut.as_mut().poll(cx) {
      Poll::Ready(res) => {
        outcome = Some(res);
        Poll::Ready(())
      }
      Poll::Pending => {
        if !tampered
          && let Some(run_path) = find_finished_spill_run(&before)
          && let Ok(mut bytes) = fs::read(&run_path)
          && !bytes.is_empty()
        {
          let mid = bytes.len() / 2;
          bytes[mid] ^= 0x01;
          let _ = fs::write(&run_path, &bytes);
          tampered = true;
        }
        Poll::Pending
      }
    })
    .await;
    assert!(tampered, "must intercept and tamper a spilled run file");
    let err = outcome
      .ok_or("missing create_index result")?
      .err()
      .ok_or("tampered spill run must fail CRC check")?;
    assert!(
      matches!(&err, DdlError::Base(base) if matches!(&**base, BaseError::Io(io_err) if io_err.kind() == ErrorKind::InvalidData)),
      "expected InvalidData CRC failure, got: {err}"
    );
    let after = list_pid_spill_dirs()?;
    assert_eq!(
      after.difference(&before).count(),
      0,
      "tamper error path leaked spill directories"
    );
    Ok::<_, Box<dyn error::Error>>(())
  })?;
  Ok(())
}
