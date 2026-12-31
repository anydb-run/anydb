use std::rc::Rc;

use anydb_base::{ColId, OwnedDatum, TimeoutBudget};
use anydb_exec::{Error as ExecError, ExecContext};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::TableStore;
use hio::{MockRuntime, yield_now};
use hio_sync::AbortSource;

use super::{
  CaseCfg, HOT_PREFIX_ROWS, TestResult, assert_bounded_pages, compile_case, drain_exec, int,
  lineitem_meta, open_txn, outer_row, seed_hot_prefix,
};

#[test]
fn prefix_exists_hot_prefix_first_row_hit_reads_one_bounded_page() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = lineitem_meta(&[1, 2]);
    let txn = seed_hot_prefix(&cluster, &meta, HOT_PREFIX_ROWS).await?;
    let outer_rows = vec![outer_row(int(1), 10, 1, 10)];
    let mut exec = compile_case(
      meta,
      txn.handle(),
      outer_rows.clone(),
      outer_rows.len(),
      CaseCfg::default(),
    )?;
    let rows = drain_exec(&mut exec, 4_096).await?;
    assert_eq!(rows, outer_rows);
    assert_eq!(cluster.scan_call_cnt(), 1);
    assert_bounded_pages(&cluster, HOT_PREFIX_ROWS);
    Ok(())
  }))
}

#[test]
fn prefix_exists_hot_prefix_last_row_hit_scans_bounded_pages() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = lineitem_meta(&[1, 2]);
    let txn = seed_hot_prefix(&cluster, &meta, HOT_PREFIX_ROWS).await?;
    let outer_rows = vec![outer_row(int(1), 10, 1, 10)];
    let mut exec = compile_case(
      meta,
      txn.handle(),
      outer_rows.clone(),
      outer_rows.len(),
      CaseCfg {
        inner_floor: Some(HOT_PREFIX_ROWS - 1),
        ..CaseCfg::default()
      },
    )?;
    let rows = drain_exec(&mut exec, 4_096).await?;
    assert_eq!(rows, outer_rows);
    assert!(cluster.scan_call_cnt() > 1);
    assert_bounded_pages(&cluster, HOT_PREFIX_ROWS);
    Ok(())
  }))
}

#[test]
fn prefix_exists_hot_prefix_without_match_scans_bounded_pages() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = lineitem_meta(&[1, 2]);
    let txn = seed_hot_prefix(&cluster, &meta, HOT_PREFIX_ROWS).await?;
    let outer_rows = vec![outer_row(int(1), 10, 1, 10)];
    let mut exec = compile_case(
      meta,
      txn.handle(),
      outer_rows,
      1,
      CaseCfg {
        inner_floor: Some(HOT_PREFIX_ROWS),
        ..CaseCfg::default()
      },
    )?;
    let rows = drain_exec(&mut exec, 4_096).await?;
    assert!(rows.is_empty());
    assert!(cluster.scan_call_cnt() > 1);
    assert_bounded_pages(&cluster, HOT_PREFIX_ROWS);
    Ok(())
  }))
}

#[test]
fn prefix_exists_hot_prefix_not_exists_returns_only_missing_keys() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = lineitem_meta(&[1, 2]);
    let txn = seed_hot_prefix(&cluster, &meta, HOT_PREFIX_ROWS).await?;
    let outer_rows = vec![outer_row(int(1), 10, 1, 10), outer_row(int(2), 10, 1, 10)];
    let expected = vec![outer_rows[1].clone()];
    let mut exec = compile_case(
      meta,
      txn.handle(),
      outer_rows.clone(),
      outer_rows.len(),
      CaseCfg {
        negate_exists: true,
        ..CaseCfg::default()
      },
    )?;
    let rows = drain_exec(&mut exec, 4_096).await?;
    assert_eq!(rows, expected);
    assert_bounded_pages(&cluster, HOT_PREFIX_ROWS);
    Ok(())
  }))
}

#[test]
fn prefix_exists_hot_prefix_residual_uses_per_outer_row_result() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = lineitem_meta(&[1, 2]);
    let txn = seed_hot_prefix(&cluster, &meta, HOT_PREFIX_ROWS).await?;
    let outer_rows = vec![
      outer_row(int(1), 10, 1, 10),
      outer_row(int(1), 10, 1, -1),
      outer_row(int(1), 10, 1, HOT_PREFIX_ROWS + 1),
    ];
    let expected = vec![outer_rows[0].clone(), outer_rows[2].clone()];
    let mut exec = compile_case(
      meta,
      txn.handle(),
      outer_rows.clone(),
      outer_rows.len(),
      CaseCfg {
        outer_date: Some((0, 20)),
        outer_flag: Some(1),
        residual_outer_col: Some(3),
        ..CaseCfg::default()
      },
    )?;
    let rows = drain_exec(&mut exec, 4_096).await?;
    assert_eq!(rows, expected);
    assert!(cluster.scan_call_cnt() > 1);
    assert_bounded_pages(&cluster, HOT_PREFIX_ROWS);
    Ok(())
  }))
}

#[test]
fn prefix_exists_hot_prefix_residual_stops_when_all_outer_rows_hit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = lineitem_meta(&[1, 2]);
    let txn = seed_hot_prefix(&cluster, &meta, HOT_PREFIX_ROWS).await?;
    let outer_rows = vec![outer_row(int(1), 10, 1, 10), outer_row(int(1), 10, 1, 20)];
    let mut exec = compile_case(
      meta,
      txn.handle(),
      outer_rows.clone(),
      outer_rows.len(),
      CaseCfg {
        outer_date: Some((0, 20)),
        outer_flag: Some(1),
        residual_outer_col: Some(3),
        ..CaseCfg::default()
      },
    )?;
    let rows = drain_exec(&mut exec, 4_096).await?;
    assert_eq!(rows, outer_rows);
    assert_eq!(cluster.scan_call_cnt(), 1);
    assert_bounded_pages(&cluster, HOT_PREFIX_ROWS);
    Ok(())
  }))
}

#[test]
fn prefix_exists_cancel_mid_prefix_does_not_keep_partial_result() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = lineitem_meta(&[1, 2]);
    let txn = seed_hot_prefix(&cluster, &meta, HOT_PREFIX_ROWS).await?;
    let outer_rows = vec![outer_row(int(1), 10, 1, 10)];
    let mut exec = compile_case(
      meta.clone(),
      txn.handle(),
      outer_rows.clone(),
      outer_rows.len(),
      CaseCfg {
        inner_floor: Some(HOT_PREFIX_ROWS - 1),
        ..CaseCfg::default()
      },
    )?;
    cluster.set_yield_each_call(true);
    let abort = Rc::new(AbortSource::new());
    let spawn_cluster = cluster.clone();
    let spawn_abort = Rc::clone(&abort);
    hio::spawn_local(async move {
      spawn_cluster.grant_yield_call();
      while spawn_cluster.scan_call_cnt() == 0 {
        yield_now().await;
      }
      spawn_abort.abort();
    })
    .detach();
    let mut cancel_ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
        .with_work_mem(4_096)
        .with_abort(abort.token());
    let err = exec
      .next_chunk(&mut cancel_ctx)
      .await
      .expect_err("mid-prefix cancellation must abort the probe");
    assert!(matches!(err, ExecError::Canceled));
    cluster.set_yield_each_call(false);
    assert_bounded_pages(&cluster, HOT_PREFIX_ROWS);

    // Remove the matching row after the reader snapshot. A retry must rescan
    // from the original snapshot instead of trusting a partial miss.
    let store = TableStore::new(meta, ColId::new(1))?;
    let values = [
      int(1),
      OwnedDatum::Int4(i32::try_from(HOT_PREFIX_ROWS).unwrap_or(i32::MAX)),
    ];
    let handle = anydb_exec::encode_pk_handle_ordered(store.meta(), &[&values[0], &values[1]])?
      .ok_or(ExecError::Invalid("invalid lineitem key"))?;
    let mut writer = open_txn(&cluster).await?;
    assert!(store.delete(&mut writer, &handle).await?);
    writer.commit().await?;

    exec.reset()?;
    let rows = drain_exec(&mut exec, 4_096).await?;
    assert_eq!(rows, outer_rows);
    Ok(())
  }))
}
