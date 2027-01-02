//! Byte-bounded `ANALYZE` sampling (LA5_42).
//!
//! A wide column outside the analyzed projection must not change which rows
//! are sampled nor how many bytes the sample retains, a page that fills its
//! byte budget before its row limit must keep walking, and an over-budget or
//! cancelled pass must publish no statistics.

use core::num::NonZeroU32;
use std::error::Error;

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, TableId, TierPolicy, TimeoutBudget,
};
use anydb_catalog::{ColumnMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_exec::{
  AnalyzeExec, Error as ExecError, ExecContext, PhysExec, TABLE_STAT_COL, stats_key,
};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_plan::{opt::AnalyzePlan, stats::AnalyzeResp};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::{SqlTxn, SqlTxnCfg, SqlTxnOwner, TableStore};
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const TABLE_ID: i64 = 4096;
const ROW_CNT: usize = 300;
/// Per-operator budget of one analyze pass.
const WORK_MEM: usize = 128 * 1024;
/// Slack one raw page may overshoot its budget by while keeping one row.
const ROW_SLACK: usize = 4096;

fn table_meta() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t_la5_42".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: TABLE_ID,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "target", SqlType::Int8),
      ColumnMeta::new(ColId::new(3), "pad", SqlType::Text),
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

/// Builds `(target, pad)` pairs with a ragged unselected column.
fn row_li(pad_byte: usize) -> Vec<(i64, String)> {
  (0..ROW_CNT as i64)
    .map(|idx| {
      let width = pad_byte + usize::try_from(idx % 16).unwrap_or(0);
      (idx % 5, "p".repeat(width))
    })
    .collect()
}

/// One analyze pass with its memory peak and published statistics count.
struct Pass {
  resp: Result<AnalyzeResp, ExecError>,
  peak: usize,
  used: usize,
  stats_cnt: usize,
}

async fn pass(
  row_li: &[(i64, String)],
  column_id: i64,
  sample_size: u32,
  work_mem: usize,
  abort: bool,
) -> TestResult<Pass> {
  let cluster = MockKvCluster::new();
  let mut txn = SqlTxn::begin(cluster.scoped_by_name("anydb")?, SqlTxnCfg::new()).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  let store = TableStore::new(table_meta(), ColId::new(1))?;
  for (idx, (target, pad)) in row_li.iter().enumerate() {
    let pk = i64::try_from(idx + 1)?;
    store.insert(
      &mut txn,
      &Handle::Int(pk),
      &[
        (ColId::new(1), OwnedDatum::Int8(pk)),
        (ColId::new(2), OwnedDatum::Int8(*target)),
        (ColId::new(3), OwnedDatum::Text(pad.clone().into())),
      ],
    )?;
  }
  let txn = SqlTxnOwner::new(txn);
  let plan = AnalyzePlan::column(
    TABLE_ID,
    vec![ColId::new(u32::try_from(column_id)?)],
    NonZeroU32::new(sample_size).ok_or("sample size must be non-zero")?,
  );
  let handle = txn.handle();
  let mut exec = PhysExec::Analyze(Box::new(AnalyzeExec::new(store, handle.clone(), plan)));
  let tracker =
    ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::fresh_query_tracker(usize::MAX);
  let mut ctx =
    ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
      .with_work_mem(work_mem)
      .with_spill_work_mem(work_mem)
      .with_query_tracker(tracker.clone());
  if abort {
    let source = AbortSource::new();
    source.abort();
    ctx = ctx.with_abort(source.token());
  }
  let resp: Result<AnalyzeResp, ExecError> = match exec.next_chunk(&mut ctx).await {
    Ok(_) => {
      let PhysExec::Analyze(analyze) = &exec else {
        return Err("unexpected operator".into());
      };
      match analyze.last_resp().cloned() {
        Some(resp) => Ok(resp),
        None => return Err("missing analyze response".into()),
      }
    }
    Err(err) => Err(err),
  };
  let peak = tracker.peak();
  let used = tracker.used();
  let mut lease = handle.lease()?;
  let table_key = stats_key(OrgId::new(1), DatabaseId::new(2), TABLE_ID, TABLE_STAT_COL);
  let column_key = stats_key(OrgId::new(1), DatabaseId::new(2), TABLE_ID, column_id);
  let mut stats_cnt = 0usize;
  for key in [&table_key, &column_key] {
    if lease.get(key).await?.is_some() {
      stats_cnt += 1;
    }
  }
  Ok(Pass {
    resp,
    peak,
    used,
    stats_cnt,
  })
}

#[test]
fn unselected_width_keeps_sample_and_budget() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let narrow = pass(&row_li(8), 2, 100, WORK_MEM, false).await?;
    let wide = pass(&row_li(1024), 2, 100, WORK_MEM, false).await?;
    for done in [&narrow, &wide] {
      assert_eq!(
        done.used, 0,
        "sample memory must be released after the pass"
      );
      assert_eq!(done.stats_cnt, 2, "a completed pass publishes both rows");
      assert!(
        done.peak <= WORK_MEM + ROW_SLACK,
        "peak {} exceeds the pass budget of {WORK_MEM} bytes",
        done.peak
      );
    }
    let narrow_resp = narrow.resp?;
    let wide_resp = wide.resp?;
    assert_eq!(narrow_resp.row_cnt, ROW_CNT as u64);
    assert_eq!(narrow_resp.column_li[0].row_cnt, 100);
    assert_eq!(narrow_resp, wide_resp);
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}

#[test]
fn byte_full_pages_keep_walking() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let narrow = row_li(8);
    let wide = row_li(1024);
    // A page keeps only a fraction of the rows because its byte budget fills
    // long before the row limit, so every row must still be visited.
    let full_wide = pass(&wide, 2, ROW_CNT as u32, WORK_MEM, false).await?;
    let full_narrow = pass(&narrow, 2, ROW_CNT as u32, WORK_MEM, false).await?;
    for done in [&full_wide, &full_narrow] {
      assert!(done.peak <= WORK_MEM + ROW_SLACK);
    }
    let wide_resp = full_wide.resp?;
    let narrow_resp = full_narrow.resp?;
    assert_eq!(wide_resp.row_cnt, ROW_CNT as u64);
    assert_eq!(narrow_resp.row_cnt, ROW_CNT as u64);
    assert_eq!(wide_resp, narrow_resp);
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}

#[test]
fn wide_analyzed_column_reports_work_mem() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // Dynamic sample-cap reduction fits wide analyzed values within `WORK_MEM`
    // while keeping `AnalyzeResp.row_cnt` equal to the full table row count.
    let adapted = pass(&row_li(1024), 3, ROW_CNT as u32, WORK_MEM, false).await?;
    assert_eq!(adapted.stats_cnt, 2);
    assert_eq!(adapted.used, 0);
    assert!(adapted.peak <= WORK_MEM + ROW_SLACK);
    let adapted_resp = adapted.resp?;
    assert_eq!(adapted_resp.row_cnt, ROW_CNT as u64);
    assert!(adapted_resp.column_li[0].row_cnt < ROW_CNT as u64);

    // When even a single wide row cannot fit in the sample budget, fail explicitly.
    let over = pass(&row_li(1024), 3, ROW_CNT as u32, 512, false).await?;
    assert!(
      matches!(&over.resp, Err(ExecError::WorkMemExceeded)),
      "retaining even one over-budget analyzed row must fail explicitly"
    );
    assert_eq!(over.stats_cnt, 0, "an over-budget pass publishes nothing");
    assert_eq!(over.used, 0, "an over-budget pass releases its charge");
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}

#[test]
fn gv5_35_large_table_jump_samples_and_estimates_table_row_cnt() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = SqlTxn::begin(cluster.scoped_by_name("anydb")?, SqlTxnCfg::new()).await?;
    txn.set_write_xid(FIRST_NORMAL_TXID)?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let total_rows = 20_000_i64;
    for id in 1..=total_rows {
      store.insert(
        &mut txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), OwnedDatum::Int8(id)),
          (ColId::new(2), OwnedDatum::Int8(id)),
          (ColId::new(3), OwnedDatum::Text("v".into())),
        ],
      )?;
    }
    let owner = SqlTxnOwner::new(txn);
    let sample_size = 200_u32;
    let plan = AnalyzePlan::column(
      TABLE_ID,
      vec![ColId::new(2)],
      NonZeroU32::new(sample_size).ok_or("sample size must be non-zero")?,
    );
    let mut exec = PhysExec::Analyze(Box::new(AnalyzeExec::new(store, owner.handle(), plan)));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    assert!(exec.next_chunk(&mut ctx).await?.is_none());
    let PhysExec::Analyze(analyze) = &exec else {
      return Err("unexpected operator".into());
    };
    let resp = analyze.last_resp().ok_or("missing analyze response")?;
    assert_eq!(resp.column_li[0].row_cnt, u64::from(sample_size));
    assert!(
      (16_500..=23_500).contains(&resp.row_cnt),
      "expected extrapolated table row_cnt near {total_rows}, got {}",
      resp.row_cnt
    );
    let hist = resp.column_li[0]
      .histogram
      .as_ref()
      .ok_or("missing histogram")?;
    let upper = hist
      .bucket_li()
      .last()
      .map(|(b, _)| *b)
      .ok_or("missing upper bound")?;
    assert!(
      upper > 17_000.0,
      "jump sampling must cover tail rows, got upper {upper}"
    );
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}

#[test]
fn aborted_pass_publishes_nothing() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cancelled = pass(&row_li(8), 2, 100, WORK_MEM, true).await?;
    assert!(matches!(&cancelled.resp, Err(ExecError::Canceled)));
    assert_eq!(cancelled.stats_cnt, 0, "a cancelled pass publishes nothing");
    assert_eq!(cancelled.used, 0, "a cancelled pass releases its charge");
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}
