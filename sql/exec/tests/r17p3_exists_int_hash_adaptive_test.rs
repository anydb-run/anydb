#![recursion_limit = "256"]

//! r17p3: compact integer hash fast path and adaptive `PkExistsProbe` switching
//! for correlated `EXISTS` / `NOT EXISTS` (TPC-H Q4 and Q21 shapes).

#[path = "r17p3_exists_int_hash_adaptive/support.rs"]
mod support;

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
};

use anydb_base::{ColId, OwnedDatum};
use anydb_exec::{DataRow, compile_rc};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::{SqlTxnOwner, TableStore};
use hio::MockRuntime;
use support::{
  LARGE_WORK_MEM, LineitemRow, MIN_ADAPTIVE_WORK_MEM, MemLeaf, PrefixCase, SCAN_PAGE_ROW_CNT,
  SWITCH_KEY_THRESHOLD, TestResult, build_mixed_dual_exists, build_ne_exists, build_plain_exists,
  build_q21_dual_exists, drain_mem, insert_lineitem, lineitem_meta, lineitem_ty, open_txn,
  run_prefix_case,
};

#[test]
fn int_set_widens_exact_integers_and_date_with_nulls_and_duplicates() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cases = [
      (
        SqlType::Int1,
        SqlType::Int4,
        vec![
          vec![OwnedDatum::Int1(1)],
          vec![OwnedDatum::Int1(1)],
          vec![OwnedDatum::Int1(7)],
          vec![OwnedDatum::Null],
        ],
        vec![
          vec![OwnedDatum::Int4(1)],
          vec![OwnedDatum::Int4(1)],
          vec![OwnedDatum::Int4(2)],
          vec![OwnedDatum::Int4(7)],
          vec![OwnedDatum::Null],
        ],
        vec![true, true, false, true, false],
      ),
      (
        SqlType::Int2,
        SqlType::Int8,
        vec![
          vec![OwnedDatum::Int2(-5)],
          vec![OwnedDatum::Int2(42)],
          vec![OwnedDatum::Null],
        ],
        vec![
          vec![OwnedDatum::Int8(-5)],
          vec![OwnedDatum::Int8(42)],
          vec![OwnedDatum::Int8(43)],
          vec![OwnedDatum::Null],
        ],
        vec![true, true, false, false],
      ),
      (
        SqlType::Date,
        SqlType::Date,
        vec![
          vec![OwnedDatum::Date(19_000)],
          vec![OwnedDatum::Date(19_000)],
          vec![OwnedDatum::Date(19_010)],
          vec![OwnedDatum::Null],
        ],
        vec![
          vec![OwnedDatum::Date(19_000)],
          vec![OwnedDatum::Date(19_005)],
          vec![OwnedDatum::Date(19_010)],
          vec![OwnedDatum::Null],
        ],
        vec![true, false, true, false],
      ),
    ];
    for (ik_ty, ok_ty, inner_row_li, outer_row_li, hit_li) in cases {
      for neg in [false, true] {
        let plan = build_plain_exists(ik_ty, ok_ty, 1, neg)?;
        let pull_cnt = Rc::new(Cell::new(0));
        let leaf = Rc::new(RefCell::new(MemLeaf {
          outer_row_li: outer_row_li.clone(),
          inner_row_li: inner_row_li.clone(),
          outer_ty: vec![ok_ty],
          inner_ty: vec![ik_ty],
          outer_batch: 2,
          inner_pull_cnt: Rc::clone(&pull_cnt),
        }));
        let mut exec =
          compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::new(plan), leaf)?;
        let rows = drain_mem(&mut exec, 1 << 20).await?;
        let expected: Vec<DataRow> = outer_row_li
          .iter()
          .zip(&hit_li)
          .filter_map(|(r, &h)| (h != neg).then_some(r.clone()))
          .collect();
        assert_eq!(rows, expected);
        assert!(pull_cnt.get() <= inner_row_li.len().div_ceil(3));
      }
    }
    Ok(())
  }))
}

#[test]
fn int_two_distinct_handles_nulls_one_many_duplicates_and_date() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let inner = vec![
      vec![OwnedDatum::Int4(1), OwnedDatum::Int2(10)],
      vec![OwnedDatum::Int4(1), OwnedDatum::Null],
      vec![OwnedDatum::Int4(2), OwnedDatum::Int2(10)],
      vec![OwnedDatum::Int4(2), OwnedDatum::Int2(10)],
      vec![OwnedDatum::Int4(2), OwnedDatum::Int2(20)],
      vec![OwnedDatum::Int4(3), OwnedDatum::Null],
      vec![OwnedDatum::Null, OwnedDatum::Int2(99)],
    ];
    let outer = vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Int2(10)],
      vec![OwnedDatum::Int8(1), OwnedDatum::Int2(20)],
      vec![OwnedDatum::Int8(1), OwnedDatum::Int2(20)],
      vec![OwnedDatum::Int8(1), OwnedDatum::Null],
      vec![OwnedDatum::Int8(2), OwnedDatum::Int2(10)],
      vec![OwnedDatum::Int8(2), OwnedDatum::Int2(99)],
      vec![OwnedDatum::Int8(2), OwnedDatum::Null],
      vec![OwnedDatum::Int8(3), OwnedDatum::Int2(10)],
      vec![OwnedDatum::Int8(4), OwnedDatum::Int2(10)],
      vec![OwnedDatum::Null, OwnedDatum::Int2(10)],
    ];
    let hit_li = [
      false, true, true, false, true, true, false, false, false, false,
    ];
    for neg in [false, true] {
      let plan = build_ne_exists(SqlType::Int4, SqlType::Int8, SqlType::Int2, 2, 1, neg)?;
      let leaf = Rc::new(RefCell::new(MemLeaf {
        outer_row_li: outer.clone(),
        inner_row_li: inner.clone(),
        outer_ty: vec![SqlType::Int8, SqlType::Int2],
        inner_ty: vec![SqlType::Int4, SqlType::Int2],
        outer_batch: 3,
        inner_pull_cnt: Rc::new(Cell::new(0)),
      }));
      let mut exec = compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::new(plan), leaf)?;
      let rows = drain_mem(&mut exec, 1 << 20).await?;
      let expected: Vec<DataRow> = outer
        .iter()
        .zip(hit_li)
        .filter_map(|(r, h)| (h != neg).then_some(r.clone()))
        .collect();
      assert_eq!(rows, expected);
    }
    let d_in = vec![
      vec![OwnedDatum::Date(100), OwnedDatum::Date(200)],
      vec![OwnedDatum::Date(100), OwnedDatum::Null],
      vec![OwnedDatum::Date(101), OwnedDatum::Date(200)],
      vec![OwnedDatum::Date(101), OwnedDatum::Date(201)],
    ];
    let d_out = vec![
      vec![OwnedDatum::Date(100), OwnedDatum::Date(200)],
      vec![OwnedDatum::Date(100), OwnedDatum::Date(205)],
      vec![OwnedDatum::Date(101), OwnedDatum::Date(200)],
      vec![OwnedDatum::Date(101), OwnedDatum::Null],
    ];
    let plan = build_ne_exists(SqlType::Date, SqlType::Date, SqlType::Date, 2, 1, false)?;
    let leaf = Rc::new(RefCell::new(MemLeaf {
      outer_row_li: d_out.clone(),
      inner_row_li: d_in,
      outer_ty: vec![SqlType::Date, SqlType::Date],
      inner_ty: vec![SqlType::Date, SqlType::Date],
      outer_batch: 2,
      inner_pull_cnt: Rc::new(Cell::new(0)),
    }));
    let mut exec = compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::new(plan), leaf)?;
    assert_eq!(
      drain_mem(&mut exec, 1 << 20).await?,
      vec![d_out[1].clone(), d_out[2].clone()]
    );
    Ok(())
  }))
}

#[test]
fn prefix_probe_stays_active_at_threshold_and_under_small_work_mem() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = lineitem_meta(false);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = open_txn(&cluster).await?;
    for key in (1..=SWITCH_KEY_THRESHOLD).step_by(2) {
      insert_lineitem(
        &store,
        &mut txn,
        LineitemRow {
          orderkey: key,
          linenumber: 1,
          suppkey: 10,
          late: 1,
          note: None,
        },
      )?;
    }
    txn.commit().await?;
    let txn = SqlTxnOwner::new(open_txn(&cluster).await?);
    let inner_ty = lineitem_ty(false);
    let outer_small: Vec<DataRow> = (1..=256_i64).map(|k| vec![OwnedDatum::Int8(k)]).collect();
    let (rows, scans) = run_prefix_case(
      &cluster,
      &meta,
      txn.handle(),
      PrefixCase {
        plan: build_plain_exists(SqlType::Int8, SqlType::Int8, 4, false)?,
        outer_row_li: outer_small,
        outer_ty: vec![SqlType::Int8],
        inner_ty: inner_ty.clone(),
        outer_batch: 128,
        work_mem: LARGE_WORK_MEM,
      },
    )
    .await?;
    assert_eq!(rows.len(), 128);
    assert_eq!(scans, 256);

    let over_cnt = SWITCH_KEY_THRESHOLD + 152;
    let outer_over: Vec<DataRow> = (1..=over_cnt).map(|k| vec![OwnedDatum::Int8(k)]).collect();
    let (rows, scans) = run_prefix_case(
      &cluster,
      &meta,
      txn.handle(),
      PrefixCase {
        plan: build_plain_exists(SqlType::Int8, SqlType::Int8, 4, false)?,
        outer_row_li: outer_over,
        outer_ty: vec![SqlType::Int8],
        inner_ty,
        outer_batch: 512,
        work_mem: 64 * 1024,
      },
    )
    .await?;
    assert_eq!(rows.len(), usize::try_from(SWITCH_KEY_THRESHOLD / 2)?);
    assert_eq!(scans, u64::try_from(over_cnt)?);
    Ok(())
  }))
}

#[test]
fn prefix_probe_switches_to_hash_exists_past_threshold_with_single_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = lineitem_meta(false);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = open_txn(&cluster).await?;
    let mut inner_cnt = 0_u64;
    for key in (1..=2600_i64).step_by(2) {
      insert_lineitem(
        &store,
        &mut txn,
        LineitemRow {
          orderkey: key,
          linenumber: 1,
          suppkey: 10,
          late: 1,
          note: None,
        },
      )?;
      inner_cnt += 1;
    }
    txn.commit().await?;
    let txn = SqlTxnOwner::new(open_txn(&cluster).await?);
    let inner_ty = lineitem_ty(false);
    let scan_page_cnt = inner_cnt.div_ceil(SCAN_PAGE_ROW_CNT);
    let mut outer: Vec<DataRow> = (1..=2600_i64).map(|k| vec![OwnedDatum::Int8(k)]).collect();
    outer.push(vec![OwnedDatum::Null]);
    let expected: Vec<DataRow> = (1..=2600_i64)
      .step_by(2)
      .map(|k| vec![OwnedDatum::Int8(k)])
      .collect();

    // Single batch switches before issuing any prefix probe RPC.
    let (rows, scans) = run_prefix_case(
      &cluster,
      &meta,
      txn.handle(),
      PrefixCase {
        plan: build_plain_exists(SqlType::Int8, SqlType::Int8, 4, false)?,
        outer_row_li: outer.clone(),
        outer_ty: vec![SqlType::Int8],
        inner_ty: inner_ty.clone(),
        outer_batch: 3000,
        work_mem: LARGE_WORK_MEM,
      },
    )
    .await?;
    assert_eq!(rows, expected);
    assert_eq!(scans, scan_page_cnt);

    // Multi-batch switches dynamically past the budget-derived threshold and
    // executes a single paginated inner scan instead of probing all 3500 keys.
    for key in 2601..=3500_i64 {
      outer.push(vec![OwnedDatum::Int8(key)]);
    }
    let (rows, scans) = run_prefix_case(
      &cluster,
      &meta,
      txn.handle(),
      PrefixCase {
        plan: build_plain_exists(SqlType::Int8, SqlType::Int8, 4, false)?,
        outer_row_li: outer,
        outer_ty: vec![SqlType::Int8],
        inner_ty,
        outer_batch: 512,
        work_mem: LARGE_WORK_MEM,
      },
    )
    .await?;
    assert_eq!(rows, expected);
    assert!(
      scans >= scan_page_cnt && scans < 3500,
      "expected adaptive switch scan count (got {scans})"
    );
    Ok(())
  }))
}

#[test]
fn q21_dual_exists_and_mixed_sibling_switch_accurately() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = lineitem_meta(false);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = open_txn(&cluster).await?;
    let mut inner_cnt = 0_u64;
    for key in 1..=2500_i64 {
      insert_lineitem(
        &store,
        &mut txn,
        LineitemRow {
          orderkey: key,
          linenumber: 1,
          suppkey: 10,
          late: 1,
          note: None,
        },
      )?;
      inner_cnt += 1;
      if key % 3 == 0 {
        insert_lineitem(
          &store,
          &mut txn,
          LineitemRow {
            orderkey: key,
            linenumber: 2,
            suppkey: 20,
            late: 0,
            note: None,
          },
        )?;
        inner_cnt += 1;
      } else if key % 3 == 1 {
        insert_lineitem(
          &store,
          &mut txn,
          LineitemRow {
            orderkey: key,
            linenumber: 2,
            suppkey: 20,
            late: 1,
            note: None,
          },
        )?;
        inner_cnt += 1;
      }
    }
    txn.commit().await?;
    let txn = SqlTxnOwner::new(open_txn(&cluster).await?);
    let inner_ty = lineitem_ty(false);
    let scan_page_cnt = inner_cnt.div_ceil(SCAN_PAGE_ROW_CNT);

    let outer: Vec<DataRow> = (1..=2500_i64)
      .map(|k| vec![OwnedDatum::Int8(k), OwnedDatum::Int8(10)])
      .collect();
    let expected: Vec<DataRow> = (1..=2500_i64)
      .filter(|k| k % 3 == 0)
      .map(|k| vec![OwnedDatum::Int8(k), OwnedDatum::Int8(10)])
      .collect();
    let (rows, scans) = run_prefix_case(
      &cluster,
      &meta,
      txn.handle(),
      PrefixCase {
        plan: build_q21_dual_exists()?,
        outer_row_li: outer,
        outer_ty: vec![SqlType::Int8, SqlType::Int8],
        inner_ty: inner_ty.clone(),
        outer_batch: 2600,
        work_mem: LARGE_WORK_MEM,
      },
    )
    .await?;
    assert_eq!(rows, expected);
    assert_eq!(scans, scan_page_cnt * 2);

    // Mixed sibling state: plan 0 switches to HashExists while plan 1 stays on PkExistsProbe.
    let mixed: Vec<DataRow> = (1..=2500_i64)
      .map(|k| {
        vec![
          OwnedDatum::Int8(k),
          OwnedDatum::Int8(10),
          OwnedDatum::Int8(3),
        ]
      })
      .collect();
    let (rows, scans) = run_prefix_case(
      &cluster,
      &meta,
      txn.handle(),
      PrefixCase {
        plan: build_mixed_dual_exists()?,
        outer_row_li: mixed.clone(),
        outer_ty: vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
        inner_ty,
        outer_batch: 2600,
        work_mem: LARGE_WORK_MEM,
      },
    )
    .await?;
    assert_eq!(rows, mixed);
    assert_eq!(scans, scan_page_cnt + 1);
    Ok(())
  }))
}

#[test]
fn prefix_probe_falls_back_gracefully_when_hash_build_exceeds_work_mem() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = lineitem_meta(true);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let big_note = "x".repeat(20 * 1024);
    let mut txn = open_txn(&cluster).await?;
    for key in 1..=500_i64 {
      insert_lineitem(
        &store,
        &mut txn,
        LineitemRow {
          orderkey: key,
          linenumber: 1,
          suppkey: 10,
          late: 1,
          note: Some(&big_note),
        },
      )?;
    }
    txn.commit().await?;
    let txn = SqlTxnOwner::new(open_txn(&cluster).await?);
    let outer: Vec<DataRow> = (1..=2200_i64)
      .map(|k| vec![OwnedDatum::Int8(k), OwnedDatum::Text("other".into())])
      .collect();
    let expected: Vec<DataRow> = (1..=500_i64)
      .map(|k| vec![OwnedDatum::Int8(k), OwnedDatum::Text("other".into())])
      .collect();
    let (rows, _) = run_prefix_case(
      &cluster,
      &meta,
      txn.handle(),
      PrefixCase {
        plan: build_ne_exists(SqlType::Int8, SqlType::Int8, SqlType::Text, 5, 4, false)?,
        outer_row_li: outer,
        outer_ty: vec![SqlType::Int8, SqlType::Text],
        inner_ty: lineitem_ty(true),
        outer_batch: 700,
        work_mem: MIN_ADAPTIVE_WORK_MEM,
      },
    )
    .await?;
    assert_eq!(rows, expected);
    Ok(())
  }))
}
