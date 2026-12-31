//! Spilled aggregate output emission, recursive repartition and cancellation.

use std::{error, rc::Rc, time::Duration};

use anydb_base::{OwnedDatum, TimeoutBudget};
use anydb_exec::{
  AggSpec, AggregateExec, DEFAULT_CHUNK_ROW_CNT, DataRow, Error, ExecContext, HioSpillDevice,
  PhysExec, ScalarExpr, SpillManager, datum_text,
  parallel::{PARALLEL_QUEUE_CAP, ParallelClient, ParallelEndpoint, spawn_worker},
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::AggFunc;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::{Runtime, time::timeout};
use hio_sync::AbortSource;

use super::{TempDir, TestResult, collect, value_exec};

type TestCtx = ExecContext<PgDialect, NoSysView, ScopedMemKvStore>;

/// Keeps the coordinator and peer clients of one parallel pool alive.
struct ParallelPool {
  client: Rc<ParallelClient>,
  _clients: Vec<ParallelClient>,
}

fn build_pool() -> TestResult<ParallelPool> {
  let mut endpoint_li = ParallelEndpoint::build(2, PARALLEL_QUEUE_CAP);
  let first = endpoint_li
    .pop()
    .ok_or("missing primary parallel endpoint")?;
  let (client0, worker0) = first.split();
  spawn_worker(worker0);
  let mut clients = Vec::new();
  for endpoint in endpoint_li {
    let (client, worker) = endpoint.split();
    spawn_worker(worker);
    clients.push(client);
  }
  Ok(ParallelPool {
    client: Rc::new(client0),
    _clients: clients,
  })
}

struct AggExecSpec {
  schema: Vec<SqlType>,
  row_li: Vec<DataRow>,
  group_col_li: Vec<usize>,
  agg_li: Vec<AggSpec>,
  out_ty: Vec<SqlType>,
  work_mem: usize,
  spill: Option<SpillManager<HioSpillDevice>>,
}

fn build_exec(spec: AggExecSpec) -> PhysExec<ScopedMemKvStore> {
  let AggExecSpec {
    schema,
    row_li,
    group_col_li,
    agg_li,
    out_ty,
    work_mem,
    spill,
  } = spec;
  let mut agg = AggregateExec::new(
    value_exec(schema, row_li),
    group_col_li,
    Vec::new(),
    agg_li,
    out_ty,
  )
  .with_work_mem(work_mem);
  if let Some(spill) = spill {
    agg = agg.with_spill(spill);
  }
  PhysExec::Aggregate(Box::new(agg))
}

fn memory_ctx() -> TestCtx {
  TestCtx::new(TimeoutBudget::empty()).with_work_mem(64 * 1024 * 1024)
}

fn sort_rows(out: &mut [DataRow]) {
  out.sort_by_key(|row| row.iter().map(datum_text).collect::<Vec<_>>());
}

async fn collect_sorted(
  exec: &mut PhysExec<ScopedMemKvStore>,
  ctx: &mut TestCtx,
) -> Result<Vec<DataRow>, Error> {
  let mut rows = collect(exec, ctx).await?;
  sort_rows(&mut rows);
  Ok(rows)
}

async fn collect_sorted_chunks(
  exec: &mut PhysExec<ScopedMemKvStore>,
  ctx: &mut TestCtx,
) -> Result<(Vec<DataRow>, Vec<usize>), Error> {
  let mut rows = Vec::new();
  let mut chunk_row_li = Vec::new();
  while let Some(chunk) = exec.next_chunk(ctx).await? {
    chunk_row_li.push(chunk.row_len());
    rows.extend(chunk.row_iter());
  }
  sort_rows(&mut rows);
  Ok((rows, chunk_row_li))
}

#[test]
fn agg_spill_output_handles_empty_input_and_sparse_partitions() -> TestResult {
  let dir = TempDir::new("agg-spill-empty-sparse")?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let schema = vec![SqlType::Int8, SqlType::Text, SqlType::Int8];
    let out_ty = vec![SqlType::Int8, SqlType::Text, SqlType::Int8, SqlType::Int8];
    let group_col_li = vec![0, 1];
    let build_agg = || {
      vec![
        AggSpec::count_star(),
        AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(2))),
      ]
    };

    // Empty input yields no groups on every path.
    let mut mem_exec = build_exec(AggExecSpec {
      schema: schema.clone(),
      row_li: Vec::new(),
      group_col_li: group_col_li.clone(),
      agg_li: build_agg(),
      out_ty: out_ty.clone(),
      work_mem: 64 * 1024 * 1024,
      spill: None,
    });
    let mut mem_ctx = memory_ctx();
    assert!(
      collect_sorted(&mut mem_exec, &mut mem_ctx)
        .await?
        .is_empty()
    );

    let mut local_exec = build_exec(AggExecSpec {
      schema: schema.clone(),
      row_li: Vec::new(),
      group_col_li: group_col_li.clone(),
      agg_li: build_agg(),
      out_ty: out_ty.clone(),
      work_mem: 1_024,
      spill: Some(dir.spill(1_024)),
    });
    let mut local_ctx = TestCtx::new(TimeoutBudget::empty())
      .with_work_mem(1_024)
      .with_spill_dir(dir.0.clone());
    assert!(
      collect_sorted(&mut local_exec, &mut local_ctx)
        .await?
        .is_empty()
    );

    let pool = build_pool()?;
    let mut parallel_exec = build_exec(AggExecSpec {
      schema: schema.clone(),
      row_li: Vec::new(),
      group_col_li: group_col_li.clone(),
      agg_li: build_agg(),
      out_ty: out_ty.clone(),
      work_mem: 1_024,
      spill: Some(dir.spill(1_024)),
    });
    let mut parallel_ctx = TestCtx::new(TimeoutBudget::empty())
      .with_work_mem(1_024)
      .with_spill_dir(dir.0.clone())
      .with_parallel(Rc::clone(&pool.client));
    assert!(
      collect_sorted(&mut parallel_exec, &mut parallel_ctx)
        .await?
        .is_empty()
    );

    // Six large text-keyed groups exceed a tight budget and leave many hash
    // partitions empty while still matching the memory aggregate.
    let suffix = "x".repeat(120);
    let mut row_li = Vec::new();
    for group in 0..6_i64 {
      let text = format!("group-{group}-{suffix}");
      for row in 0..50_i64 {
        row_li.push(vec![
          OwnedDatum::Int8(group),
          OwnedDatum::Text(text.clone().into()),
          OwnedDatum::Int8(group * 100 + row),
        ]);
      }
    }
    const SPARSE_WORK_MEM: usize = 2_048;
    let mut mem_exec = build_exec(AggExecSpec {
      schema: schema.clone(),
      row_li: row_li.clone(),
      group_col_li: group_col_li.clone(),
      agg_li: build_agg(),
      out_ty: out_ty.clone(),
      work_mem: 64 * 1024 * 1024,
      spill: None,
    });
    let expected = collect_sorted(&mut mem_exec, &mut mem_ctx).await?;
    assert_eq!(expected.len(), 6);

    let mut local_exec = build_exec(AggExecSpec {
      schema: schema.clone(),
      row_li: row_li.clone(),
      group_col_li: group_col_li.clone(),
      agg_li: build_agg(),
      out_ty: out_ty.clone(),
      work_mem: SPARSE_WORK_MEM,
      spill: Some(dir.spill(SPARSE_WORK_MEM)),
    });
    let mut local_ctx = TestCtx::new(TimeoutBudget::empty())
      .with_work_mem(SPARSE_WORK_MEM)
      .with_spill_dir(dir.0.clone());
    let local = collect_sorted(&mut local_exec, &mut local_ctx).await?;
    assert_eq!(local, expected);

    let mut parallel_exec = build_exec(AggExecSpec {
      schema,
      row_li,
      group_col_li,
      agg_li: build_agg(),
      out_ty,
      work_mem: SPARSE_WORK_MEM,
      spill: Some(dir.spill(SPARSE_WORK_MEM)),
    });
    let mut parallel_ctx = TestCtx::new(TimeoutBudget::empty())
      .with_work_mem(SPARSE_WORK_MEM)
      .with_spill_dir(dir.0.clone())
      .with_parallel(Rc::clone(&pool.client));
    let parallel = collect_sorted(&mut parallel_exec, &mut parallel_ctx).await?;
    assert_eq!(parallel, expected);

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn agg_spill_output_exact_chunk_group_count_matches_memory() -> TestResult {
  let dir = TempDir::new("agg-spill-exact-chunk")?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    const EXACT_WORK_MEM: usize = 128 * 1024;
    let schema = vec![SqlType::Int8, SqlType::Text, SqlType::Int8];
    let out_ty = vec![SqlType::Int8, SqlType::Text, SqlType::Int8, SqlType::Int8];
    let group_col_li = vec![0, 1];
    let suffix = "y".repeat(96);
    let mut row_li = Vec::with_capacity(DEFAULT_CHUNK_ROW_CNT * 2);
    for index in 0..DEFAULT_CHUNK_ROW_CNT {
      let key = index as i64;
      let text = format!("key-{index:04}-{suffix}");
      for row in 0..2_i64 {
        row_li.push(vec![
          OwnedDatum::Int8(key),
          OwnedDatum::Text(text.clone().into()),
          OwnedDatum::Int8(key * 10 + row),
        ]);
      }
    }
    let build_agg = || {
      vec![
        AggSpec::count_star(),
        AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(2))),
      ]
    };

    let mut mem_exec = build_exec(AggExecSpec {
      schema: schema.clone(),
      row_li: row_li.clone(),
      group_col_li: group_col_li.clone(),
      agg_li: build_agg(),
      out_ty: out_ty.clone(),
      work_mem: 64 * 1024 * 1024,
      spill: None,
    });
    let mut mem_ctx = memory_ctx();
    let expected = collect_sorted(&mut mem_exec, &mut mem_ctx).await?;
    assert_eq!(expected.len(), DEFAULT_CHUNK_ROW_CNT);

    let mut local_exec = build_exec(AggExecSpec {
      schema: schema.clone(),
      row_li: row_li.clone(),
      group_col_li: group_col_li.clone(),
      agg_li: build_agg(),
      out_ty: out_ty.clone(),
      work_mem: EXACT_WORK_MEM,
      spill: Some(dir.spill(EXACT_WORK_MEM)),
    });
    let mut local_ctx = TestCtx::new(TimeoutBudget::empty())
      .with_work_mem(EXACT_WORK_MEM)
      .with_spill_dir(dir.0.clone());
    let (local, local_lens) = collect_sorted_chunks(&mut local_exec, &mut local_ctx).await?;
    assert_eq!(local, expected);
    assert_eq!(local_lens.iter().sum::<usize>(), DEFAULT_CHUNK_ROW_CNT);
    assert!(local_lens.iter().all(|&len| len <= DEFAULT_CHUNK_ROW_CNT));

    let pool = build_pool()?;
    let mut parallel_exec = build_exec(AggExecSpec {
      schema,
      row_li,
      group_col_li,
      agg_li: build_agg(),
      out_ty,
      work_mem: EXACT_WORK_MEM,
      spill: Some(dir.spill(EXACT_WORK_MEM)),
    });
    let mut parallel_ctx = TestCtx::new(TimeoutBudget::empty())
      .with_work_mem(EXACT_WORK_MEM)
      .with_spill_dir(dir.0.clone())
      .with_parallel(Rc::clone(&pool.client));
    let (parallel, parallel_lens) =
      collect_sorted_chunks(&mut parallel_exec, &mut parallel_ctx).await?;
    assert_eq!(parallel, expected);
    assert_eq!(parallel_lens.iter().sum::<usize>(), DEFAULT_CHUNK_ROW_CNT);
    assert!(
      parallel_lens
        .iter()
        .all(|&len| len <= DEFAULT_CHUNK_ROW_CNT)
    );

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn agg_spill_output_partition_larger_than_chunk_advances_cursor() -> TestResult {
  let dir = TempDir::new("agg-spill-cross-chunk")?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    const GROUP_CNT: i64 = 20_480;
    const CROSS_WORK_MEM: usize = 640 * 1024;
    let schema = vec![SqlType::Int8, SqlType::Int8];
    let out_ty = vec![SqlType::Int8, SqlType::Int8, SqlType::Int8];
    let group_col_li = vec![0];
    let row_li: Vec<DataRow> = (0..GROUP_CNT)
      .map(|key| vec![OwnedDatum::Int8(key), OwnedDatum::Int8(key % 101)])
      .collect();
    let build_agg = || {
      vec![
        AggSpec::count_star(),
        AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(1))),
      ]
    };

    let mut mem_exec = build_exec(AggExecSpec {
      schema: schema.clone(),
      row_li: row_li.clone(),
      group_col_li: group_col_li.clone(),
      agg_li: build_agg(),
      out_ty: out_ty.clone(),
      work_mem: 64 * 1024 * 1024,
      spill: None,
    });
    let mut mem_ctx = memory_ctx();
    let expected = collect_sorted(&mut mem_exec, &mut mem_ctx).await?;
    assert_eq!(expected.len(), GROUP_CNT as usize);

    let mut local_exec = build_exec(AggExecSpec {
      schema: schema.clone(),
      row_li: row_li.clone(),
      group_col_li: group_col_li.clone(),
      agg_li: build_agg(),
      out_ty: out_ty.clone(),
      work_mem: CROSS_WORK_MEM,
      spill: Some(dir.spill(CROSS_WORK_MEM)),
    });
    let mut local_ctx = TestCtx::new(TimeoutBudget::empty())
      .with_work_mem(CROSS_WORK_MEM)
      .with_spill_dir(dir.0.clone());
    let (local, local_lens) = collect_sorted_chunks(&mut local_exec, &mut local_ctx).await?;
    assert_eq!(local, expected);
    assert_eq!(local_lens.iter().sum::<usize>(), GROUP_CNT as usize);
    assert!(
      local_lens.contains(&DEFAULT_CHUNK_ROW_CNT),
      "expected one full chunk from a single spilled partition"
    );

    let pool = build_pool()?;
    let mut parallel_exec = build_exec(AggExecSpec {
      schema,
      row_li,
      group_col_li,
      agg_li: build_agg(),
      out_ty,
      work_mem: CROSS_WORK_MEM,
      spill: Some(dir.spill(CROSS_WORK_MEM)),
    });
    let mut parallel_ctx = TestCtx::new(TimeoutBudget::empty())
      .with_work_mem(CROSS_WORK_MEM)
      .with_spill_dir(dir.0.clone())
      .with_parallel(Rc::clone(&pool.client));
    let (parallel, parallel_lens) =
      collect_sorted_chunks(&mut parallel_exec, &mut parallel_ctx).await?;
    assert_eq!(parallel, expected);
    assert_eq!(parallel_lens.iter().sum::<usize>(), GROUP_CNT as usize);
    assert!(
      parallel_lens.contains(&DEFAULT_CHUNK_ROW_CNT),
      "expected one full chunk from a single spilled coordinator partition"
    );

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn agg_spill_output_skew_recursion_matches_memory() -> TestResult {
  let dir = TempDir::new("agg-spill-skew")?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    const WORK_MEM: usize = 2_048;
    const SKEW_ROWS: i64 = 600;
    const OTHER_GROUPS: i64 = 280;
    let schema = vec![SqlType::Int8, SqlType::Text, SqlType::Int8];
    let out_ty = vec![
      SqlType::Int8,
      SqlType::Text,
      SqlType::Int8,
      SqlType::Int8,
      SqlType::Int8,
      SqlType::Int8,
    ];
    let group_col_li = vec![0, 1];
    let suffix = "z".repeat(48);
    let mut row_li = Vec::new();
    let skew_text = format!("skew-{suffix}");
    for row in 0..SKEW_ROWS {
      row_li.push(vec![
        OwnedDatum::Int8(0),
        OwnedDatum::Text(skew_text.clone().into()),
        OwnedDatum::Int8(row),
      ]);
    }
    for group in 1..=OTHER_GROUPS {
      let text = format!("g{group:04}-{suffix}");
      for row in 0..2_i64 {
        row_li.push(vec![
          OwnedDatum::Int8(group),
          OwnedDatum::Text(text.clone().into()),
          OwnedDatum::Int8(group * 10 + row),
        ]);
      }
    }
    let build_agg = || {
      vec![
        AggSpec::count_star(),
        AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(2))),
        AggSpec::new(AggFunc::Min, Some(ScalarExpr::Col(2))),
        AggSpec::new(AggFunc::Max, Some(ScalarExpr::Col(2))),
      ]
    };

    let mut mem_exec = build_exec(AggExecSpec {
      schema: schema.clone(),
      row_li: row_li.clone(),
      group_col_li: group_col_li.clone(),
      agg_li: build_agg(),
      out_ty: out_ty.clone(),
      work_mem: 64 * 1024 * 1024,
      spill: None,
    });
    let mut mem_ctx = memory_ctx();
    let expected = collect_sorted(&mut mem_exec, &mut mem_ctx).await?;
    assert_eq!(expected.len(), (OTHER_GROUPS + 1) as usize);

    let mut local_exec = build_exec(AggExecSpec {
      schema: schema.clone(),
      row_li: row_li.clone(),
      group_col_li: group_col_li.clone(),
      agg_li: build_agg(),
      out_ty: out_ty.clone(),
      work_mem: WORK_MEM,
      spill: Some(dir.spill(WORK_MEM)),
    });
    let mut local_ctx = TestCtx::new(TimeoutBudget::empty())
      .with_work_mem(WORK_MEM)
      .with_spill_dir(dir.0.clone());
    let local = collect_sorted(&mut local_exec, &mut local_ctx).await?;
    assert_eq!(local, expected);

    let pool = build_pool()?;
    let mut parallel_exec = build_exec(AggExecSpec {
      schema,
      row_li,
      group_col_li,
      agg_li: build_agg(),
      out_ty,
      work_mem: WORK_MEM,
      spill: Some(dir.spill(WORK_MEM)),
    });
    let mut parallel_ctx = TestCtx::new(TimeoutBudget::empty())
      .with_work_mem(WORK_MEM)
      .with_spill_dir(dir.0.clone())
      .with_parallel(Rc::clone(&pool.client));
    let parallel = collect_sorted(&mut parallel_exec, &mut parallel_ctx).await?;
    assert_eq!(parallel, expected);

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn agg_spill_output_cancel_returns_canceled_and_keeps_worker_pool() -> TestResult {
  let dir = TempDir::new("agg-spill-cancel")?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    const GROUP_CNT: i64 = 2_048;
    const WORK_MEM: usize = 64 * 1024;
    let schema = vec![SqlType::Int8, SqlType::Int8];
    let out_ty = vec![SqlType::Int8, SqlType::Int8, SqlType::Int8];
    let group_col_li = vec![0];
    let row_li: Vec<DataRow> = (0..GROUP_CNT)
      .map(|key| vec![OwnedDatum::Int8(key), OwnedDatum::Int8(key % 97)])
      .collect();
    let build_agg = || {
      vec![
        AggSpec::count_star(),
        AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(1))),
      ]
    };
    let mut mem_exec = build_exec(AggExecSpec {
      schema: schema.clone(),
      row_li: row_li.clone(),
      group_col_li: group_col_li.clone(),
      agg_li: build_agg(),
      out_ty: out_ty.clone(),
      work_mem: 64 * 1024 * 1024,
      spill: None,
    });
    let mut mem_ctx = memory_ctx();
    let expected = collect_sorted(&mut mem_exec, &mut mem_ctx).await?;
    assert_eq!(expected.len(), GROUP_CNT as usize);

    // A local spilled aggregate cancels on the pull after the first chunk.
    {
      let source = AbortSource::new();
      let token = source.token();
      let mut ctx = TestCtx::new(TimeoutBudget::empty())
        .with_work_mem(WORK_MEM)
        .with_spill_dir(dir.0.clone())
        .with_abort(token);
      let mut exec = build_exec(AggExecSpec {
        schema: schema.clone(),
        row_li: row_li.clone(),
        group_col_li: group_col_li.clone(),
        agg_li: build_agg(),
        out_ty: out_ty.clone(),
        work_mem: WORK_MEM,
        spill: Some(dir.spill(WORK_MEM)),
      });
      let first = timeout(Duration::from_secs(5), exec.next_chunk(&mut ctx))
        .await
        .map_err(|_| "local spilled aggregate first pull timed out")??
        .ok_or("expected local spilled chunk")?;
      assert!(first.row_len() > 0);
      assert!(first.row_len() < GROUP_CNT as usize);
      source.abort();
      let next = timeout(Duration::from_secs(5), exec.next_chunk(&mut ctx))
        .await
        .map_err(|_| "local spilled aggregate cancel pull timed out")?;
      let err = match next {
        Ok(_) => return Err("expected local spilled aggregate cancellation".into()),
        Err(err) => err,
      };
      assert!(matches!(err, Error::Canceled), "{err:?}");
    }

    // A spilled coordinator partial aggregate cancels the same way, and the
    // shared worker pool still serves a later query.
    let pool = build_pool()?;
    {
      let source = AbortSource::new();
      let token = source.token();
      let mut ctx = TestCtx::new(TimeoutBudget::empty())
        .with_work_mem(WORK_MEM)
        .with_spill_dir(dir.0.clone())
        .with_parallel(Rc::clone(&pool.client))
        .with_abort(token);
      let mut exec = build_exec(AggExecSpec {
        schema: schema.clone(),
        row_li: row_li.clone(),
        group_col_li: group_col_li.clone(),
        agg_li: build_agg(),
        out_ty: out_ty.clone(),
        work_mem: WORK_MEM,
        spill: Some(dir.spill(WORK_MEM)),
      });
      let first = timeout(Duration::from_secs(5), exec.next_chunk(&mut ctx))
        .await
        .map_err(|_| "parallel spilled aggregate first pull timed out")??
        .ok_or("expected parallel spilled chunk")?;
      assert!(first.row_len() > 0);
      assert!(first.row_len() < GROUP_CNT as usize);
      source.abort();
      let next = timeout(Duration::from_secs(5), exec.next_chunk(&mut ctx))
        .await
        .map_err(|_| "parallel spilled aggregate cancel pull timed out")?;
      let err = match next {
        Ok(_) => return Err("expected parallel spilled aggregate cancellation".into()),
        Err(err) => err,
      };
      assert!(matches!(err, Error::Canceled), "{err:?}");
    }
    let mut retry_ctx = TestCtx::new(TimeoutBudget::empty())
      .with_work_mem(64 * 1024 * 1024)
      .with_spill_dir(dir.0.clone())
      .with_parallel(Rc::clone(&pool.client));
    let mut retry_exec = build_exec(AggExecSpec {
      schema,
      row_li,
      group_col_li,
      agg_li: build_agg(),
      out_ty,
      work_mem: 64 * 1024 * 1024,
      spill: None,
    });
    let retry = timeout(
      Duration::from_secs(5),
      collect_sorted(&mut retry_exec, &mut retry_ctx),
    )
    .await
    .map_err(|_| "post-cancel parallel aggregate timed out")??;
    assert_eq!(retry, expected);

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
