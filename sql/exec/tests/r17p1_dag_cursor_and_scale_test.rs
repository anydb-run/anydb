//! Cursor slicing and numeric scale borrowing tests for `TiKvDagExec`.

use std::{cell::Cell, error, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, OwnedDatum, SqlDecimal, SqlType, TimeoutBudget};
use anydb_exec::{
  DEFAULT_CHUNK_ROW_CNT, ExecContext, PhysExec, ScanExec, TiKvDagExec, copr_chunk_slice,
};
use anydb_kv::{
  CoprBatch, CoprOpt, CoprReq, CoprValue, DagPlan, DestroyReq, GetReq, KeyspaceCodec, KvClient,
  KvError, KvIdentity, KvResult, Route, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

const LARGE_ROW_CNT: usize = 10_000;

/// Mock client serving one prebuilt large `CoprBatch` on the first request.
struct BatchClient {
  inner: MockTiKvClient,
  batch: CoprBatch,
  call_cnt: Rc<Cell<usize>>,
}

impl Clone for BatchClient {
  fn clone(&self) -> Self {
    Self {
      inner: self.inner.clone(),
      batch: self.batch.clone(),
      call_cnt: Rc::clone(&self.call_cnt),
    }
  }
}

impl KvIdentity for BatchClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

fn unused<T>() -> KvResult<T> {
  Err(KvError::Coprocessor("unused backend entry"))
}

impl KvTxnRpc for BatchClient {
  async fn prewrite(&self, _req: PrewriteReq) -> KvResult<PrewriteResp> {
    unused()
  }

  async fn commit(&self, _req: CommitReq) -> KvResult<CommitResp> {
    unused()
  }

  async fn rollback(&self, _req: RollbackReq) -> KvResult<()> {
    unused()
  }

  async fn pessimistic_lock(&self, _req: PessimisticReq) -> KvResult<PessimisticResp> {
    unused()
  }

  async fn pessimistic_rollback(&self, _req: RollbackReq) -> KvResult<()> {
    unused()
  }

  async fn check_secondary_lock(&self, _req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    unused()
  }

  async fn check_txn_status(&self, _req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    unused()
  }

  async fn resolve_lock(&self, _req: ResolveLockReq) -> KvResult<()> {
    unused()
  }

  async fn heartbeat(&self, _req: HeartbeatReq) -> KvResult<u64> {
    unused()
  }

  async fn flush(&self, _req: FlushReq) -> KvResult<()> {
    unused()
  }

  async fn buffer_get(&self, _req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    unused()
  }
}

impl KvClient for BatchClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan_reverse(req).await
  }

  async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    self
      .inner
      .get_store_safe_ts(store_id, start, end, budget, now)
      .await
  }

  async fn coprocessor(&self, _req: CoprReq) -> KvResult<CoprBatch> {
    self.call_cnt.set(self.call_cnt.get().saturating_add(1));
    Ok(self.batch.clone())
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    self.inner.destroy_range(req).await
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    self.inner.route(start, end)
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
  }

  async fn warm_prefix(
    &self,
    start: &[u8],
    end: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region, budget).await
  }

  async fn warm_suffix(
    &self,
    lower: &[u8],
    upper: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self.inner.warm_suffix(lower, upper, max_region, budget).await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

fn build_large_batch(row_cnt: usize) -> Result<CoprBatch, Box<dyn error::Error>> {
  let mut batch = CoprBatch::with_col_cnt(2);
  batch.reserve_row_li(row_cnt, 0);
  batch.handle_off.push(0);
  for index in 0..row_cnt {
    let cent = i128::try_from(index)?.saturating_mul(100) + i128::try_from(index % 100)?;
    let amount = SqlDecimal::from(cent).round(2);
    let exact = format!("{index}.{:02}", index % 100).parse::<SqlDecimal>()?;
    let decimal = if index % 3 == 0 { exact } else { amount };
    batch.value_li.push(CoprValue::Int(i64::try_from(index)?));
    batch.value_li.push(CoprValue::Decimal(decimal));
    batch.handle_off.push(0);
  }
  Ok(batch)
}

async fn collect_all(
  exec: &mut PhysExec<BatchClient>,
  ctx: &mut ExecContext<PgDialect, NoSysView, BatchClient>,
) -> Result<(Vec<usize>, Vec<i64>, Vec<String>), Box<dyn error::Error>> {
  let mut size_li = Vec::new();
  let mut id_li = Vec::new();
  let mut amount_li = Vec::new();
  while let Some(chunk) = exec.next_chunk(ctx).await? {
    let len = chunk.row_len();
    size_li.push(len);
    for row in 0..len {
      match chunk.owned(row, 0) {
        Some(OwnedDatum::Int8(value)) => id_li.push(value),
        _ => return Err("expected int8 id column".into()),
      }
      match chunk.owned(row, 1) {
        Some(OwnedDatum::Numeric(value)) => amount_li.push(value.to_string()),
        _ => return Err("expected numeric amount column".into()),
      }
    }
  }
  Ok((size_li, id_li, amount_li))
}

fn verify_large_output(
  size_li: &[usize],
  id_li: &[i64],
  amount_li: &[String],
) -> TestResult {
  let full_chunk_cnt = LARGE_ROW_CNT / DEFAULT_CHUNK_ROW_CNT;
  let tail_row_cnt = LARGE_ROW_CNT % DEFAULT_CHUNK_ROW_CNT;
  let mut expected_size_li = vec![DEFAULT_CHUNK_ROW_CNT; full_chunk_cnt];
  if tail_row_cnt > 0 {
    expected_size_li.push(tail_row_cnt);
  }
  assert_eq!(size_li, expected_size_li.as_slice());
  assert_eq!(id_li.len(), LARGE_ROW_CNT);
  assert_eq!(amount_li.len(), LARGE_ROW_CNT);
  for index in 0..LARGE_ROW_CNT {
    assert_eq!(id_li.get(index).copied(), Some(i64::try_from(index)?));
    let expected = if index % 3 == 0 {
      format!("{index}.{:02}", index % 100)
    } else {
      let cent = i128::try_from(index)?.saturating_mul(100) + i128::try_from(index % 100)?;
      format!("{cent}.00")
    };
    assert_eq!(amount_li.get(index).map(String::as_str), Some(expected.as_str()));
  }
  Ok(())
}

#[test]
fn dag_cursor_slices_large_batch_in_order_and_resets() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let batch = build_large_batch(LARGE_ROW_CNT)?;
    let call_cnt = Rc::new(Cell::new(0usize));
    let client = BatchClient {
      inner: MockTiKvClient::new(cluster, codec),
      batch,
      call_cnt: Rc::clone(&call_cnt),
    };
    let dag = TiKvDagExec::new(
      client,
      DagPlan::table_scan(1024, Vec::new()),
      Vec::new(),
      Vec::new(),
      1,
      vec![SqlType::Int8, SqlType::Numeric],
    )
    .with_numeric_scale_li(vec![None, Some(2)]);
    let mut exec = PhysExec::Scan(Box::new(ScanExec::Dag(dag)));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, BatchClient>::new_in(TimeoutBudget::empty());

    let (size_li, id_li, amount_li) = collect_all(&mut exec, &mut ctx).await?;
    verify_large_output(&size_li, &id_li, &amount_li)?;
    assert_eq!(call_cnt.get(), 1);

    // Full drain followed by reset must replay the full batch from row 0.
    exec.reset()?;
    let (size_li, id_li, amount_li) = collect_all(&mut exec, &mut ctx).await?;
    verify_large_output(&size_li, &id_li, &amount_li)?;
    assert_eq!(call_cnt.get(), 2);

    // Mid-stream reset must discard the active batch cursor and restart cleanly.
    exec.reset()?;
    let first = exec
      .next_chunk(&mut ctx)
      .await?
      .ok_or("missing first chunk")?;
    let second = exec
      .next_chunk(&mut ctx)
      .await?
      .ok_or("missing second chunk")?;
    assert_eq!(first.row_len(), DEFAULT_CHUNK_ROW_CNT);
    assert_eq!(second.row_len(), DEFAULT_CHUNK_ROW_CNT);
    assert_eq!(second.owned(0, 0), Some(OwnedDatum::Int8(1024)));
    exec.reset()?;
    let (size_li, id_li, amount_li) = collect_all(&mut exec, &mut ctx).await?;
    verify_large_output(&size_li, &id_li, &amount_li)?;
    assert_eq!(call_cnt.get(), 4);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn dag_cursor_slices_zero_width_projection() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut batch = CoprBatch::with_col_cnt(0);
    batch.reserve_row_li(LARGE_ROW_CNT, 0);
    batch.handle_off.resize(LARGE_ROW_CNT + 1, 0);
    let client = BatchClient {
      inner: MockTiKvClient::new(cluster, codec),
      batch,
      call_cnt: Rc::new(Cell::new(0usize)),
    };
    let dag = TiKvDagExec::new(
      client,
      DagPlan::table_scan(1024, Vec::new()),
      Vec::new(),
      Vec::new(),
      1,
      Vec::new(),
    );
    let mut exec = PhysExec::Scan(Box::new(ScanExec::Dag(dag)));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, BatchClient>::new_in(TimeoutBudget::empty());

    let mut size_li = Vec::new();
    let mut total = 0usize;
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      let len = chunk.row_len();
      size_li.push(len);
      total = total.saturating_add(len);
    }
    assert_eq!(total, LARGE_ROW_CNT);
    let mut expected_size_li = vec![DEFAULT_CHUNK_ROW_CNT; LARGE_ROW_CNT / DEFAULT_CHUNK_ROW_CNT];
    let tail = LARGE_ROW_CNT % DEFAULT_CHUNK_ROW_CNT;
    if tail > 0 {
      expected_size_li.push(tail);
    }
    assert_eq!(size_li, expected_size_li);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn copr_numeric_scale_borrows_matching_and_rounds_mismatch() -> TestResult {
  let exact_small: SqlDecimal = "123.45".parse()?;
  let exact_zero: SqlDecimal = "0.00".parse()?;
  let exact_big: SqlDecimal =
    "1234567890123456789012345678901234567890.45".parse()?;
  let round_up: SqlDecimal = "123.456".parse()?;
  let round_down: SqlDecimal = "123.454".parse()?;
  let pad_int: SqlDecimal = "17".parse()?;
  let mut batch = CoprBatch::with_col_cnt(1);
  batch.value_li = vec![
    CoprValue::Decimal(exact_small),
    CoprValue::Decimal(exact_zero),
    CoprValue::Decimal(exact_big),
    CoprValue::Decimal(round_up),
    CoprValue::Decimal(round_down),
    CoprValue::Decimal(pad_int),
    CoprValue::Decimal(SqlDecimal::NaN),
    CoprValue::Decimal(SqlDecimal::Infinity),
    CoprValue::Decimal(SqlDecimal::NegInfinity),
  ];
  batch.handle_off = vec![0; batch.value_li.len() + 1];

  let chunk = copr_chunk_slice(&batch, 0, batch.row_cnt(), &[SqlType::Numeric], &[], &[Some(2)])?;
  let expected_li = [
    ("123.45", Some(2_i64)),
    ("0.00", Some(2_i64)),
    ("1234567890123456789012345678901234567890.45", Some(2_i64)),
    ("123.46", Some(2_i64)),
    ("123.45", Some(2_i64)),
    ("17.00", Some(2_i64)),
    ("NaN", None),
    ("Infinity", None),
    ("-Infinity", None),
  ];
  assert_eq!(chunk.row_len(), expected_li.len());
  for (row, (expected_text, expected_scale)) in expected_li.iter().enumerate() {
    match chunk.owned(row, 0) {
      Some(OwnedDatum::Numeric(value)) => {
        assert_eq!(value.to_string(), *expected_text);
        assert_eq!(value.scale(), *expected_scale);
      }
      _ => return Err("expected numeric datum".into()),
    }
  }
  assert_eq!(CoprOpt::DEFAULT_PREFETCH_BUFFER_BYTE, 4 * 1024 * 1024);
  Ok(())
}
