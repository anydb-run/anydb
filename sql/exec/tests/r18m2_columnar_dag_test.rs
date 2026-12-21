//! End-to-end columnar direct decode, cursor slicing, and multi-range paging
//! tests for `copr_chunk_slice` and `TiKvDagExec`.

use std::{cell::Cell, error, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, OwnedDatum, SqlType, TimeoutBudget};
use anydb_exec::{
  DEFAULT_CHUNK_ROW_CNT, ExecContext, PhysExec, ScanExec, TiKvDagExec, copr_chunk_slice,
};
use anydb_kv::{
  CoprBatch, CoprReq, DagPlan, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity,
  KvResult, Route, ScanReq, decode_select, field_type, numeric_field_type,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_kv_proto::tipb::{Chunk, EncodeType, SelectResponse};
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::MockRuntime;
use jiff::Timestamp;
use prost::Message;

type TestResult = Result<(), Box<dyn error::Error>>;

const LARGE_ROW_CNT: usize = 3_000;

fn encode_fixed_col(cell_li: &[&[u8]], null_pos: &[usize]) -> Vec<u8> {
  let len = cell_li.len();
  let mut out = Vec::new();
  out.extend_from_slice(&u32::try_from(len).unwrap_or(0).to_le_bytes());
  out.extend_from_slice(&u32::try_from(null_pos.len()).unwrap_or(0).to_le_bytes());
  if !null_pos.is_empty() {
    let mut bitmap = vec![0xFF_u8; len.div_ceil(8)];
    for &row in null_pos {
      bitmap[row >> 3] &= !(1_u8 << (row & 7));
    }
    out.extend_from_slice(&bitmap);
  }
  for cell in cell_li {
    out.extend_from_slice(cell);
  }
  out
}

fn encode_var_col(cell_li: &[&[u8]], null_pos: &[usize]) -> Vec<u8> {
  let len = cell_li.len();
  let mut out = Vec::new();
  out.extend_from_slice(&u32::try_from(len).unwrap_or(0).to_le_bytes());
  out.extend_from_slice(&u32::try_from(null_pos.len()).unwrap_or(0).to_le_bytes());
  if !null_pos.is_empty() {
    let mut bitmap = vec![0xFF_u8; len.div_ceil(8)];
    for &row in null_pos {
      bitmap[row >> 3] &= !(1_u8 << (row & 7));
    }
    out.extend_from_slice(&bitmap);
  }
  let mut offset = 0_i64;
  out.extend_from_slice(&offset.to_le_bytes());
  for cell in cell_li {
    offset = offset.saturating_add(i64::try_from(cell.len()).unwrap_or(0));
    out.extend_from_slice(&offset.to_le_bytes());
  }
  for cell in cell_li {
    out.extend_from_slice(cell);
  }
  out
}

fn wrap_chunk(row_data: Vec<u8>) -> Vec<u8> {
  SelectResponse {
    encode_type: EncodeType::TypeChunk as i32,
    chunk_li: vec![Chunk {
      row_data,
      ..Chunk::default()
    }],
    ..SelectResponse::default()
  }
  .encode_to_vec()
}

/// Encodes a signed decimal with up to 9 integer and 9 fractional digits into
/// TiKV's 40-byte `MyDecimal` chunk layout.
fn dec_cell(neg: bool, int_part: u32, frac_part: u32, frac_cnt: u8) -> [u8; 40] {
  let mut cell = [0_u8; 40];
  let int_cnt = if int_part == 0 {
    1_u8
  } else {
    u8::try_from(int_part.ilog10() + 1).unwrap_or(1)
  };
  let frac_word = if frac_cnt == 0 {
    0_u32
  } else {
    frac_part.saturating_mul(10_u32.pow(u32::from(9_u8.saturating_sub(frac_cnt))))
  };
  cell[0] = int_cnt;
  cell[1] = frac_cnt;
  cell[2] = frac_cnt;
  cell[3] = u8::from(neg);
  cell[4..8].copy_from_slice(&int_part.to_le_bytes());
  if frac_cnt > 0 {
    cell[8..12].copy_from_slice(&frac_word.to_le_bytes());
  }
  cell
}

#[test]
fn columnar_copr_chunk_of_preserves_types_nulls_and_numeric_scale() -> TestResult {
  let i_raw: Vec<[u8; 8]> = [7_i64, 0, -9].into_iter().map(i64::to_le_bytes).collect();
  let i_refs: Vec<&[u8]> = i_raw.iter().map(<[u8; 8]>::as_slice).collect();
  let f4_raw: Vec<[u8; 4]> = [1.5_f32, -2.0, 0.0]
    .into_iter()
    .map(f32::to_le_bytes)
    .collect();
  let f4_refs: Vec<&[u8]> = f4_raw.iter().map(<[u8; 4]>::as_slice).collect();
  let f8_raw: Vec<[u8; 8]> = [12.5_f64, 0.0, 3.25]
    .into_iter()
    .map(f64::to_le_bytes)
    .collect();
  let f8_refs: Vec<&[u8]> = f8_raw.iter().map(<[u8; 8]>::as_slice).collect();
  let d_raw = [
    dec_cell(false, 17, 0, 0),
    dec_cell(false, 0, 0, 0),
    dec_cell(false, 3, 50, 2),
  ];
  let d_refs: Vec<&[u8]> = d_raw.iter().map(<[u8; 40]>::as_slice).collect();

  let mut row_data = Vec::new();
  row_data.extend_from_slice(&encode_fixed_col(&i_refs, &[1]));
  row_data.extend_from_slice(&encode_fixed_col(&f4_refs, &[2]));
  row_data.extend_from_slice(&encode_fixed_col(&f8_refs, &[1]));
  row_data.extend_from_slice(&encode_fixed_col(&d_refs, &[]));
  row_data.extend_from_slice(&encode_var_col(&[b"hi", b"", b"yo"], &[1]));
  row_data.extend_from_slice(&encode_var_col(&[b"ab  ", b"cd", b"ef"], &[]));
  row_data.extend_from_slice(&encode_var_col(&[b"\x01\x02", b"", b"\xFE"], &[1]));

  let fields = vec![
    field_type(SqlType::Int8),
    field_type(SqlType::Float4),
    field_type(SqlType::Float8),
    numeric_field_type(10, 2),
    field_type(SqlType::Text),
    field_type(SqlType::Bpchar),
    field_type(SqlType::Bytea),
  ];
  let mut batch = CoprBatch::default();
  decode_select(&mut batch, &wrap_chunk(row_data), &fields)?;
  assert!(batch.is_columnar());

  let out_ty = [
    SqlType::Int8,
    SqlType::Float4,
    SqlType::Float8,
    SqlType::Numeric,
    SqlType::Text,
    SqlType::Bpchar,
    SqlType::Bytea,
  ];
  let scale_li = [None, None, None, Some(2), None, None, None];
  let chunk = copr_chunk_slice(&batch, 0, batch.row_cnt(), &out_ty, &[], &scale_li)?;

  // Zero row-major materialization during projection.
  assert!(batch.value_li.is_empty());
  assert_eq!(chunk.row_len(), 3);
  assert_eq!(chunk.owned(0, 0), Some(OwnedDatum::Int8(7)));
  assert_eq!(chunk.owned(1, 0), Some(OwnedDatum::Null));
  assert_eq!(chunk.owned(2, 0), Some(OwnedDatum::Int8(-9)));
  assert_eq!(chunk.owned(0, 1), Some(OwnedDatum::Float4(1.5)));
  assert_eq!(chunk.owned(2, 1), Some(OwnedDatum::Null));
  assert_eq!(chunk.owned(0, 2), Some(OwnedDatum::Float8(12.5)));
  assert_eq!(chunk.owned(1, 2), Some(OwnedDatum::Null));
  assert_eq!(chunk.owned(0, 3), Some(OwnedDatum::Numeric("17.00".parse()?)));
  assert_eq!(chunk.owned(1, 3), Some(OwnedDatum::Numeric("0.00".parse()?)));
  assert_eq!(chunk.owned(2, 3), Some(OwnedDatum::Numeric("3.50".parse()?)));
  assert_eq!(chunk.owned(0, 4), Some(OwnedDatum::Text("hi".into())));
  assert_eq!(chunk.owned(1, 4), Some(OwnedDatum::Null));
  assert_eq!(chunk.owned(0, 5), Some(OwnedDatum::Text("ab".into())));
  assert_eq!(
    chunk.owned(0, 6),
    Some(OwnedDatum::Bytea(b"\x01\x02".as_slice().into()))
  );
  assert_eq!(chunk.owned(1, 6), Some(OwnedDatum::Null));
  Ok(())
}

#[test]
fn columnar_copr_chunk_of_decodes_all_fixed_width_int_family_types() -> TestResult {
  // Store out-of-range/garbage payloads behind NULL slots to confirm the null
  // bitmap is checked before decoding fixed-width lanes.
  let i1_raw: Vec<[u8; 8]> = [i64::from(i8::MIN), 999, i64::from(i8::MAX)]
    .into_iter()
    .map(i64::to_le_bytes)
    .collect();
  let i2_raw: Vec<[u8; 8]> = [i64::from(i16::MIN), 999_999, i64::from(i16::MAX)]
    .into_iter()
    .map(i64::to_le_bytes)
    .collect();
  let i4_raw: Vec<[u8; 8]> = [i64::from(i32::MIN), i64::MAX, i64::from(i32::MAX)]
    .into_iter()
    .map(i64::to_le_bytes)
    .collect();
  let b_raw: Vec<[u8; 8]> = [1_i64, 99, 0]
    .into_iter()
    .map(i64::to_le_bytes)
    .collect();
  let pack_chunk_bit = |y: u64, m: u64, d: u64, h: u64, min: u64, s: u64, micro: u64| {
    ((y << 50) | (m << 46) | (d << 41) | (h << 36) | (min << 30) | (s << 24) | (micro << 4))
      .to_le_bytes()
  };
  let date_raw: Vec<[u8; 8]> = vec![
    pack_chunk_bit(1970, 1, 1, 0, 0, 0, 0),
    i64::MAX.to_le_bytes(),
    pack_chunk_bit(2024, 1, 1, 0, 0, 0, 0),
  ];
  let ts_raw: Vec<[u8; 8]> = vec![
    pack_chunk_bit(1970, 1, 1, 0, 0, 0, 0),
    i64::MAX.to_le_bytes(),
    pack_chunk_bit(2024, 1, 1, 0, 0, 0, 0),
  ];
  let tstz_raw: Vec<[u8; 8]> = vec![
    pack_chunk_bit(1969, 12, 31, 23, 59, 59, 0),
    i64::MIN.to_le_bytes(),
    pack_chunk_bit(1970, 1, 1, 0, 0, 0, 42),
  ];
  // `TP_DURATION` carries nanoseconds on the wire and decodes to microseconds.
  let time_raw: Vec<[u8; 8]> = [0_i64, -1, 3_661_000_000_000_i64]
    .into_iter()
    .map(i64::to_le_bytes)
    .collect();

  fn refs(buf: &[[u8; 8]]) -> Vec<&[u8]> {
    buf.iter().map(<[u8; 8]>::as_slice).collect()
  }
  let mut row_data = Vec::new();
  row_data.extend_from_slice(&encode_fixed_col(&refs(&i1_raw), &[1]));
  row_data.extend_from_slice(&encode_fixed_col(&refs(&i2_raw), &[1]));
  row_data.extend_from_slice(&encode_fixed_col(&refs(&i4_raw), &[1]));
  row_data.extend_from_slice(&encode_fixed_col(&refs(&b_raw), &[1]));
  row_data.extend_from_slice(&encode_fixed_col(&refs(&date_raw), &[1]));
  row_data.extend_from_slice(&encode_fixed_col(&refs(&ts_raw), &[1]));
  row_data.extend_from_slice(&encode_fixed_col(&refs(&tstz_raw), &[1]));
  row_data.extend_from_slice(&encode_fixed_col(&refs(&time_raw), &[1]));

  let fields = vec![
    field_type(SqlType::Int1),
    field_type(SqlType::Int2),
    field_type(SqlType::Int4),
    field_type(SqlType::Bool),
    field_type(SqlType::Date),
    field_type(SqlType::Timestamp),
    field_type(SqlType::TimestampTz),
    field_type(SqlType::Time),
  ];
  let mut batch = CoprBatch::default();
  decode_select(&mut batch, &wrap_chunk(row_data), &fields)?;
  assert!(batch.is_columnar());

  let out_ty = [
    SqlType::Int1,
    SqlType::Int2,
    SqlType::Int4,
    SqlType::Bool,
    SqlType::Date,
    SqlType::Timestamp,
    SqlType::TimestampTz,
    SqlType::Time,
  ];
  let chunk = copr_chunk_slice(&batch, 0, batch.row_cnt(), &out_ty, &[], &[])?;
  assert!(batch.value_li.is_empty());
  assert_eq!(chunk.row_len(), 3);
  assert_eq!(chunk.owned(0, 0), Some(OwnedDatum::Int1(i8::MIN)));
  assert_eq!(chunk.owned(1, 0), Some(OwnedDatum::Null));
  assert_eq!(chunk.owned(2, 0), Some(OwnedDatum::Int1(i8::MAX)));
  assert_eq!(chunk.owned(0, 1), Some(OwnedDatum::Int2(i16::MIN)));
  assert_eq!(chunk.owned(1, 1), Some(OwnedDatum::Null));
  assert_eq!(chunk.owned(2, 1), Some(OwnedDatum::Int2(i16::MAX)));
  assert_eq!(chunk.owned(0, 2), Some(OwnedDatum::Int4(i32::MIN)));
  assert_eq!(chunk.owned(1, 2), Some(OwnedDatum::Null));
  assert_eq!(chunk.owned(2, 2), Some(OwnedDatum::Int4(i32::MAX)));
  assert_eq!(chunk.owned(0, 3), Some(OwnedDatum::Bool(true)));
  assert_eq!(chunk.owned(1, 3), Some(OwnedDatum::Null));
  assert_eq!(chunk.owned(2, 3), Some(OwnedDatum::Bool(false)));
  assert_eq!(chunk.owned(0, 4), Some(OwnedDatum::Date(0)));
  assert_eq!(chunk.owned(1, 4), Some(OwnedDatum::Null));
  assert_eq!(chunk.owned(2, 4), Some(OwnedDatum::Date(19_723)));
  assert_eq!(
    chunk.owned(0, 5),
    Some(OwnedDatum::Timestamp(Timestamp::from_microsecond(0)?))
  );
  assert_eq!(chunk.owned(1, 5), Some(OwnedDatum::Null));
  assert_eq!(
    chunk.owned(2, 5),
    Some(OwnedDatum::Timestamp(Timestamp::from_microsecond(
      1_704_067_200_000_000
    )?))
  );
  assert_eq!(
    chunk.owned(0, 6),
    Some(OwnedDatum::Timestamp(Timestamp::from_microsecond(
      -1_000_000
    )?))
  );
  assert_eq!(chunk.owned(1, 6), Some(OwnedDatum::Null));
  assert_eq!(
    chunk.owned(2, 6),
    Some(OwnedDatum::Timestamp(Timestamp::from_microsecond(42)?))
  );
  assert_eq!(chunk.owned(0, 7), Some(OwnedDatum::Time(0)));
  assert_eq!(chunk.owned(1, 7), Some(OwnedDatum::Null));
  assert_eq!(chunk.owned(2, 7), Some(OwnedDatum::Time(3_661_000_000)));
  Ok(())
}

#[test]
fn columnar_copr_chunk_of_decodes_unsigned_wire_lanes() -> TestResult {
  fn encode_u64_li(value_li: &[u64]) -> Vec<u8> {
    let raw: Vec<[u8; 8]> = value_li.iter().map(|value| value.to_le_bytes()).collect();
    let ref_li: Vec<&[u8]> = raw.iter().map(<[u8; 8]>::as_slice).collect();
    encode_fixed_col(&ref_li, &[1])
  }

  let mut row_data = Vec::new();
  row_data.extend_from_slice(&encode_u64_li(&[u64::MAX, 123, 0]));
  row_data.extend_from_slice(&encode_u64_li(&[1, 99, 0]));
  row_data.extend_from_slice(&encode_u64_li(&[7, u64::MAX, i64::MAX as u64]));
  row_data.extend_from_slice(&encode_u64_li(&[u64::from(u32::MAX), u64::MAX, 0]));

  let fields = vec![
    field_type(SqlType::Uint8),
    field_type(SqlType::Uint8),
    field_type(SqlType::Uint8),
    field_type(SqlType::Uint8),
  ];
  let mut batch = CoprBatch::default();
  decode_select(&mut batch, &wrap_chunk(row_data), &fields)?;
  assert!(batch.is_columnar());

  let out_ty = [
    SqlType::Uint8,
    SqlType::Bool,
    SqlType::Int8,
    SqlType::Uint4,
  ];
  let chunk = copr_chunk_slice(&batch, 0, batch.row_cnt(), &out_ty, &[], &[])?;
  assert_eq!(chunk.row_len(), 3);
  assert_eq!(chunk.owned(0, 0), Some(OwnedDatum::Uint8(u64::MAX)));
  assert_eq!(chunk.owned(1, 0), Some(OwnedDatum::Null));
  assert_eq!(chunk.owned(2, 0), Some(OwnedDatum::Uint8(0)));
  assert_eq!(chunk.owned(0, 1), Some(OwnedDatum::Bool(true)));
  assert_eq!(chunk.owned(1, 1), Some(OwnedDatum::Null));
  assert_eq!(chunk.owned(2, 1), Some(OwnedDatum::Bool(false)));
  assert_eq!(chunk.owned(0, 2), Some(OwnedDatum::Int8(7)));
  assert_eq!(chunk.owned(1, 2), Some(OwnedDatum::Null));
  assert_eq!(chunk.owned(2, 2), Some(OwnedDatum::Int8(i64::MAX)));
  assert_eq!(
    chunk.owned(0, 3),
    Some(OwnedDatum::Uint4(u32::MAX))
  );
  assert_eq!(chunk.owned(1, 3), Some(OwnedDatum::Null));
  assert_eq!(chunk.owned(2, 3), Some(OwnedDatum::Uint4(0)));

  let mut overflow = CoprBatch::default();
  decode_select(
    &mut overflow,
    &wrap_chunk(encode_u64_li(&[u64::from(u32::MAX) + 1, 0, 0])),
    &[field_type(SqlType::Uint8)],
  )?;
  assert!(copr_chunk_slice(&overflow, 0, overflow.row_cnt(), &[SqlType::Uint4], &[], &[]).is_err());
  Ok(())
}

/// Mock client serving one large columnar batch once and recording `range_li`.
struct ColumnarBatchClient {
  inner: MockTiKvClient,
  batch: CoprBatch,
  call_cnt: Rc<Cell<usize>>,
}

impl Clone for ColumnarBatchClient {
  fn clone(&self) -> Self {
    Self {
      inner: self.inner.clone(),
      batch: self.batch.clone(),
      call_cnt: Rc::clone(&self.call_cnt),
    }
  }
}

impl KvIdentity for ColumnarBatchClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

fn unused<T>() -> KvResult<T> {
  Err(KvError::Coprocessor("unused"))
}

impl KvTxnRpc for ColumnarBatchClient {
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

impl KvClient for ColumnarBatchClient {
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

#[test]
fn dag_exec_streams_large_columnar_batch_with_work_mem() -> TestResult {
  let raw_vals: Vec<[u8; 8]> = (0..LARGE_ROW_CNT as i64).map(i64::to_le_bytes).collect();
  let refs: Vec<&[u8]> = raw_vals.iter().map(<[u8; 8]>::as_slice).collect();
  let payload = wrap_chunk(encode_fixed_col(&refs, &[]));
  let mut batch = CoprBatch::default();
  decode_select(&mut batch, &payload, &[field_type(SqlType::Int8)])?;
  assert!(batch.is_columnar());

  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = ColumnarBatchClient {
      inner: MockTiKvClient::new(cluster, codec),
      batch,
      call_cnt: Rc::new(Cell::new(0)),
    };
    let call_cnt = Rc::clone(&client.call_cnt);
    let plan = DagPlan::table_scan(1, Vec::new());
    let dag = TiKvDagExec::new(
      client,
      plan,
      b"a".to_vec(),
      b"z".to_vec(),
      1,
      vec![SqlType::Int8],
    );
    let mut exec = PhysExec::Scan(Box::new(ScanExec::Dag(dag)));
    let mut ctx = ExecContext::<PgDialect, NoSysView, ColumnarBatchClient>::new_in(
      TimeoutBudget::empty(),
    );
    ctx.work_mem = 4 * 1024 * 1024;
    let mut got = Vec::with_capacity(LARGE_ROW_CNT);
    let mut chunk_cnt = 0_usize;
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      assert!(chunk.row_len() <= DEFAULT_CHUNK_ROW_CNT);
      chunk_cnt = chunk_cnt.saturating_add(1);
      for row in 0..chunk.row_len() {
        if let Some(OwnedDatum::Int8(v)) = chunk.owned(row, 0) {
          got.push(v);
        }
      }
    }
    assert_eq!(call_cnt.get(), 1);
    assert_eq!(chunk_cnt, LARGE_ROW_CNT.div_ceil(DEFAULT_CHUNK_ROW_CNT));
    assert_eq!(got, (0..LARGE_ROW_CNT as i64).collect::<Vec<_>>());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn columnar_copr_decimal_bulk_copy_handles_nulls_slice_and_scale() -> TestResult {
  let d_raw = [
    dec_cell(false, 12, 5, 1),
    dec_cell(false, 99, 99, 2),
    dec_cell(true, 45, 0, 0),
    dec_cell(false, 7, 250, 3),
    dec_cell(false, 0, 0, 0),
  ];
  let d_refs: Vec<&[u8]> = d_raw.iter().map(<[u8; 40]>::as_slice).collect();
  let mut row_data = Vec::new();
  row_data.extend_from_slice(&encode_fixed_col(&d_refs, &[1]));
  let fields = vec![numeric_field_type(10, 2)];
  let mut batch = CoprBatch::default();
  decode_select(&mut batch, &wrap_chunk(row_data), &fields)?;
  assert!(batch.is_columnar());

  // Unscaled window slice with a NULL at physical row 1.
  let sliced = copr_chunk_slice(&batch, 1, 3, &[SqlType::Numeric], &[], &[None])?;
  assert!(sliced.decimal_lane(0).is_some());
  assert_eq!(sliced.row_len(), 3);
  assert_eq!(sliced.owned(0, 0), Some(OwnedDatum::Null));
  assert_eq!(sliced.owned(1, 0), Some(OwnedDatum::Numeric("-45".parse()?)));
  assert_eq!(
    sliced.owned(2, 0),
    Some(OwnedDatum::Numeric("7.250".parse()?))
  );

  // Scaled projection across all rows restores scale 2 and preserves NULL.
  let scaled = copr_chunk_slice(&batch, 0, batch.row_cnt(), &[SqlType::Numeric], &[], &[Some(2)])?;
  assert!(scaled.decimal64_lane(0).is_some());
  assert!(scaled.decimal_lane(0).is_none());
  assert_eq!(scaled.owned(0, 0), Some(OwnedDatum::Numeric("12.50".parse()?)));
  assert_eq!(scaled.owned(1, 0), Some(OwnedDatum::Null));
  assert_eq!(
    scaled.owned(2, 0),
    Some(OwnedDatum::Numeric("-45.00".parse()?))
  );
  assert_eq!(scaled.owned(3, 0), Some(OwnedDatum::Numeric("7.25".parse()?)));
  assert_eq!(scaled.owned(4, 0), Some(OwnedDatum::Numeric("0.00".parse()?)));

  // Non-null fast path (`bitmap == None`) into `SqlType::Numeric` and `SqlType::Money`.
  let d_dense = [dec_cell(false, 1, 50, 2), dec_cell(false, 2, 75, 2)];
  let d_dense_refs: Vec<&[u8]> = d_dense.iter().map(<[u8; 40]>::as_slice).collect();
  let mut dense_batch = CoprBatch::default();
  decode_select(
    &mut dense_batch,
    &wrap_chunk(encode_fixed_col(&d_dense_refs, &[])),
    &fields,
  )?;
  let unscaled_dense =
    copr_chunk_slice(&dense_batch, 0, 2, &[SqlType::Money], &[], &[None])?;
  assert!(unscaled_dense.decimal64_lane(0).is_some());
  assert_eq!(
    unscaled_dense.owned(0, 0),
    Some(OwnedDatum::Numeric("1.50".parse()?))
  );
  assert_eq!(
    unscaled_dense.owned(1, 0),
    Some(OwnedDatum::Numeric("2.75".parse()?))
  );
  Ok(())
}
