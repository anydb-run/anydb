//! Columnar `TypeChunk` decoding, multi-range `KeyRanges::split` paging, byte
//! limits, and `work_mem` prefetch backpressure tests for r18m2.

use std::{cell::RefCell, error, future::Future, mem::size_of, pin::Pin, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, KeyspaceId, SqlType, TimeoutBudget, WindowCfg};
use anydb_kv::{
  CoprBatch, CoprClient, CoprOpt, CoprReq, CoprRun, CoprValue, DagPlan, DestroyReq, GetReq,
  KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult, PagingRamp, Route, ScanReq,
  decode_select, field_type, numeric_field_type,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_proto::{
  coprocessor,
  tipb::{Chunk, EncodeType, FieldType, SelectResponse},
};
use hio::MockRuntime;
use prost::Message;

type TestResult = Result<(), Box<dyn error::Error>>;

const TABLE_ID: i64 = 42;

type CoprHandler = Rc<dyn Fn(CoprReq) -> Pin<Box<dyn Future<Output = KvResult<CoprBatch>>>>>;

#[derive(Clone)]
struct TestBackend {
  codec: KeyspaceCodec,
  route_li: Rc<Vec<Route>>,
  window: Rc<AdaptiveWindow>,
  handler: CoprHandler,
}

impl TestBackend {
  fn new(codec: KeyspaceCodec, route_li: Vec<Route>, handler: CoprHandler) -> Self {
    Self {
      codec,
      route_li: Rc::new(route_li),
      window: Rc::new(AdaptiveWindow::new(WindowCfg::default())),
      handler,
    }
  }
}

impl KvIdentity for TestBackend {
  fn keyspace(&self) -> &KeyspaceCodec {
    &self.codec
  }
  fn cluster_id(&self) -> u64 {
    1
  }
}

fn unused<T>() -> KvResult<T> {
  Err(KvError::Coprocessor("unused test backend entry"))
}

impl KvTxnRpc for TestBackend {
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

impl KvClient for TestBackend {
  async fn tso(&self) -> KvResult<u64> {
    Ok(1)
  }
  async fn get(&self, _req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    unused()
  }
  async fn scan(&self, _req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    unused()
  }
  async fn scan_reverse(&self, _req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    unused()
  }
  async fn get_store_safe_ts(
    &self,
    _store_id: u64,
    _start: &[u8],
    _end: &[u8],
    _budget: TimeoutBudget,
    _now: Instant,
  ) -> KvResult<u64> {
    Ok(u64::MAX)
  }
  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    (self.handler)(req).await
  }
  async fn destroy_range(&self, _req: DestroyReq) -> KvResult<()> {
    unused()
  }
  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    self
      .route_li
      .iter()
      .filter(|r| {
        (end.is_empty() || r.start.as_slice() < end)
          && (r.end.is_empty() || r.end.as_slice() > start)
      })
      .cloned()
      .collect()
  }
  fn window(&self, _store_id: u64) -> Rc<AdaptiveWindow> {
    Rc::clone(&self.window)
  }
  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self
      .route(start, end)
      .into_iter()
      .take(max_region)
      .collect()
  }
  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    let mut out = self.route(lower, upper);
    out.reverse();
    out.truncate(max_region);
    out
  }
  async fn warm_prefix(
    &self,
    _start: &[u8],
    _end: &[u8],
    _max_region: usize,
    _budget: TimeoutBudget,
  ) -> KvResult<()> {
    Ok(())
  }
  async fn warm_suffix(
    &self,
    _lower: &[u8],
    _upper: &[u8],
    _max_region: usize,
    _budget: TimeoutBudget,
  ) -> KvResult<()> {
    Ok(())
  }
  fn region_cnt(&self, _key_li: &[&[u8]]) -> Option<usize> {
    Some(self.route_li.len())
  }
  async fn warm_region_cnt(&self, _key_li: &[&[u8]]) -> KvResult<usize> {
    Ok(self.route_li.len())
  }
}

fn test_codec() -> Result<KeyspaceCodec, Box<dyn error::Error>> {
  Ok(KeyspaceCodec::new(KeyspaceId::new(7)?, "test"))
}

fn make_run(plan: &DagPlan, opt: CoprOpt) -> CoprRun<'_> {
  CoprRun {
    plan,
    begin: b"r0",
    end: b"r4",
    start_ts: 1,
    opt,
    out_field_li: Vec::new(),
    budget: TimeoutBudget::empty(),
    now: Instant::now(),
  }
}

/// Encodes a fixed-width column payload (`null_pos` marks indices whose bit is 0).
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

/// Encodes a variable-width column payload (`null_pos` marks indices whose bit is 0).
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

fn wrap_chunk(chunk_li: Vec<Vec<u8>>) -> Vec<u8> {
  SelectResponse {
    encode_type: EncodeType::TypeChunk as i32,
    chunk_li: chunk_li
      .into_iter()
      .map(|row_data| Chunk {
        row_data,
        ..Chunk::default()
      })
      .collect(),
    ..SelectResponse::default()
  }
  .encode_to_vec()
}

/// Encodes a signed decimal with up to 9 integer and 9 fractional digits into
/// TiKV's 40-byte `MyDecimal` chunk layout.
fn encode_decimal_cell(neg: bool, int_part: u32, frac_part: u32, frac_cnt: u8) -> [u8; 40] {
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
fn columnar_decode_handles_fixed_var_decimal_and_null_bitmap() -> TestResult {
  let int_raw_li: Vec<[u8; 8]> = [10_i64, 0, -42, 99]
    .into_iter()
    .map(i64::to_le_bytes)
    .collect();
  let int_refs: Vec<&[u8]> = int_raw_li.iter().map(<[u8; 8]>::as_slice).collect();
  let f32_raw_li: Vec<[u8; 4]> = [1.5_f32, 0.0, -2.25, 3.0]
    .into_iter()
    .map(f32::to_le_bytes)
    .collect();
  let f32_refs: Vec<&[u8]> = f32_raw_li.iter().map(<[u8; 4]>::as_slice).collect();
  let f64_raw_li: Vec<[u8; 8]> = [10.25_f64, -5.5, 0.0, 42.125]
    .into_iter()
    .map(f64::to_le_bytes)
    .collect();
  let f64_refs: Vec<&[u8]> = f64_raw_li.iter().map(<[u8; 8]>::as_slice).collect();
  let dec_li = [
    encode_decimal_cell(false, 12, 34, 2),
    encode_decimal_cell(false, 0, 0, 2),
    encode_decimal_cell(true, 7, 50, 2),
    encode_decimal_cell(false, 100, 0, 2),
  ];
  let dec_refs: Vec<&[u8]> = dec_li.iter().map(<[u8; 40]>::as_slice).collect();

  // Null slot 2 in text holds invalid UTF-8 filler bytes; the decoder must skip
  // validating null slots while preserving every non-null UTF-8 slice.
  let text_cells: [&[u8]; 4] = [b"alpha", b"beta", &[0xFF, 0xFE], b"delta"];
  let bytea_cells: [&[u8]; 4] = [b"\x00\x01", b"", b"\xFF", b"bin"];

  let mut row_data = Vec::new();
  row_data.extend_from_slice(&encode_fixed_col(&int_refs, &[1]));
  row_data.extend_from_slice(&encode_fixed_col(&f32_refs, &[1]));
  row_data.extend_from_slice(&encode_fixed_col(&f64_refs, &[2]));
  row_data.extend_from_slice(&encode_decimal_col_bytes(&dec_refs, &[1]));
  row_data.extend_from_slice(&encode_var_col(&text_cells, &[2]));
  row_data.extend_from_slice(&encode_var_col(&bytea_cells, &[]));

  let field_li: Vec<FieldType> = vec![
    field_type(SqlType::Int8),
    field_type(SqlType::Float4),
    field_type(SqlType::Float8),
    numeric_field_type(10, 2),
    field_type(SqlType::Text),
    field_type(SqlType::Bytea),
  ];
  let mut batch = CoprBatch::default();
  decode_select(&mut batch, &wrap_chunk(vec![row_data]), &field_li)?;

  assert!(batch.is_columnar());
  assert!(batch.value_li.is_empty());
  assert_eq!(batch.row_cnt(), 4);
  assert_eq!(batch.col_i64_slice(0), Some([10, 0, -42, 99].as_slice()));
  assert!(batch.col_is_null(0, 1));
  assert!(!batch.col_is_null(0, 0));
  assert_eq!(batch.col_f32_slice(1), Some([1.5_f32, 0.0, -2.25, 3.0].as_slice()));
  assert_eq!(batch.col_f64_slice(2), Some([10.25_f64, -5.5, 0.0, 42.125].as_slice()));
  assert!(batch.col_is_null(2, 2));

  let dec_slice = batch.col_decimal_slice(3).ok_or("missing decimal column")?;
  assert_eq!(dec_slice[0].to_string(), "12.34");
  assert!(batch.col_is_null(3, 1));
  assert_eq!(dec_slice[2].to_string(), "-7.50");
  assert_eq!(dec_slice[3].to_string(), "100.00");

  assert_eq!(batch.col_value(4, 0), Some(CoprValue::Text("alpha".into())));
  assert_eq!(batch.col_value(4, 2), Some(CoprValue::Null));
  assert_eq!(batch.col_value(4, 3), Some(CoprValue::Text("delta".into())));
  assert_eq!(
    batch.col_value(5, 0),
    Some(CoprValue::Bytea(b"\x00\x01".as_slice().into()))
  );

  // Lazy row view still matches without mutating `value_li`.
  let row_zero = batch.row(0).ok_or("missing row 0")?;
  assert_eq!(row_zero.col_li[0], CoprValue::Int(10));
  assert!(batch.value_li.is_empty());
  batch.check_layout()?;
  Ok(())
}

fn encode_decimal_col_bytes(cell_li: &[&[u8]], null_pos: &[usize]) -> Vec<u8> {
  encode_fixed_col(cell_li, null_pos)
}

#[test]
fn columnar_append_reverse_truncate_and_drain_preserve_bitmaps() -> TestResult {
  let c1_raw: Vec<[u8; 8]> = (0_i64..5).map(i64::to_le_bytes).collect();
  let c1_refs: Vec<&[u8]> = c1_raw.iter().map(<[u8; 8]>::as_slice).collect();
  let c2_raw: Vec<[u8; 8]> = (10_i64..13).map(i64::to_le_bytes).collect();
  let c2_refs: Vec<&[u8]> = c2_raw.iter().map(<[u8; 8]>::as_slice).collect();

  // First chunk has nulls (at 1, 3), second chunk has no nulls (tests mixed bitmap append).
  let mut data1 = encode_fixed_col(&c1_refs, &[1, 3]);
  data1.extend_from_slice(&encode_var_col(&[b"a", b"b", b"c", b"d", b"e"], &[1]));
  let mut data2 = encode_fixed_col(&c2_refs, &[]);
  data2.extend_from_slice(&encode_var_col(&[b"f", b"g", b"h"], &[]));

  let fields = vec![field_type(SqlType::Int8), field_type(SqlType::Text)];
  let mut batch = CoprBatch::default();
  decode_select(&mut batch, &wrap_chunk(vec![data1, data2]), &fields)?;
  assert_eq!(batch.row_cnt(), 8);
  assert_eq!(batch.col_value(0, 1), Some(CoprValue::Null));
  assert_eq!(batch.col_value(0, 3), Some(CoprValue::Null));
  assert_eq!(batch.col_value(0, 5), Some(CoprValue::Int(10)));
  assert_eq!(batch.col_value(1, 7), Some(CoprValue::Text("h".into())));

  batch.reverse_row_li()?;
  assert_eq!(batch.col_value(0, 0), Some(CoprValue::Int(12)));
  assert_eq!(batch.col_value(0, 4), Some(CoprValue::Null));
  assert_eq!(batch.col_value(0, 6), Some(CoprValue::Null));
  assert_eq!(batch.col_value(1, 7), Some(CoprValue::Text("a".into())));

  batch.drain_prefix_row_li(2);
  assert_eq!(batch.row_cnt(), 6);
  assert_eq!(batch.col_value(0, 0), Some(CoprValue::Int(10)));

  batch.truncate_row_li(4);
  assert_eq!(batch.row_cnt(), 4);
  assert_eq!(batch.col_value(0, 2), Some(CoprValue::Null));
  assert_eq!(batch.col_value(1, 3), Some(CoprValue::Text("c".into())));
  batch.check_layout()?;
  Ok(())
}

#[test]
fn columnar_text_rejects_split_utf8_boundary_without_nulls() -> TestResult {
  // Valid UTF-8 bytes as a whole (`"é"` = [0xC3, 0xA9]), split across two cells.
  let cells: [&[u8]; 2] = [&[0xC3], &[0xA9]];
  let raw = encode_var_col(&cells, &[]);
  let mut batch = CoprBatch::default();
  let err = decode_select(&mut batch, &wrap_chunk(vec![raw]), &[field_type(SqlType::Text)])
    .expect_err("split UTF-8 codepoint across cells must be rejected");
  assert!(matches!(err, KvError::Coprocessor(_)));
  Ok(())
}

#[test]
fn columnar_retained_byte_avoids_32b_per_cell_inflation() -> TestResult {
  let row_cnt = 1024_usize;
  let int_raw: Vec<[u8; 8]> = (0..row_cnt as i64).map(i64::to_le_bytes).collect();
  let int_refs: Vec<&[u8]> = int_raw.iter().map(<[u8; 8]>::as_slice).collect();
  let payload = wrap_chunk(vec![encode_fixed_col(&int_refs, &[])]);
  let mut batch = CoprBatch::default();
  decode_select(&mut batch, &payload, &[field_type(SqlType::Int8)])?;
  let row_major_floor = row_cnt.saturating_mul(size_of::<CoprValue>());
  assert!(
    batch.retained_byte() < row_major_floor / 2,
    "columnar retained_byte {} must stay far below row-major floor {}",
    batch.retained_byte(),
    row_major_floor
  );
  Ok(())
}

#[test]
fn paging_ramp_enforces_byte_limit_and_geometric_growth() {
  let mut ramp = PagingRamp::new(64, 4096).with_byte_limit(2 * 1024 * 1024);
  // Narrow rows (128 B/row, 8 KiB total < 1 MiB): doubles to 128.
  assert_eq!(ramp.observe_page(64, 64 * 128), 128);
  // Mid-zone (1.5 MiB between 1 MiB and 2 MiB): holds steady.
  assert_eq!(ramp.observe_page(128, 3 * 1024 * 512), 128);
  // Oversized page (4 MiB >= 2 MiB): halves and clamps to byte-bounded row cap.
  let next = ramp.observe_page(128, 4 * 1024 * 1024);
  assert_eq!(next, 64);
  // Single huge row (8 MiB for 1 row): never drops below 1 row.
  assert_eq!(ramp.observe_page(1, 8 * 1024 * 1024), 1);
  // Disabled ramp stays disabled.
  let mut disabled = PagingRamp::new(0, 4096).with_byte_limit(1024 * 1024);
  assert_eq!(disabled.observe_page(10, 100), 0);
}

#[test]
fn work_mem_caps_prefetch_buffer_and_defaults_to_4mib() {
  assert_eq!(CoprOpt::DEFAULT_PREFETCH_BUFFER_BYTE, 4 * 1024 * 1024);
  let large = CoprOpt::new().with_work_mem(64 * 1024 * 1024);
  assert_eq!(large.prefetch_buffer_byte, 4 * 1024 * 1024);
  let small = CoprOpt::new().with_work_mem(4 * 1024 * 1024);
  assert_eq!(small.prefetch_buffer_byte, 1024 * 1024);
  assert_eq!(small.paging_byte_limit, 1024 * 1024);
  let tiny = CoprOpt::new().with_work_mem(256 * 1024);
  assert_eq!(tiny.prefetch_buffer_byte, 64 * 1024);
  let floor = CoprOpt::new().with_work_mem(2);
  assert_eq!(floor.prefetch_buffer_byte, 1);
  let unchanged = CoprOpt::new().with_work_mem(0);
  assert_eq!(unchanged.prefetch_buffer_byte, 4 * 1024 * 1024);
}

fn multi_range_paging_body(desc: bool) -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    // Three regions covering [r0, r1), [r1, r2), [r2, r3).
    // Logical ranges skip the middle region entirely: [r0_1, r0_9) and [r2_1, r2_9).
    let codec = test_codec()?;
    let route_li = vec![
      Route {
        region_id: 1,
        store_id: 1,
        start: codec.pack_key(b"r0"),
        end: codec.pack_key(b"r1"),
      },
      Route {
        region_id: 2,
        store_id: 1,
        start: codec.pack_key(b"r1"),
        end: codec.pack_key(b"r2"),
      },
      Route {
        region_id: 3,
        store_id: 1,
        start: codec.pack_key(b"r2"),
        end: codec.pack_key(b"r3"),
      },
    ];
    let rows: Vec<(Vec<u8>, i64)> = vec![
      (codec.pack_key(b"r0_1"), 1),
      (codec.pack_key(b"r0_2"), 2),
      (codec.pack_key(b"r0_3"), 3),
      (codec.pack_key(b"r1_5"), 99),
      (codec.pack_key(b"r2_1"), 4),
      (codec.pack_key(b"r2_2"), 5),
      (codec.pack_key(b"r2_3"), 6),
    ];
    let visited_region_li = Rc::new(RefCell::new(Vec::<u64>::new()));
    let visited_ref = Rc::clone(&visited_region_li);
    let rows_ref = Rc::new(rows);
    let handler: CoprHandler = Rc::new(move |req| {
      let rows = Rc::clone(&rows_ref);
      let visited = Rc::clone(&visited_ref);
      Box::pin(async move {
        let task = req.task_li.first().ok_or(KvError::Coprocessor("no task"))?;
        visited.borrow_mut().push(task.region_id);
        let mut matched: Vec<&(Vec<u8>, i64)> = rows
          .iter()
          .filter(|(k, _)| {
            k.as_slice() >= task.range.start.as_slice()
              && (task.range.end.is_empty() || k.as_slice() < task.range.end.as_slice())
          })
          .collect();
        if req.desc {
          matched.reverse();
        }
        let page_cap = if req.paging_size == 0 {
          matched.len()
        } else {
          req.paging_size as usize
        };
        let take_cnt = page_cap.min(matched.len());
        let has_more = matched.len() > take_cnt;
        let mut batch = CoprBatch::with_col_cnt(1);
        for &(k, v) in matched.iter().take(take_cnt) {
          batch.push_row(k, [CoprValue::Int(*v)])?;
        }
        if has_more {
          if req.desc {
            let split_start = matched[take_cnt - 1].0.clone();
            batch.next_range = Some(coprocessor::KeyRange {
              start: split_start,
              end: task.range.end.clone(),
            });
          } else {
            let split_end = matched[take_cnt].0.clone();
            batch.next_range = Some(coprocessor::KeyRange {
              start: task.range.start.clone(),
              end: split_end,
            });
          }
        }
        Ok(batch)
      })
    });
    let backend = TestBackend::new(codec, route_li, handler);
    let copr = CoprClient::new(backend);
    let plan = if desc {
      DagPlan::table_scan(TABLE_ID, Vec::new()).with_desc()
    } else {
      DagPlan::table_scan(TABLE_ID, Vec::new())
    };
    let opt = CoprOpt {
      paging_size: 2,
      ..CoprOpt::new().with_work_mem(4 * 1024 * 1024)
    };
    let logical_li = vec![
      (b"r0_1".to_vec(), b"r0_9".to_vec()),
      (b"r2_1".to_vec(), b"r2_9".to_vec()),
    ];
    let run_req = CoprRun {
      plan: &plan,
      begin: b"r0_1",
      end: b"r2_9",
      ..make_run(&plan, opt)
    };
    let mut stream = copr.open_stream_ranges(run_req, &logical_li);
    let mut got = Vec::new();
    while let Some(page) = stream
      .next_page(TimeoutBudget::empty(), Instant::now())
      .await?
    {
      for row in page.row_li_iter() {
        if let Some(v) = row.col_li[0].as_i64() {
          got.push(v);
        }
      }
    }
    let expected = if desc {
      vec![6, 5, 4, 3, 2, 1]
    } else {
      vec![1, 2, 3, 4, 5, 6]
    };
    assert_eq!(got, expected);
    // Middle gap region (id=2) must never be dispatched.
    assert!(
      !visited_region_li.borrow().contains(&2),
      "gap region 2 must be skipped: {:?}",
      visited_region_li.borrow()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn multi_range_key_ranges_split_pages_forward_and_reverse() -> TestResult {
  multi_range_paging_body(false)?;
  multi_range_paging_body(true)
}

#[test]
fn prefetch_throttles_concurrency_to_one_under_memory_pressure() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let codec = test_codec()?;
    let route_li = vec![
      Route {
        region_id: 1,
        store_id: 1,
        start: codec.pack_key(b"r0"),
        end: codec.pack_key(b"r1"),
      },
      Route {
        region_id: 2,
        store_id: 1,
        start: codec.pack_key(b"r1"),
        end: codec.pack_key(b"r2"),
      },
      Route {
        region_id: 3,
        store_id: 1,
        start: codec.pack_key(b"r2"),
        end: codec.pack_key(b"r3"),
      },
      Route {
        region_id: 4,
        store_id: 1,
        start: codec.pack_key(b"r3"),
        end: codec.pack_key(b"r4"),
      },
    ];
    let handler: CoprHandler = Rc::new(move |req| {
      Box::pin(async move {
        let task = req.task_li.first().ok_or(KvError::Coprocessor("no task"))?;
        let mut batch = CoprBatch::with_col_cnt(1);
        batch.push_row(&task.range.start, [CoprValue::Int(1)])?;
        Ok(batch)
      })
    });
    let backend = TestBackend::new(codec, route_li, handler);
    let copr = CoprClient::new(backend);
    let plan = DagPlan::table_scan(TABLE_ID, Vec::new());
    let opt = CoprOpt {
      paging_size: 1,
      prefetch_region_cnt: 4,
      // Tiny buffer forces buffered_byte >= max_inflight_byte / 2 on first page.
      prefetch_buffer_byte: 16,
      ..CoprOpt::new()
    };
    let mut stream = copr.open_stream(make_run(&plan, opt));
    assert_eq!(stream.effective_max_inflight(), 4);
    let first = stream
      .next_page(TimeoutBudget::empty(), Instant::now())
      .await?
      .ok_or("missing first page")?;
    assert_eq!(first.row_cnt(), 1);
    assert!(stream.buffered_byte() >= 8);
    assert_eq!(stream.effective_max_inflight(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
