//! TiPB wire fidelity: DAG flattening, literal endianness, typed signatures
//! and chunk response decoding.

use std::{borrow::Cow, error};

use anydb_base::{SqlDecimal, SqlType};
use anydb_copr::{column_ref, compile_expr_ir, int_literal};
use anydb_expr::{BinaryOp, ColumnHint, EvalPolicy, ExprId, ExprIr, ExprNode, FuncId, SchemaHint};
use anydb_kv::{
  CoprBatch, CoprValue, DagPlan, ExecNode, KvError, KvResult, PagingRamp, decode_select,
  field_type, storage_field_type,
};
use anydb_kv_proto::tipb::{
  self, ColumnInfo, EncodeType, ExprType, FieldType, RowMeta, ScalarFuncSig,
};
use anydb_tuple::{
  Error as TupleError, KeyDatum, VectorFloat32, VectorFloat32Ref, encode_decimal, encode_i64,
  encode_value, encode_value_f64,
};
use prost::Message;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Builds one test-local vector literal expression.
fn vector_expr(value_li: &[f32]) -> KvResult<tipb::Expr> {
  let vector = VectorFloat32::from_f32(value_li).map_err(|error| match error {
    TupleError::VectorNotFinite(_) => KvError::Coprocessor("vector element is not finite"),
    _ => KvError::Coprocessor("vector dimension is too large"),
  })?;
  let mut val = Vec::with_capacity(vector.encoded_len());
  vector.encode(&mut val);
  Ok(tipb::Expr {
    tp: ExprType::TiDbvectorFloat32 as i32,
    val,
    child_li: Vec::new(),
    sig: 0,
    field_type: Some(field_type(SqlType::Vector)),
    rpn_arg_len: 0,
    has_distinct: false,
    order_by_li: Vec::new(),
    agg_func_mode: 0,
  })
}

/// Builds one test-local AVG aggregate expression.
fn avg_expr(child: tipb::Expr) -> tipb::Expr {
  tipb::Expr {
    tp: ExprType::Avg as i32,
    val: Vec::new(),
    child_li: vec![child],
    sig: 0,
    field_type: Some(storage_field_type(SqlType::Numeric)),
    rpn_arg_len: 0,
    has_distinct: false,
    order_by_li: Vec::new(),
    agg_func_mode: 0,
  }
}

/// Local owned row view used by the wire decoding assertions in this file.
struct WireCoprRow {
  handle: Vec<u8>,
  col_li: Vec<CoprValue>,
}

/// Decodes one response into owned rows for the assertions below.
fn decode_row_li(data: &[u8], field_li: &[FieldType]) -> KvResult<Vec<WireCoprRow>> {
  let mut batch = CoprBatch::with_col_cnt(field_li.len());
  decode_select(&mut batch, data, field_li)?;
  Ok(
    batch
      .row_li_iter()
      .map(|row| WireCoprRow {
        handle: row.handle.to_vec(),
        col_li: row.col_li.to_vec(),
      })
      .collect(),
  )
}
fn column(column_id: i64, tp: i32) -> ColumnInfo {
  ColumnInfo {
    column_id,
    tp,
    collation: -309,
    column_len: -1,
    decimal: -1,
    flag: 0,
    elem_li: Vec::new(),
    default_val: Vec::new(),
    pk_handle: false,
    array: false,
  }
}

/// Builds one 40-byte TiKV chunk `Decimal` struct from its word list.
fn chunk_decimal(int_cnt: u8, frac_cnt: u8, negative: u8, word_li: &[u32]) -> [u8; 40] {
  let mut raw = [0_u8; 40];
  raw[0] = int_cnt;
  raw[1] = frac_cnt;
  raw[3] = negative;
  for (index, word) in word_li.iter().enumerate() {
    let start = 4 + index * 4;
    raw[start..start + 4].copy_from_slice(&word.to_le_bytes());
  }
  raw
}

#[test]
fn dag_request_flatten_executor_and_populate_offset() -> TestResult {
  let selection_li = [
    ExprNode::Column(0),
    ExprNode::Int8(2),
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let selection_hint = [ColumnHint::new(SqlType::Int8)];
  let selection_ir = ExprIr::from_node_li(&selection_li);
  let selection = compile_expr_ir(
    &selection_ir,
    ExprId(2),
    &SchemaHint::new(&selection_hint, &[]),
    EvalPolicy::PG,
  )?;
  let plan = DagPlan::table_scan(1024, vec![column(1, 8), column(2, 253)])
    .with_selection(vec![selection])
    .with_projection(vec![column_ref(0, SqlType::Int8)]);
  let req = plan.to_dag_request();
  assert!(req.root_executor.is_none(), "root_executor is TiFlash only");
  assert_eq!(req.executor_li.len(), 3);
  assert_eq!(req.executor_li[0].tp, tipb::ExecType::TypeTableScan as i32);
  assert_eq!(req.executor_li[1].tp, tipb::ExecType::TypeSelection as i32);
  assert_eq!(req.executor_li[2].tp, tipb::ExecType::TypeProjection as i32);
  assert_eq!(req.output_offset_li, vec![0]);
  assert_eq!(req.encode_type, EncodeType::TypeChunk as i32);
  assert_eq!(req.flag & (1 << 5), 1 << 5);
  assert_eq!(req.flag & (1 << 1), 1 << 1);
  assert_eq!(req.flag & (1 << 8), 1 << 8);
  assert_eq!(plan.out_col_cnt(), 1);
  assert_eq!(plan.out_field_li().len(), 1);
  Ok(())
}

#[test]
fn index_scan_encodes_primary_column_alignment() -> TestResult {
  let plan = DagPlan::index_scan(1024, 7, vec![column(3, 253)], true, vec![1, 2]);
  let req = plan.to_dag_request();
  let Some(scan) = req.executor_li[0].idx_scan.as_ref() else {
    return Err("index scan missing".into());
  };
  assert_eq!(scan.table_id, 1024);
  assert_eq!(scan.index_id, 7);
  assert!(scan.unique);
  assert_eq!(scan.primary_column_id_li, vec![1, 2]);
  Ok(())
}

#[test]
fn literal_use_tikv_big_endian_encoding() -> TestResult {
  assert_eq!(int_literal(7).val, encode_i64(7).to_vec());
  assert_eq!(column_ref(3, SqlType::Int8).val, encode_i64(3).to_vec());
  let uint_ir = ExprIr::from_node_li(&[ExprNode::Uint8(9)]);
  let uint = compile_expr_ir(
    &uint_ir,
    ExprId(0),
    &SchemaHint::empty(),
    EvalPolicy::PG,
  )?;
  assert_eq!(uint.val, 9u64.to_be_bytes().to_vec());
  let float_ir = ExprIr::from_node_li(&[ExprNode::Float8(-1.5)]);
  let float = compile_expr_ir(
    &float_ir,
    ExprId(0),
    &SchemaHint::empty(),
    EvalPolicy::PG,
  )?;
  assert_eq!(
    float.val,
    encode_value_f64(-1.5).to_be_bytes().to_vec()
  );
  let vector = vector_expr(&[1.0, -2.0])?;
  assert_eq!(vector.tp, ExprType::TiDbvectorFloat32 as i32);
  assert_eq!(vector.val.len(), 4 + 2 * 4);
  assert_eq!(&vector.val[..4], &2u32.to_le_bytes());
  let Some(field) = vector.field_type else {
    return Err("missing vector field type".into());
  };
  assert_eq!(field.tp, 225);
  assert!(!field.array);
  Ok(())
}

#[test]
fn field_type_maps_vector_unsigned_and_collation() {
  let vector = field_type(SqlType::Vector);
  assert_eq!(vector.tp, 225);
  assert!(!vector.array);
  let unsigned = field_type(SqlType::Uint8);
  assert_eq!(unsigned.tp, 8);
  assert_eq!(unsigned.flag & 32, 32);
  let text = field_type(SqlType::Text);
  assert_eq!(text.collate, -309);
  assert_eq!(text.flen, -1);
  assert_eq!(text.decimal, -1);
  let blob = field_type(SqlType::Bytea);
  assert_eq!(blob.collate, 63);
  assert_eq!(blob.flen, -1);
  assert_eq!(blob.decimal, -1);
  let numeric = field_type(SqlType::Numeric);
  assert_eq!(numeric.flen, -1);
  assert_eq!(numeric.decimal, -1);
}

#[test]
fn compile_node_dispatch_typed_signature() -> TestResult {
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Float8(1.5),
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let ir = ExprIr::from_node_li(&node_li);
  let float_hint = [ColumnHint::new(SqlType::Float8)];
  let schema = SchemaHint::new(&float_hint, &[]);
  let expr = compile_expr_ir(&ir, ExprId(2), &schema, EvalPolicy::PG)?;
  assert_eq!(expr.tp, ExprType::ScalarFunc as i32);
  assert_eq!(expr.sig, ScalarFuncSig::PlusReal as i32);
  assert_eq!(expr.field_type.as_ref().map(|field| field.tp), Some(5));

  let text_node_li = [
    ExprNode::Column(0),
    ExprNode::Text("x"),
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let text_ir = ExprIr::from_node_li(&text_node_li);
  let text_hint = [ColumnHint::new(SqlType::Text)];
  let text_schema = SchemaHint::new(&text_hint, &[]);
  let text_expr = compile_expr_ir(&text_ir, ExprId(2), &text_schema, EvalPolicy::PG)?;
  assert_eq!(text_expr.sig, ScalarFuncSig::Eqstring as i32);
  Ok(())
}

#[test]
fn decode_select_read_chunk_column() -> TestResult {
  let mut row_data = Vec::new();
  // Column 0: two rows, one null, fixed eight-byte values.
  row_data.extend_from_slice(&2u32.to_le_bytes());
  row_data.extend_from_slice(&1u32.to_le_bytes());
  row_data.push(0b0000_0001);
  row_data.extend_from_slice(&10i64.to_le_bytes());
  row_data.extend_from_slice(&0i64.to_le_bytes());
  // Column 1: two non-null variable-width values "a" and "bb".
  row_data.extend_from_slice(&2u32.to_le_bytes());
  row_data.extend_from_slice(&0u32.to_le_bytes());
  for offset in [0i64, 1, 3] {
    row_data.extend_from_slice(&offset.to_le_bytes());
  }
  row_data.extend_from_slice(b"abb");
  let resp = tipb::SelectResponse {
    chunk_li: vec![tipb::Chunk {
      row_data,
      row_meta_li: vec![
        RowMeta {
          handle: 1,
          length: 0,
        },
        RowMeta {
          handle: 2,
          length: 0,
        },
      ],
    }],
    encode_type: EncodeType::TypeChunk as i32,
    ..Default::default()
  };
  let row_li = decode_row_li(
    &resp.encode_to_vec(),
    &[field_type(SqlType::Int8), field_type(SqlType::Text)],
  )?;
  assert_eq!(row_li.len(), 2);
  assert_eq!(
    row_li[0].col_li,
    vec![CoprValue::Int(10), CoprValue::Text("a".into())]
  );
  assert_eq!(
    row_li[1].col_li,
    vec![CoprValue::Null, CoprValue::Text("bb".into())]
  );
  Ok(())
}

#[test]
fn paging_ramp_doubles_up_to_the_cap() {
  let mut ramp = PagingRamp::new(64, 256);
  assert_eq!(ramp.size(), 64);
  assert_eq!(ramp.grow(), 128);
  assert_eq!(ramp.grow(), 256);
  assert_eq!(ramp.grow(), 256);
  let mut disabled = PagingRamp::new(0, 256);
  assert_eq!(disabled.grow(), 0);
}

#[test]
fn field_type_descriptor_round_trips_from_column_info() {
  let info = ColumnInfo {
    column_id: 1,
    tp: 225,
    collation: -309,
    column_len: -1,
    decimal: -1,
    flag: 32,
    elem_li: Vec::new(),
    default_val: Vec::new(),
    pk_handle: false,
    array: false,
  };
  let field: FieldType = anydb_kv::field_type_of_column(&info);
  assert_eq!(field.tp, 225);
  assert_eq!(field.flag, 32);
  assert_eq!(field.collate, -309);
  assert_eq!(field.flen, -1);
  assert_eq!(field.decimal, -1);
}

#[test]
fn decode_chunk_without_row_meta_uses_column_header() -> TestResult {
  let mut row_data = Vec::new();
  // Int64 column: two rows.
  row_data.extend_from_slice(&2u32.to_le_bytes());
  row_data.extend_from_slice(&0u32.to_le_bytes());
  row_data.extend_from_slice(&7i64.to_le_bytes());
  row_data.extend_from_slice(&9i64.to_le_bytes());
  // Double column: two rows.
  row_data.extend_from_slice(&2u32.to_le_bytes());
  row_data.extend_from_slice(&0u32.to_le_bytes());
  row_data.extend_from_slice(&1.5_f64.to_le_bytes());
  row_data.extend_from_slice(&(-2.25_f64).to_le_bytes());
  let resp = tipb::SelectResponse {
    chunk_li: vec![tipb::Chunk {
      row_data,
      row_meta_li: Vec::new(),
    }],
    encode_type: EncodeType::TypeChunk as i32,
    ..Default::default()
  };
  let row_li = decode_row_li(
    &resp.encode_to_vec(),
    &[field_type(SqlType::Int8), field_type(SqlType::Float8)],
  )?;
  assert_eq!(row_li.len(), 2);
  assert_eq!(
    row_li[0].col_li,
    vec![CoprValue::Int(7), CoprValue::Float(1.5)]
  );
  assert_eq!(
    row_li[1].col_li,
    vec![CoprValue::Int(9), CoprValue::Float(-2.25)]
  );
  assert!(row_li[0].handle.is_empty());
  Ok(())
}

#[test]
fn decode_chunk_keeps_blob_and_unsigned_lossless() -> TestResult {
  let mut row_data = Vec::new();
  // Unsigned Int64 column: two rows, including the full 64-bit range.
  row_data.extend_from_slice(&2u32.to_le_bytes());
  row_data.extend_from_slice(&0u32.to_le_bytes());
  row_data.extend_from_slice(&u64::MAX.to_le_bytes());
  row_data.extend_from_slice(&42u64.to_le_bytes());
  // Blob column: two variable-length cells with non-UTF-8 bytes.
  row_data.extend_from_slice(&2u32.to_le_bytes());
  row_data.extend_from_slice(&0u32.to_le_bytes());
  row_data.extend_from_slice(&0i64.to_le_bytes());
  row_data.extend_from_slice(&3i64.to_le_bytes());
  row_data.extend_from_slice(&5i64.to_le_bytes());
  row_data.extend_from_slice(&[0_u8, 0xFF, 0x01, b'a', b'b']);
  let resp = tipb::SelectResponse {
    chunk_li: vec![tipb::Chunk {
      row_data,
      row_meta_li: Vec::new(),
    }],
    encode_type: EncodeType::TypeChunk as i32,
    ..Default::default()
  };
  let row_li = decode_row_li(
    &resp.encode_to_vec(),
    &[field_type(SqlType::Uint8), field_type(SqlType::Bytea)],
  )?;
  assert_eq!(row_li.len(), 2);
  assert_eq!(
    row_li[0].col_li,
    vec![
      CoprValue::Uint(u64::MAX),
      CoprValue::Bytea(vec![0, 0xFF, 0x01].into()),
    ]
  );
  assert_eq!(
    row_li[1].col_li,
    vec![CoprValue::Uint(42), CoprValue::Bytea(b"ab".to_vec().into())]
  );
  Ok(())
}

#[test]
fn decode_default_row_inside_chunk_data() -> TestResult {
  let mut row_data = Vec::new();
  encode_value(&KeyDatum::Int(5), &mut row_data)?;
  encode_value(&KeyDatum::Bytea(Cow::Borrowed(b"x")), &mut row_data)?;
  let resp = tipb::SelectResponse {
    chunk_li: vec![tipb::Chunk {
      row_data,
      row_meta_li: Vec::new(),
    }],
    encode_type: EncodeType::TypeDefault as i32,
    ..Default::default()
  };
  let row_li = decode_row_li(
    &resp.encode_to_vec(),
    &[field_type(SqlType::Int8), field_type(SqlType::Text)],
  )?;
  assert_eq!(row_li.len(), 1);
  assert_eq!(
    row_li[0].col_li,
    vec![CoprValue::Int(5), CoprValue::Text("x".into())]
  );
  Ok(())
}

#[test]
fn decode_default_decodes_vector_datum() -> TestResult {
  let mut raw = Vec::new();
  raw.extend_from_slice(&2_u32.to_le_bytes());
  raw.extend_from_slice(&1.0_f32.to_le_bytes());
  raw.extend_from_slice(&(-2.0_f32).to_le_bytes());
  let vector = VectorFloat32Ref::from_f32(&[3.0, 4.0])?;
  let mut row_data = Vec::new();
  encode_value(&KeyDatum::Bytea(Cow::Owned(raw)), &mut row_data)?;
  encode_value(&KeyDatum::Vector(vector), &mut row_data)?;
  let resp = tipb::SelectResponse {
    chunk_li: vec![tipb::Chunk {
      row_data,
      row_meta_li: Vec::new(),
    }],
    encode_type: EncodeType::TypeDefault as i32,
    ..Default::default()
  };
  let row_li = decode_row_li(&resp.encode_to_vec(), &[field_type(SqlType::Vector)])?;
  assert_eq!(row_li.len(), 2);
  assert_eq!(row_li[0].col_li, vec![CoprValue::Vector(vec![1.0, -2.0])]);
  assert_eq!(row_li[1].col_li, vec![CoprValue::Vector(vec![3.0, 4.0])]);
  Ok(())
}

#[test]
fn avg_and_group_by_expand_output_offset() -> TestResult {
  let plan = DagPlan::table_scan(1024, vec![column(1, 8), column(2, 253)]).with_aggregation(
    vec![column_ref(1, SqlType::Text)],
    vec![avg_expr(column_ref(0, SqlType::Int8))],
    true,
  );
  let req = plan.to_dag_request();
  assert_eq!(plan.out_col_cnt(), 3, "AVG expands to count and sum");
  assert_eq!(req.output_offset_li, vec![0, 1, 2]);
  let field_li = plan.out_field_li();
  assert_eq!(field_li.len(), 3);
  // Aggregate outputs come first: unsigned count, then the sum.
  assert_eq!(field_li[0].tp, 8);
  assert_eq!(field_li[0].flag & 32, 32);
  assert_eq!(field_li[1].tp, storage_field_type(SqlType::Numeric).tp);
  // The trailing group-by column must never be truncated.
  assert_eq!(field_li[2].tp, 253);
  Ok(())
}

#[test]
fn like_encodes_the_integer_escape_child() -> TestResult {
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Text("a%"),
    ExprNode::Binary {
      op: BinaryOp::Like,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let ir = ExprIr::from_node_li(&node_li);
  let text_hint = [ColumnHint::new(SqlType::Text)];
  let schema = SchemaHint::new(&text_hint, &[]);
  let expr = compile_expr_ir(&ir, ExprId(2), &schema, EvalPolicy::PG)?;
  assert_eq!(expr.sig, ScalarFuncSig::LikeSig as i32);
  assert_eq!(expr.child_li.len(), 3);
  let escape = &expr.child_li[2];
  assert_eq!(escape.tp, ExprType::Int64 as i32);
  assert_eq!(escape.val, encode_i64(i64::from(b'\\')).to_vec());
  Ok(())
}

#[test]
fn decode_chunk_decodes_temporal_and_duration_cell() -> TestResult {
  // 2024-02-29 is Unix day 19782, the leap-day edge of the calendar.
  let day = 19_782_i64;
  let date_bit = (2024_u64 << 50) | (2 << 46) | (29 << 41);
  let stamp_bit = date_bit | (12 << 36) | (34 << 30) | (56 << 24) | (789_012 << 4);
  let micro = day * 86_400_000_000 + (12 * 3_600 + 34 * 60 + 56) * 1_000_000 + 789_012;
  let nano_sec = 1_500_000_000_i64;
  let cell_li = [
    date_bit.to_le_bytes(),
    stamp_bit.to_le_bytes(),
    nano_sec.to_le_bytes(),
    nano_sec.to_le_bytes(),
  ];
  let mut row_data = Vec::new();
  for cell in cell_li {
    row_data.extend_from_slice(&1u32.to_le_bytes());
    row_data.extend_from_slice(&0u32.to_le_bytes());
    row_data.extend_from_slice(&cell);
  }
  let resp = tipb::SelectResponse {
    chunk_li: vec![tipb::Chunk {
      row_data,
      row_meta_li: Vec::new(),
    }],
    encode_type: EncodeType::TypeChunk as i32,
    ..Default::default()
  };
  let row_li = decode_row_li(
    &resp.encode_to_vec(),
    &[
      field_type(SqlType::Date),
      field_type(SqlType::Timestamp),
      field_type(SqlType::Time),
      field_type(SqlType::Interval),
    ],
  )?;
  assert_eq!(row_li.len(), 1);
  assert_eq!(
    row_li[0].col_li,
    vec![
      CoprValue::Int(day),
      CoprValue::Int(micro),
      CoprValue::Int(nano_sec / 1_000),
      CoprValue::Int(nano_sec / 1_000),
    ]
  );
  Ok(())
}

#[test]
fn decode_chunk_decodes_forty_byte_decimal() -> TestResult {
  let raw = chunk_decimal(1, 1, 0, &[1, 500_000_000]);
  let mut row_data = Vec::new();
  row_data.extend_from_slice(&1u32.to_le_bytes());
  row_data.extend_from_slice(&0u32.to_le_bytes());
  row_data.extend_from_slice(&raw);
  let resp = tipb::SelectResponse {
    chunk_li: vec![tipb::Chunk {
      row_data,
      row_meta_li: Vec::new(),
    }],
    encode_type: EncodeType::TypeChunk as i32,
    ..Default::default()
  };
  let row_li = decode_row_li(&resp.encode_to_vec(), &[field_type(SqlType::Numeric)])?;
  assert_eq!(row_li.len(), 1);
  assert_eq!(
    row_li[0].col_li,
    vec![CoprValue::Decimal(
      "1.5".parse::<SqlDecimal>().expect("decimal literal")
    )]
  );
  Ok(())
}

#[test]
fn decode_default_decodes_temporal_duration_and_decimal() -> TestResult {
  // Row v2 packs `Time` as `year/month/day` high bits over `h:m:s` and micros.
  let day = 19_782_i64;
  let ymd = ((2024_u64 * 13 + 2) << 5) | 29;
  let hms = (12_u64 << 12) | (34 << 6) | 56;
  let date_packed = ymd << 41;
  let stamp_packed = date_packed | (hms << 24) | 789_012;
  let micro = day * 86_400_000_000 + (12 * 3_600 + 34 * 60 + 56) * 1_000_000 + 789_012;
  let nano_sec = 1_500_000_000_i64;
  let mut decimal_raw = Vec::new();
  encode_decimal(b"1.5", &mut decimal_raw)?;
  let mut row_data = Vec::new();
  encode_value(&KeyDatum::Uint(date_packed), &mut row_data)?;
  encode_value(&KeyDatum::Uint(stamp_packed), &mut row_data)?;
  encode_value(&KeyDatum::Duration(nano_sec), &mut row_data)?;
  encode_value(&KeyDatum::Duration(nano_sec), &mut row_data)?;
  encode_value(&KeyDatum::Decimal(&decimal_raw), &mut row_data)?;
  let resp = tipb::SelectResponse {
    chunk_li: vec![tipb::Chunk {
      row_data,
      row_meta_li: Vec::new(),
    }],
    encode_type: EncodeType::TypeDefault as i32,
    ..Default::default()
  };
  let row_li = decode_row_li(
    &resp.encode_to_vec(),
    &[
      field_type(SqlType::Date),
      field_type(SqlType::Timestamp),
      field_type(SqlType::Time),
      field_type(SqlType::Interval),
      field_type(SqlType::Numeric),
    ],
  )?;
  assert_eq!(row_li.len(), 1);
  assert_eq!(
    row_li[0].col_li,
    vec![
      CoprValue::Int(day),
      CoprValue::Int(micro),
      CoprValue::Int(nano_sec / 1_000),
      CoprValue::Int(nano_sec / 1_000),
      CoprValue::Decimal("1.5".parse::<SqlDecimal>().expect("decimal literal")),
    ]
  );
  Ok(())
}

#[test]
fn temporal_field_type_and_unsigned_flag() {
  assert_eq!(field_type(SqlType::Date).tp, 10);
  assert_eq!(field_type(SqlType::Time).tp, 11);
  assert_eq!(field_type(SqlType::Interval).tp, 11);
  assert_eq!(field_type(SqlType::Timestamp).tp, 7);
  assert_eq!(field_type(SqlType::TimestampTz).tp, 7);
  assert_eq!(field_type(SqlType::Uint4).flag & 32, 32);
}

#[test]
fn vector_literal_reject_non_finite_element() {
  assert!(vector_expr(&[f32::NAN]).is_err());
  assert!(vector_expr(&[f32::INFINITY]).is_err());
  assert!(vector_expr(&[1.0, f32::NEG_INFINITY]).is_err());
  assert!(vector_expr(&[1.0, 2.0]).is_ok());
}

#[test]
fn json_field_type_uses_the_json_tag() {
  for kind in [SqlType::Json, SqlType::Jsonb] {
    assert_eq!(field_type(kind).tp, 245);
  }
}

#[test]
fn descending_index_scan_plan_is_detected_and_encoded() -> TestResult {
  let mut plan = DagPlan::index_scan(1024, 7, vec![column(3, 253)], false, Vec::new());
  let ExecNode::IndexScan { desc, .. } = &mut plan.root else {
    return Err("index scan missing".into());
  };
  *desc = true;
  assert!(plan.root.is_desc_index_scan());
  let plan = plan.with_projection(vec![column_ref(0, SqlType::Text)]);
  assert!(plan.root.is_desc_index_scan());
  let req = plan.to_dag_request();
  let Some(scan) = req.executor_li[0].idx_scan.as_ref() else {
    return Err("encoded index scan missing".into());
  };
  assert!(scan.desc);
  Ok(())
}

#[test]
fn descending_table_scan_plan_encodes_desc_and_primary_columns() -> TestResult {
  let mut plan = DagPlan::table_scan(1024, vec![column(1, 8)]).with_desc();
  let ExecNode::TableScan {
    primary_col_id_li, ..
  } = &mut plan.root
  else {
    return Err("table scan missing".into());
  };
  *primary_col_id_li = vec![1, 2];
  assert!(plan.root.is_desc_index_scan());
  let req = plan.to_dag_request();
  let Some(scan) = req.executor_li[0].tbl_scan.as_ref() else {
    return Err("encoded table scan missing".into());
  };
  assert!(scan.desc);
  assert_eq!(scan.primary_column_id_li, vec![1, 2]);
  Ok(())
}

#[test]
fn rounding_function_lowers_to_real_signature() -> TestResult {
  let hint = [ColumnHint::new(SqlType::Float8)];
  let case_li = [
    (FuncId::Ceil, ScalarFuncSig::CeilReal),
    (FuncId::Ceiling, ScalarFuncSig::CeilReal),
    (FuncId::Floor, ScalarFuncSig::FloorReal),
    (FuncId::Round, ScalarFuncSig::RoundReal),
  ];
  for (func, sig) in case_li {
    let node_li = [
      ExprNode::Column(0),
      ExprNode::FuncCall {
        id: func,
        arg_li: 0..1,
      },
    ];
    let ir = ExprIr::new(&node_li, &[ExprId(0)]);
    let expr = compile_expr_ir(&ir, ExprId(1), &SchemaHint::new(&hint, &[]), EvalPolicy::PG)?;
    assert_eq!(expr.sig, sig as i32);
    let child = expr.child_li.first().ok_or("missing rounding child")?;
    // The argument must reach TiKV as a real value, never as an integer.
    assert_eq!(
      child.field_type.as_ref().map(|field| field.tp),
      Some(anydb_kv::field_type(SqlType::Float8).tp)
    );
  }
  Ok(())
}

#[test]
fn like_function_lowers_to_text_signature() -> TestResult {
  let hint = [ColumnHint::new(SqlType::Text)];
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Text("7%"),
    ExprNode::FuncCall {
      id: FuncId::Like,
      arg_li: 0..2,
    },
  ];
  let ir = ExprIr::new(&node_li, &[ExprId(0), ExprId(1)]);
  let expr = compile_expr_ir(&ir, ExprId(2), &SchemaHint::new(&hint, &[]), EvalPolicy::PG)?;
  assert_eq!(expr.sig, ScalarFuncSig::LikeSig as i32);
  let target = expr.child_li.first().ok_or("missing LIKE target")?;
  assert_eq!(
    target.field_type.as_ref().map(|field| field.tp),
    Some(anydb_kv::field_type(SqlType::Text).tp)
  );
  let escape = expr.child_li.get(2).ok_or("missing LIKE escape")?;
  assert_eq!(escape.tp, ExprType::Int64 as i32);
  Ok(())
}

#[test]
fn stored_temporal_columns_use_the_integer_wire_type() {
  for kind in [
    SqlType::Date,
    SqlType::Time,
    SqlType::Timestamp,
    SqlType::TimestampTz,
  ] {
    assert_eq!(
      storage_field_type(kind).tp,
      anydb_kv::field_type(SqlType::Int8).tp,
      "{kind:?} must be read as the stored integer"
    );
  }
  assert_eq!(
    storage_field_type(SqlType::Text).tp,
    anydb_kv::field_type(SqlType::Text).tp
  );
}
