//! Typed columnar `DataChunk` storage, cursors and row interop.

use std::{error, mem::size_of};

use anydb_base::{OwnedDatum, SqlType};
use anydb_exec::{DataChunk, copr_chunk_slice};
use anydb_kv::{CoprBatch, CoprValue};
use uuid::Uuid;

type TestResult = Result<(), Box<dyn error::Error>>;

fn chunk() -> Result<DataChunk, Box<dyn error::Error>> {
  DataChunk::from_column(
    vec![SqlType::Int8, SqlType::Text],
    vec![
      vec![
        OwnedDatum::Int8(1),
        OwnedDatum::Int8(2),
        OwnedDatum::Int8(3),
      ],
      vec![
        OwnedDatum::Text("a".into()),
        OwnedDatum::Text("b".into()),
        OwnedDatum::Text("c".into()),
      ],
    ],
  )
  .map_err(Into::into)
}

#[test]
fn columnar_storage_round_trip() -> TestResult {
  let chunk = chunk()?;
  assert_eq!(chunk.row_len(), 3);
  assert_eq!(chunk.col_len(), 2);
  assert_eq!(chunk.owned(1, 1), Some(OwnedDatum::Text("b".into())));
  assert_eq!(
    chunk.row_iter().collect::<Vec<_>>(),
    vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Text("a".into())],
      vec![OwnedDatum::Int8(2), OwnedDatum::Text("b".into())],
      vec![OwnedDatum::Int8(3), OwnedDatum::Text("c".into())],
    ]
  );
  Ok(())
}

#[test]
fn split_front_preserves_both_half() -> TestResult {
  let mut chunk = chunk()?;
  let head = chunk.split_off_front(2)?.ok_or("head is missing")?;
  assert_eq!(head.row_len(), 2);
  assert_eq!(head.owned(0, 0), Some(OwnedDatum::Int8(1)));
  assert_eq!(head.owned(1, 0), Some(OwnedDatum::Int8(2)));
  assert_eq!(chunk.row_len(), 1);
  assert_eq!(chunk.owned(0, 0), Some(OwnedDatum::Int8(3)));
  // The full split hands the whole batch to the head without losing the cursor.
  let mut rest = chunk.clone();
  let head = rest.split_off_front(1)?.ok_or("full head is missing")?;
  assert_eq!(head.row_len(), 1);
  assert!(rest.is_empty());
  Ok(())
}

#[test]
fn push_retain_and_truncate_keep_alignment() -> TestResult {
  let mut chunk = DataChunk::new(vec![SqlType::Int8, SqlType::Bool]);
  chunk.push_row(vec![OwnedDatum::Int8(1), OwnedDatum::Bool(true)])?;
  chunk.push_row(vec![OwnedDatum::Int8(2), OwnedDatum::Bool(false)])?;
  chunk.push_row(vec![OwnedDatum::Int8(3), OwnedDatum::Bool(true)])?;
  assert_eq!(chunk.row_len(), 3);
  chunk.truncate(2);
  assert_eq!(chunk.row_len(), 2);
  assert_eq!(
    (0..chunk.row_len())
      .map(|row| chunk.owned(row, 1).unwrap_or(OwnedDatum::Null))
      .collect::<Vec<_>>(),
    vec![OwnedDatum::Bool(true), OwnedDatum::Bool(false)]
  );
  chunk.retain(|index, _| index == 1)?;
  assert_eq!(chunk.row_len(), 1);
  assert_eq!(chunk.owned(0, 0), Some(OwnedDatum::Int8(2)));
  Ok(())
}

#[test]
fn zero_width_batch_counts_row() -> TestResult {
  let mut chunk = DataChunk::new(Vec::new());
  chunk.push_row(Vec::new())?;
  chunk.push_row(Vec::new())?;
  assert_eq!(chunk.row_len(), 2);
  assert_eq!(chunk.owned(0, 0), None);
  assert_eq!(
    chunk.row_iter().collect::<Vec<_>>(),
    vec![Vec::new(), Vec::new()]
  );
  Ok(())
}

#[test]
fn selection_narrows_without_copying_value() -> TestResult {
  let mut chunk = chunk()?;
  // Keep the first and the last row through the zero-copy selection path.
  chunk.select_mask(&[0b101])?;
  assert_eq!(chunk.row_len(), 2);
  assert_eq!(chunk.owned(0, 0), Some(OwnedDatum::Int8(1)));
  assert_eq!(chunk.owned(1, 0), Some(OwnedDatum::Int8(3)));
  assert_eq!(chunk.owned(0, 1), Some(OwnedDatum::Text("a".into())));
  assert_eq!(chunk.owned(1, 1), Some(OwnedDatum::Text("c".into())));
  // Splitting a selected batch keeps the selection order.
  let head = chunk.split_off_front(1)?.ok_or("head is missing")?;
  assert_eq!(head.owned(0, 0), Some(OwnedDatum::Int8(1)));
  assert_eq!(chunk.row_len(), 1);
  assert_eq!(chunk.owned(0, 0), Some(OwnedDatum::Int8(3)));
  Ok(())
}

#[test]
fn null_slot_keeps_lane_alignment() -> TestResult {
  let chunk = DataChunk::from_column(
    vec![SqlType::Int8, SqlType::Text],
    vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Null, OwnedDatum::Int8(3)],
      vec![
        OwnedDatum::Null,
        OwnedDatum::Text("b".into()),
        OwnedDatum::Null,
      ],
    ],
  )?;
  assert_eq!(chunk.owned(0, 0), Some(OwnedDatum::Int8(1)));
  assert_eq!(chunk.owned(1, 0), Some(OwnedDatum::Null));
  assert_eq!(chunk.owned(2, 0), Some(OwnedDatum::Int8(3)));
  assert_eq!(chunk.owned(0, 1), Some(OwnedDatum::Null));
  assert_eq!(chunk.owned(1, 1), Some(OwnedDatum::Text("b".into())));
  assert_eq!(chunk.owned(2, 1), Some(OwnedDatum::Null));
  Ok(())
}

#[test]
fn typed_lane_keeps_native_value() -> TestResult {
  let chunk = DataChunk::from_column(
    vec![SqlType::Int2, SqlType::Float8, SqlType::Date, SqlType::Bool],
    vec![
      vec![OwnedDatum::Int2(-7)],
      vec![OwnedDatum::Float8(1.5)],
      vec![OwnedDatum::Date(19_000)],
      vec![OwnedDatum::Bool(true)],
    ],
  )?;
  assert_eq!(chunk.owned(0, 0), Some(OwnedDatum::Int2(-7)));
  assert_eq!(chunk.owned(0, 1), Some(OwnedDatum::Float8(1.5)));
  assert_eq!(chunk.owned(0, 2), Some(OwnedDatum::Date(19_000)));
  assert_eq!(chunk.owned(0, 3), Some(OwnedDatum::Bool(true)));
  Ok(())
}

/// Row count used by the word-boundary null-map test.
const BOUNDARY_ROW_CNT: usize = 200;

/// Whether the boundary fixture stores SQL `NULL` at `row`.
fn boundary_null(row: usize) -> bool {
  matches!(row, 63 | 64 | 65 | 127 | 128 | 129 | 130 | 199)
}

/// Builds a dense lane whose null bits straddle 64-bit words.
fn boundary_chunk() -> Result<DataChunk, Box<dyn error::Error>> {
  let value_li = (0..BOUNDARY_ROW_CNT)
    .map(|row| {
      if boundary_null(row) {
        OwnedDatum::Null
      } else {
        OwnedDatum::Int8(row as i64)
      }
    })
    .collect();
  DataChunk::from_column(vec![SqlType::Int8], vec![value_li]).map_err(Into::into)
}

#[test]
fn null_map_handles_word_boundary_split_and_truncate() -> TestResult {
  let mut chunk = boundary_chunk()?;
  let head = chunk.split_off_front(67)?.ok_or("head is missing")?;
  assert_eq!(head.row_len(), 67);
  for row in 63..=65 {
    assert_eq!(head.owned(row, 0), Some(OwnedDatum::Null));
  }
  assert_eq!(head.owned(66, 0), Some(OwnedDatum::Int8(66)));
  // 67 is not word aligned, so every remaining null shifts by five bits.
  assert_eq!(chunk.row_len(), BOUNDARY_ROW_CNT - 67);
  assert_eq!(chunk.owned(0, 0), Some(OwnedDatum::Int8(67)));
  for row in 60..=63 {
    assert_eq!(chunk.owned(row, 0), Some(OwnedDatum::Null));
  }
  assert_eq!(chunk.owned(64, 0), Some(OwnedDatum::Int8(131)));

  let mut chunk = boundary_chunk()?;
  chunk.truncate(130);
  assert_eq!(chunk.row_len(), 130);
  for row in 127..=129 {
    assert_eq!(chunk.owned(row, 0), Some(OwnedDatum::Null));
  }
  chunk.push_row(vec![OwnedDatum::Int8(500)])?;
  assert_eq!(chunk.row_len(), 131);
  assert_eq!(chunk.owned(130, 0), Some(OwnedDatum::Int8(500)));
  Ok(())
}

#[test]
fn sparse_selection_keeps_appended_row_visible() -> TestResult {
  let mut chunk = DataChunk::from_column(
    vec![SqlType::Int8],
    vec![(0..5).map(OwnedDatum::Int8).collect()],
  )?;
  chunk.select_mask(&[0b10101])?;
  assert_eq!(chunk.row_len(), 3);

  chunk.push_row(vec![OwnedDatum::Int8(9)])?;
  assert_eq!(chunk.row_len(), 4);
  assert_eq!(chunk.owned(3, 0), Some(OwnedDatum::Int8(9)));

  chunk.push_owned_li(&[OwnedDatum::Int8(10)])?;
  assert_eq!(chunk.row_len(), 5);
  assert_eq!(chunk.owned(4, 0), Some(OwnedDatum::Int8(10)));

  chunk.push_null_row()?;
  assert_eq!(chunk.row_len(), 6);
  assert_eq!(chunk.owned(5, 0), Some(OwnedDatum::Null));

  let other = DataChunk::from_column(
    vec![SqlType::Int8],
    vec![vec![OwnedDatum::Int8(11), OwnedDatum::Int8(12)]],
  )?;
  chunk.append(&other)?;
  assert_eq!(chunk.row_len(), 8);
  assert_eq!(
    chunk
      .row_iter()
      .map(|row| row.into_iter().next().unwrap_or(OwnedDatum::Null))
      .collect::<Vec<_>>(),
    vec![
      OwnedDatum::Int8(0),
      OwnedDatum::Int8(2),
      OwnedDatum::Int8(4),
      OwnedDatum::Int8(9),
      OwnedDatum::Int8(10),
      OwnedDatum::Null,
      OwnedDatum::Int8(11),
      OwnedDatum::Int8(12),
    ]
  );

  // Cascade a second selection over the already sparse batch.
  chunk.select_mask(&[0b1000_0001])?;
  assert_eq!(chunk.row_len(), 2);
  assert_eq!(chunk.owned(0, 0), Some(OwnedDatum::Int8(0)));
  assert_eq!(chunk.owned(1, 0), Some(OwnedDatum::Int8(12)));
  Ok(())
}

#[test]
fn emptied_selection_reuses_appended_row() -> TestResult {
  let mut chunk = DataChunk::from_column(
    vec![SqlType::Int8],
    vec![vec![
      OwnedDatum::Int8(1),
      OwnedDatum::Int8(2),
      OwnedDatum::Int8(3),
    ]],
  )?;
  chunk.select_mask(&[0b010])?;
  let head = chunk.split_off_front(1)?.ok_or("head is missing")?;
  assert_eq!(head.row_len(), 1);
  assert_eq!(head.owned(0, 0), Some(OwnedDatum::Int8(2)));
  assert!(chunk.is_empty());

  chunk.push_row(vec![OwnedDatum::Int8(99)])?;
  assert_eq!(chunk.row_len(), 1);
  assert_eq!(chunk.owned(0, 0), Some(OwnedDatum::Int8(99)));
  chunk.push_owned_li(&[OwnedDatum::Int8(100)])?;
  assert_eq!(chunk.row_len(), 2);
  assert_eq!(chunk.owned(1, 0), Some(OwnedDatum::Int8(100)));
  chunk.push_null_row()?;
  assert_eq!(chunk.row_len(), 3);
  assert_eq!(chunk.owned(2, 0), Some(OwnedDatum::Null));
  Ok(())
}

#[test]
fn zero_width_select_rejects_out_of_range() -> TestResult {
  let chunk = DataChunk::with_row_cnt(Vec::new(), 3)?;
  assert!(chunk.select(&[3]).is_err());
  let out = chunk.select(&[0, 2])?;
  assert_eq!(out.row_len(), 2);
  assert_eq!(out.col_len(), 0);
  assert_eq!(
    out.row_iter().collect::<Vec<_>>(),
    vec![Vec::new(), Vec::new()]
  );
  Ok(())
}

#[test]
fn byte_len_counts_lane_storage() -> TestResult {
  let chunk = DataChunk::from_column(
    vec![SqlType::Int8, SqlType::Text],
    vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Null, OwnedDatum::Int8(3)],
      vec![
        OwnedDatum::Text("ab".into()),
        OwnedDatum::Text("c".into()),
        OwnedDatum::Null,
      ],
    ],
  )?;
  let int_byte = 3 * size_of::<i64>() + size_of::<u64>();
  let text_byte = 3 + 4 * size_of::<u32>() + size_of::<u64>();
  assert_eq!(chunk.byte_len(), int_byte + text_byte);
  assert_eq!(chunk.i64_lane(0), Some([1i64, 0, 3].as_slice()));
  assert_eq!(chunk.byte_buf(1), Some(b"abc".as_slice()));
  assert_eq!(chunk.byte_off_li(1), Some([0u32, 2, 3, 3].as_slice()));
  assert_eq!(chunk.null_word_li(0).map(<[u64]>::len), Some(1));
  Ok(())
}

#[test]
fn selection_accessor_reports_physical_layout() -> TestResult {
  let mut chunk = chunk()?;
  assert_eq!(chunk.physical_row_len(), 3);
  assert_eq!(chunk.sel_row_li(), None);
  chunk.select_mask(&[0b101])?;
  assert_eq!(chunk.physical_row_len(), 3);
  assert_eq!(chunk.sel_row_li(), Some([0u32, 2].as_slice()));
  Ok(())
}

#[test]
fn set_col_ty_rejects_width_and_type_mismatch() -> TestResult {
  let mut chunk = DataChunk::from_column(vec![SqlType::Int8], vec![vec![OwnedDatum::Int8(1)]])?;
  assert!(
    chunk
      .set_col_ty(vec![SqlType::Int8, SqlType::Int8])
      .is_err()
  );
  assert!(chunk.set_col_ty(vec![SqlType::Text]).is_err());
  chunk.set_col_ty(vec![SqlType::Int8])?;
  assert_eq!(chunk.col_ty(), [SqlType::Int8]);
  Ok(())
}

/// One compact lane fixture: declared type, two values and the element width.
type LaneCase = (SqlType, Vec<OwnedDatum>, usize);

#[test]
fn compact_lane_round_trip_and_size() -> TestResult {
  let case_li: Vec<LaneCase> = vec![
    (
      SqlType::Int1,
      vec![OwnedDatum::Int1(-3), OwnedDatum::Int1(7)],
      size_of::<i8>(),
    ),
    (
      SqlType::Uint1,
      vec![OwnedDatum::Uint1(0), OwnedDatum::Uint1(255)],
      size_of::<u8>(),
    ),
    (
      SqlType::Uint2,
      vec![OwnedDatum::Uint2(1), OwnedDatum::Uint2(65_535)],
      size_of::<u16>(),
    ),
    (
      SqlType::Uint4,
      vec![OwnedDatum::Uint4(2), OwnedDatum::Uint4(u32::MAX)],
      size_of::<u32>(),
    ),
    (
      SqlType::Uint8,
      vec![OwnedDatum::Uint8(3), OwnedDatum::Uint8(u64::MAX)],
      size_of::<u64>(),
    ),
    (
      SqlType::Time,
      vec![OwnedDatum::Time(1_000), OwnedDatum::Time(2_000)],
      size_of::<i64>(),
    ),
    (
      SqlType::Uuid,
      vec![
        OwnedDatum::Uuid(Uuid::from_u128(1)),
        OwnedDatum::Uuid(Uuid::from_u128(2)),
      ],
      size_of::<uuid::Uuid>(),
    ),
    (
      SqlType::Oid,
      vec![OwnedDatum::Oid(10), OwnedDatum::Oid(20)],
      size_of::<u32>(),
    ),
  ];
  for (ty, value_li, width) in case_li {
    let chunk = DataChunk::from_column(vec![ty], vec![value_li.clone()])?;
    assert_eq!(chunk.owned(0, 0), Some(value_li[0].clone()));
    assert_eq!(chunk.owned(1, 0), Some(value_li[1].clone()));
    assert_eq!(chunk.byte_len(), width.saturating_mul(2), "lane {ty:?}");
  }
  Ok(())
}

#[test]
fn copr_projection_writes_compact_lane() -> TestResult {
  let mut batch = CoprBatch::with_col_cnt(2);
  batch.value_li = vec![
    CoprValue::Int(7),
    CoprValue::Text("hi".into()),
    CoprValue::Null,
    CoprValue::Text("yo".into()),
  ];
  batch.handle_off = vec![0, 0, 0];
  let chunk = copr_chunk_slice(
    &batch,
    0,
    batch.row_cnt(),
    &[SqlType::Int8, SqlType::Text],
    &[],
    &[],
  )?;
  assert_eq!(chunk.row_len(), 2);
  assert_eq!(chunk.owned(0, 0), Some(OwnedDatum::Int8(7)));
  assert_eq!(chunk.owned(0, 1), Some(OwnedDatum::Text("hi".into())));
  assert_eq!(chunk.owned(1, 0), Some(OwnedDatum::Null));
  assert_eq!(chunk.owned(1, 1), Some(OwnedDatum::Text("yo".into())));
  assert_eq!(chunk.i64_lane(0), Some([7i64, 0].as_slice()));
  assert_eq!(chunk.byte_buf(1), Some(b"hiyo".as_slice()));
  assert_eq!(chunk.byte_off_li(1), Some([0u32, 2, 4].as_slice()));
  Ok(())
}

#[test]
fn copr_numeric_scale_hint_restores_declared_scale() -> TestResult {
  let mut batch = CoprBatch::with_col_cnt(1);
  batch.value_li = vec![
    CoprValue::Decimal("17".parse()?),
    CoprValue::Decimal("0".parse()?),
  ];
  batch.handle_off = vec![0, 0, 0];
  let chunk = copr_chunk_slice(&batch, 0, batch.row_cnt(), &[SqlType::Numeric], &[], &[Some(2)])?;
  match chunk.owned(0, 0) {
    Some(OwnedDatum::Numeric(value)) => assert_eq!(value.to_string(), "17.00"),
    _ => return Err("expected a scaled numeric value".into()),
  }
  match chunk.owned(1, 0) {
    Some(OwnedDatum::Numeric(value)) => assert_eq!(value.to_string(), "0.00"),
    _ => return Err("expected a scaled zero".into()),
  }

  let unscaled = copr_chunk_slice(&batch, 0, batch.row_cnt(), &[SqlType::Numeric], &[], &[None])?;
  match unscaled.owned(0, 0) {
    Some(OwnedDatum::Numeric(value)) => assert_eq!(value.to_string(), "17"),
    _ => return Err("expected an unscaled numeric value".into()),
  }
  Ok(())
}

#[test]
fn decimal_lane_preserves_special_values_big_and_null_ops() -> TestResult {
  use anydb_base::SqlDecimal;

  let big: SqlDecimal = "1234567890123456789012345678901234567890123.456789".parse()?;
  assert!(!big.is_small());
  let small = SqlDecimal::small(12345, 2);
  let row_cnt = 135_usize;
  let mut col_li = Vec::with_capacity(row_cnt);
  for row in 0..row_cnt {
    let val = match row {
      0 => OwnedDatum::Numeric(small.clone()),
      1 => OwnedDatum::Numeric(big.clone()),
      2 => OwnedDatum::Numeric(SqlDecimal::NaN),
      3 => OwnedDatum::Numeric(SqlDecimal::Infinity),
      4 => OwnedDatum::Numeric(SqlDecimal::NegInfinity),
      63 | 64 | 65 | 127 | 128 => OwnedDatum::Null,
      _ => OwnedDatum::Numeric(SqlDecimal::from(row as i64)),
    };
    col_li.push(val);
  }
  let mut chunk = DataChunk::from_column(vec![SqlType::Numeric], vec![col_li.clone()])?;
  assert!(chunk.decimal_lane(0).is_some());
  assert_eq!(chunk.decimal_lane(0).map(<[SqlDecimal]>::len), Some(row_cnt));
  // Big decimal adds the estimated 64-byte heap charge beyond the inline slot array.
  let min_expected = row_cnt * size_of::<SqlDecimal>() + 64;
  assert!(chunk.byte_len() >= min_expected);
  assert_eq!(chunk.owned(0, 0), Some(OwnedDatum::Numeric(small.clone())));
  assert_eq!(chunk.owned(1, 0), Some(OwnedDatum::Numeric(big.clone())));
  assert_eq!(chunk.owned(2, 0), Some(OwnedDatum::Numeric(SqlDecimal::NaN)));
  assert_eq!(
    chunk.owned(3, 0),
    Some(OwnedDatum::Numeric(SqlDecimal::Infinity))
  );
  assert_eq!(
    chunk.owned(4, 0),
    Some(OwnedDatum::Numeric(SqlDecimal::NegInfinity))
  );
  for row in [63, 64, 65, 127, 128] {
    assert_eq!(chunk.owned(row, 0), Some(OwnedDatum::Null));
  }

  let selected = chunk.select(&[4, 2, 64, 1, 0, 3])?;
  assert!(selected.decimal_lane(0).is_some());
  assert_eq!(
    selected
      .row_iter()
      .map(|row| row[0].clone())
      .collect::<Vec<_>>(),
    vec![
      OwnedDatum::Numeric(SqlDecimal::NegInfinity),
      OwnedDatum::Numeric(SqlDecimal::NaN),
      OwnedDatum::Null,
      OwnedDatum::Numeric(big.clone()),
      OwnedDatum::Numeric(small.clone()),
      OwnedDatum::Numeric(SqlDecimal::Infinity),
    ]
  );

  // Dense non-null append, nullable append, and sparse append all keep decimal_lane.
  let dense = DataChunk::from_column(
    vec![SqlType::Numeric],
    vec![vec![
      OwnedDatum::Numeric(SqlDecimal::from(10_i64)),
      OwnedDatum::Numeric(big.clone()),
    ]],
  )?;
  let mut dst = dense.clone();
  dst.append(&dense)?;
  assert!(dst.decimal_lane(0).is_some());
  assert_eq!(dst.row_len(), 4);
  assert_eq!(dst.owned(3, 0), Some(OwnedDatum::Numeric(big.clone())));

  dst.append(&selected)?;
  assert!(dst.decimal_lane(0).is_some());
  assert_eq!(dst.row_len(), 10);
  assert_eq!(dst.owned(6, 0), Some(OwnedDatum::Null));
  assert_eq!(dst.owned(7, 0), Some(OwnedDatum::Numeric(big)));

  let head = chunk.split_off_front(66)?.ok_or("head missing")?;
  assert!(head.decimal_lane(0).is_some());
  assert!(chunk.decimal_lane(0).is_some());
  assert_eq!(head.owned(63, 0), Some(OwnedDatum::Null));
  assert_eq!(head.owned(64, 0), Some(OwnedDatum::Null));
  assert_eq!(head.owned(65, 0), Some(OwnedDatum::Null));
  assert_eq!(chunk.owned(127 - 66, 0), Some(OwnedDatum::Null));
  assert_eq!(chunk.owned(128 - 66, 0), Some(OwnedDatum::Null));

  let mut sparse = DataChunk::from_column(
    vec![SqlType::Money],
    vec![vec![
      OwnedDatum::Numeric(SqlDecimal::from(1_i64)),
      OwnedDatum::Numeric(SqlDecimal::from(2_i64)),
      OwnedDatum::Numeric(SqlDecimal::from(3_i64)),
    ]],
  )?;
  assert!(sparse.decimal_lane(0).is_some());
  sparse.select_mask(&[0b101])?;
  let mut out = DataChunk::new(vec![SqlType::Money]);
  out.append(&sparse)?;
  assert!(out.decimal_lane(0).is_some());
  assert_eq!(
    out.row_iter().map(|r| r[0].clone()).collect::<Vec<_>>(),
    vec![
      OwnedDatum::Numeric(SqlDecimal::from(1_i64)),
      OwnedDatum::Numeric(SqlDecimal::from(3_i64)),
    ]
  );
  Ok(())
}
