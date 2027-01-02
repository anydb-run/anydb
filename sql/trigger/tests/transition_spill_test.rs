//! Transition capture, spill segments, binary codec round-trips and failure
//! atomicity.

#[path = "support/after.rs"]
mod after;
#[path = "support/capture.rs"]
mod capture;
#[path = "support/catalog.rs"]
mod catalog;
#[path = "support/fired.rs"]
mod fired;
mod support;

use std::str::FromStr;

use anydb_base::{
  ColId, JsonbDoc, OwnedBit, OwnedDatum, OwnedTsQuery, OwnedTsVector, SqlArray, SqlDecimal,
  SqlInterval,
};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::PgDialect;
use anydb_trigger::{
  Event, EventSet, Level, ReplRole, RowImage, SpillHandle, Timing, TransitionBuffer,
  TransitionCapture, TriggerSet,
};
use catalog::*;
use crc32c_simd::crc32c;
use hio_sync::AbortSource;
use hipstr::{LocalHipByt, LocalHipStr};
use support::*;
use tier_codec::CodecKind;

#[test]
fn statement_transition_capture_streams_spilled_row() {
  let mut trigger = trg("audit", Timing::After, Level::Statement, EventSet::INSERT);
  trigger.transition = transition_alias(None, Some("new_rows"));
  let set = TriggerSet::for_dialect::<PgDialect>(vec![trigger]).unwrap();
  assert_eq!(
    set.capture_needed(Event::Insert, ReplRole::Origin).unwrap(),
    (false, true)
  );
  let meta = table_meta(vec![
    col(1, "id", SqlType::Int4),
    col(2, "note", SqlType::Text),
  ]);
  let mut fx = Fixture::new(meta, set);
  let mut capture = TransitionCapture::new(false, true, 48);
  for id in 0..5 {
    let row = RowImage::new(vec![
      OwnedDatum::Int4(id),
      OwnedDatum::Text(LocalHipStr::from("0123456789")),
    ]);
    fx.capture_row(&mut capture, None, Some(row)).unwrap();
  }
  let new_capture = capture.new.as_ref().unwrap();
  assert_eq!(new_capture.row_cnt(), 5);
  let segment_cnt = new_capture.segment_cnt();
  assert!(segment_cnt >= 1);

  fx.fire_statement(Timing::After, Event::Insert, &[], Some(&capture))
    .unwrap();
  assert_eq!(fx.host.scanned_cnt, Some(5));
  assert_eq!(fx.host.fired_name_li(), vec!["audit"]);

  block_on(Box::pin(capture.clear(&mut fx.spill))).unwrap();
  assert_eq!(fx.spill.released_li.len(), segment_cnt);

  let err = fx
    .fire_statement(Timing::After, Event::Insert, &[], None)
    .unwrap_err();
  assert_eq!(err.sqlstate(), "XX000");
}

#[test]
fn row_transition_table_is_visible_at_statement_end() {
  let mut trigger = trg("row_audit", Timing::After, Level::Row, EventSet::UPDATE);
  trigger.transition = transition_alias(Some("old_rows"), Some("new_rows"));
  let set = TriggerSet::for_dialect::<PgDialect>(vec![trigger]).unwrap();
  assert_eq!(
    set.capture_needed(Event::Update, ReplRole::Origin).unwrap(),
    (true, true)
  );
  let mut fx = Fixture::new(table_meta(vec![col(1, "id", SqlType::Int4)]), set);
  let mut capture = TransitionCapture::new(true, true, 1 << 20);
  let old = RowImage::new(vec![OwnedDatum::Int4(1)]);
  let new = RowImage::new(vec![OwnedDatum::Int4(2)]);
  fx.capture_row(&mut capture, Some(old.clone()), Some(new.clone()))
    .unwrap();
  fx.after_row(
    Event::Update,
    Some(&old),
    Some(&new),
    &[ColId::new(1)],
    Some(&capture),
  )
  .unwrap();
  assert_eq!(fx.host.scanned_cnt, Some(2));
  assert_eq!(fx.host.fired_name_li(), vec!["row_audit"]);

  let err = fx
    .after_row(
      Event::Update,
      Some(&old),
      Some(&new),
      &[ColId::new(1)],
      None,
    )
    .unwrap_err();
  assert_eq!(err.sqlstate(), "XX000");
}

#[test]
fn transition_view_exposes_only_declared_relation() {
  let mut trigger = trg(
    "new_only",
    Timing::After,
    Level::Statement,
    EventSet::UPDATE,
  );
  trigger.transition = transition_alias(None, Some("new_rows"));
  let set = TriggerSet::for_dialect::<PgDialect>(vec![trigger]).unwrap();
  let meta = table_meta(vec![col(1, "id", SqlType::Int4)]);
  let mut fx = Fixture::new(meta, set);
  let mut capture = TransitionCapture::new(true, true, 1 << 20);
  let old = RowImage::new(vec![OwnedDatum::Int4(1)]);
  let new = RowImage::new(vec![OwnedDatum::Int4(2)]);
  fx.capture_row(&mut capture, Some(old), Some(new)).unwrap();
  fx.fire_statement(Timing::After, Event::Update, &[], Some(&capture))
    .unwrap();
  assert_eq!(fx.host.scanned_cnt, Some(1));
}

#[test]
fn transition_buffer_spills_and_replays_in_order() {
  let row_li: Vec<RowImage> = (0..10)
    .map(|id| {
      RowImage::new(vec![
        OwnedDatum::Int4(id),
        OwnedDatum::Text(LocalHipStr::from("x".repeat(40))),
      ])
    })
    .collect();
  let mut spill = TestSpill::default();
  let mut buffer = TransitionBuffer::new(64);
  for row in &row_li {
    block_on(Box::pin(buffer.push(&mut spill, row.clone()))).unwrap();
  }
  assert_eq!(buffer.row_cnt(), 10);
  assert!(buffer.segment_cnt() >= 1);

  let first: Vec<RowImage> = {
    let mut iter = buffer.iter(&spill);
    block_on(Box::pin(async {
      let mut out = Vec::new();
      while let Some(row) = iter.next_row().await {
        out.push(row.unwrap().into_owned());
      }
      out
    }))
  };
  assert_eq!(first, row_li);
  let second: Vec<RowImage> = {
    let mut iter = buffer.iter(&spill);
    block_on(Box::pin(async {
      let mut out = Vec::new();
      while let Some(row) = iter.next_row().await {
        out.push(row.unwrap().into_owned());
      }
      out
    }))
  };
  assert_eq!(second, row_li);

  let segment_cnt = buffer.segment_cnt();
  block_on(Box::pin(buffer.clear(&mut spill))).unwrap();
  assert_eq!(spill.released_li.len(), segment_cnt);
  assert!(buffer.is_empty());
  assert_eq!(buffer.row_cnt(), 0);
}

#[test]
fn corrupt_transition_segment_reports_internal_error() {
  let mut spill = TestSpill::default();
  let mut buffer = TransitionBuffer::new(0);
  for id in 0..3 {
    let row = RowImage::new(vec![OwnedDatum::Int4(id)]);
    block_on(Box::pin(buffer.push(&mut spill, row))).unwrap();
  }
  assert_eq!(buffer.segment_cnt(), 3);
  spill.segment_li[0][0] ^= 0xff;
  let err = {
    let mut iter = buffer.iter(&spill);
    block_on(Box::pin(async {
      iter.next_row().await.unwrap().unwrap_err()
    }))
  };
  assert_eq!(err.sqlstate(), "XX000");
}

#[test]
fn transition_segment_round_trips_every_scalar() {
  let row = RowImage::new(vec![
    OwnedDatum::Null,
    OwnedDatum::Bool(true),
    OwnedDatum::Int1(-1),
    OwnedDatum::Uint1(2),
    OwnedDatum::Int2(-3),
    OwnedDatum::Uint2(4),
    OwnedDatum::Int4(-5),
    OwnedDatum::Uint4(6),
    OwnedDatum::Int8(-7),
    OwnedDatum::Uint8(8),
    OwnedDatum::Int128((-9_i128).into()),
    OwnedDatum::Uint128(10_u128.into()),
    OwnedDatum::Float4(1.5),
    OwnedDatum::Float8(-2.5),
    OwnedDatum::Text(LocalHipStr::from("text")),
    OwnedDatum::Bytea(LocalHipByt::from(&b"bytes"[..])),
    OwnedDatum::Uuid("936da01f-9abd-4d9d-80c7-02af85c822a8".parse().unwrap()),
    OwnedDatum::Timestamp("2024-01-02T03:04:05Z".parse().unwrap()),
    OwnedDatum::Date(19_000),
    OwnedDatum::Time(123_456),
    OwnedDatum::TimeTz(123_456, -3_600),
    OwnedDatum::Interval(SqlInterval {
      month: 1,
      day: 2,
      micro: 3,
    }),
    OwnedDatum::Vector(vec![1.5, -2.5]),
    OwnedDatum::Oid(42),
    OwnedDatum::Jsonb(JsonbDoc::from_json_str(r#"{"a":1}"#).unwrap()),
    OwnedDatum::Inet("10.0.0.0/8".parse().unwrap()),
    OwnedDatum::Numeric(SqlDecimal::from_str("1.25").unwrap()),
    OwnedDatum::MacAddr([0x08, 0x00, 0x2b, 0x01, 0x02, 0x03]),
    OwnedDatum::MacAddr8([0x08, 0x00, 0x2b, 0xff, 0xfe, 0x01, 0x02, 0x03]),
    OwnedDatum::Bit(OwnedBit::from_bits(3, &[0xa0]).unwrap()),
    OwnedDatum::TsVector(
      OwnedTsVector::from_wire(vec![1, 3, b'f', b'o', b'o', 0, b'A'].into_boxed_slice()).unwrap(),
    ),
    OwnedDatum::TsQuery(
      OwnedTsQuery::from_wire(vec![0x01, 3, b'f', b'o', b'o'].into_boxed_slice()).unwrap(),
    ),
  ]);
  let mut spill = TestSpill::default();
  let mut buffer = TransitionBuffer::new(0);
  block_on(Box::pin(buffer.push(&mut spill, row.clone()))).unwrap();
  let decoded: Vec<RowImage> = {
    let mut iter = buffer.iter(&spill);
    block_on(Box::pin(async {
      let mut out = Vec::new();
      while let Some(row) = iter.next_row().await {
        out.push(row.unwrap().into_owned());
      }
      out
    }))
  };
  assert_eq!(decoded, vec![row]);
}

#[test]
fn transition_segment_round_trips_binary_scalar() {
  let row = RowImage::new(vec![
    OwnedDatum::Timestamp("1969-12-31T23:59:59.123456Z".parse().unwrap()),
    OwnedDatum::Uuid("00000000-0000-0000-0000-00000000ffff".parse().unwrap()),
    OwnedDatum::Inet("2001:db8::1/64".parse().unwrap()),
    OwnedDatum::Numeric(SqlDecimal::small(1, -200)),
  ]);
  let mut spill = TestSpill::default();
  let mut buffer = TransitionBuffer::new(0);
  block_on(Box::pin(buffer.push(&mut spill, row.clone()))).unwrap();
  let decoded: Vec<RowImage> = {
    let mut iter = buffer.iter(&spill);
    block_on(Box::pin(async {
      let mut out = Vec::new();
      while let Some(row) = iter.next_row().await {
        out.push(row.unwrap().into_owned());
      }
      out
    }))
  };
  assert_eq!(decoded, vec![row]);
}

#[test]
fn transition_buffer_write_failure_rolls_back() {
  let mut spill = TestSpill {
    fail_after: Some(2),
    ..Default::default()
  };
  let mut buffer = TransitionBuffer::new(0);
  for id in 0..2 {
    let row = RowImage::new(vec![OwnedDatum::Int4(id)]);
    block_on(Box::pin(buffer.push(&mut spill, row))).unwrap();
  }
  assert_eq!(buffer.segment_cnt(), 2);
  assert_eq!(buffer.row_cnt(), 2);
  let err = block_on(Box::pin(
    buffer.push(&mut spill, RowImage::new(vec![OwnedDatum::Int4(9)])),
  ))
  .unwrap_err();
  assert_eq!(err.sqlstate(), "XX000");
  assert!(buffer.is_empty());
  assert_eq!(buffer.row_cnt(), 0);
  assert_eq!(buffer.segment_cnt(), 0);
  assert_eq!(spill.segment_li.len(), 2);
  assert_eq!(spill.released_li, vec![SpillHandle(0), SpillHandle(1)]);
}

#[test]
fn transition_capture_failure_discards_old_and_new() {
  let set = TriggerSet::for_dialect::<PgDialect>(Vec::new()).unwrap();
  let mut fx = Fixture::new(table_meta(vec![col(1, "id", SqlType::Int4)]), set);
  fx.spill.fail_after = Some(1);
  let mut capture = TransitionCapture::new(true, true, 0);
  let old = RowImage::new(vec![OwnedDatum::Int4(1)]);
  let new = RowImage::new(vec![OwnedDatum::Int4(2)]);
  let err = fx
    .capture_row(&mut capture, Some(old), Some(new))
    .unwrap_err();
  assert_eq!(err.sqlstate(), "XX000");
  assert_eq!(fx.spill.segment_li.len(), 1);
  assert_eq!(fx.spill.released_li, vec![SpillHandle(0)]);
  assert!(capture.old.as_ref().is_some_and(|buffer| buffer.is_empty()));
  assert!(capture.new.as_ref().is_some_and(|buffer| buffer.is_empty()));
}

#[test]
fn capture_cancel_discards_sealed_segment() {
  let set = TriggerSet::for_dialect::<PgDialect>(Vec::new()).unwrap();
  let mut fx = Fixture::new(table_meta(vec![col(1, "id", SqlType::Int4)]), set);
  let mut capture = TransitionCapture::new(true, false, 0);
  let old = RowImage::new(vec![OwnedDatum::Int4(1)]);
  fx.capture_row(&mut capture, Some(old.clone()), None)
    .unwrap();
  assert_eq!(capture.old.as_ref().unwrap().segment_cnt(), 1);

  let source = AbortSource::new();
  let token = source.token();
  source.abort();
  let err = block_on(Box::pin(
    fx.runner(ReplRole::Origin)
      .with_abort(token)
      .capture_row(&mut capture, Some(old), None),
  ))
  .unwrap_err();
  assert_eq!(err.sqlstate(), "57014");
  assert_eq!(fx.spill.released_li, vec![SpillHandle(0)]);
  assert!(capture.old.as_ref().is_some_and(|buffer| buffer.is_empty()));
}

#[test]
fn transition_buffer_counts_array_heap_byte() {
  let value_li: Vec<i32> = (0..1_024).collect();
  let array = SqlArray::from_i32_slice(&value_li).unwrap();
  let heap_byte_cnt = array.as_bytes().len();
  assert!(heap_byte_cnt >= 4_096);
  let image = RowImage::new(vec![OwnedDatum::Array(array)]);
  assert!(image.approx_byte_cnt() >= heap_byte_cnt);
}

#[test]
fn transition_buffer_counts_df1_38_byte_size() {
  let bit = OwnedBit::from_bits(4_096, &vec![0x5a; 512]).unwrap();
  let bit_len = bit.as_bytes().len();
  let tsv =
    OwnedTsVector::from_wire(vec![1, 3, b'f', b'o', b'o', 0, b'A'].into_boxed_slice()).unwrap();
  let tsv_len = tsv.as_bytes().len();
  let tsq = OwnedTsQuery::from_wire(vec![0x01, 3, b'f', b'o', b'o'].into_boxed_slice()).unwrap();
  let tsq_len = tsq.as_bytes().len();
  let image = RowImage::new(vec![
    OwnedDatum::MacAddr([1, 2, 3, 4, 5, 6]),
    OwnedDatum::MacAddr8([1, 2, 3, 4, 5, 6, 7, 8]),
    OwnedDatum::Bit(bit),
    OwnedDatum::TsVector(tsv),
    OwnedDatum::TsQuery(tsq),
  ]);
  assert!(image.approx_byte_cnt() >= 6 + 8 + bit_len + tsv_len + tsq_len);
}

#[test]
fn sealed_segment_uses_tcf2_columnar_layout_and_null_bitmaps() {
  let rows = vec![
    RowImage::new(vec![
      OwnedDatum::Int4(0x0102_0304),
      OwnedDatum::Text(LocalHipStr::from("hi")),
      OwnedDatum::Null,
    ]),
    RowImage::new(vec![
      OwnedDatum::Null,
      OwnedDatum::Text(LocalHipStr::from("ok")),
      OwnedDatum::Null,
    ]),
  ];
  let budget = rows[0].approx_byte_cnt() + rows[1].approx_byte_cnt();
  let mut buffer = TransitionBuffer::new(budget);
  let mut spill = TestSpill::default();
  for row in &rows {
    block_on(Box::pin(buffer.push(&mut spill, row.clone()))).expect("seal the segment");
  }
  assert_eq!(spill.segment_li.len(), 1);

  // Two rows, three columns: TCF2 columnar layout packs null bitmaps (`1 bit/row`),
  // strips repeated type tags from uniform fixed-width columns (`Int4`), and omits
  // per-row payloads for all-null columns inside a CRC32C-protected `TCF2` frame.
  let expected_body = [
    2, 0, 0, 0, // row count
    1, // SEG_FLAG_COLUMNAR
    3, 0, 0, 0, // col count
    // col 0: Int4 (row 0 = 0x01020304, row 1 = NULL) -> bitmap 0b10, COL_MODE_FIXED_TAG(1), TAG_I32(6), 4B LE
    0x02, 1, 6, 0x04, 0x03, 0x02, 0x01,
    // col 1: Text ("hi", "ok") -> bitmap 0b00, COL_MODE_TAGGED(2), TAG_TEXT(14)+len+bytes...
    0x00, 2, 14, 2, b'h', b'i', 14, 2, b'o', b'k',
    // col 2: all NULL -> bitmap 0b11, COL_MODE_ALL_NULL(0)
    0x03, 0,
  ];
  let mut expected = Vec::with_capacity(5 + expected_body.len() + 4);
  expected.extend_from_slice(b"TCF2");
  expected.push(CodecKind::Raw.tag());
  expected.extend_from_slice(&expected_body);
  let sum = crc32c(&expected);
  expected.extend_from_slice(&sum.to_le_bytes());
  assert_eq!(spill.segment_li[0], expected);

  let decoded = block_on(Box::pin(async {
    let mut iter = buffer.iter(&spill);
    let mut row_li = Vec::new();
    while let Some(row) = iter.next_row().await {
      row_li.push(row.expect("decode sealed segment").into_owned());
    }
    row_li
  }));
  assert_eq!(decoded, rows);
}

#[test]
fn transition_segment_protects_raw_boundary_and_rejects_corruption() {
  // Cover empty, 511-byte boundary, 512-byte boundary, magic-prefixed,
  // incompressible, and compressed segments, plus corrupt tag/body/magic/tail.
  let mut empty_buf = TransitionBuffer::new(0);
  let mut empty_spill = TestSpill::default();
  block_on(Box::pin(
    empty_buf.push(&mut empty_spill, RowImage::new(vec![])),
  ))
  .unwrap();
  assert_eq!(empty_spill.segment_li.len(), 1);
  assert!(empty_spill.segment_li[0].starts_with(b"TCF2"));

  // Magic-prefixed payload and boundary sizes around the 511 / 512 byte raw
  // frame boundary.
  for payload_len in [0_usize, 500, 501, 1_024] {
    let mut data = vec![b'T'; payload_len];
    if data.len() >= 4 {
      data[..4].copy_from_slice(b"TCF2");
    }
    let row = RowImage::new(vec![OwnedDatum::Bytea(LocalHipByt::from(data.as_slice()))]);
    let mut buf = TransitionBuffer::new(0);
    let mut spill = TestSpill::default();
    block_on(Box::pin(buf.push(&mut spill, row.clone()))).unwrap();
    let frame = &spill.segment_li[0];
    assert!(frame.starts_with(b"TCF2"));

    // Corrupting the payload, magic, tag, or CRC must fail without producing rows.
    for flip_idx in [0, 4, 5, frame.len() / 2, frame.len() - 1] {
      let mut bad_seg = spill.segment_li.clone();
      bad_seg[0][flip_idx] ^= 0x01;
      let bad_spill = TestSpill {
        segment_li: bad_seg,
        ..Default::default()
      };
      let err = block_on(Box::pin(async {
        let mut iter = buf.iter(&bad_spill);
        iter.next_row().await.unwrap().unwrap_err()
      }));
      assert_eq!(err.sqlstate(), "XX000");
    }

    // Truncating the frame must fail cleanly.
    let mut trunc_seg = spill.segment_li.clone();
    trunc_seg[0].pop();
    let trunc_spill = TestSpill {
      segment_li: trunc_seg,
      ..Default::default()
    };
    let err = block_on(Box::pin(async {
      let mut iter = buf.iter(&trunc_spill);
      iter.next_row().await.unwrap().unwrap_err()
    }));
    assert_eq!(err.sqlstate(), "XX000");

    // Unmodified frame round-trips intact.
    let decoded = block_on(Box::pin(async {
      let mut iter = buf.iter(&spill);
      let mut rows = Vec::new();
      while let Some(r) = iter.next_row().await {
        rows.push(r.unwrap().into_owned());
      }
      rows
    }));
    assert_eq!(decoded, vec![row]);
  }
}

#[test]
fn transition_spill_rejects_non_finite_vector() {
  let mut buffer = TransitionBuffer::new(1);
  let mut spill = TestSpill::default();
  let err = block_on(Box::pin(buffer.push(
    &mut spill,
    RowImage::new(vec![OwnedDatum::Vector(vec![1.0, f32::NAN])]),
  )))
  .expect_err("non-finite vector must not encode into a spill segment");
  assert_eq!(err.sqlstate(), "XX000");
}

#[test]
fn tcf2_wide_260_plus_columns_preserve_all_null_and_sparse_alignment() {
  const COL_CNT: usize = 272;
  const ROW_CNT: usize = 10;
  let mut rows = Vec::with_capacity(ROW_CNT);
  for r in 0..ROW_CNT {
    let mut val_li = Vec::with_capacity(COL_CNT);
    for c in 0..COL_CNT {
      let val = if c == 256 || c >= 268 {
        // Full-null columns at index 256 and trailing tail >= 268.
        OwnedDatum::Null
      } else if c == 257 || c == 260 {
        // Sparse non-null after 256 with cross-byte NULL bitmap (10 rows => 2 bitmap bytes).
        if (r + c) % 3 == 0 {
          OwnedDatum::Int4(i32::try_from(r * 1000 + c).unwrap_or(0))
        } else {
          OwnedDatum::Null
        }
      } else if c == 258 {
        if r % 2 == 1 {
          OwnedDatum::Text(LocalHipStr::from(format!("r{r}_c{c}")))
        } else {
          OwnedDatum::Null
        }
      } else if c % 5 == 0 {
        OwnedDatum::Null
      } else if c % 2 == 0 {
        OwnedDatum::Int8(i64::try_from(r * 1000 + c).unwrap_or(0))
      } else {
        OwnedDatum::Text(LocalHipStr::from(format!("v_{r}_{c}")))
      };
      val_li.push(val);
    }
    rows.push(RowImage::new(val_li));
  }
  let budget = rows[..ROW_CNT - 1]
    .iter()
    .map(RowImage::approx_byte_cnt)
    .sum::<usize>()
    + rows[ROW_CNT - 1].approx_byte_cnt();
  let mut buffer = TransitionBuffer::new(budget);
  let mut spill = TestSpill::default();
  for row in &rows {
    block_on(Box::pin(buffer.push(&mut spill, row.clone()))).expect("seal wide segment");
  }
  assert_eq!(spill.segment_li.len(), 1);
  let decoded = TransitionBuffer::decode_segment_raw(&spill.segment_li[0]).expect("decode wide");
  assert_eq!(decoded, rows);
}

#[test]
fn tcf2_rejects_oom_bounds_with_zero_or_inflated_col_cnt() {
  let make_frame = |body: &[u8]| {
    let mut frame = Vec::with_capacity(5 + body.len() + 4);
    frame.extend_from_slice(b"TCF2");
    frame.push(CodecKind::Raw.tag());
    frame.extend_from_slice(body);
    let sum = crc32c(&frame);
    frame.extend_from_slice(&sum.to_le_bytes());
    frame
  };

  // 1. 18-byte TCF2 frame with row_cnt = u32::MAX, SEG_FLAG_COLUMNAR(1), col_cnt = 0.
  let mut zero_col_oom = Vec::new();
  zero_col_oom.extend_from_slice(&u32::MAX.to_le_bytes());
  zero_col_oom.push(1);
  zero_col_oom.extend_from_slice(&0_u32.to_le_bytes());
  let err = TransitionBuffer::decode_segment_raw(&make_frame(&zero_col_oom))
    .expect_err("col_cnt == 0 with row_cnt = u32::MAX must fail immediately");
  assert_eq!(err.sqlstate(), "XX000");

  // 2. Inflated row_cnt * col_cnt exceeding remaining payload bytes.
  let mut inflated = Vec::new();
  inflated.extend_from_slice(&100_000_u32.to_le_bytes());
  inflated.push(1);
  inflated.extend_from_slice(&1_000_u32.to_le_bytes());
  inflated.extend_from_slice(&[0_u8; 8]);
  let err = TransitionBuffer::decode_segment_raw(&make_frame(&inflated))
    .expect_err("inflated columnar bounds must fail before allocation");
  assert_eq!(err.sqlstate(), "XX000");

  // 3. Inflated ragged row count exceeding remaining payload bytes.
  let mut ragged_oom = Vec::new();
  ragged_oom.extend_from_slice(&u32::MAX.to_le_bytes());
  ragged_oom.push(0);
  let err = TransitionBuffer::decode_segment_raw(&make_frame(&ragged_oom))
    .expect_err("inflated ragged row count must fail before allocation");
  assert_eq!(err.sqlstate(), "XX000");
}

#[test]
fn gv9_09_rejects_all_null_columnar_and_ragged_oom_amplification() {
  use tier_codec::{DefaultCodecPolicy, TierProfile, pack_crc_frame};

  let policy = DefaultCodecPolicy::new();

  // 1. All-NULL columnar matrix: row_cnt = 64, col_cnt = 6_000_000 passes byte-size
  //    min_total (54 MB < 64 MiB) but would allocate > 9 GiB of OwnedDatum::Null slots.
  let row_cnt: u32 = 64;
  let col_cnt: u32 = 6_000_000;
  let mut col_body = Vec::with_capacity(9 + (col_cnt as usize) * 9);
  col_body.extend_from_slice(&row_cnt.to_le_bytes());
  col_body.push(1);
  col_body.extend_from_slice(&col_cnt.to_le_bytes());
  for _ in 0..col_cnt {
    col_body.extend_from_slice(&[0xFF_u8; 8]);
    col_body.push(0); // COL_MODE_ALL_NULL
  }
  let col_frame = pack_crc_frame(b"TCF2", TierProfile::Hot, &col_body, &policy, crc32c)
    .expect("pack compressed all-null matrix");
  let err = TransitionBuffer::decode_segment_raw(&col_frame)
    .expect_err("all-null wide columnar frame must fail decoded slot budget");
  assert_eq!(err.sqlstate(), "XX000");

  // 2. All-NULL ragged row bitmap amplification: 1 row with width = 3_000_000 all-NULL
  //    (bitmap = 375 KB < 64 MiB) would allocate > 72 MiB of OwnedDatum::Null slots.
  let width: u32 = 3_000_000;
  let bitmap_len = (width as usize).div_ceil(8);
  let mut rag_body = Vec::with_capacity(9 + bitmap_len);
  rag_body.extend_from_slice(&1_u32.to_le_bytes());
  rag_body.push(0); // SEG_FLAG_RAGGED
  rag_body.extend_from_slice(&width.to_le_bytes());
  rag_body.resize(rag_body.len() + bitmap_len, 0xFF);
  let rag_frame = pack_crc_frame(b"TCF2", TierProfile::Hot, &rag_body, &policy, crc32c)
    .expect("pack compressed all-null ragged row");
  let err = TransitionBuffer::decode_segment_raw(&rag_frame)
    .expect_err("all-null wide ragged frame must fail decoded slot budget");
  assert_eq!(err.sqlstate(), "XX000");
}
