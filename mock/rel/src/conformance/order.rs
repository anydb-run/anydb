//! Index key ordering and bounded range conformance checks.

use core::result::Result as CoreResult;

use anydb_spi_kv::KvErr;
use anydb_spi_rel::{
  Handle, IndexRange, PutMode, RelErr, RelIndex, RelResult, RelTxn, RowBytes, ShardKey,
  encode_spi_row,
};
use anydb_spi_type::{
  ColId, CompactI128, CompactU128, Datum, IndexId, InetAddr, OwnedDatum, OwnedDecimal, OwnedJsonb,
  SqlInterval, TableId, UuidBytes,
};

use super::check;

/// Ordered test groups covering every [`Datum`] variant in strict ascending `ordkey` byte order.
pub fn all_datum_ordered_groups() -> Vec<(&'static str, Vec<OwnedDatum>)> {
  vec![
    ("Null", vec![OwnedDatum::Null]),
    (
      "Bool",
      vec![OwnedDatum::Bool(false), OwnedDatum::Bool(true)],
    ),
    (
      "Int1",
      vec![
        OwnedDatum::Int1(i8::MIN),
        OwnedDatum::Int1(-1),
        OwnedDatum::Int1(0),
        OwnedDatum::Int1(i8::MAX),
      ],
    ),
    (
      "Uint1",
      vec![
        OwnedDatum::Uint1(0),
        OwnedDatum::Uint1(1),
        OwnedDatum::Uint1(u8::MAX),
      ],
    ),
    (
      "Int2",
      vec![
        OwnedDatum::Int2(i16::MIN),
        OwnedDatum::Int2(-1),
        OwnedDatum::Int2(0),
        OwnedDatum::Int2(i16::MAX),
      ],
    ),
    (
      "Uint2",
      vec![
        OwnedDatum::Uint2(0),
        OwnedDatum::Uint2(42),
        OwnedDatum::Uint2(u16::MAX),
      ],
    ),
    (
      "Int4",
      vec![
        OwnedDatum::Int4(i32::MIN),
        OwnedDatum::Int4(-1),
        OwnedDatum::Int4(0),
        OwnedDatum::Int4(i32::MAX),
      ],
    ),
    (
      "Uint4",
      vec![
        OwnedDatum::Uint4(0),
        OwnedDatum::Uint4(1024),
        OwnedDatum::Uint4(u32::MAX),
      ],
    ),
    (
      "Int8",
      vec![
        OwnedDatum::Int8(i64::MIN),
        OwnedDatum::Int8(-1),
        OwnedDatum::Int8(0),
        OwnedDatum::Int8(i64::MAX),
      ],
    ),
    (
      "Uint8",
      vec![
        OwnedDatum::Uint8(0),
        OwnedDatum::Uint8(999),
        OwnedDatum::Uint8(u64::MAX),
      ],
    ),
    (
      "Int128",
      vec![
        OwnedDatum::Int128(CompactI128::from_i128(i128::MIN)),
        OwnedDatum::Int128(CompactI128::from_i128(-1)),
        OwnedDatum::Int128(CompactI128::from_i128(0)),
        OwnedDatum::Int128(CompactI128::from_i128(i128::MAX)),
      ],
    ),
    (
      "Uint128",
      vec![
        OwnedDatum::Uint128(CompactU128::from_u128(0)),
        OwnedDatum::Uint128(CompactU128::from_u128(1)),
        OwnedDatum::Uint128(CompactU128::from_u128(u128::MAX)),
      ],
    ),
    (
      "Float4",
      vec![
        OwnedDatum::Float4(f32::NEG_INFINITY),
        OwnedDatum::Float4(-12.5),
        OwnedDatum::Float4(-0.0),
        OwnedDatum::Float4(0.0),
        OwnedDatum::Float4(12.5),
        OwnedDatum::Float4(f32::INFINITY),
      ],
    ),
    (
      "Float8",
      vec![
        OwnedDatum::Float8(f64::NEG_INFINITY),
        OwnedDatum::Float8(-12.5),
        OwnedDatum::Float8(-0.0),
        OwnedDatum::Float8(0.0),
        OwnedDatum::Float8(12.5),
        OwnedDatum::Float8(f64::INFINITY),
      ],
    ),
    (
      "Text",
      vec![
        OwnedDatum::Text("".into()),
        OwnedDatum::Text("\0a".into()),
        OwnedDatum::Text("a".into()),
        OwnedDatum::Text("a\0b".into()),
        OwnedDatum::Text("b".into()),
      ],
    ),
    (
      "Bytea",
      vec![
        OwnedDatum::Bytea(Box::from(&b""[..])),
        OwnedDatum::Bytea(Box::from(&b"\x00"[..])),
        OwnedDatum::Bytea(Box::from(&b"\x00\x01"[..])),
        OwnedDatum::Bytea(Box::from(&b"\xff"[..])),
      ],
    ),
    (
      "Uuid",
      vec![
        OwnedDatum::Uuid(UuidBytes::new([0; 16])),
        OwnedDatum::Uuid(UuidBytes::new([
          0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1,
        ])),
        OwnedDatum::Uuid(UuidBytes::new([0xff; 16])),
      ],
    ),
    (
      "Timestamp",
      vec![
        OwnedDatum::Timestamp(-1_000_000),
        OwnedDatum::Timestamp(0),
        OwnedDatum::Timestamp(1_000_000),
      ],
    ),
    (
      "Date",
      vec![
        OwnedDatum::Date(-365),
        OwnedDatum::Date(0),
        OwnedDatum::Date(365),
      ],
    ),
    (
      "Time",
      vec![
        OwnedDatum::Time(0),
        OwnedDatum::Time(43_200_000_000),
        OwnedDatum::Time(86_399_999_999),
      ],
    ),
    (
      "TimeTz",
      vec![
        OwnedDatum::TimeTz(100, -3600),
        OwnedDatum::TimeTz(100, 0),
        OwnedDatum::TimeTz(200, 0),
      ],
    ),
    (
      "Interval",
      vec![
        OwnedDatum::Interval(SqlInterval {
          month: -1,
          day: 0,
          micro: 0,
        }),
        OwnedDatum::Interval(SqlInterval {
          month: 0,
          day: 1,
          micro: 0,
        }),
        OwnedDatum::Interval(SqlInterval {
          month: 0,
          day: 1,
          micro: 500,
        }),
      ],
    ),
    (
      "Vector",
      vec![
        OwnedDatum::Vector(Box::from([-1.0_f32, 0.0])),
        OwnedDatum::Vector(Box::from([0.0_f32, 1.0])),
        OwnedDatum::Vector(Box::from([1.0_f32, 2.0])),
      ],
    ),
    (
      "Oid",
      vec![
        OwnedDatum::Oid(0),
        OwnedDatum::Oid(100),
        OwnedDatum::Oid(u32::MAX),
      ],
    ),
    (
      "Jsonb",
      vec![
        OwnedDatum::Jsonb(OwnedJsonb::from(vec![0x00, 0x01])),
        OwnedDatum::Jsonb(OwnedJsonb::from(vec![0x01, 0x02])),
        OwnedDatum::Jsonb(OwnedJsonb::from(vec![0x02, 0x00])),
      ],
    ),
    (
      "Inet",
      vec![
        OwnedDatum::Inet(InetAddr::V4 {
          addr: [10, 0, 0, 1],
          prefix: 24,
        }),
        OwnedDatum::Inet(InetAddr::V4 {
          addr: [192, 168, 1, 1],
          prefix: 24,
        }),
        OwnedDatum::Inet(InetAddr::V6 {
          addr: [0; 16],
          prefix: 64,
        }),
        OwnedDatum::Inet(InetAddr::V6 {
          addr: [0xff; 16],
          prefix: 128,
        }),
      ],
    ),
    (
      "Numeric",
      vec![
        OwnedDatum::Numeric(OwnedDecimal::from(vec![0x00])),
        OwnedDatum::Numeric(OwnedDecimal::from(vec![3, 1, 0x75, 0xFA])),
        OwnedDatum::Numeric(OwnedDecimal::from(vec![2, 1, 0x7E, 0xFA])),
        OwnedDatum::Numeric(OwnedDecimal::from(vec![1, 0, 0x80])),
        OwnedDatum::Numeric(OwnedDecimal::from(vec![2, 1, 0x81, 0x05])),
        OwnedDatum::Numeric(OwnedDecimal::from(vec![2, 0, 0x8A])),
        OwnedDatum::Numeric(OwnedDecimal::from(vec![0xFE])),
        OwnedDatum::Numeric(OwnedDecimal::from(vec![0xFF])),
      ],
    ),
  ]
}

/// Function signature encoding borrowed key datums into order-preserving bytes.
pub type EncodeKeyFn = fn(&[Datum<'_>], &mut Vec<u8>) -> RelResult<()>;

/// Target fixture parameters for [`verify_rel_index_all_datum_range_order`].
pub struct DatumOrderTarget<'a> {
  /// Key encoder matching the target engine's `ordkey` index layout.
  pub encode_key: EncodeKeyFn,
  /// Target relational table identifier.
  pub table: TableId,
  /// Non-unique secondary index identifier.
  pub index: IndexId,
  /// Primary-key `int8` column identifier.
  pub pk_col: ColId,
  /// Indexed value column identifier.
  pub val_col: ColId,
  /// Colocation shard key.
  pub shard: &'a ShardKey,
}

/// Verifies [`RelIndex::range`] deterministic ordering across all 28 [`Datum`] variants.
///
/// Inserts all values in reverse order so handle insertion order opposes key order, then
/// verifies full forward scan, full reverse scan, and per-variant half-open `[first, last)`
/// bounded scans. Returns the full forward-ordered handle list for cross-engine comparison.
pub async fn verify_rel_index_all_datum_range_order<T: RelTxn, I: RelIndex>(
  txn: &mut T,
  index_reader: &I,
  target: &DatumOrderTarget<'_>,
) -> CoreResult<Vec<Handle>, Box<str>> {
  let group_li = all_datum_ordered_groups();
  let mut flat_li: Vec<(&'static str, OwnedDatum, Handle)> = Vec::new();
  let mut next_id = 1_i64;
  for (label, val_li) in &group_li {
    for val in val_li {
      flat_li.push((*label, val.clone(), Handle::from_i64(next_id)));
      next_id += 1;
    }
  }

  for (_, val, handle) in flat_li.iter().rev() {
    let pk_val = OwnedDatum::Int8(
      handle
        .as_i64()
        .ok_or_else(|| Box::<str>::from("expected i64 handle"))?,
    );
    let encoded = encode_spi_row(&[(target.pk_col, pk_val), (target.val_col, val.clone())])
      .map_err(|err| format!("encode_spi_row failed: {err}"))?;
    txn
      .put(
        target.table,
        target.shard,
        RowBytes::new(handle.as_slice(), &encoded),
        PutMode::Insert,
      )
      .await
      .map_err(|err| format!("insert failed: {err}"))?;
  }

  let expected_fwd: Vec<Handle> = flat_li.iter().map(|(_, _, h)| h.clone()).collect();
  let fwd_hits = index_reader
    .range(
      txn,
      target.table,
      target.index,
      &IndexRange::forward(target.shard.clone(), Vec::new(), Vec::new(), usize::MAX),
    )
    .await
    .map_err(|err| format!("forward full range scan failed: {err}"))?;
  check(
    fwd_hits == expected_fwd,
    "forward range scan order across all Datum variants mismatched expected ordkey order",
  )?;

  let mut expected_rev = expected_fwd.clone();
  expected_rev.reverse();
  let rev_hits = index_reader
    .range(
      txn,
      target.table,
      target.index,
      &IndexRange::reverse(target.shard.clone(), Vec::new(), Vec::new(), usize::MAX),
    )
    .await
    .map_err(|err| format!("reverse full range scan failed: {err}"))?;
  check(
    rev_hits == expected_rev,
    "reverse range scan order across all Datum variants mismatched expected ordkey order",
  )?;

  let mut offset = 0usize;
  for (label, val_li) in &group_li {
    let cnt = val_li.len();
    if cnt >= 2 {
      let mut start_key = Vec::new();
      let mut end_key = Vec::new();
      (target.encode_key)(&[val_li[0].as_datum()], &mut start_key)
        .map_err(|err| format!("encode start key failed: {err}"))?;
      (target.encode_key)(&[val_li[cnt - 1].as_datum()], &mut end_key)
        .map_err(|err| format!("encode end key failed: {err}"))?;
      let slice_hits = index_reader
        .range(
          txn,
          target.table,
          target.index,
          &IndexRange::forward(target.shard.clone(), start_key, end_key, usize::MAX),
        )
        .await
        .map_err(|err| format!("bounded range scan failed for {label}: {err}"))?;
      let expected_slice = &expected_fwd[offset..offset + cnt - 1];
      check(
        slice_hits == expected_slice,
        format!("half-open bounded range scan failed for Datum::{label}"),
      )?;
    }
    offset += cnt;
  }

  Ok(fwd_hits)
}

/// Verifies bounded forward/reverse `[start, end)` range scans on a unique index (`RV13_01`).
pub async fn verify_rel_unique_index_bounded_range<R: RelIndex, T: RelTxn>(
  index_reader: &R,
  txn: &T,
  target: &DatumOrderTarget<'_>,
  keys: &[&str],
  expected_handles: &[Handle],
) -> CoreResult<(), Box<str>> {
  let (Some(first), Some(last)) = (keys.get(1), keys.last()) else {
    return Err("need at least 3 sorted keys for unique bounded range check".into());
  };
  let (mut start, mut end) = (Vec::new(), Vec::new());
  (target.encode_key)(&[Datum::Text(first)], &mut start).map_err(|e| format!("{e}"))?;
  (target.encode_key)(&[Datum::Text(last)], &mut end).map_err(|e| format!("{e}"))?;
  let want = &expected_handles[1..keys.len() - 1];
  let fwd_req = IndexRange::forward(target.shard.clone(), start.clone(), end.clone(), usize::MAX);
  let fwd = index_reader
    .range(txn, target.table, target.index, &fwd_req)
    .await
    .map_err(|e| format!("{e}"))?;
  check(
    fwd == want,
    "unique bounded forward range returned wrong handles",
  )?;
  let rev_req = IndexRange::reverse(target.shard.clone(), start.clone(), end.clone(), usize::MAX);
  let rev = index_reader
    .range(txn, target.table, target.index, &rev_req)
    .await
    .map_err(|e| format!("{e}"))?;
  let want_rev: Vec<Handle> = want.iter().rev().cloned().collect();
  check(
    rev == want_rev,
    "unique bounded reverse range returned wrong handles",
  )?;

  let equal_req = IndexRange::forward(
    target.shard.clone(),
    start.clone(),
    start.clone(),
    usize::MAX,
  );
  let equal = index_reader
    .range(txn, target.table, target.index, &equal_req)
    .await
    .map_err(|e| format!("{e}"))?;
  check(
    equal.is_empty(),
    "empty half-open [k, k) range must return no handles",
  )?;

  let inv_req = IndexRange::forward(target.shard.clone(), end, start, usize::MAX);
  let inv = index_reader
    .range(txn, target.table, target.index, &inv_req)
    .await;
  check(
    matches!(inv, Err(RelErr::Kv(err)) if matches!(err.as_ref(), KvErr::InvalidRange)),
    "inverted unique range start > end must return KvErr::InvalidRange",
  )
}

/// Verifies `RelIndex::range` includes NULL keys in `(key, handle)` order when
/// `unique = true, null_not_distinct = false` and respects `limit` across `b'u'` and `b'n'` bands.
pub async fn verify_rel_unique_index_null_range<R: RelIndex, T: RelTxn>(
  index_reader: &R,
  txn: &T,
  table: TableId,
  index: IndexId,
  shard: &ShardKey,
  expected_fwd: &[Handle],
) -> CoreResult<(), Box<str>> {
  let full_fwd = index_reader
    .range(
      txn,
      table,
      index,
      &IndexRange::forward(shard.clone(), Vec::new(), Vec::new(), usize::MAX),
    )
    .await
    .map_err(|e| format!("{e}"))?;
  check(
    full_fwd == expected_fwd,
    "unique index full forward range including NULLs mismatched expected handles",
  )?;

  let full_rev = index_reader
    .range(
      txn,
      table,
      index,
      &IndexRange::reverse(shard.clone(), Vec::new(), Vec::new(), usize::MAX),
    )
    .await
    .map_err(|e| format!("{e}"))?;
  let expected_rev: Vec<Handle> = expected_fwd.iter().rev().cloned().collect();
  check(
    full_rev == expected_rev,
    "unique index full reverse range including NULLs mismatched expected handles",
  )?;

  if expected_fwd.len() >= 2 {
    let cap = expected_fwd.len() - 1;
    let limited_fwd = index_reader
      .range(
        txn,
        table,
        index,
        &IndexRange::forward(shard.clone(), Vec::new(), Vec::new(), cap),
      )
      .await
      .map_err(|e| format!("{e}"))?;
    check(
      limited_fwd == expected_fwd[..cap],
      "unique index limited forward range across NULLs mismatched",
    )?;
    let limited_rev = index_reader
      .range(
        txn,
        table,
        index,
        &IndexRange::reverse(shard.clone(), Vec::new(), Vec::new(), cap),
      )
      .await
      .map_err(|e| format!("{e}"))?;
    check(
      limited_rev == expected_rev[..cap],
      "unique index limited reverse range across NULLs mismatched",
    )?;
  }
  Ok(())
}
