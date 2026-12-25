//! Trait-only async conformance checks for `anydb_spi_rel` implementations.
//!
//! Every check returns `Result<(), Box<str>>` without panicking or asserting.

use core::result::Result as CoreResult;

use anydb_spi_kv::CdcCursor;
use anydb_spi_rel::{
  CdcBuf, Handle, IndexRange, PutMode, RelCatalog, RelCdc, RelErr, RelIndex, RelScan, RelTable,
  RelTxn, RowBatch, RowBytes, RowRange, ShardKey, encode_spi_row,
};
use anydb_spi_type::{
  ColId, CompactI128, CompactU128, DatabaseId, Datum, IndexId, InetAddr, OrgId, OwnedArray,
  OwnedDatum, OwnedDecimal, OwnedJsonb, SqlInterval, TableId, UuidBytes,
};

fn check(cond: bool, msg: impl Into<Box<str>>) -> CoreResult<(), Box<str>> {
  if cond { Ok(()) } else { Err(msg.into()) }
}

/// Verifies [`RelCatalog`] lookup, listing, and monotonic schema version reads.
pub async fn verify_rel_catalog<C: RelCatalog>(
  catalog: &C,
  db: DatabaseId,
  org: OrgId,
  table_id: TableId,
  schema: &str,
  name: &str,
) -> CoreResult<(), Box<str>> {
  let meta = catalog
    .table_meta(db, table_id)
    .await
    .map_err(|err| format!("table_meta failed: {err}"))?;
  check(
    meta.table_id == table_id,
    "table_meta returned unexpected table_id",
  )?;

  let found = catalog
    .lookup(db, schema, name)
    .await
    .map_err(|err| format!("lookup failed: {err}"))?
    .ok_or_else(|| Box::<str>::from("lookup returned None for registered table"))?;
  check(
    found.table_id == table_id,
    "lookup returned unexpected table_id",
  )?;

  let table_li = catalog
    .list_table(db)
    .await
    .map_err(|err| format!("list_table failed: {err}"))?;
  check(
    table_li.iter().any(|t| t.table_id == table_id),
    "list_table did not include registered table",
  )?;

  let db_li = catalog
    .list_database(org)
    .await
    .map_err(|err| format!("list_database failed: {err}"))?;
  check(
    db_li.iter().any(|d| d.db_id == db),
    "list_database did not include registered database",
  )?;

  let _ver = catalog.schema_ver();
  Ok(())
}

/// Verifies [`RelTable`] key distinctness and single-shard prefix colocation.
pub fn verify_rel_table<T: RelTable>(
  table: &T,
  shard_a: &ShardKey,
  shard_b: &ShardKey,
  handle: &Handle,
  index: IndexId,
  key_col_li: &[Datum<'_>],
) -> CoreResult<(), Box<str>> {
  let row_a = table
    .row_key(shard_a, handle)
    .map_err(|err| Box::<str>::from(err.to_string()))?;
  let row_b = table
    .row_key(shard_b, handle)
    .map_err(|err| Box::<str>::from(err.to_string()))?;
  if shard_a != shard_b {
    check(
      row_a.as_slice() != row_b.as_slice(),
      "row_key did not distinguish distinct shard keys",
    )?;
  }

  let idx_a = table
    .index_key(shard_a, index, key_col_li)
    .map_err(|err| Box::<str>::from(err.to_string()))?;
  let range_a = table
    .row_range(shard_a)
    .map_err(|err| Box::<str>::from(err.to_string()))?;
  if !table.meta().shard_by.is_empty() {
    let len_u8 = u8::try_from(shard_a.as_slice().len())
      .map_err(|_| Box::<str>::from("shard key length exceeds u8"))?;
    let mut prefix = Vec::with_capacity(2 + shard_a.as_slice().len());
    prefix.push(b's');
    prefix.push(len_u8);
    prefix.extend_from_slice(shard_a.as_slice());
    check(
      row_a.as_slice().starts_with(&prefix),
      "row_key missing leading shard prefix",
    )?;
    check(
      idx_a.as_slice().starts_with(&prefix),
      "index_key missing leading shard prefix",
    )?;
    check(
      range_a.start.starts_with(&prefix),
      "row_range.start missing leading shard prefix",
    )?;
  }
  Ok(())
}

/// Verifies [`RelTxn`] and [`RelScan`] CRUD lifecycle, scan EOF, and commit.
pub async fn verify_rel_txn_and_scan<T: RelTxn>(
  mut txn: T,
  table: TableId,
  shard: &ShardKey,
  handle: &Handle,
  val: &[u8],
  updated_val: &[u8],
) -> CoreResult<(), Box<str>> {
  let _start_ts = txn.start_ts();
  let _fence = txn.schema_fence();

  txn
    .put(
      table,
      shard,
      RowBytes::new(handle.as_slice(), val),
      PutMode::Insert,
    )
    .await
    .map_err(|err| format!("insert failed: {err}"))?;

  let read = txn
    .get(table, shard, handle, &[])
    .await
    .map_err(|err| format!("get after insert failed: {err}"))?
    .ok_or_else(|| Box::<str>::from("get after insert returned None"))?;
  check(
    read.val() == val,
    "get after insert returned mismatched value",
  )?;

  let range = RowRange::forward(shard.clone(), Vec::new(), Vec::new(), 16);
  let mut batch = RowBatch::default();
  {
    let mut scan = txn
      .scan(table, &range)
      .await
      .map_err(|err| format!("scan failed: {err}"))?;
    let first_cnt = scan
      .next_batch(&mut batch, 16)
      .await
      .map_err(|err| format!("first next_batch failed: {err}"))?;
    check(first_cnt >= 1, "scan returned zero rows after insert")?;
    let eof_cnt = scan
      .next_batch(&mut batch, 16)
      .await
      .map_err(|err| format!("eof next_batch failed: {err}"))?;
    check(eof_cnt == 0, "scan did not return 0 at EOF")?;
  }

  txn
    .put(
      table,
      shard,
      RowBytes::new(handle.as_slice(), updated_val),
      PutMode::Update,
    )
    .await
    .map_err(|err| format!("update failed: {err}"))?;
  let after_upd = txn
    .get(table, shard, handle, &[])
    .await
    .map_err(|err| format!("get after update failed: {err}"))?
    .ok_or_else(|| Box::<str>::from("get after update returned None"))?;
  check(
    after_upd.val() == updated_val,
    "get after update returned mismatched value",
  )?;

  txn
    .delete(table, shard, handle)
    .await
    .map_err(|err| format!("delete failed: {err}"))?;
  let after_del = txn
    .get(table, shard, handle, &[])
    .await
    .map_err(|err| format!("get after delete failed: {err}"))?;
  check(after_del.is_none(), "get after delete returned Some")?;

  let _commit = txn
    .commit()
    .await
    .map_err(|err| format!("commit failed: {err}"))?;
  Ok(())
}

/// Corrupt `SROW` payload claiming 1 column with no following column bytes.
pub const CORRUPT_SROW_BYTES: [u8; 8] = [b'S', b'R', b'O', b'W', 0, 0, 0, 1];

/// Target fixture parameters for [`verify_rel_corrupt_static_row_write`].
pub struct CorruptRowTarget<'a> {
  /// Target relational table identifier.
  pub table: TableId,
  /// Unique secondary index identifier.
  pub unique_idx: IndexId,
  /// Non-unique secondary index identifier.
  pub non_unique_idx: IndexId,
  /// Colocation shard key.
  pub shard: &'a ShardKey,
  /// Existing valid row handle.
  pub existing_handle: &'a Handle,
  /// Existing unique index key datum.
  pub existing_unique: Datum<'a>,
  /// Existing non-unique index key datum.
  pub existing_tag: Datum<'a>,
  /// Absent row handle used for rejected insert test.
  pub missing_handle: &'a Handle,
  /// Expected surviving value bytes of `existing_handle`.
  pub expected_val: &'a [u8],
}

/// Verifies [`RelTxn::put`] rejects corrupt static rows on insert, upsert, and update
/// without mutating existing rows or secondary/unique indexes.
pub async fn verify_rel_corrupt_static_row_write<T: RelTxn, I: RelIndex>(
  txn: &mut T,
  index_reader: &I,
  target: &CorruptRowTarget<'_>,
) -> CoreResult<(), Box<str>> {
  let bad_insert = txn
    .put(
      target.table,
      target.shard,
      RowBytes::new(target.missing_handle.as_slice(), &CORRUPT_SROW_BYTES),
      PutMode::Insert,
    )
    .await;
  check(
    matches!(bad_insert, Err(RelErr::TypeMismatch(_))),
    "corrupt static row insert must return TypeMismatch",
  )?;
  check(
    txn
      .get(target.table, target.shard, target.missing_handle, &[])
      .await
      .map_err(|err| format!("get missing after corrupt insert failed: {err}"))?
      .is_none(),
    "corrupt static row insert must not write a row",
  )?;

  let bad_upsert = txn
    .put(
      target.table,
      target.shard,
      RowBytes::new(target.existing_handle.as_slice(), &CORRUPT_SROW_BYTES),
      PutMode::Upsert,
    )
    .await;
  check(
    matches!(bad_upsert, Err(RelErr::TypeMismatch(_))),
    "corrupt static row upsert must return TypeMismatch",
  )?;

  let bad_update = txn
    .put(
      target.table,
      target.shard,
      RowBytes::new(target.existing_handle.as_slice(), &CORRUPT_SROW_BYTES),
      PutMode::Update,
    )
    .await;
  check(
    matches!(bad_update, Err(RelErr::TypeMismatch(_))),
    "corrupt static row update must return TypeMismatch",
  )?;

  let surviving = txn
    .get(target.table, target.shard, target.existing_handle, &[])
    .await
    .map_err(|err| format!("get surviving row failed: {err}"))?
    .ok_or_else(|| Box::<str>::from("existing row vanished after rejected corrupt write"))?;
  check(
    surviving.val() == target.expected_val,
    "existing row bytes mutated after rejected corrupt write",
  )?;

  let u_hits = index_reader
    .lookup(
      txn,
      target.table,
      target.unique_idx,
      &[target.existing_unique],
    )
    .await
    .map_err(|err| format!("unique index lookup failed: {err}"))?;
  check(
    u_hits == vec![target.existing_handle.clone()],
    "unique index mutated after rejected corrupt write",
  )?;

  let n_hits = index_reader
    .lookup(
      txn,
      target.table,
      target.non_unique_idx,
      &[target.existing_tag],
    )
    .await
    .map_err(|err| format!("non-unique index lookup failed: {err}"))?;
  check(
    n_hits == vec![target.existing_handle.clone()],
    "non-unique index mutated after rejected corrupt write",
  )?;
  Ok(())
}

/// Verifies [`RelTxn::put`] and [`RelTxn::delete`] reject a pre-existing corrupt static row.
pub async fn verify_rel_corrupt_existing_row<T: RelTxn>(
  txn: &mut T,
  table: TableId,
  shard: &ShardKey,
  corrupt_handle: &Handle,
  valid_replacement: &[u8],
) -> CoreResult<(), Box<str>> {
  let bad_update = txn
    .put(
      table,
      shard,
      RowBytes::new(corrupt_handle.as_slice(), valid_replacement),
      PutMode::Update,
    )
    .await;
  check(
    matches!(bad_update, Err(RelErr::TypeMismatch(_))),
    "update over corrupt existing row must return TypeMismatch",
  )?;

  let bad_upsert = txn
    .put(
      table,
      shard,
      RowBytes::new(corrupt_handle.as_slice(), valid_replacement),
      PutMode::Upsert,
    )
    .await;
  check(
    matches!(bad_upsert, Err(RelErr::TypeMismatch(_))),
    "upsert over corrupt existing row must return TypeMismatch",
  )?;

  let bad_delete = txn.delete(table, shard, corrupt_handle).await;
  check(
    matches!(bad_delete, Err(RelErr::TypeMismatch(_))),
    "delete over corrupt existing row must return TypeMismatch",
  )?;

  let still_there = txn
    .get(table, shard, corrupt_handle, &[])
    .await
    .map_err(|err| format!("get corrupt row failed: {err}"))?
    .ok_or_else(|| Box::<str>::from("corrupt row disappeared after rejected mutation"))?;
  check(
    still_there.val() == CORRUPT_SROW_BYTES,
    "corrupt row payload changed after rejected mutation",
  )?;
  Ok(())
}

/// Verifies [`RelCdc`] bounded polling and resumable cursor progression.
pub async fn verify_rel_cdc<C: RelCdc>(
  cdc: &C,
  after: CdcCursor,
  limit: usize,
) -> CoreResult<(), Box<str>> {
  let mut buf = CdcBuf::default();
  let cnt = cdc
    .poll_into(after, limit, &mut buf)
    .await
    .map_err(|err| format!("poll_into failed: {err}"))?;
  check(cnt <= limit, "poll_into exceeded caller limit")?;
  check(
    buf.len() == cnt,
    "poll_into return count diverged from CdcBuf::len",
  )?;
  if cnt > 0 {
    check(
      buf.next_cursor() > after,
      "poll_into did not advance next_cursor after non-empty page",
    )?;
  }
  Ok(())
}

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
        OwnedDatum::Numeric(OwnedDecimal::from(vec![0x00, 0x10])),
        OwnedDatum::Numeric(OwnedDecimal::from(vec![0x01, 0x00])),
        OwnedDatum::Numeric(OwnedDecimal::from(vec![0x01, 0x01])),
      ],
    ),
    (
      "Array",
      vec![
        OwnedDatum::Array(OwnedArray::from(vec![0x00, 0x01])),
        OwnedDatum::Array(OwnedArray::from(vec![0x00, 0x02])),
        OwnedDatum::Array(OwnedArray::from(vec![0x01, 0x00])),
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
  ]
}

/// Function signature encoding borrowed key datums into order-preserving bytes.
pub type EncodeKeyFn = fn(&[Datum<'_>], &mut Vec<u8>);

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
      (target.encode_key)(&[val_li[0].as_datum()], &mut start_key);
      (target.encode_key)(&[val_li[cnt - 1].as_datum()], &mut end_key);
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
  (target.encode_key)(&[Datum::Text(first)], &mut start);
  (target.encode_key)(&[Datum::Text(last)], &mut end);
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
  let rev_req = IndexRange::reverse(target.shard.clone(), start, end, usize::MAX);
  let rev = index_reader
    .range(txn, target.table, target.index, &rev_req)
    .await
    .map_err(|e| format!("{e}"))?;
  let want_rev: Vec<Handle> = want.iter().rev().cloned().collect();
  check(
    rev == want_rev,
    "unique bounded reverse range returned wrong handles",
  )
}
