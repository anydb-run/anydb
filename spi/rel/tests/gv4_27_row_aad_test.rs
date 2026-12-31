//! GV4_27 isolation, checksum, and strict schema column-count regression tests.

use std::collections::BTreeMap;

use anydb_spi_kv::{CdcCursor, CommitRes};
use anydb_spi_rel::{
  Handle, PutMode, ROW_VERSION, RelErr, RelKey, RelResult, RelRow, RelScan, RelTxn, RowBatch,
  RowBuf, RowBuilder, RowBytes, RowRange, SchemaFence, ShardKey, SpiRowCodec, TenantRow,
  decode_spi_row_with_aad, encode_spi_row_with_aad, project_spi_row_with_aad, static_get_with,
  static_put_with,
};
use anydb_spi_type::{
  ColId, ColSchema, DatabaseId, Datum, KeyspaceId, OwnedDatum, RowCodec, RowKeyAad, RowRef,
  RowScratch, SchemaId, SchemaVer, SqlType, TableId, TenantId, Tso,
};
use hio_test_support::block_on_once as block_on;

const COL_A: ColId = ColId::new(1);
const COL_B: ColId = ColId::new(2);
const COL_C: ColId = ColId::new(3);
const SCHEMA: &[ColSchema] = &[
  ColSchema::new(COL_A, "a", SqlType::Uint8, true),
  ColSchema::new(COL_B, "b", SqlType::Text, true),
  ColSchema::new(COL_C, "c", SqlType::Int4, true),
];

fn aad<'a>(row_key: &'a [u8]) -> RowKeyAad<'a> {
  RowKeyAad::new(KeyspaceId::default(), row_key)
}

#[test]
fn gv4_27_row_version_is_distinct_from_row_v2() {
  assert_eq!(ROW_VERSION, 0xC0);
  assert_ne!(ROW_VERSION, 0xA0);
}

#[test]
fn gv4_27_schema_dense_bit_flip_and_key_swap_fail_checksum() {
  let ids = [COL_A, COL_B, COL_C];
  let vals = [Datum::Uint8(7), Datum::Text("alpha"), Datum::Int4(-9)];
  let row = RowRef::new(&ids, &vals);
  let key_1 = b"t\x00\x00\x00\x00\x00\x00\x04\x01r\x01";
  let key_2 = b"t\x00\x00\x00\x00\x00\x00\x04\x01r\x02";
  let mut frame = Vec::new();
  SpiRowCodec
    .encode_row_with_aad(SCHEMA, &row, &mut frame, aad(key_1))
    .expect("encode dense frame");
  assert_eq!(frame[0] & 0xE0, ROW_VERSION);

  let mut scratch = RowScratch::new();
  let decoded = SpiRowCodec
    .decode_row_with_aad(SCHEMA, &frame, &[], &mut scratch, aad(key_1))
    .expect("decode dense frame");
  assert_eq!(decoded.get(COL_B), Some(Datum::Text("alpha")));

  for bit_idx in 0..frame.len() * 8 {
    let mut corrupt = frame.clone();
    corrupt[bit_idx / 8] ^= 1 << (bit_idx % 8);
    assert!(
      SpiRowCodec
        .decode_row_with_aad(SCHEMA, &corrupt, &[], &mut scratch, aad(key_1))
        .is_err(),
      "bit flip at bit {bit_idx} must be rejected"
    );
  }

  let err = SpiRowCodec
    .decode_row_with_aad(SCHEMA, &frame, &[], &mut scratch, aad(key_2))
    .expect_err("AAD key swap must fail");
  assert!(err.to_string().contains("checksum mismatch"), "{err}");
}

#[test]
fn gv4_27_self_contained_static_row_aad_binding_and_legacy_rejection() {
  let aad_1 = aad(b"s\x08\x00\x00\x00\x00\x00\x00\x00\x01\x00\x00\x00\x00\x00\x00\x00\x00\x3c\x00r\x00\x00\x00\x00\x00\x00\x00\x01");
  let aad_2 = aad(b"s\x08\x00\x00\x00\x00\x00\x00\x00\x01\x00\x00\x00\x00\x00\x00\x00\x00\x3c\x00r\x00\x00\x00\x00\x00\x00\x00\x02");

  let mut row_buf = Vec::new();
  {
    let mut builder = RowBuilder::new_with_aad(&mut row_buf, aad_1);
    builder.start_row(3);
    builder.push_col(COL_A, Datum::Uint8(42)).unwrap();
    builder.push_col(COL_B, Datum::Text("secret")).unwrap();
    builder.push_col(COL_C, Datum::Int4(5)).unwrap();
  }
  assert_eq!(row_buf[0] & 0xE0, ROW_VERSION);
  assert_eq!(row_buf[row_buf.len() - 13], 0x0a);

  let mut scratch = RowScratch::new();
  SpiRowCodec
    .decode_row_with_aad(&[], &row_buf, &[], &mut scratch, aad_1)
    .expect("matching AAD decodes");
  let err = SpiRowCodec
    .decode_row_with_aad(&[], &row_buf, &[], &mut scratch, aad_2)
    .expect_err("swapped physical key must fail");
  assert!(err.to_string().contains("checksum mismatch"), "{err}");

  // Flip one bit anywhere in the stored row and require rejection.
  for bit_idx in 0..row_buf.len() * 8 {
    let mut corrupt = row_buf.clone();
    corrupt[bit_idx / 8] ^= 1 << (bit_idx % 8);
    assert!(
      SpiRowCodec
        .decode_row_with_aad(&[], &corrupt, &[], &mut scratch, aad_1)
        .is_err(),
      "bit flip at bit {bit_idx} must be rejected"
    );
  }

  // Legacy tail-less frame (no checksum trailer) is rejected without fallback.
  let old_frame = &row_buf[..row_buf.len() - 13];
  assert!(
    SpiRowCodec
      .decode_row_with_aad(&[], old_frame, &[], &mut scratch, aad_1)
      .is_err()
  );
  assert!(decode_spi_row_with_aad(old_frame, aad_1).is_err());

  // Legacy 0xA0 version header is rejected as well.
  let mut old_version = row_buf.clone();
  old_version[0] = (old_version[0] & 0x1F) | 0xA0;
  assert!(
    SpiRowCodec
      .decode_row_with_aad(&[], &old_version, &[], &mut scratch, aad_1)
      .is_err()
  );

  let cols = [
    (COL_A, OwnedDatum::Uint8(1)),
    (COL_B, OwnedDatum::Text("x".into())),
    (COL_C, OwnedDatum::Int4(2)),
  ];
  let encoded = encode_spi_row_with_aad(&cols, aad_1).expect("encode keyed row");
  let decoded = decode_spi_row_with_aad(&encoded, aad_1).expect("decode keyed row");
  assert_eq!(decoded.len(), 3);
  assert!(decode_spi_row_with_aad(&encoded, aad_2).is_err());
}

#[test]
fn gv4_27_schema_dense_rejects_missing_trailing_columns_without_projection() {
  let short_schema = &SCHEMA[..2];
  let ids = [COL_A, COL_B];
  let vals = [Datum::Uint8(1), Datum::Text("v")];
  let row = RowRef::new(&ids, &vals);
  let mut frame = Vec::new();
  SpiRowCodec
    .encode_row(short_schema, &row, &mut frame)
    .unwrap();
  let mut scratch = RowScratch::new();

  let err = SpiRowCodec
    .decode_row(SCHEMA, &frame, &[], &mut scratch)
    .expect_err("missing trailing column must fail without projection");
  assert!(
    err
      .to_string()
      .contains("row column count does not match schema"),
    "{err}"
  );

  let projected = SpiRowCodec
    .decode_row(SCHEMA, &frame, &[COL_A], &mut scratch)
    .expect("explicit projection may read a prefix frame");
  assert_eq!(projected.len(), 1);
  assert_eq!(projected.get(COL_A), Some(Datum::Uint8(1)));
}

#[test]
fn gv4_27_project_spi_row_with_aad_rejects_bit_flip_aad_and_legacy_frames() {
  let cols = [
    (COL_A, OwnedDatum::Uint8(9)),
    (COL_B, OwnedDatum::Text("proj".into())),
    (COL_C, OwnedDatum::Int4(-3)),
  ];
  let aad_1 = aad(b"t\x00\x00\x00\x00\x00\x00\x04\x01r\x01");
  let aad_2 = aad(b"t\x00\x00\x00\x00\x00\x00\x04\x01r\x02");
  let raw = encode_spi_row_with_aad(&cols, aad_1).expect("encode keyed frame");

  let projected =
    project_spi_row_with_aad(&raw, &[COL_A, COL_C], aad_1).expect("project keyed frame");
  let decoded = decode_spi_row_with_aad(&projected, aad_1).expect("decode projected frame");
  assert_eq!(
    decoded.iter().map(|(col, _)| *col).collect::<Vec<_>>(),
    vec![COL_A, COL_C]
  );

  let err = project_spi_row_with_aad(&raw, &[COL_A], aad_2)
    .expect_err("AAD mismatch must reject projection");
  assert!(err.to_string().contains("checksum mismatch"), "{err}");

  for bit_idx in 0..raw.len() * 8 {
    let mut corrupt = raw.clone();
    corrupt[bit_idx / 8] ^= 1 << (bit_idx % 8);
    assert!(
      project_spi_row_with_aad(&corrupt, &[], aad_1).is_err(),
      "bit flip at bit {bit_idx} must be rejected"
    );
  }

  let old_frame = &raw[..raw.len() - 13];
  assert!(project_spi_row_with_aad(old_frame, &[], aad_1).is_err());

  let mut old_version = raw.clone();
  old_version[0] = (old_version[0] & 0x1F) | 0xA0;
  assert!(project_spi_row_with_aad(&old_version, &[], aad_1).is_err());
}

type SwapSlot = (TableId, Vec<u8>, Vec<u8>);

struct EmptyScan;

impl RelScan for EmptyScan {
  async fn next_batch(&mut self, out: &mut RowBatch, _limit: usize) -> RelResult<usize> {
    out.clear();
    Ok(0)
  }
}

struct SwapTxn {
  store: BTreeMap<SwapSlot, Vec<u8>>,
}

impl SwapTxn {
  fn new() -> Self {
    Self {
      store: BTreeMap::new(),
    }
  }

  fn slot(table: TableId, shard: &ShardKey, handle: &Handle) -> SwapSlot {
    (table, shard.as_slice().to_vec(), handle.as_slice().to_vec())
  }

  fn swap_values(&mut self, left: SwapSlot, right: SwapSlot) {
    let left_val = self.store.get(&left).cloned().expect("left slot");
    let right_val = self.store.get(&right).cloned().expect("right slot");
    self.store.insert(left, right_val);
    self.store.insert(right, left_val);
  }
}

impl RelTxn for SwapTxn {
  type Scan<'a>
    = EmptyScan
  where
    Self: 'a;

  fn start_ts(&self) -> Tso {
    Tso::new(CdcCursor::ZERO.commit_ts)
  }

  async fn get(
    &self,
    table: TableId,
    shard: &ShardKey,
    handle: &Handle,
    _col_li: &[ColId],
  ) -> RelResult<Option<RowBuf>> {
    let slot = Self::slot(table, shard, handle);
    match self.store.get(&slot) {
      Some(val) => Ok(Some(RowBuf::from_part(
        shard.as_slice(),
        handle.as_slice(),
        val,
      )?)),
      None => Ok(None),
    }
  }

  async fn scan(&self, _table: TableId, _range: &RowRange) -> RelResult<Self::Scan<'_>> {
    Ok(EmptyScan)
  }

  async fn put(
    &mut self,
    table: TableId,
    shard: &ShardKey,
    row: RowBytes<'_>,
    _mode: PutMode,
  ) -> RelResult<()> {
    self.store.insert(
      Self::slot(table, shard, &Handle::new(row.handle)),
      row.val.to_vec(),
    );
    Ok(())
  }

  async fn delete(&mut self, table: TableId, shard: &ShardKey, handle: &Handle) -> RelResult<()> {
    self.store.remove(&Self::slot(table, shard, handle));
    Ok(())
  }

  fn schema_fence(&self) -> SchemaFence {
    SchemaFence::new(
      TenantId::ROOT,
      DatabaseId::new(1),
      SchemaId::new(1),
      TableId::new(1),
      SchemaVer::new(1),
    )
  }

  async fn commit(self) -> RelResult<CommitRes> {
    Ok(CommitRes {
      commit_ts: CdcCursor::ZERO.commit_ts,
    })
  }

  async fn rollback(self) -> RelResult<()> {
    Ok(())
  }
}

#[test]
fn gv4_27_static_put_get_swap_rejects_mismatched_physical_key() {
  block_on(Box::pin(async {
    let mut txn = SwapTxn::new();
    let row_1 = TenantRow {
      tenant_id: 1,
      name: "alpha".into(),
      ..TenantRow::default()
    };
    let row_2 = TenantRow {
      tenant_id: 2,
      name: "beta".into(),
      ..TenantRow::default()
    };
    let mut buf = Vec::new();
    static_put_with::<TenantRow, _>(&mut txn, &row_1, &mut buf)
      .await
      .expect("put row 1");
    static_put_with::<TenantRow, _>(&mut txn, &row_2, &mut buf)
      .await
      .expect("put row 2");

    let key_1 = row_1.key();
    let key_2 = row_2.key();
    let mut scratch = RowScratch::new();
    let loaded = static_get_with::<TenantRow, _>(&txn, &key_1, &mut scratch)
      .await
      .expect("get row 1")
      .expect("row 1 present");
    assert_eq!(loaded, row_1);

    let slot_1 = SwapTxn::slot(TenantRow::TABLE, &key_1.shard_key(), &key_1.to_handle());
    let slot_2 = SwapTxn::slot(TenantRow::TABLE, &key_2.shard_key(), &key_2.to_handle());
    txn.swap_values(slot_1, slot_2);

    let err = static_get_with::<TenantRow, _>(&txn, &key_1, &mut scratch)
      .await
      .expect_err("swapped physical row bytes must be rejected");
    let err = match err {
      RelErr::TypeMismatch(msg) => msg.to_string(),
      other => panic!("expected TypeMismatch, got {other}"),
    };
    assert!(err.contains("checksum mismatch"), "{err}");
  }));
}
