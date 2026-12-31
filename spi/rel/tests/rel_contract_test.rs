mod if250_support;
mod sf15_proj;

use core::cell::Cell;

use anydb_spi_kv::{CdcCursor, CommitRes};
use anydb_spi_rel::{
  CdcBuf, Handle, IdRange, KeyBuilder, PutMode, RESOURCE_SCHEMA, RelErr, RelKey, RelResult, RelRow,
  RelScan, RelStaticTable, RelTxn, ResourceRow, RowBatch, RowBatchPushErr, RowBuf, RowBuilder,
  RowBytes, RowOp, RowRange, SchemaFence, ShardKey, SpiRowCodec, TENANT_SCHEMA, TenantRow,
  TenantRowKey, array_ref_from_bytes, decode_row_ref_with, decode_static_row_with_aad,
  encode_u64_array, get_bool, get_bytes, get_opt_bytes, get_str, get_u8, get_u16, get_u32, get_u64,
  static_get, static_get_with, static_put, static_put_with, static_row_aad_key,
};
use anydb_spi_type::{
  ColId, CommitTs, DatabaseId, Datum, DecodedRow, IndexId, KeyspaceId, RowKeyAad, RowScratch,
  SchemaId, SchemaVer, TableId, TenantId, Tso, TypeErr,
};
use hio_test_support::block_on_once as block_on;

use crate::if250_support::{If250Row, If250Store, If250Txn};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SampleKey {
  tenant_id: u64,
  id: i64,
}

impl RelKey for SampleKey {
  fn encode(&self, out: &mut KeyBuilder<'_>) {
    out.push_u64_be(self.tenant_id);
    out.push_i64_be(self.id);
  }
  fn decode(bytes: &[u8]) -> RelResult<Self> {
    let head: [u8; 8] = bytes
      .get(..8)
      .and_then(|s| s.try_into().ok())
      .ok_or_else(|| RelErr::TypeMismatch(Box::from("bad tenant")))?;
    let tail: [u8; 8] = bytes
      .get(8..16)
      .and_then(|s| s.try_into().ok())
      .ok_or_else(|| RelErr::TypeMismatch(Box::from("bad id")))?;
    Ok(Self {
      tenant_id: u64::from_be_bytes(head),
      id: (u64::from_be_bytes(tail) ^ (1u64 << 63)) as i64,
    })
  }

  fn shard_key(&self) -> ShardKey {
    ShardKey::from_u64(self.tenant_id)
  }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SampleRow {
  tenant_id: u64,
  id: i64,
  label: Option<String>,
  payload: Vec<u8>,
}

impl RelRow for SampleRow {
  const TABLE: TableId = TableId::new(42);
  type Key = SampleKey;
  fn key(&self) -> Self::Key {
    SampleKey {
      tenant_id: self.tenant_id,
      id: self.id,
    }
  }

  fn encode(&self, out: &mut RowBuilder<'_>) -> RelResult<()> {
    let mark = out.len();
    out.start_row(4);
    let res = (|| -> RelResult<()> {
      out.push_col(ColId::new(1), Datum::Uint8(self.tenant_id))?;
      out.push_col(ColId::new(2), Datum::Int8(self.id))?;
      match &self.label {
        Some(v) => out.push_col(ColId::new(3), Datum::Text(v))?,
        None => out.push_col(ColId::new(3), Datum::Null)?,
      }
      out.push_col(ColId::new(4), Datum::Bytea(&self.payload))?;
      Ok(())
    })();
    if res.is_err() {
      out.truncate(mark);
    }
    res
  }

  fn decode(row: &DecodedRow<'_>) -> RelResult<Self> {
    let Some(Datum::Uint8(tenant_id)) = row.get(ColId::new(1)) else {
      return Err(RelErr::TypeMismatch(Box::from("missing tenant_id")));
    };
    let Some(Datum::Int8(id)) = row.get(ColId::new(2)) else {
      return Err(RelErr::TypeMismatch(Box::from("missing id")));
    };
    let label = match row.get(ColId::new(3)) {
      None | Some(Datum::Null) => None,
      Some(Datum::Text(v)) => Some(v.to_owned()),
      Some(_) => return Err(RelErr::TypeMismatch(Box::from("bad label"))),
    };
    let Some(Datum::Bytea(payload)) = row.get(ColId::new(4)) else {
      return Err(RelErr::TypeMismatch(Box::from("missing payload")));
    };
    Ok(Self {
      tenant_id,
      id,
      label,
      payload: payload.to_vec(),
    })
  }
}

struct FailingEncodeRow {
  id: i64,
}

impl RelRow for FailingEncodeRow {
  const TABLE: TableId = TableId::new(43);
  type Key = SampleKey;
  fn key(&self) -> Self::Key {
    SampleKey {
      tenant_id: 1,
      id: self.id,
    }
  }

  fn encode(&self, out: &mut RowBuilder<'_>) -> RelResult<()> {
    let mark = out.len();
    out.start_row(2);
    out.push_col(ColId::new(1), Datum::Int8(self.id))?;
    out.truncate(mark);
    Err(RelErr::Type(Box::new(TypeErr::Overflow)))
  }
  fn decode(_row: &DecodedRow<'_>) -> RelResult<Self> {
    Err(RelErr::TypeMismatch(Box::from("unused")))
  }
}

pub struct EmptyScan;

impl RelScan for EmptyScan {
  async fn next_batch(&mut self, out: &mut RowBatch, _limit: usize) -> RelResult<usize> {
    out.clear();
    Ok(0)
  }
}

struct CountingTxn {
  stored: Option<Vec<u8>>,
  get_cnt: Cell<usize>,
  put_cnt: usize,
  put_modes: Vec<PutMode>,
}

impl CountingTxn {
  fn new(stored: Option<Vec<u8>>) -> Self {
    Self {
      stored,
      get_cnt: Cell::new(0),
      put_cnt: 0,
      put_modes: Vec::new(),
    }
  }
}

impl RelTxn for CountingTxn {
  type Scan<'a>
    = EmptyScan
  where
    Self: 'a;

  fn start_ts(&self) -> Tso {
    Tso::new(CdcCursor::ZERO.commit_ts)
  }

  async fn get(
    &self,
    _table: TableId,
    shard: &ShardKey,
    handle: &Handle,
    _col_li: &[ColId],
  ) -> RelResult<Option<RowBuf>> {
    self.get_cnt.set(self.get_cnt.get() + 1);
    match &self.stored {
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
    _table: TableId,
    _shard: &ShardKey,
    row: RowBytes<'_>,
    mode: PutMode,
  ) -> RelResult<()> {
    self.put_cnt += 1;
    self.put_modes.push(mode);
    self.stored = Some(row.val.to_vec());
    Ok(())
  }
  async fn delete(
    &mut self,
    _table: TableId,
    _shard: &ShardKey,
    _handle: &Handle,
  ) -> RelResult<()> {
    self.stored = None;
    Ok(())
  }

  fn schema_fence(&self) -> SchemaFence {
    SchemaFence::new(
      TenantId::ROOT,
      DatabaseId::new(1),
      SchemaId::new(1),
      TableId::new(42),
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
fn if28_id_range_checked_construction_and_wide_cross_sign_len() {
  let zero_max = IdRange::new(i64::MAX, 0).expect("zero budget at i64::MAX is valid");
  assert!(zero_max.is_empty());
  assert_eq!(zero_max.start(), i64::MAX);
  assert_eq!(zero_max.end(), i64::MAX);
  assert_eq!(zero_max.len(), 0);

  let err = IdRange::new(i64::MAX, 1).expect_err("i64::MAX + 1 must report exhausted");
  assert_eq!(err, RelErr::AutoIdExhausted);
  let cross_sign = IdRange::new(-100, 250).expect("cross-sign range");
  assert_eq!(cross_sign.start(), -100);
  assert_eq!(cross_sign.end(), 150);
  assert_eq!(cross_sign.len(), 250);
  assert!(!cross_sign.is_empty());

  let max_budget = IdRange::new(i64::MIN, u32::MAX).expect("max u32 budget from i64::MIN");
  assert_eq!(max_budget.len(), u64::from(u32::MAX));
}

#[test]
fn if27_row_buf_row_batch_and_cdc_buf_invariants() {
  let buf = RowBuf::from_part(b"sh", b"hd", b"val").expect("row buf");
  assert_eq!(buf.shard(), b"sh");
  assert_eq!(buf.handle(), b"hd");
  assert_eq!(buf.val(), b"val");

  let mut batch = RowBatch::new();
  batch.try_push_row(b"s1", b"h1", b"v1").expect("push 1");
  batch.try_push_row(b"s2", b"h2", b"v2").expect("push 2");
  assert_eq!(batch.len(), 2);
  assert_eq!(batch.iter().count(), 2);
  assert_eq!(batch.get(0).expect("idx 0").val, b"v1");
  assert_eq!(batch.get(1).expect("idx 1").val, b"v2");
  assert!(batch.get(2).is_none());
  let mut tight = RowBatch::with_max_byte(6);
  tight.try_push_row(b"a", b"b", b"c").expect("fits");
  assert_eq!(
    tight.try_push_row(b"d", b"e", b"fgh"),
    Err(RowBatchPushErr::BatchFull)
  );
  assert_eq!(tight.iter().count(), 1);
}

#[test]
fn if84_cdc_buf_pure_plan_and_atomic_push() {
  let mut cdc = CdcBuf::new();
  cdc.set_commit_ts(CommitTs::from_part(10, 1));
  cdc.set_next_cursor(CdcCursor::new(CdcCursor::ZERO.commit_ts, 2));
  cdc
    .push_row_put(TableId::new(1), b"s", b"h1", b"v1")
    .expect("row put");
  cdc
    .push_row_delete(TableId::new(1), b"s", b"h2")
    .expect("row del");
  cdc
    .push_index_put(TableId::new(1), IndexId::new(2), b"k1", b"h1", b"v1")
    .expect("idx put");
  cdc
    .push_index_delete(TableId::new(1), IndexId::new(2), b"k2", b"h2")
    .expect("idx del");

  assert_eq!(cdc.row_len(), 2);
  assert_eq!(cdc.index_len(), 2);
  assert_eq!(cdc.row_iter().count(), 2);
  let rows: Vec<_> = cdc.row_iter().collect();
  assert_eq!(rows[0].op, RowOp::Put(b"v1"));
  assert_eq!(rows[1].op, RowOp::Delete);
  let batch = cdc.as_batch();
  assert_eq!(batch.index_li.len(), 2);
  assert_eq!(batch.index_li[0].op, RowOp::Put(b"v1"));
  assert_eq!(batch.index_li[1].op, RowOp::Delete);
}

#[test]
fn if40_if61_if68_static_row_codec_put_and_scratch_reuse() {
  let sample = SampleRow {
    tenant_id: 9,
    id: 77,
    label: Some("hello".into()),
    payload: vec![1, 2, 3, 4],
  };
  let mut independent_buf = Vec::new();
  sample
    .encode(&mut RowBuilder::new(&mut independent_buf))
    .expect("independent encode");
  // Buffer reuse after a failed encode preserves prior bytes and produces exact next row.
  let mut reused_buf = Vec::new();
  let mut builder = RowBuilder::new(&mut reused_buf);
  let fail_row = FailingEncodeRow { id: 5 };
  assert_eq!(
    fail_row.encode(&mut builder),
    Err(RelErr::Type(Box::new(TypeErr::Overflow)))
  );
  assert!(builder.is_empty());
  sample.encode(&mut builder).expect("encode after failure");
  assert_eq!(reused_buf, independent_buf);

  block_on(Box::pin(async {
    // Failing encode never triggers RelTxn::put or get.
    let mut txn_fail = CountingTxn::new(None);
    let err = static_put(&mut txn_fail, &fail_row)
      .await
      .expect_err("encode error must propagate");
    assert!(matches!(err, RelErr::Type(_)));
    assert_eq!(txn_fail.get_cnt.get(), 0);
    assert_eq!(txn_fail.put_cnt, 0);

    // static_put emits a single PutMode::Upsert with zero pre-read get calls.
    let mut txn_ok = CountingTxn::new(None);
    static_put(&mut txn_ok, &sample).await.expect("static_put");
    assert_eq!(txn_ok.get_cnt.get(), 0);
    assert_eq!(txn_ok.put_cnt, 1);
    assert_eq!(txn_ok.put_modes, vec![PutMode::Upsert]);
    let got = static_get::<SampleRow, _>(&txn_ok, &sample.key())
      .await
      .expect("static_get")
      .expect("row present");
    assert_eq!(got, sample);

    // Miss does not decode or error even if decoder would fail.
    let miss_txn = CountingTxn::new(None);
    assert!(
      static_get::<SampleRow, _>(&miss_txn, &sample.key())
        .await
        .expect("miss")
        .is_none()
    );
  }));
  // Reuse one RowScratch across 10k fixed-width rows without capacity growth after warmup.
  let fixed = SampleRow {
    tenant_id: 1,
    id: 1,
    label: None,
    payload: vec![9; 8],
  };
  let fixed_key = fixed.key();
  let fixed_shard = fixed_key.shard_key();
  let fixed_handle = fixed_key.to_handle();
  let fixed_kv_key = static_row_aad_key(
    SampleRow::TABLE,
    fixed_shard.as_slice(),
    fixed_handle.as_slice(),
  )
  .expect("fixed row aad key");
  let fixed_aad = RowKeyAad::new(KeyspaceId::default(), &fixed_kv_key);
  let mut raw = Vec::new();
  fixed
    .encode(&mut RowBuilder::new_with_aad(&mut raw, fixed_aad))
    .expect("encode");
  let mut scratch = RowScratch::new();
  let _ = decode_static_row_with_aad::<SampleRow>(&raw, &mut scratch, fixed_aad).expect("warmup");
  let cap_after_warmup = scratch.capacity();
  for _ in 0..10_000 {
    let decoded =
      decode_static_row_with_aad::<SampleRow>(&raw, &mut scratch, fixed_aad).expect("decode");
    assert_eq!(decoded, fixed);
    assert_eq!(scratch.capacity(), cap_after_warmup);
  }
}

#[test]
fn ex2_04_row_ref_reader_separates_absent_null_and_type_drift() {
  let mut raw = Vec::new();
  {
    let mut b = RowBuilder::new(&mut raw);
    b.start_row(8);
    b.push_col(ColId::new(1), Datum::Uint8(7)).expect("u64 col");
    b.push_col(ColId::new(2), Datum::Null).expect("null col");
    b.push_col(ColId::new(3), Datum::Text("edge1"))
      .expect("text col");
    b.push_col(ColId::new(4), Datum::Bytea(&[1, 2, 3, 4]))
      .expect("bytea col");
    b.push_col(ColId::new(5), Datum::Uint2(300))
      .expect("u16 col");
    b.push_col(ColId::new(6), Datum::Uint4(70_000))
      .expect("u32 col");
    b.push_col(ColId::new(7), Datum::Bool(true))
      .expect("bool col");
    b.push_col(ColId::new(8), Datum::Uint1(9)).expect("u8 col");
  }
  let mut scratch = RowScratch::new();
  let decoded = decode_row_ref_with(&raw, &mut scratch, |row| {
    Ok((
      get_u64(row, ColId::new(1))?,
      get_u16(row, ColId::new(5))?,
      get_u32(row, ColId::new(6))?,
      get_bool(row, ColId::new(7))?,
      get_u8(row, ColId::new(8))?,
      get_str(row, ColId::new(3))?,
      get_bytes(row, ColId::new(4))?,
      get_opt_bytes(row, ColId::new(2))?,
    ))
  })
  .expect("decode row");
  assert_eq!(
    decoded,
    (7, 300, 70_000, true, 9, "edge1", &[1, 2, 3, 4][..], None)
  );

  // NULL and an absent column report the missing column, never NotFound.
  let null = decode_row_ref_with(&raw, &mut scratch, |row| get_u64(row, ColId::new(2)))
    .expect_err("null in required column");
  assert_eq!(null, RelErr::Type(Box::new(TypeErr::ColumnNotFound(2))));
  let absent = decode_row_ref_with(&raw, &mut scratch, |row| get_u64(row, ColId::new(9)))
    .expect_err("absent column");
  assert_eq!(absent, RelErr::Type(Box::new(TypeErr::ColumnNotFound(9))));

  // A wrong datum is a type mismatch naming both types.
  let drift = decode_row_ref_with(&raw, &mut scratch, |row| get_u64(row, ColId::new(3)))
    .expect_err("text stored in u64 slot");
  let RelErr::TypeMismatch(reason) = &drift else {
    panic!("expected type mismatch, got {drift:?}");
  };
  assert_eq!(reason.as_ref(), "column 3 holds text, expected u64");
  // A tampered payload fails before the projection runs and leaves the scratch reusable.
  let mut tampered = raw.clone();
  tampered.push(0);
  let touched = Cell::new(false);
  let trailing = decode_row_ref_with(&tampered, &mut scratch, |row| {
    touched.set(true);
    get_u64(row, ColId::new(1))
  })
  .expect_err("trailing byte must fail the decode");
  assert!(matches!(trailing, RelErr::TypeMismatch(_)));
  assert!(!touched.get());
  let garbage = decode_row_ref_with(&[0xA0, 0x01], &mut scratch, |row| {
    get_u64(row, ColId::new(1))
  })
  .expect_err("header-only payload must fail the decode");
  assert!(matches!(garbage, RelErr::TypeMismatch(_)));
  assert_eq!(
    decode_row_ref_with(&raw, &mut scratch, |row| get_u64(row, ColId::new(1)))
      .expect("scratch survives a failed decode"),
    7
  );
}

#[test]
fn sf15_dense_schema_32_col_row_header_at_most_40_bytes() {
  use anydb_spi_type::{ColSchema, RowCodec, RowRef, SqlType};

  let mut schema = Vec::with_capacity(32);
  let mut col_ids = Vec::with_capacity(32);
  let mut datums = Vec::with_capacity(32);
  for i in 1..=32_u32 {
    let cid = ColId::new(i);
    col_ids.push(cid);
    if i <= 20 {
      let ty = if i % 2 == 0 {
        SqlType::Int8
      } else {
        SqlType::Float4
      };
      schema.push(ColSchema::new(cid, "f", ty, false));
      if i == 2 || i == 8 {
        datums.push(Datum::Null);
      } else if i % 2 == 0 {
        datums.push(Datum::Int8(i as i64));
      } else {
        datums.push(Datum::Float4(i as f32 * 0.5));
      }
    } else {
      schema.push(ColSchema::new(cid, "v", SqlType::Text, false));
      if i == 22 || i == 31 {
        datums.push(Datum::Null);
      } else {
        datums.push(Datum::Text("ok"));
      }
    }
  }
  let mut encoded = Vec::new();
  let row = RowRef::new(&col_ids, &datums);
  SpiRowCodec
    .encode_row(&schema, &row, &mut encoded)
    .expect("encode 32-col dense row");
  // Header(2) + Bitmap(4) + Fixed(10*8 + 10*4 = 120) + VarOff(12*2 = 24) + VarData(10*2 = 20) = 170;
  // Metadata overhead = 170 - 120 - 20 = 30 <= 40 bytes (excluding the 13-byte checksum trailer).
  assert_eq!(encoded.len() - 13 - 120 - 20, 30);
  let mut scratch = RowScratch::new();
  let view = SpiRowCodec
    .decode_row(
      &schema,
      &encoded,
      &[ColId::new(3), ColId::new(32)],
      &mut scratch,
    )
    .expect("projected decode");
  assert_eq!(view.get(ColId::new(3)), Some(Datum::Float4(1.5)));
  assert_eq!(view.get(ColId::new(32)), Some(Datum::Text("ok")));
}

async fn if250_exercise<R: RelStaticTable + PartialEq>(
  base: &mut If250Store,
  initial: &R,
  updated: &R,
  missing_key: &R::Key,
) {
  let key = initial.key();
  let shard = key.shard_key();
  let handle = key.to_handle();
  let kv_key =
    static_row_aad_key(R::TABLE, shard.as_slice(), handle.as_slice()).expect("static row aad key");
  let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
  let mut exp_initial = Vec::new();
  initial
    .encode(&mut RowBuilder::new_with_aad(&mut exp_initial, aad))
    .expect("encode initial");
  let mut exp_updated = Vec::new();
  updated
    .encode(&mut RowBuilder::new_with_aad(&mut exp_updated, aad))
    .expect("encode updated");
  assert!(
    exp_initial.len() > exp_updated.len(),
    "updated row must shrink"
  );

  let mut txn = If250Txn::open(base);
  R::put(&mut txn, initial).await.expect("insert put");
  assert!(R::get(&txn, &key).await.expect("staged get").as_ref() == Some(initial));
  txn.commit().await.expect("commit insert");
  let txn = If250Txn::open(base);
  assert!(R::get(&txn, &key).await.expect("committed get").as_ref() == Some(initial));
  txn.rollback().await.expect("rollback read");

  let mut txn = If250Txn::open(base);
  R::put(&mut txn, updated).await.expect("overwrite put");
  txn.commit().await.expect("commit overwrite");
  let txn = If250Txn::open(base);
  assert!(R::get(&txn, &key).await.expect("overwritten get").as_ref() == Some(updated));
  txn.rollback().await.expect("rollback read");
  let mut txn = If250Txn::open(base);
  R::put(&mut txn, initial).await.expect("staged overwrite");
  assert!(
    R::get(&txn, &key)
      .await
      .expect("staged overwrite get")
      .as_ref()
      == Some(initial)
  );
  R::remove(&mut txn, &key).await.expect("staged remove");
  assert!(
    R::get(&txn, &key)
      .await
      .expect("staged remove get")
      .is_none()
  );
  txn.rollback().await.expect("rollback staged");
  let txn = If250Txn::open(base);
  assert!(R::get(&txn, &key).await.expect("preserved get").as_ref() == Some(updated));
  assert!(R::get(&txn, missing_key).await.expect("miss").is_none());
  txn.rollback().await.expect("rollback read");

  let mut txn = If250Txn::open(base);
  R::remove(&mut txn, &key).await.expect("remove");
  assert!(R::get(&txn, &key).await.expect("deleted get").is_none());
  txn.commit().await.expect("commit delete");
  let mut txn = If250Txn::open(base);
  R::put(&mut txn, initial).await.expect("staged re-insert");
  assert!(
    R::get(&txn, &key)
      .await
      .expect("staged re-insert get")
      .as_ref()
      == Some(initial)
  );
  txn.rollback().await.expect("rollback insert");
  let txn = If250Txn::open(base);
  assert!(R::get(&txn, &key).await.expect("discarded get").is_none());
  txn.rollback().await.expect("rollback read");
  // One encode buffer and one scratch decode across shrinking payloads and errors.
  let mut buf = Vec::new();
  let mut scratch = RowScratch::new();
  let mut txn = If250Txn::open(base);
  static_put_with::<R, _>(&mut txn, initial, &mut buf)
    .await
    .expect("put initial");
  assert_eq!(buf, exp_initial);
  static_put_with::<R, _>(&mut txn, updated, &mut buf)
    .await
    .expect("put updated");
  assert_eq!(buf, exp_updated);
  txn.commit().await.expect("commit buffers");
  let txn = If250Txn::open(base);
  let reused = static_get_with::<R, _>(&txn, &key, &mut scratch)
    .await
    .expect("get_with");
  assert!(reused.as_ref() == Some(updated));
  txn.rollback().await.expect("rollback read");

  let slot = (
    R::TABLE.get(),
    key.shard_key().as_slice().to_vec(),
    key.to_handle().as_slice().to_vec(),
  );
  base.insert(slot.clone(), vec![0xA0, 0x01]);
  let txn = If250Txn::open(base);
  assert!(matches!(
    R::get(&txn, &key).await,
    Err(RelErr::TypeMismatch(_))
  ));
  let via_with = static_get_with::<R, _>(&txn, &key, &mut scratch).await;
  assert!(matches!(via_with, Err(RelErr::TypeMismatch(_))));
  let miss = static_get_with::<R, _>(&txn, missing_key, &mut scratch)
    .await
    .expect("miss");
  assert!(miss.is_none());
  txn.rollback().await.expect("rollback read");
  base.insert(slot, exp_initial);
  let txn = If250Txn::open(base);
  let clean = static_get_with::<R, _>(&txn, &key, &mut scratch)
    .await
    .expect("clean");
  assert!(
    clean.as_ref() == Some(initial),
    "scratch kept corrupt residue"
  );
  txn.rollback().await.expect("rollback read");
}

#[test]
fn if250_rel_static_table_blanket_crud_rollback_corrupt_and_buf_reuse() {
  block_on(Box::pin(async {
    let mut store = If250Store::new();
    let tenant_initial = TenantRow {
      tenant_id: 11,
      parent_id: 1,
      depth: 1,
      ancestor_path: vec![1, 3],
      name: "long-tenant-name".into(),
      route_slug: Some("long-route-slug".into()),
      epoch: 2,
      ..TenantRow::default()
    };
    let tenant_updated = TenantRow {
      tenant_id: 11,
      parent_id: 1,
      depth: 1,
      name: "t".into(),
      epoch: 3,
      ..TenantRow::default()
    };
    if250_exercise(
      &mut store,
      &tenant_initial,
      &tenant_updated,
      &TenantRowKey { tenant_id: 99 },
    )
    .await;

    let row_initial = If250Row {
      tenant_id: 33,
      id: 7,
      label: "long-label-value".into(),
    };
    let row_updated = If250Row {
      tenant_id: 33,
      id: 7,
      label: "s".into(),
    };
    if250_exercise(
      &mut store,
      &row_initial,
      &row_updated,
      &SampleKey {
        tenant_id: 33,
        id: 8,
      },
    )
    .await;
  }));
}

#[test]
fn g01_tenant_and_resource_trailing_cols_default_zero_and_roundtrip() {
  use anydb_spi_type::{ColSchema, SqlType};
  let path = encode_u64_array(&[1, 7]);
  let dummy_key = b"static-row-aad-dummy";
  let dummy_aad = RowKeyAad::new(KeyspaceId::default(), dummy_key);
  let encode_prefix = |schema: &'static [ColSchema]| {
    let mut raw = Vec::new();
    let mut b = RowBuilder::new_with_aad(&mut raw, dummy_aad);
    b.start_schema(schema);
    for col in schema {
      let datum = if !col.not_null {
        Datum::Null
      } else {
        match col.ty {
          SqlType::Uint8 => Datum::Uint8(u64::from(col.col_id.get())),
          SqlType::Uint4 => Datum::Uint4(col.col_id.get()),
          SqlType::Uint2 => Datum::Uint2(col.col_id.get() as u16),
          SqlType::Uint1 => Datum::Uint1(1),
          SqlType::Bool => Datum::Bool(false),
          SqlType::Text | SqlType::Varchar => Datum::Text("acme"),
          SqlType::Bytea => Datum::Bytea(b"cfg"),
          SqlType::Uint8Array => Datum::Array(array_ref_from_bytes(&path)),
          _ => unreachable!(),
        }
      };
      b.push_col(col.col_id, datum).unwrap();
    }
    raw
  };
  let mut scratch = RowScratch::new();
  let raw_tenant = encode_prefix(&TENANT_SCHEMA.col_li[..18]);
  let legacy_t =
    decode_static_row_with_aad::<TenantRow>(&raw_tenant, &mut scratch, dummy_aad).unwrap();
  assert_eq!(
    (
      legacy_t.home_region,
      legacy_t.jurisdiction_tag,
      legacy_t.jurisdiction_custom,
      legacy_t.default_kek_id
    ),
    (0, 0, 0, 0)
  );
  let raw_res = encode_prefix(&RESOURCE_SCHEMA.col_li[..11]);
  let legacy_r =
    decode_static_row_with_aad::<ResourceRow>(&raw_res, &mut scratch, dummy_aad).unwrap();
  assert_eq!(
    (
      legacy_r.home_region,
      legacy_r.jurisdiction_tag,
      legacy_r.jurisdiction_custom,
      legacy_r.default_kek_id
    ),
    (0, 0, 0, 0)
  );

  let full_t = TenantRow {
    home_region: 12,
    jurisdiction_tag: 3,
    jurisdiction_custom: 9,
    default_kek_id: 77,
    ..legacy_t
  };
  let mut buf = Vec::new();
  full_t
    .encode(&mut RowBuilder::new_with_aad(&mut buf, dummy_aad))
    .unwrap();
  assert_eq!(
    decode_static_row_with_aad::<TenantRow>(&buf, &mut scratch, dummy_aad).unwrap(),
    full_t
  );
  let full_r = ResourceRow {
    home_region: 34,
    jurisdiction_tag: 5,
    jurisdiction_custom: 6,
    default_kek_id: 88,
    ..legacy_r
  };
  buf.clear();
  full_r
    .encode(&mut RowBuilder::new_with_aad(&mut buf, dummy_aad))
    .unwrap();
  assert_eq!(
    decode_static_row_with_aad::<ResourceRow>(&buf, &mut scratch, dummy_aad).unwrap(),
    full_r
  );
}
