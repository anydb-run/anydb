use anydb_spi_rel::Handle;
mod common;

use anydb_mock_rel::{MemRelEngine, conformance};
use anydb_spi_kv::{KeyRange, KvStore, KvTxn};
use anydb_spi_rel::{
  CdcMode, ColumnMeta, IndexKind, IndexMeta, IndexRange, KeyBuilder, PutMode, RelAutoId,
  RelCatalog, RelErr, RelIndex, RelKey, RelResult, RelRow, RelStaticTable, RelTable, RelTxn,
  RowBuilder, RowBytes, ShardKey, StaticHandleLayout, StaticTable, TableKind, TableSchema,
  TenantRow, TenantRowKey, WritePolicy, encode_spi_row, try_encode_spi_key_col,
};
use anydb_spi_type::{
  ColId, ColSchema, DatabaseId, Datum, DecodedRow, IndexId, OwnedDatum, SchemaId, SqlType, TableId,
  TenantId,
};
use common::{block_on, user_table_meta};

#[test]
fn if28_if68_if71_autoid_max_put_modes_and_corrupt_static_rows() {
  let engine = MemRelEngine::new();
  let table = TableId::new(4102);
  engine.register_table(user_table_meta(table, vec![ColId::new(1)]));
  engine.set_autoid_cap(table, ColId::new(1), i64::MAX, i64::MAX);
  let shard = ShardKey::from_u64(55);
  let idx_email = IndexId::new(1);
  let idx_tag = IndexId::new(2);

  block_on(Box::pin(async {
    // IF28: i64::MAX + 0 succeeds without advancing, i64::MAX + 1 exhausts.
    let z = engine
      .fetch_range(table, ColId::new(1), 0)
      .await
      .expect("zero at MAX");
    assert_eq!((z.start(), z.end(), z.len()), (i64::MAX, i64::MAX, 0));
    assert_eq!(
      engine.fetch_range(table, ColId::new(1), 1).await,
      Err(RelErr::AutoIdExhausted)
    );
    let z2 = engine
      .fetch_range(table, ColId::new(1), 0)
      .await
      .expect("watermark unchanged");
    assert_eq!(z2.start(), i64::MAX);

    // IF68: PutMode Insert/Update/Upsert, same-txn read-your-writes, unique rollback.
    let mut wtxn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin put modes");
    let h1 = Handle::from_i64(1);
    let h2 = Handle::from_i64(2);
    let r1 = encode_spi_row(&[
      (ColId::new(1), OwnedDatum::Int8(1)),
      (ColId::new(2), OwnedDatum::Text("one@ex.io".into())),
      (ColId::new(3), OwnedDatum::Text("t1".into())),
    ])
    .expect("encode r1");
    let r1_upd = encode_spi_row(&[
      (ColId::new(1), OwnedDatum::Int8(1)),
      (ColId::new(2), OwnedDatum::Text("one_new@ex.io".into())),
      (ColId::new(3), OwnedDatum::Text("t1_new".into())),
    ])
    .expect("encode r1_upd");
    let r2 = encode_spi_row(&[
      (ColId::new(1), OwnedDatum::Int8(2)),
      (ColId::new(2), OwnedDatum::Text("two@ex.io".into())),
      (ColId::new(3), OwnedDatum::Text("t2".into())),
    ])
    .expect("encode r2");

    assert!(matches!(
      wtxn
        .put(
          table,
          &shard,
          RowBytes::new(h1.as_slice(), &r1),
          PutMode::Update
        )
        .await,
      Err(RelErr::NotFound(_))
    ));
    wtxn
      .put(
        table,
        &shard,
        RowBytes::new(h1.as_slice(), &r1),
        PutMode::Upsert,
      )
      .await
      .expect("upsert insert");
    assert!(matches!(
      wtxn
        .put(
          table,
          &shard,
          RowBytes::new(h1.as_slice(), &r1),
          PutMode::Insert
        )
        .await,
      Err(RelErr::AlreadyExists(_))
    ));
    wtxn
      .put(
        table,
        &shard,
        RowBytes::new(h1.as_slice(), &r1_upd),
        PutMode::Upsert,
      )
      .await
      .expect("upsert replace same txn");
    assert!(
      RelIndex::lookup(&wtxn, table, &shard, idx_email, &[Datum::Text("one@ex.io")])
        .await
        .expect("old email gone")
        .is_empty()
    );
    assert_eq!(
      RelIndex::lookup(
        &wtxn,
        table,
        &shard,
        idx_email,
        &[Datum::Text("one_new@ex.io")]
      )
      .await
      .expect("new email visible"),
      vec![h1.clone()]
    );
    wtxn
      .put(
        table,
        &shard,
        RowBytes::new(h2.as_slice(), &r2),
        PutMode::Insert,
      )
      .await
      .expect("insert h2");
    let conflict = wtxn
      .put(
        table,
        &shard,
        RowBytes::new(h1.as_slice(), &r2),
        PutMode::Upsert,
      )
      .await;
    assert_eq!(conflict, Err(RelErr::UniqueViolation { index: idx_email }));
    wtxn.rollback().await.expect("rollback conflict");

    // Seed clean row for IF71 tests.
    let mut seed = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin seed");
    seed
      .put(
        table,
        &shard,
        RowBytes::new(h1.as_slice(), &r1),
        PutMode::Insert,
      )
      .await
      .expect("seed h1");
    seed.commit().await.expect("commit seed");

    let mut ctxn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin corrupt write");
    conformance::verify_rel_corrupt_static_row_write(
      &mut ctxn,
      &conformance::CorruptRowTarget {
        table,
        unique_idx: idx_email,
        non_unique_idx: idx_tag,
        shard: &shard,
        existing_handle: &h1,
        existing_unique: Datum::Text("one@ex.io"),
        existing_tag: Datum::Text("t1"),
        missing_handle: &h2,
        expected_val: &r1,
      },
    )
    .await
    .expect("corrupt write rejected");
    ctxn.rollback().await.expect("rb");

    let tbl = engine.table_handle(table).expect("table handle");
    let bad_handle = Handle::from_i64(99);
    let raw_key = tbl.row_key(&shard, &bad_handle).expect("bad row_key");
    let fence = engine.kv().shard_fence(raw_key.as_slice()).expect("fence");
    let mut kv_txn = engine.kv().begin(None).await.expect("kv begin");
    kv_txn
      .put(raw_key.into_vec(), conformance::CORRUPT_ROW_BYTES.to_vec())
      .expect("kv put");
    kv_txn
      .put(b"opaque/key".to_vec(), b"opaque-val".to_vec())
      .expect("kv opaque put");
    kv_txn.commit(&[fence], None).await.expect("kv commit");
    assert_eq!(
      engine
        .kv()
        .get(b"opaque/key", None, None)
        .await
        .expect("kv opaque get"),
      Some(b"opaque-val".to_vec())
    );

    let mut bad_txn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin bad existing");
    conformance::verify_rel_corrupt_existing_row(&mut bad_txn, table, &shard, &bad_handle, &r1)
      .await
      .expect("corrupt existing rejected");
    bad_txn.rollback().await.expect("rb");
  }));
}

#[test]
fn rv13_01_unique_index_bounded_range_not_found_and_bounded_kv_limit() {
  block_on(Box::pin(async {
    let engine = MemRelEngine::new();
    let table = TableId::new(92);
    let idx_email = IndexId::new(1);
    let shard = ShardKey::new(b"s1");
    let meta = user_table_meta(table, vec![ColId::new(1)]);
    engine.register_table(meta);

    // 1. Bounded forward and reverse range scans on a 10-row unique index.
    let mut txn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin seed");
    let keys: Vec<String> = (0..10_u8).map(|i| format!("u{i:02}@ex.io")).collect();
    let key_refs: Vec<&str> = keys.iter().map(String::as_str).collect();
    let mut handles = Vec::with_capacity(10);
    for (idx, email) in keys.iter().enumerate() {
      let id = (idx as i64) + 1;
      let h = Handle::from_i64(id);
      handles.push(h.clone());
      let row = encode_spi_row(&[
        (ColId::new(1), OwnedDatum::Int8(id)),
        (ColId::new(2), OwnedDatum::Text(email.clone().into())),
        (ColId::new(3), OwnedDatum::Text("t".into())),
      ])
      .expect("encode row");
      txn
        .put(
          table,
          &shard,
          RowBytes::new(h.as_slice(), &row),
          PutMode::Insert,
        )
        .await
        .expect("insert unique row");
    }
    conformance::verify_rel_unique_index_bounded_range(
      &txn,
      &conformance::DatumOrderTarget {
        encode_key: try_encode_spi_key_col,
        table,
        index: idx_email,
        pk_col: ColId::new(1),
        val_col: ColId::new(2),
        shard: &shard,
      },
      &key_refs,
      &handles,
    )
    .await
    .expect("unique bounded forward/reverse");
    txn.commit().await.expect("commit 10");

    // 2. Non-existent IndexId returns RelErr::NotFound.
    let rtxn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin read");
    let missing_err = rtxn
      .range(
        table,
        IndexId::new(999),
        &IndexRange::forward(shard.clone(), Vec::new(), Vec::new(), 10),
      )
      .await
      .expect_err("missing index must error");
    assert!(matches!(missing_err, RelErr::NotFound(_)));
    rtxn.rollback().await.expect("rb");

    // 3. With 10_000 index entries and no overlay, limit=10 passes 10 directly to kv.scan.
    let mut big_txn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin 10k");
    for idx in 10..10_000_i64 {
      let h = Handle::from_i64(idx + 1);
      let row = encode_spi_row(&[
        (ColId::new(1), OwnedDatum::Int8(idx + 1)),
        (
          ColId::new(2),
          OwnedDatum::Text(format!("z{idx:05}@ex.io").into()),
        ),
        (ColId::new(3), OwnedDatum::Text("bulk".into())),
      ])
      .expect("encode bulk");
      big_txn
        .put(
          table,
          &shard,
          RowBytes::new(h.as_slice(), &row),
          PutMode::Insert,
        )
        .await
        .expect("insert bulk");
    }
    big_txn.commit().await.expect("commit 10k");

    let qtxn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin query");
    let before_len = engine.kv().scan_limit_li().len();
    let got = qtxn
      .range(
        table,
        idx_email,
        &IndexRange::forward(shard.clone(), Vec::new(), Vec::new(), 10),
      )
      .await
      .expect("bounded limit=10");
    assert_eq!(got, handles);
    let limits_after = engine.kv().scan_limit_li();
    // Both unique (`b'u'`) and NULL (`b'n'`) bands are scanned with bounded limit=10.
    assert_eq!(limits_after[before_len..], vec![10_u32, 10_u32]);

    // 4. Overlay delete + put merges correctly with bounded fetch_limit = limit + deletes.
    let mut ov_txn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin overlay");
    ov_txn
      .delete(table, &shard, &handles[0])
      .await
      .expect("del 0");
    ov_txn
      .delete(table, &shard, &handles[1])
      .await
      .expect("del 1");
    let merged_hits = ov_txn
      .range(
        table,
        idx_email,
        &IndexRange::forward(shard, Vec::new(), Vec::new(), 3),
      )
      .await
      .expect("overlay limit=3");
    assert_eq!(merged_hits, handles[2..5]);
    ov_txn.rollback().await.expect("rb overlay");
    qtxn.rollback().await.expect("rb q");
  }));
}

#[test]
fn rv23_01_single_byte_physical_tags_and_fts_zero_byte_escaping() {
  let engine = MemRelEngine::new();
  let table = TableId::new(5010);
  let idx_email = IndexId::new(1);
  let idx_fts = IndexId::new(3);
  let fts_idx = IndexMeta::new(idx_fts, "idx_bio_fts", vec![ColId::new(4)])
    .with_kind(IndexKind::Gin { raw: Vec::new() });
  let mut meta = user_table_meta(table, vec![ColId::new(1)]);
  meta.index_li.push(fts_idx);
  engine.register_table(meta);

  let tbl = engine.table_handle(table).expect("table handle");
  let shard = ShardKey::from_u64(77);
  let handle = Handle::from_i64(9);

  // Physical row and index keys use single-byte `b'r'` and `b'i'` separators.
  let rkey = tbl.row_key(&shard, &handle).expect("row key");
  let mut expected_prefix = vec![b's', 8];
  expected_prefix.extend_from_slice(&77_u64.to_be_bytes());
  expected_prefix.extend_from_slice(&5010_u64.to_be_bytes());
  assert_eq!(&rkey.as_slice()[..expected_prefix.len()], expected_prefix);
  assert_eq!(rkey.as_slice()[expected_prefix.len()], b'r');
  assert_eq!(
    &rkey.as_slice()[expected_prefix.len() + 1..],
    handle.as_slice()
  );

  let ikey = tbl
    .index_key(&shard, idx_email, &[Datum::Text("alpha")])
    .expect("index key");
  assert_eq!(ikey.as_slice()[expected_prefix.len()], b'i');
  assert_eq!(
    &ikey.as_slice()[expected_prefix.len() + 1..expected_prefix.len() + 9],
    &1_u64.to_be_bytes()
  );
  assert_eq!(ikey.as_slice()[expected_prefix.len() + 9], b'u');

  // Text escaping preserves ordkey prefix-freedom around embedded NUL bytes;
  // check against independently constructed fixed bytes to catch escaping changes.
  let mut key_empty = Vec::new();
  let mut key_a = Vec::new();
  let mut key_a_nul_b = Vec::new();
  let mut key_multi = Vec::new();
  try_encode_spi_key_col(&[Datum::Text("")], &mut key_empty).expect("encode empty");
  try_encode_spi_key_col(&[Datum::Text("a")], &mut key_a).expect("encode a");
  try_encode_spi_key_col(&[Datum::Text("a\0b")], &mut key_a_nul_b).expect("encode a_nul_b");
  try_encode_spi_key_col(&[Datum::Int8(-1), Datum::Text("a\0b")], &mut key_multi)
    .expect("encode multi");
  assert_eq!(key_empty, [0x0E, 0x00, 0x00]);
  assert_eq!(key_a, [0x0E, b'a', 0x00, 0x00]);
  assert_eq!(key_a_nul_b, [0x0E, b'a', 0x00, 0xFF, b'b', 0x00, 0x00]);
  assert_eq!(
    key_multi,
    [
      0x08, 0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x0E, b'a', 0x00, 0xFF, b'b', 0x00,
      0x00
    ]
  );
  assert!(key_empty < key_a && key_a < key_a_nul_b);
  assert!(!key_a_nul_b.starts_with(&key_a));
  assert!(!key_a.starts_with(&key_a_nul_b));

  // GIN FTS posting uses single-byte `b'f'` separator and `\0\0`-terminated token encoding.
  block_on(Box::pin(async {
    let mut txn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin");
    let row = encode_spi_row(&[
      (ColId::new(1), OwnedDatum::Int8(9)),
      (ColId::new(2), OwnedDatum::Text("fts@ex.io".into())),
      (ColId::new(3), OwnedDatum::Text("tag".into())),
      (ColId::new(4), OwnedDatum::Text("kernel".into())),
    ])
    .expect("encode");
    txn
      .put(
        table,
        &shard,
        RowBytes::new(handle.as_slice(), &row),
        PutMode::Insert,
      )
      .await
      .expect("put");
    txn.commit().await.expect("commit");

    let mut fts_start = expected_prefix.clone();
    fts_start.push(b'f');
    fts_start.extend_from_slice(&idx_fts.get().to_be_bytes());
    let mut fts_end = fts_start.clone();
    *fts_end.last_mut().unwrap() += 1;
    let pairs = engine
      .kv()
      .scan(
        &KeyRange::forward(fts_start.clone(), fts_end, 16),
        None,
        None,
      )
      .await
      .expect("kv scan fts");
    assert_eq!(pairs.len(), 1);
    let expected_tok_suffix = [b"kernel".as_slice(), &[0, 0], handle.as_slice()].concat();
    assert_eq!(
      &pairs[0].key[fts_start.len()..],
      expected_tok_suffix.as_slice()
    );
  }));
}

#[test]
fn r5l3_04_cross_db_table_meta_and_gin_two_pointer_diff() {
  let engine = MemRelEngine::new();
  let db1 = DatabaseId::new(1);
  let db2 = DatabaseId::new(2);
  let table = TableId::new(5014);
  let idx_fts = IndexId::new(3);
  let mut meta = user_table_meta(table, vec![ColId::new(1)]);
  meta
    .column_li
    .push(ColumnMeta::new(ColId::new(4), "bio", SqlType::Text));
  meta.index_li.push(
    IndexMeta::new(idx_fts, "idx_bio_fts", vec![ColId::new(4)])
      .with_kind(IndexKind::Gin { raw: Vec::new() }),
  );
  engine.register_table(meta);

  block_on(Box::pin(async {
    assert_eq!(
      engine
        .table_meta(db1, table)
        .await
        .expect("db1 table")
        .db_id,
      db1
    );
    assert!(matches!(
      engine.table_meta(db2, table).await,
      Err(RelErr::NotFound(_))
    ));

    let shard = ShardKey::from_u64(17);
    let handle = Handle::from_i64(1);
    let mut txn = engine
      .begin(TenantId::ROOT, db1, SchemaId::new(1), table)
      .await
      .expect("begin");
    let row_old = encode_spi_row(&[
      (ColId::new(1), OwnedDatum::Int8(1)),
      (ColId::new(2), OwnedDatum::Text("gin@ex.io".into())),
      (ColId::new(3), OwnedDatum::Text("tag".into())),
      (
        ColId::new(4),
        OwnedDatum::Text("alpha gamma epsilon".into()),
      ),
    ])
    .expect("encode old");
    txn
      .put(
        table,
        &shard,
        RowBytes::new(handle.as_slice(), &row_old),
        PutMode::Insert,
      )
      .await
      .expect("insert");
    let row_new = encode_spi_row(&[
      (ColId::new(1), OwnedDatum::Int8(1)),
      (ColId::new(2), OwnedDatum::Text("gin@ex.io".into())),
      (ColId::new(3), OwnedDatum::Text("tag".into())),
      (ColId::new(4), OwnedDatum::Text("beta gamma zeta".into())),
    ])
    .expect("encode new");
    txn
      .put(
        table,
        &shard,
        RowBytes::new(handle.as_slice(), &row_new),
        PutMode::Update,
      )
      .await
      .expect("update");
    txn.commit().await.expect("commit");

    let mut fts_start = vec![b's', 8];
    fts_start.extend_from_slice(&17_u64.to_be_bytes());
    fts_start.extend_from_slice(&table.get().to_be_bytes());
    fts_start.push(b'f');
    fts_start.extend_from_slice(&idx_fts.get().to_be_bytes());
    let mut fts_end = fts_start.clone();
    *fts_end.last_mut().unwrap() += 1;
    let pairs = engine
      .kv()
      .scan(
        &KeyRange::forward(fts_start.clone(), fts_end, 16),
        None,
        None,
      )
      .await
      .expect("scan fts");
    let suffix_li: Vec<&[u8]> = pairs.iter().map(|p| &p.key[fts_start.len()..]).collect();
    let expected: Vec<Vec<u8>> = ["beta", "gamma", "zeta"]
      .into_iter()
      .map(|tok| [tok.as_bytes(), &[0, 0], handle.as_slice()].concat())
      .collect();
    let expected_refs: Vec<&[u8]> = expected.iter().map(Vec::as_slice).collect();
    assert_eq!(suffix_li, expected_refs);
  }));
}

const IF250_TABLE: TableId = TableId::new(40);

#[derive(Debug, Clone, PartialEq, Eq)]
struct If250Key {
  tenant_id: u64,
  id: u64,
}

impl RelKey for If250Key {
  fn encode(&self, out: &mut KeyBuilder<'_>) {
    out.push_i64_be(self.id as i64);
  }

  fn decode(bytes: &[u8]) -> RelResult<Self> {
    let arr: [u8; 8] = bytes
      .try_into()
      .map_err(|_| RelErr::TypeMismatch(Box::from("if250 key must be 8 bytes")))?;
    Ok(Self {
      tenant_id: 0,
      id: u64::from_be_bytes(arr) ^ (1u64 << 63),
    })
  }

  fn shard_key(&self) -> ShardKey {
    ShardKey::from_u64(self.tenant_id)
  }
}

/// Derived-style row: implements `StaticTable` and `RelRow` only, so
/// `RelStaticTable` resolves through the blanket implementation.
#[derive(Debug, Clone, PartialEq, Eq)]
struct If250Row {
  tenant_id: u64,
  id: u64,
  label: String,
  payload: Vec<u8>,
}

impl StaticTable for If250Row {
  const SCHEMA: TableSchema = TableSchema {
    table_id: IF250_TABLE,
    name: "if250_static",
    kind: TableKind::Static,
    shard_by: &[ColId::new(1)],
    col_li: &[
      ColSchema::new(ColId::new(1), "tenant", SqlType::Uint8, true),
      ColSchema::new(ColId::new(2), "id", SqlType::Uint8, true),
      ColSchema::new(ColId::new(3), "label", SqlType::Text, true),
      ColSchema::new(ColId::new(4), "payload", SqlType::Bytea, true),
    ],
    handle: StaticHandleLayout::IntPk(ColId::new(2)),
    index_li: &[],
    cdc_mode: CdcMode::Gate,
    write_policy: WritePolicy::ControlPlaneOnly,
    hidden_col_li: &[],
  };
}

impl RelRow for If250Row {
  const TABLE: TableId = IF250_TABLE;
  type Key = If250Key;

  fn key(&self) -> Self::Key {
    If250Key {
      tenant_id: self.tenant_id,
      id: self.id,
    }
  }

  fn encode(&self, out: &mut RowBuilder<'_>) -> RelResult<()> {
    let mark = out.len();
    out.start_row(4);
    let res = (|| -> RelResult<()> {
      out.push_col(ColId::new(1), Datum::Uint8(self.tenant_id))?;
      out.push_col(ColId::new(2), Datum::Uint8(self.id))?;
      out.push_col(ColId::new(3), Datum::Text(&self.label))?;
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
      return Err(RelErr::TypeMismatch(Box::from("missing tenant")));
    };
    let Some(Datum::Uint8(id)) = row.get(ColId::new(2)) else {
      return Err(RelErr::TypeMismatch(Box::from("missing id")));
    };
    let Some(Datum::Text(label)) = row.get(ColId::new(3)) else {
      return Err(RelErr::TypeMismatch(Box::from("missing label")));
    };
    let Some(Datum::Bytea(payload)) = row.get(ColId::new(4)) else {
      return Err(RelErr::TypeMismatch(Box::from("missing payload")));
    };
    Ok(Self {
      tenant_id,
      id,
      label: label.to_owned(),
      payload: payload.to_vec(),
    })
  }
}

#[test]
fn if250_rel_static_table_blanket_conformance_over_mem_engine() {
  block_on(Box::pin(async {
    // Handwritten RelStaticTable: TenantRow resolves through the blanket impl.
    let tenant_engine = MemRelEngine::new();
    tenant_engine.register_table(TenantRow::SCHEMA.to_table_meta());
    let tenant_initial = TenantRow {
      tenant_id: 21,
      parent_id: 1,
      depth: 1,
      ancestor_path: vec![1],
      name: "long-tenant-name".into(),
      route_slug: Some("long-route".into()),
      epoch: 2,
      ..TenantRow::default()
    };
    let tenant_updated = TenantRow {
      tenant_id: 21,
      parent_id: 1,
      depth: 1,
      name: "t".into(),
      epoch: 3,
      ..TenantRow::default()
    };
    conformance::verify_rel_static_table_ops(
      &tenant_engine,
      &tenant_initial,
      &tenant_updated,
      &TenantRowKey { tenant_id: 22 },
      &conformance::CORRUPT_ROW_BYTES,
    )
    .await
    .expect("handwritten tenant static table conformance");

    // Derived-style StaticTable + RelRow row without a manual RelStaticTable impl.
    let row_engine = MemRelEngine::new();
    row_engine.register_table(If250Row::SCHEMA.to_table_meta());
    let row_initial = If250Row {
      tenant_id: 7,
      id: 5,
      label: "long-label-value".into(),
      payload: vec![3; 16],
    };
    let row_updated = If250Row {
      tenant_id: 7,
      id: 5,
      label: "s".into(),
      payload: vec![1],
    };
    conformance::verify_rel_static_table_ops(
      &row_engine,
      &row_initial,
      &row_updated,
      &If250Key {
        tenant_id: 7,
        id: 6,
      },
      &conformance::CORRUPT_ROW_BYTES,
    )
    .await
    .expect("derived static table conformance");

    // The restored committed row stays visible to a fresh reader.
    let txn = row_engine
      .begin(
        TenantId::ROOT,
        DatabaseId::new(0),
        SchemaId::new(0),
        IF250_TABLE,
      )
      .await
      .expect("begin final read");
    let got = <If250Row as RelStaticTable>::get(&txn, &row_initial.key())
      .await
      .expect("final get");
    txn.rollback().await.expect("rollback final read");
    assert_eq!(got, Some(row_initial));
  }));
}
