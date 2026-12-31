//! Integration tests for `RV6_07` R03 key decoding, FTS token escaping, and
//! fail-closed validation in `anydb_store`.

use std::error;

use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_rel::{
  ColumnMeta, DatabaseMeta, HandleLayout, IndexKind, IndexMeta, PutMode, RelErr, RelTxn, RowBytes,
  ShardKey, TableKind, TableMeta,
};
use anydb_spi_type::{
  ColId, DatabaseId, IndexId, OrgId, OwnedDatum, SchemaId, SchemaVer, SqlType, TableId, TenantId,
};
use anydb_store::{
  DecodedKey, KvRelEngine, decode_kv_key, encode_spi_row, rel_colocated_domain_range,
};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

const ORG_ID: OrgId = OrgId::new(1);
const DB_ID: DatabaseId = DatabaseId::new(10);
const SCHEMA_ID: SchemaId = SchemaId::new(100);
const FTS_TABLE_ID: TableId = TableId::new(5010);
const FTS_IDX_ID: IndexId = IndexId::new(5);

fn colocated_fts_table() -> TableMeta {
  let mut col_id = ColumnMeta::new(ColId::new(1), "id", SqlType::Int8);
  col_id.not_null = true;
  let col_body = ColumnMeta::new(ColId::new(2), "body", SqlType::Text);

  let mut idx = IndexMeta::new(FTS_IDX_ID, "idx_body_gin", vec![ColId::new(2)]);
  idx.kind = IndexKind::Gin { raw: Vec::new() };

  TableMeta {
    org_id: ORG_ID,
    db_id: DB_ID,
    schema_id: SCHEMA_ID,
    table_id: FTS_TABLE_ID,
    name: "docs".into(),
    kind: TableKind::User,
    version: SchemaVer::new(1),
    handle: HandleLayout::IntPk(ColId::new(1)),
    shard_by: vec![ColId::new(1)],
    column_li: vec![col_id, col_body],
    index_li: vec![idx],
    partition: None,
    rls: false,
    force_rls: false,
  }
}

fn wire_fts_key(
  shard: &[u8],
  table: TableId,
  index: IndexId,
  raw_escaped_token: &[u8],
  handle: &[u8],
) -> Vec<u8> {
  let mut key = Vec::new();
  key.push(b's');
  key.push(shard.len() as u8);
  key.extend_from_slice(shard);
  key.extend_from_slice(&table.get().to_be_bytes());
  key.push(b'f');
  key.extend_from_slice(&index.get().to_be_bytes());
  key.extend_from_slice(raw_escaped_token);
  key.extend_from_slice(handle);
  key
}

#[test]
fn gin_write_produces_decodable_fts_keys_and_decode_isolates_nul_boundaries() -> TestResult {
  let kv = MemKvStore::new();
  let engine = KvRelEngine::new(kv.clone());
  engine.register_database(DatabaseMeta {
    org_id: ORG_ID,
    db_id: DB_ID,
    name: "app".into(),
    encoding: 6,
    collate: "C".into(),
    ctype: "C".into(),
    is_template: false,
    allow_conn: true,
  });
  engine.register_table(colocated_fts_table());

  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let shard = 9_u64.to_be_bytes().to_vec();
    let payload = encode_spi_row(&[
      (ColId::new(1), OwnedDatum::Int8(9)),
      (ColId::new(2), OwnedDatum::Text("alpha beta".into())),
    ])?;
    let mut txn = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, FTS_TABLE_ID)
      .await?;
    txn
      .put(
        FTS_TABLE_ID,
        &ShardKey::new(shard.clone()),
        RowBytes::new(b"h1", &payload),
        PutMode::Upsert,
      )
      .await?;
    txn.commit().await?;

    let (start, end) = rel_colocated_domain_range();
    let pairs = kv
      .scan(&KeyRange::forward(start, end, 64), None, None)
      .await?;
    let mut payloads = Vec::new();
    for pair in pairs {
      if let Some(DecodedKey::Fts {
        table,
        shard: dec_shard,
        index,
        payload,
      }) = decode_kv_key(&pair.key)?
      {
        assert_eq!(table, FTS_TABLE_ID);
        assert_eq!(dec_shard, shard.as_slice());
        assert_eq!(index, FTS_IDX_ID);
        payloads.push(payload.to_vec());
      }
    }
    assert_eq!(payloads.len(), 2);
    // `ordkey::encode_bytes` emits `token || [0x00, 0x00]` when free of NULs.
    assert!(payloads.iter().any(|p| p == b"alpha\0\0h1"));
    assert!(payloads.iter().any(|p| p == b"beta\0\0h1"));
    Ok::<_, Box<dyn error::Error>>(())
  }))?;

  // Escaped token `ab\0c` (`[a, b, 0x00, 0xFF, c, 0x00, 0x00]`) + handle `d`
  // must stay distinct from token `ab` (`[a, b, 0x00, 0x00]`) + handle `c\0d`.
  let shard = 9_u64.to_be_bytes();
  let key_a = wire_fts_key(&shard, FTS_TABLE_ID, FTS_IDX_ID, b"ab\x00\x00", b"c\x00d");
  let key_b = wire_fts_key(
    &shard,
    FTS_TABLE_ID,
    FTS_IDX_ID,
    b"ab\x00\xffc\x00\x00",
    b"d",
  );
  assert_ne!(key_a, key_b);
  assert!(matches!(
    decode_kv_key(&key_a)?,
    Some(DecodedKey::Fts {
      payload: b"ab\x00\x00c\x00d",
      ..
    })
  ));
  assert!(matches!(
    decode_kv_key(&key_b)?,
    Some(DecodedKey::Fts {
      payload: b"ab\x00\xffc\x00\x00d",
      ..
    })
  ));
  Ok(())
}

#[test]
fn decode_kv_key_rejects_malformed_and_classifies_foreign_domains() -> TestResult {
  // Malformed non-unique index key with oversized handle length must fail closed.
  let mut overflow_idx = Vec::new();
  overflow_idx.push(b't');
  overflow_idx.extend_from_slice(&11_u64.to_be_bytes());
  overflow_idx.push(b'i');
  overflow_idx.extend_from_slice(&3_u64.to_be_bytes());
  overflow_idx.push(b'n');
  overflow_idx.extend_from_slice(b"k\0");
  overflow_idx.extend_from_slice(&99_u32.to_be_bytes());
  assert!(matches!(
    decode_kv_key(&overflow_idx),
    Err(RelErr::Internal(msg)) if msg.contains("out of bounds")
  ));

  // Truncated colocated key must fail closed rather than returning None.
  assert!(matches!(
    decode_kv_key(b"s\x08\x01\x02"),
    Err(RelErr::Internal(msg)) if msg.contains("truncated")
  ));

  // Foreign domain keys return Ok(None).
  assert_eq!(decode_kv_key(b"autoid_key")?, None);
  let mut bad_table_kind = Vec::new();
  bad_table_kind.push(b't');
  bad_table_kind.extend_from_slice(&1_u64.to_be_bytes());
  bad_table_kind.extend_from_slice(b"_r\x01");
  assert!(matches!(
    decode_kv_key(&bad_table_kind),
    Err(RelErr::Internal(msg)) if msg.contains("unknown record kind")
  ));

  // Auxiliary colocated quota (`b'q'`) and object-reclaim (`b'g'`) tags return Ok(None).
  for tag in *b"qg" {
    let mut aux_key = Vec::with_capacity(19);
    aux_key.push(b's');
    aux_key.push(8);
    aux_key.extend_from_slice(&1_u64.to_be_bytes());
    aux_key.extend_from_slice(&9_u64.to_be_bytes());
    aux_key.push(tag);
    assert_eq!(decode_kv_key(&aux_key)?, None);
  }

  // Unknown record kind tag under colocated prefix must still fail closed.
  let mut bad_tag_key = Vec::with_capacity(19);
  bad_tag_key.push(b's');
  bad_tag_key.push(8);
  bad_tag_key.extend_from_slice(&1_u64.to_be_bytes());
  bad_tag_key.extend_from_slice(&9_u64.to_be_bytes());
  bad_tag_key.push(b'z');
  assert!(matches!(
    decode_kv_key(&bad_tag_key),
    Err(RelErr::Internal(msg)) if msg.contains("unknown record kind")
  ));
  Ok(())
}
