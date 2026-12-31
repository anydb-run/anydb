use anydb_spi_rel::{
  CdcMode, KeyBuilder, RelKey, RelResult, RelRow, RowBuilder, RowKeyAad, ShardKey,
  StaticHandleLayout, StaticTable, TableKind, WORKER_SECRET_COL_CIPHERTEXT, WORKER_SECRET_SCHEMA,
  WorkerSecretRow, WorkerSecretRowKey, WritePolicy, decode_static_row_with_aad, static_row_aad_key,
};
use anydb_spi_type::{ColId, KeyBuf, KeyspaceId, RowScratch, SqlType, TableId};

#[test]
fn worker_secret_schema_metadata_and_hidden_col() {
  assert_eq!(WORKER_SECRET_SCHEMA, WorkerSecretRow::SCHEMA);
  assert_eq!(WORKER_SECRET_SCHEMA.table_id, TableId::new(60));
  assert_eq!(WORKER_SECRET_SCHEMA.name, "worker_secret");
  assert_eq!(WORKER_SECRET_SCHEMA.kind, TableKind::Static);
  assert_eq!(WORKER_SECRET_SCHEMA.shard_by, &[ColId::new(1)]);
  assert_eq!(WORKER_SECRET_SCHEMA.cdc_mode, CdcMode::Row);
  assert_eq!(
    WORKER_SECRET_SCHEMA.write_policy,
    WritePolicy::ControlPlaneOnly
  );
  const PK: &[ColId] = &[ColId::new(1), ColId::new(2), ColId::new(3)];
  assert_eq!(
    WORKER_SECRET_SCHEMA.handle,
    StaticHandleLayout::CommonPk(PK)
  );
  assert_eq!(
    WORKER_SECRET_SCHEMA.hidden_col_li,
    &[WORKER_SECRET_COL_CIPHERTEXT]
  );
  assert_eq!(WORKER_SECRET_COL_CIPHERTEXT, ColId::new(4));
  assert!(WORKER_SECRET_SCHEMA.is_hidden(WORKER_SECRET_COL_CIPHERTEXT));
  for col in WORKER_SECRET_SCHEMA.col_li {
    if col.col_id == WORKER_SECRET_COL_CIPHERTEXT {
      assert_eq!(col.name, "ciphertext");
      assert_eq!(col.ty, SqlType::Bytea);
      assert!(col.not_null);
    } else {
      assert!(!WORKER_SECRET_SCHEMA.is_hidden(col.col_id));
    }
  }
}

#[test]
fn worker_secret_key_and_row_codec_roundtrip() -> RelResult<()> {
  let row = WorkerSecretRow {
    tenant_id: 42,
    worker_name: String::from("ops/cdn"),
    secret_key: String::from("CF_TOKEN"),
    ciphertext: vec![1, 2, 3, 4, 5],
    key_ver: 2,
    updated_ms: 1_750_000_000_000,
  };
  let key = row.key();
  assert_eq!(key.shard_key(), ShardKey::from_u64(42));

  let mut key_buf = KeyBuf::new();
  key.encode(&mut KeyBuilder::new(&mut key_buf));
  let prefix = WorkerSecretRowKey::worker_prefix(42, "ops/cdn");
  assert!(key_buf.as_slice().starts_with(&prefix));
  assert_eq!(WorkerSecretRowKey::decode(key_buf.as_slice())?, key);

  let mut trailing = key_buf.as_slice().to_vec();
  trailing.push(0);
  assert!(WorkerSecretRowKey::decode(&trailing).is_err());
  assert!(WorkerSecretRowKey::decode(&key_buf.as_slice()[..4]).is_err());

  let kv_key = static_row_aad_key(
    WorkerSecretRow::TABLE,
    key.shard_key().as_slice(),
    key.to_handle().as_slice(),
  )?;
  let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
  let mut row_buf = Vec::new();
  row.encode(&mut RowBuilder::new_with_aad(&mut row_buf, aad))?;
  let mut scratch = RowScratch::new();
  let decoded = decode_static_row_with_aad::<WorkerSecretRow>(&row_buf, &mut scratch, aad)?;
  assert_eq!(decoded, row);
  Ok(())
}
