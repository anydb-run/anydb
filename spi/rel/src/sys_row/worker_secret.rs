//! `worker_secret` static control-plane table model (id 60).

use anydb_spi_type::{ColId, ColSchema, Datum, DecodedRow, SqlType, TableId};

use super::{col_bytes, col_str, col_u32, col_u64};
use crate::{
  CdcMode, KeyBuilder, RelErr, RelKey, RelResult, RelRow, RowBuilder, ShardKey, StaticHandleLayout,
  StaticTable, TableKind, TableSchema, WritePolicy,
};

/// Column identifier of the hidden `ciphertext` column on [`WORKER_SECRET_SCHEMA`].
pub const WORKER_SECRET_COL_CIPHERTEXT: ColId = ColId::new(4);

/// Primary and shard key for `worker_secret`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct WorkerSecretRowKey {
  /// Key column `tenant_id`.
  pub tenant_id: u64,
  /// Key column `worker_name`.
  pub worker_name: String,
  /// Key column `secret_key`.
  pub secret_key: String,
}

impl WorkerSecretRowKey {
  /// Encodes the `(tenant_id, worker_name)` key prefix for scanning one worker's secrets.
  #[must_use]
  pub fn worker_prefix(tenant_id: u64, worker_name: &str) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&ordkey::encode_u64_arr(tenant_id));
    ordkey::encode_bytes(worker_name.as_bytes(), &mut buf);
    buf
  }
}

impl RelKey for WorkerSecretRowKey {
  fn encode(&self, out: &mut KeyBuilder<'_>) {
    let buf = out.as_mut_vec();
    buf.extend_from_slice(&ordkey::encode_u64_arr(self.tenant_id));
    ordkey::encode_bytes(self.worker_name.as_bytes(), buf);
    ordkey::encode_bytes(self.secret_key.as_bytes(), buf);
  }

  fn decode(bytes: &[u8]) -> RelResult<Self> {
    let (head, cur) = bytes
      .split_at_checked(8)
      .ok_or_else(|| RelErr::TypeMismatch(Box::from("truncated tenant_id key")))?;
    let arr: [u8; 8] = head
      .try_into()
      .map_err(|_| RelErr::TypeMismatch(Box::from("invalid tenant_id key width")))?;
    let tenant_id = ordkey::decode_u64_arr(arr);
    let (worker_raw, consumed) = ordkey::decode_bytes(cur)
      .map_err(|_| RelErr::TypeMismatch(Box::from("invalid worker_name key")))?;
    let cur = cur
      .get(consumed..)
      .ok_or_else(|| RelErr::TypeMismatch(Box::from("worker_name key cursor overflow")))?;
    let worker_name = String::from_utf8(worker_raw)
      .map_err(|_| RelErr::TypeMismatch(Box::from("invalid utf8 worker_name key")))?;
    let (secret_raw, consumed) = ordkey::decode_bytes(cur)
      .map_err(|_| RelErr::TypeMismatch(Box::from("invalid secret_key key")))?;
    let cur = cur
      .get(consumed..)
      .ok_or_else(|| RelErr::TypeMismatch(Box::from("secret_key key cursor overflow")))?;
    let secret_key = String::from_utf8(secret_raw)
      .map_err(|_| RelErr::TypeMismatch(Box::from("invalid utf8 secret_key key")))?;
    if !cur.is_empty() {
      return Err(RelErr::TypeMismatch(Box::from("trailing bytes in key")));
    }
    Ok(Self {
      tenant_id,
      worker_name,
      secret_key,
    })
  }

  fn shard_key(&self) -> ShardKey {
    ShardKey::from_u64(self.tenant_id)
  }
}

/// Encrypted tenant worker secret row (`worker_secret`, id 60).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct WorkerSecretRow {
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Target worker bundle name.
  pub worker_name: String,
  /// Secret environment variable key name.
  pub secret_key: String,
  /// Envelope-encrypted secret ciphertext, hidden from SQL projections.
  pub ciphertext: Vec<u8>,
  /// Master key version used to seal `ciphertext`.
  pub key_ver: u32,
  /// Last update timestamp (epoch ms).
  pub updated_ms: u64,
}

impl WorkerSecretRow {
  fn encode_cols(&self, out: &mut RowBuilder<'_>) -> RelResult<()> {
    out.push_col(ColId::new(1), Datum::Uint8(self.tenant_id))?;
    out.push_col(ColId::new(2), Datum::Text(&self.worker_name))?;
    out.push_col(ColId::new(3), Datum::Text(&self.secret_key))?;
    out.push_col(ColId::new(4), Datum::Bytea(&self.ciphertext))?;
    out.push_col(ColId::new(5), Datum::Uint4(self.key_ver))?;
    out.push_col(ColId::new(6), Datum::Uint8(self.updated_ms))
  }
}

impl StaticTable for WorkerSecretRow {
  const SCHEMA: TableSchema = TableSchema {
    table_id: TableId::new(60),
    name: "worker_secret",
    kind: TableKind::Static,
    shard_by: &[ColId::new(1)],
    col_li: &[
      ColSchema::new(ColId::new(1), "tenant_id", SqlType::Uint8, true),
      ColSchema::new(ColId::new(2), "worker_name", SqlType::Text, true),
      ColSchema::new(ColId::new(3), "secret_key", SqlType::Text, true),
      ColSchema::new(ColId::new(4), "ciphertext", SqlType::Bytea, true),
      ColSchema::new(ColId::new(5), "key_ver", SqlType::Uint4, true),
      ColSchema::new(ColId::new(6), "updated_ms", SqlType::Uint8, true),
    ],
    handle: StaticHandleLayout::CommonPk(&[ColId::new(1), ColId::new(2), ColId::new(3)]),
    index_li: &[],
    cdc_mode: CdcMode::Row,
    write_policy: WritePolicy::ControlPlaneOnly,
    hidden_col_li: &[WORKER_SECRET_COL_CIPHERTEXT],
  };
}

impl RelRow for WorkerSecretRow {
  const TABLE: TableId = TableId::new(60);
  type Key = WorkerSecretRowKey;

  fn key(&self) -> Self::Key {
    WorkerSecretRowKey {
      tenant_id: self.tenant_id,
      worker_name: self.worker_name.clone(),
      secret_key: self.secret_key.clone(),
    }
  }

  fn encode(&self, out: &mut RowBuilder<'_>) -> RelResult<()> {
    let mark = out.len();
    out.try_start_schema(Self::SCHEMA.col_li)?;
    let res = self.encode_cols(out);
    if res.is_err() {
      out.truncate(mark);
    }
    res
  }

  fn decode(row: &DecodedRow<'_>) -> RelResult<Self> {
    Ok(Self {
      tenant_id: col_u64(row, 1, "tenant_id")?,
      worker_name: col_str(row, 2, "worker_name")?,
      secret_key: col_str(row, 3, "secret_key")?,
      ciphertext: col_bytes(row, 4, "ciphertext")?,
      key_ver: col_u32(row, 5, "key_ver")?,
      updated_ms: col_u64(row, 6, "updated_ms")?,
    })
  }
}

/// Static schema constant for `worker_secret` (id 60).
pub const WORKER_SECRET_SCHEMA: TableSchema = WorkerSecretRow::SCHEMA;
