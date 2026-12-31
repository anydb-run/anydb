//! KV row encoding, `DkimKeyring` envelope encryption, and PEM syntax validation for `tls_cert_store`.

use anydb_mail_core::{DkimKeyring, Error as MailCoreErr, decrypt_secret, encrypt_secret};
use anydb_spi_kv::{KeyRange, KvStore, KvTxn, WriteCond};
use anydb_spi_rel::{
  KeyBuilder, RelErr, RowBuilder, RowKeyAad, SpiRowCodec, ordkey, prefix_upper, row_key,
  row_prefix, table_prefix,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{
  ColId, ColSchema, Datum, KeyBuf, KeyspaceId, RowScratch, SqlType, TableId, TenantId,
};
pub use x509_lite::{normalize_tls_host, wildcard_host_for};

use crate::error::{Error, Result};

/// Reserved static table identifier for `tls_cert_store` (registered as
/// `anydb_spi_tenant::sys_table_id::TLS_CERT_STORE`).
pub const TLS_CERT_STORE_TABLE_ID: TableId = sys_table_id::TLS_CERT_STORE;

const TLS_CERT_AAD_PREFIX: &[u8] = b"anydb/tls-cert/v1\0";
const TLS_CERT_INDEX_TAG: u8 = b't';

static TLS_CERT_COLS: [ColSchema; 9] = [
  ColSchema::new(ColId::new(1), "tenant_id", SqlType::Uint8, true),
  ColSchema::new(ColId::new(2), "host_norm", SqlType::Text, true),
  ColSchema::new(ColId::new(3), "cert_pem", SqlType::Text, true),
  ColSchema::new(ColId::new(4), "key_enc", SqlType::Bytea, true),
  ColSchema::new(ColId::new(5), "enc_key_ver", SqlType::Uint4, true),
  ColSchema::new(ColId::new(6), "not_before_ms", SqlType::Uint8, true),
  ColSchema::new(ColId::new(7), "not_after_ms", SqlType::Uint8, true),
  ColSchema::new(ColId::new(8), "version", SqlType::Uint8, true),
  ColSchema::new(ColId::new(9), "updated_ms", SqlType::Uint8, true),
];

/// Wire/KV mirror of `tls_cert_store` (table id 56) with envelope-encrypted key bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SealedTlsCertRow {
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Normalized exact or single-label wildcard host name.
  pub host_norm: String,
  /// Full certificate chain PEM text.
  pub cert_pem: String,
  /// Envelope-encrypted private key PEM bytes.
  pub key_enc: Vec<u8>,
  /// Master key version used to seal `key_enc`.
  pub enc_key_ver: u32,
  /// Validity start timestamp in milliseconds.
  pub not_before_ms: u64,
  /// Validity end timestamp in milliseconds.
  pub not_after_ms: u64,
  /// Monotonic per-host version.
  pub version: u64,
  /// Last update timestamp in milliseconds.
  pub updated_ms: u64,
}

/// Result returned by [`upsert_tls_cert_kv`] summarizing idempotency and version state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsCertUpsertOutcome {
  /// Normalized host name persisted under `tls_cert_store`.
  pub host_norm: String,
  /// Monotonic certificate version after the upsert.
  pub version: u64,
  /// Whether the existing row already carried the identical certificate and key payload.
  pub unchanged: bool,
  /// Encoded `SealedTlsCertRow` written or retained in KV.
  pub row: SealedTlsCertRow,
}

/// Borrowed input payload for [`upsert_tls_cert_kv`].
#[derive(Debug, Clone, Copy)]
pub struct TlsCertUpsertInput<'a> {
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Raw or normalized target host name.
  pub raw_host: &'a str,
  /// Full certificate chain in PEM encoding.
  pub cert_pem: &'a str,
  /// Plaintext private key in PEM encoding (encrypted before persisting).
  pub key_pem: &'a str,
  /// Certificate validity start timestamp in milliseconds.
  pub not_before_ms: u64,
  /// Certificate validity end timestamp in milliseconds.
  pub not_after_ms: u64,
  /// Current control-plane timestamp in milliseconds.
  pub now_ms: u64,
}

/// Builds the canonical domain-separated AEAD AAD for `tls_cert_store` envelope encryption.
pub fn tls_cert_aad(
  tenant_id: u64,
  host_norm: &str,
  version: u64,
  enc_key_ver: u32,
) -> Result<Vec<u8>> {
  let host_len = u16::try_from(host_norm.len())
    .map_err(|_| Error::Config("tls_cert_store host_norm exceeds u16 length"))?;
  let mut aad = Vec::with_capacity(TLS_CERT_AAD_PREFIX.len() + 8 + 4 + 8 + 2 + host_norm.len());
  aad.extend_from_slice(TLS_CERT_AAD_PREFIX);
  aad.extend_from_slice(&tenant_id.to_be_bytes());
  aad.extend_from_slice(&enc_key_ver.to_be_bytes());
  aad.extend_from_slice(&version.to_be_bytes());
  aad.extend_from_slice(&host_len.to_be_bytes());
  aad.extend_from_slice(host_norm.as_bytes());
  Ok(aad)
}

/// Computes a stable digest over `(cert_pem, key_pem)` for idempotent upsert checks.
#[must_use]
pub fn tls_pair_digest(cert_pem: &str, key_pem: &str) -> [u8; 32] {
  let mut hasher = blake3::Hasher::new();
  hasher.update(b"anydb/tls-cert-digest/v1\0");
  hasher.update(&(cert_pem.len() as u64).to_le_bytes());
  hasher.update(cert_pem.as_bytes());
  hasher.update(&(key_pem.len() as u64).to_le_bytes());
  hasher.update(key_pem.as_bytes());
  *hasher.finalize().as_bytes()
}

/// Encodes `(tenant_id, host_norm)` into the canonical `CommonPk` KV handle for table 56.
#[must_use]
pub fn encode_tls_cert_handle(tenant_id: u64, host_norm: &str) -> Vec<u8> {
  let mut key_buf = KeyBuf::new();
  let mut builder = KeyBuilder::new(&mut key_buf);
  let buf = builder.as_mut_vec();
  buf.extend_from_slice(&ordkey::encode_u64_arr(tenant_id));
  ordkey::encode_bytes(host_norm.as_bytes(), buf);
  key_buf.into_vec()
}

/// Decodes `(tenant_id, host_norm)` from a `tls_cert_store` `CommonPk` KV handle.
pub fn decode_tls_cert_handle(handle: &[u8]) -> Result<(u64, String)> {
  let head = handle
    .get(..8)
    .ok_or(Error::Config("truncated tenant_id in tls_cert_store pk"))?;
  let arr: [u8; 8] = head
    .try_into()
    .map_err(|_| Error::Config("invalid tenant_id in tls_cert_store pk"))?;
  let tenant_id = ordkey::decode_u64_arr(arr);
  let cur = handle
    .get(8..)
    .ok_or(Error::Config("missing host_norm in tls_cert_store pk"))?;
  let (raw_host, consumed) = ordkey::decode_bytes(cur)
    .map_err(|_| Error::Config("invalid host_norm in tls_cert_store pk"))?;
  let tail = cur
    .get(consumed..)
    .ok_or(Error::Config("overflow in tls_cert_store pk"))?;
  if !tail.is_empty() {
    return Err(Error::Config("trailing bytes in tls_cert_store pk"));
  }
  let host_norm =
    String::from_utf8(raw_host).map_err(|_| Error::Config("non-utf8 host_norm in pk"))?;
  Ok((tenant_id, host_norm))
}

/// Builds the colocated KV row key for `(tenant_id, host_norm)` in table 56.
pub fn tls_cert_row_key(tenant_id: u64, host_norm: &str) -> Result<Vec<u8>> {
  let handle = encode_tls_cert_handle(tenant_id, host_norm);
  let shard = tenant_id.to_be_bytes();
  row_key(true, &shard, TLS_CERT_STORE_TABLE_ID, &handle)
    .map(KeyBuf::into_vec)
    .map_err(Error::from)
}

/// Encodes a [`SealedTlsCertRow`] into the canonical `SpiRowCodec` byte image of table 56.
pub fn encode_sealed_tls_cert_row(row: &SealedTlsCertRow) -> Result<Vec<u8>> {
  let kv_key = tls_cert_row_key(row.tenant_id, &row.host_norm)?;
  let mut buf = Vec::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), kv_key.as_slice());
  let mut out = RowBuilder::new_with_aad(&mut buf, aad);
  out.start_schema(&TLS_CERT_COLS);
  out.push_col(ColId::new(1), Datum::Uint8(row.tenant_id))?;
  out.push_col(ColId::new(2), Datum::Text(&row.host_norm))?;
  out.push_col(ColId::new(3), Datum::Text(&row.cert_pem))?;
  out.push_col(ColId::new(4), Datum::Bytea(&row.key_enc))?;
  out.push_col(ColId::new(5), Datum::Uint4(row.enc_key_ver))?;
  out.push_col(ColId::new(6), Datum::Uint8(row.not_before_ms))?;
  out.push_col(ColId::new(7), Datum::Uint8(row.not_after_ms))?;
  out.push_col(ColId::new(8), Datum::Uint8(row.version))?;
  out.push_col(ColId::new(9), Datum::Uint8(row.updated_ms))?;
  Ok(buf)
}

/// Decodes a [`SealedTlsCertRow`] from a raw `SpiRowCodec` payload of table 56.
pub fn decode_sealed_tls_cert_row(kv_key: &[u8], bytes: &[u8]) -> Result<SealedTlsCertRow> {
  let mut scratch = RowScratch::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), kv_key);
  let decoded = SpiRowCodec
    .decode_row_with_aad(&TLS_CERT_COLS, bytes, &[], &mut scratch, aad)
    .map_err(|err| Error::Rel(RelErr::TypeMismatch(err.to_string().into_boxed_str())))?;
  let tenant_id = match decoded.get(ColId::new(1)) {
    Some(Datum::Uint8(v)) => v,
    _ => return Err(Error::Config("missing tenant_id in tls_cert_store")),
  };
  let host_norm = match decoded.get(ColId::new(2)) {
    Some(Datum::Text(v)) => v.to_owned(),
    _ => return Err(Error::Config("missing host_norm in tls_cert_store")),
  };
  let cert_pem = match decoded.get(ColId::new(3)) {
    Some(Datum::Text(v)) => v.to_owned(),
    _ => return Err(Error::Config("missing cert_pem in tls_cert_store")),
  };
  let key_enc = match decoded.get(ColId::new(4)) {
    Some(Datum::Bytea(v)) => v.to_vec(),
    _ => return Err(Error::Config("missing key_enc in tls_cert_store")),
  };
  let enc_key_ver = match decoded.get(ColId::new(5)) {
    Some(Datum::Uint4(v)) => v,
    _ => return Err(Error::Config("missing enc_key_ver in tls_cert_store")),
  };
  let not_before_ms = match decoded.get(ColId::new(6)) {
    Some(Datum::Uint8(v)) => v,
    _ => return Err(Error::Config("missing not_before_ms in tls_cert_store")),
  };
  let not_after_ms = match decoded.get(ColId::new(7)) {
    Some(Datum::Uint8(v)) => v,
    _ => return Err(Error::Config("missing not_after_ms in tls_cert_store")),
  };
  let version = match decoded.get(ColId::new(8)) {
    Some(Datum::Uint8(v)) => v,
    _ => return Err(Error::Config("missing version in tls_cert_store")),
  };
  let updated_ms = match decoded.get(ColId::new(9)) {
    Some(Datum::Uint8(v)) => v,
    _ => return Err(Error::Config("missing updated_ms in tls_cert_store")),
  };
  Ok(SealedTlsCertRow {
    tenant_id,
    host_norm,
    cert_pem,
    key_enc,
    enc_key_ver,
    not_before_ms,
    not_after_ms,
    version,
    updated_ms,
  })
}

/// Decrypts `row.key_enc` with `keyring` and validates UTF-8 PEM encoding.
pub fn decrypt_sealed_tls_row(keyring: &DkimKeyring, row: &SealedTlsCertRow) -> Result<String> {
  let host_norm = normalize_tls_host(&row.host_norm)
    .ok_or(Error::Config("invalid host_norm in sealed tls row"))?;
  let aad = tls_cert_aad(row.tenant_id, &host_norm, row.version, row.enc_key_ver)?;
  let key_bytes = decrypt_secret(keyring, row.enc_key_ver, &aad, &row.key_enc)?;
  String::from_utf8(key_bytes).map_err(|_| Error::Config("decrypted tls key is not utf-8"))
}

/// Validates, seals with `DkimKeyring`, and atomically upserts one certificate into table 56.
pub async fn upsert_tls_cert_kv<B: KvStore>(
  kv: &B,
  keyring: &DkimKeyring,
  input: TlsCertUpsertInput<'_>,
) -> Result<TlsCertUpsertOutcome> {
  let TlsCertUpsertInput {
    tenant_id,
    raw_host,
    cert_pem,
    key_pem,
    not_before_ms,
    not_after_ms,
    now_ms,
  } = input;
  if tenant_id == 0 {
    return Err(Error::Config("zero tenant_id in tls_cert_store upsert"));
  }
  let host_norm =
    normalize_tls_host(raw_host).ok_or(Error::Config("invalid host_norm in tls_cert_store"))?;
  if cert_pem.trim().is_empty() || key_pem.trim().is_empty() {
    return Err(Error::Config("empty certificate or key PEM"));
  }
  if not_after_ms <= not_before_ms {
    return Err(Error::Config("invalid certificate validity window"));
  }
  let enc_key_ver = keyring
    .active_ver()
    .ok_or(Error::Mail(MailCoreErr::Crypto))?;
  let row_key_bytes = tls_cert_row_key(tenant_id, &host_norm)?;
  let index_key = tls_cert_tenant_index_key(tenant_id)?;
  let row_fence = kv.shard_fence(&row_key_bytes)?;
  let index_fence = kv.shard_fence(&index_key)?;
  let mut fence_li = vec![row_fence];
  if index_fence != row_fence {
    fence_li.push(index_fence);
  }

  let mut txn = kv.begin(None).await?;
  let existing = match txn.get(&row_key_bytes, None).await? {
    Some(raw) => Some(decode_sealed_tls_cert_row(&row_key_bytes, &raw)?),
    None => None,
  };
  if let Some(prev) = &existing
    && prev.cert_pem == cert_pem
  {
    let aad = tls_cert_aad(tenant_id, &host_norm, prev.version, prev.enc_key_ver)?;
    if let Ok(prev_key_bytes) = decrypt_secret(keyring, prev.enc_key_ver, &aad, &prev.key_enc)
      && prev_key_bytes == key_pem.as_bytes()
    {
      // Keep the tenant index consistent with existing rows without a second transaction.
      if txn.get(&index_key, None).await?.is_none() {
        txn.put_cond(index_key, vec![1], WriteCond::IfAbsent)?;
        txn.commit(&fence_li, None).await?;
      } else {
        txn.rollback().await?;
      }
      return Ok(TlsCertUpsertOutcome {
        host_norm,
        version: prev.version,
        unchanged: true,
        row: prev.clone(),
      });
    }
  }
  let next_version = existing.as_ref().map_or(1, |prev| prev.version + 1);
  let aad = tls_cert_aad(tenant_id, &host_norm, next_version, enc_key_ver)?;
  let key_enc = encrypt_secret(keyring, enc_key_ver, &aad, key_pem.as_bytes())?;
  let row = SealedTlsCertRow {
    tenant_id,
    host_norm: host_norm.clone(),
    cert_pem: cert_pem.to_owned(),
    key_enc,
    enc_key_ver,
    not_before_ms,
    not_after_ms,
    version: next_version,
    updated_ms: now_ms,
  };
  let encoded = encode_sealed_tls_cert_row(&row)?;
  let cond = match existing {
    Some(_) => WriteCond::None,
    None => WriteCond::IfAbsent,
  };
  txn.put_cond(row_key_bytes, encoded, cond)?;
  // Always stage the index entry in the same transaction so a concurrent
  // `remove_tls_cert_tenant_index_if_empty` delete conflicts instead of dropping it.
  txn.put(index_key, vec![1])?;
  txn.commit(&fence_li, None).await?;
  Ok(TlsCertUpsertOutcome {
    host_norm,
    version: next_version,
    unchanged: false,
    row,
  })
}

fn tls_cert_index_prefix() -> Result<Vec<u8>> {
  let mut key = table_prefix(
    true,
    &TenantId::ROOT.get().to_be_bytes(),
    TLS_CERT_STORE_TABLE_ID,
  )?;
  key.push(TLS_CERT_INDEX_TAG);
  Ok(key)
}

/// Builds the KV key recording that `tenant_id` has at least one certificate.
pub fn tls_cert_tenant_index_key(tenant_id: u64) -> Result<Vec<u8>> {
  let mut key = tls_cert_index_prefix()?;
  key.extend_from_slice(&tenant_id.to_be_bytes());
  Ok(key)
}

/// Prefix matching every TLS certificate tenant index entry.
pub fn tls_cert_tenant_index_prefix() -> Result<Vec<u8>> {
  tls_cert_index_prefix()
}

/// Decodes one tenant identifier from a tenant index key suffix.
#[must_use]
pub fn decode_tls_cert_tenant_index_key(key: &[u8]) -> Option<u64> {
  let start = key.len().checked_sub(8)?;
  let raw: [u8; 8] = key.get(start..)?.try_into().ok()?;
  Some(u64::from_be_bytes(raw))
}

/// Removes `tenant_id` from the tenant index when no certificate row remains.
pub async fn remove_tls_cert_tenant_index_if_empty<B: KvStore>(
  kv: &B,
  tenant_id: u64,
) -> Result<()> {
  let prefix = row_prefix(true, &tenant_id.to_be_bytes(), TLS_CERT_STORE_TABLE_ID)?;
  let end = prefix_upper(&prefix)?;
  let key = tls_cert_tenant_index_key(tenant_id)?;
  let row_fence = kv.shard_fence(&prefix)?;
  let index_fence = kv.shard_fence(&key)?;
  let mut fence_li = vec![row_fence];
  if index_fence != row_fence {
    fence_li.push(index_fence);
  }
  let mut txn = kv.begin(None).await?;
  let rows = match txn.scan(&KeyRange::forward(prefix, end, 1), None).await {
    Ok(rows) => rows,
    Err(err) => {
      let _ = txn.rollback().await;
      return Err(Error::Kv(err));
    }
  };
  if !rows.is_empty() {
    txn.rollback().await?;
    return Ok(());
  }
  if let Err(err) = txn.delete_cond(key, WriteCond::None) {
    let _ = txn.rollback().await;
    return Err(Error::Kv(err));
  }
  txn.commit(&fence_li, None).await?;
  Ok(())
}

/// Scans all `tls_cert_store` rows for `tenant_id` (bounded by `limit`) from KV.
pub async fn scan_tenant_tls_certs_kv<B: KvStore>(
  kv: &B,
  tenant_id: u64,
  limit: usize,
) -> Result<Vec<SealedTlsCertRow>> {
  let start = row_prefix(true, &tenant_id.to_be_bytes(), TLS_CERT_STORE_TABLE_ID)?;
  let end = prefix_upper(&start)?;
  let pairs = kv
    .scan(&KeyRange::forward(start, end, limit.max(1)), None, None)
    .await?;
  let mut rows = Vec::with_capacity(pairs.len());
  for pair in pairs {
    rows.push(decode_sealed_tls_cert_row(&pair.key, &pair.val)?);
  }
  Ok(rows)
}
