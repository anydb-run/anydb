//! Unified cross-protocol TLS certificate store table definition (`tls_cert_store`, id 56).

use anydb_spi_rel::{RelErr, RelResult, StaticTable, TableSchema};
use anydb_spi_type::ColId;
use chunk_aead::{EnvelopeAadV2, envelope_aad_v2};
use rel_derive::RelTable;
pub use x509_lite::normalize_tls_host;

/// Column identifier of the hidden `key_enc` column on [`TLS_CERT_STORE_SCHEMA`].
pub const TLS_CERT_COL_KEY_ENC: ColId = ColId::new(4);

/// Unified TLS certificate row (`tls_cert_store`, id 56) shared across SMTP, S3, HTTP, and PG.
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 56,
  name = "tls_cert_store",
  shard_by = "tenant_id",
  pk = ["tenant_id", "host_norm"],
  cdc = "row",
  write_policy = "control_plane_only"
)]
pub struct TlsCertStoreRecord {
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Normalized host name (`mail.example.org` or `*.example.org`).
  pub host_norm: String,
  /// Full certificate chain in PEM encoding (leaf first).
  pub cert_pem: String,
  /// Envelope-encrypted private key PEM bytes, hidden from SQL projections.
  #[rel_col(hidden)]
  pub key_enc: Vec<u8>,
  /// Master key version used to seal `key_enc`.
  pub enc_key_ver: u32,
  /// Certificate validity start timestamp in milliseconds.
  pub not_before_ms: u64,
  /// Certificate validity end timestamp in milliseconds.
  pub not_after_ms: u64,
  /// Strictly increasing per-host certificate version.
  pub version: u64,
  /// Last update timestamp in milliseconds.
  pub updated_ms: u64,
}

/// Static schema constant for `tls_cert_store` (id 56).
pub const TLS_CERT_STORE_SCHEMA: TableSchema = TlsCertStoreRecord::SCHEMA;

/// Builds the canonical domain-separated `AADv2` binding `(tenant_id, host_norm, version, enc_key_ver)`.
pub fn tls_cert_aad(
  tenant_id: u64,
  host_norm: &str,
  version: u64,
  enc_key_ver: u32,
) -> RelResult<Vec<u8>> {
  if u16::try_from(host_norm.len()).is_err() {
    return Err(RelErr::TypeMismatch(Box::from(
      "tls_cert_store host_norm exceeds u16 length",
    )));
  }
  envelope_aad_v2(&EnvelopeAadV2 {
    cluster_id: [0_u8; 16],
    tenant_id,
    bucket_or_table_id: TLS_CERT_STORE_SCHEMA.table_id.get(),
    incarnation: 0,
    ver_seq_or_upload_id: version,
    alg_flags: 0,
    key_bytes: host_norm.as_bytes(),
    kek_id: enc_key_ver,
  })
  .map_err(|_| RelErr::TypeMismatch(Box::from("tls_cert_store AADv2 encoding failed")))
}

/// Validates a `tls_cert_store` record before persisting via control-plane transactions.
pub fn validate_tls_cert_record(row: &TlsCertStoreRecord) -> RelResult<()> {
  if row.tenant_id == 0 {
    return Err(RelErr::TypeMismatch(Box::from(
      "zero tenant_id in tls_cert_store",
    )));
  }
  let Some(norm) = normalize_tls_host(&row.host_norm) else {
    return Err(RelErr::TypeMismatch(Box::from(
      "invalid host_norm in tls_cert_store",
    )));
  };
  if norm != row.host_norm {
    return Err(RelErr::TypeMismatch(Box::from(
      "unnormalized host_norm in tls_cert_store",
    )));
  }
  if row.cert_pem.trim().is_empty() || row.key_enc.is_empty() {
    return Err(RelErr::TypeMismatch(Box::from(
      "empty cert_pem or key_enc in tls_cert_store",
    )));
  }
  if row.enc_key_ver == 0 || row.version == 0 {
    return Err(RelErr::TypeMismatch(Box::from(
      "zero enc_key_ver or version in tls_cert_store",
    )));
  }
  if row.not_after_ms <= row.not_before_ms {
    return Err(RelErr::TypeMismatch(Box::from(
      "invalid certificate validity window in tls_cert_store",
    )));
  }
  Ok(())
}
