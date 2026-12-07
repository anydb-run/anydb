//! JSON document parsing, canonicalization and physical key projection.
//!
//! Client text is validated with `sonic-rs` and canonicalized before it reaches
//! the binary JSONB encoder, so two equivalent spellings persist to the same
//! indexed document and never diverge by whitespace.

use anydb_base::{DatabaseId, JsonbDoc, TenantId};
use anydb_valkey_store::{SubTag, ValkeyKeyspace, sub_key};
use sonic_rs::Value;

use crate::error::{Error, Result};

/// Re-serializes JSON text into its canonical compact form.
pub fn canonical_text(raw: &str) -> Result<String> {
  let value: Value = sonic_rs::from_str(raw).map_err(|err| Error::Text(err.to_string()))?;
  sonic_rs::to_string(&value).map_err(|err| Error::Text(err.to_string()))
}

/// Parses JSON text into the binary JSONB representation stored by `JSON.SET`.
pub fn parse_document(raw: &str) -> Result<JsonbDoc> {
  let canonical = canonical_text(raw)?;
  Ok(JsonbDoc::from_json_str(&canonical)?)
}

/// JSON document and path rows of one Valkey keyspace.
#[derive(Debug, Clone)]
pub struct JsonStore {
  keyspace: ValkeyKeyspace,
}

impl JsonStore {
  /// Binds the store to the Valkey keyspace.
  #[inline]
  #[must_use]
  pub const fn new(keyspace: ValkeyKeyspace) -> Self {
    Self { keyspace }
  }

  /// Parses one document into its JSONB representation.
  pub fn parse(&self, raw: &str) -> Result<JsonbDoc> {
    parse_document(raw)
  }

  /// Physical path row key inside the Valkey keyspace.
  #[must_use]
  pub fn path_key(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    version: u64,
    path: &[u8],
  ) -> Vec<u8> {
    self
      .keyspace
      .pack(&sub_key(tenant_id, db_id, version, SubTag::Data, path))
  }
}
