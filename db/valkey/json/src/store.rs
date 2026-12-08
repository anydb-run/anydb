//! Keyspace-level JSON document parsing.
//!
//! The physical document rows are owned by `anydb_valkey_store::JsonBlobStore`;
//! this facade only binds a keyspace and validates client text into the shared
//! indexed binary representation.

use anydb_base::JsonbDoc;
use anydb_valkey_store::ValkeyKeyspace;

use crate::error::Result;

/// JSON document parser of one Valkey keyspace.
#[derive(Debug, Clone)]
pub struct JsonStore {
  keyspace: ValkeyKeyspace,
}

impl JsonStore {
  /// Binds the parser to the Valkey keyspace.
  #[inline]
  #[must_use]
  pub const fn new(keyspace: ValkeyKeyspace) -> Self {
    Self { keyspace }
  }

  /// Keyspace this parser belongs to.
  #[inline]
  #[must_use]
  pub const fn keyspace(&self) -> &ValkeyKeyspace {
    &self.keyspace
  }

  /// Parses client JSON text into its indexed binary form.
  pub fn parse(&self, raw: &str) -> Result<JsonbDoc> {
    parse_document(raw)
  }
}

/// Parses client JSON text into its indexed binary form.
pub fn parse_document(raw: &str) -> Result<JsonbDoc> {
  Ok(JsonbDoc::from_json_str(raw)?)
}
