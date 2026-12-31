//! Schema version fences and incremental diffs.

use core::mem::size_of;

use anydb_base::{DatabaseId, OrgId, SchemaId, TableId};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, byteorder::big_endian::U64, transmute,
};

use crate::{
  codec,
  error::{Error, Result},
};

/// Encoded width of one schema version fence row.
pub const SCHEMA_VER_LEN: usize = 16;

/// Per-database monotonic schema version fence.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SchemaVer {
  /// Latest committed schema version.
  pub version: u64,
  /// Full HLC/TSO snapshot timestamp of the latest publish.
  pub updated_ts_ms: u64,
}

/// Fixed big-endian wire layout of [`SchemaVer`].
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct SchemaVerWire {
  version: U64,
  updated_ts_ms: U64,
}

const _: [(); SCHEMA_VER_LEN] = [(); size_of::<SchemaVerWire>()];

impl SchemaVer {
  /// Encodes the fixed-width version value.
  pub fn encode(&self) -> [u8; SCHEMA_VER_LEN] {
    transmute!(SchemaVerWire {
      version: U64::new(self.version),
      updated_ts_ms: U64::new(self.updated_ts_ms),
    })
  }

  /// Decodes the fixed-width version value.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let wire = SchemaVerWire::ref_from_bytes(raw).map_err(|_| Error::CorruptValue)?;
    Ok(Self {
      version: wire.version.get(),
      updated_ts_ms: wire.updated_ts_ms.get(),
    })
  }
}

/// Kind of one incremental schema diff record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, strum::FromRepr)]
#[repr(u8)]
pub enum SchemaDiffKind {
  /// A table descriptor was created.
  #[default]
  Create = 0,
  /// A table descriptor was replaced.
  Alter = 1,
  /// A table descriptor was detached.
  Drop = 2,
}

/// One incremental schema diff record.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SchemaDiff {
  /// Schema version this record advances to.
  pub version: u64,
  /// Kind of change.
  pub kind: SchemaDiffKind,
  /// Org owning the changed object.
  pub org_id: OrgId,
  /// Database owning the changed object.
  pub db_id: DatabaseId,
  /// Schema owning the changed object.
  pub schema_id: SchemaId,
  /// Previous schema of a moved object, if any.
  pub old_schema_id: Option<SchemaId>,
  /// Current logical table identifier.
  pub table_id: TableId,
  /// Previous logical table identifier, if any.
  pub old_table_id: Option<TableId>,
  /// Opaque diff payload.
  pub payload: Vec<u8>,
}

impl SchemaDiff {
  /// Encodes one diff record using the catalog `icode` codec.
  pub fn encode(&self) -> Result<Vec<u8>> {
    codec::encode_schema_diff(self)
  }

  /// Decodes one diff record from the catalog `icode` codec.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    codec::decode_schema_diff(raw)
  }
}
