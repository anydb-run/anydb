//! Schema version fences and incremental diffs.

use core::mem::size_of;

use anydb_base::{DatabaseId, SchemaId, TableId, TenantId};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, byteorder::big_endian::U64, transmute,
};

use crate::{
  error::{Error, Result},
  model::util::{push_opt_u64, read_opt_u64},
  wire,
};

/// Encoded width of one schema version fence row.
pub const SCHEMA_VER_LEN: usize = 16;

/// Per-database monotonic schema version fence.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SchemaVer {
  /// Latest committed schema version.
  pub version: u64,
  /// PD TSO physical publication time in milliseconds.
  pub updated_ts_ms: u64,
}

/// Fixed big-endian wire layout of [`SchemaVer`].
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct SchemaVerWire {
  version: U64,
  updated_ts_ms: U64,
}

const _: () = assert!(size_of::<SchemaVerWire>() == SCHEMA_VER_LEN);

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
    if raw.len() != SCHEMA_VER_LEN {
      return Err(Error::CorruptValue);
    }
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
  /// Tenant owning the changed object.
  pub tenant_id: TenantId,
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
  /// Encodes one diff record.
  pub fn encode(&self) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(62 + self.payload.len());
    out.extend_from_slice(&self.version.to_be_bytes());
    out.push(self.kind as u8);
    out.extend_from_slice(&self.tenant_id.get().to_be_bytes());
    out.extend_from_slice(&self.db_id.get().to_be_bytes());
    out.extend_from_slice(&self.schema_id.get().to_be_bytes());
    push_opt_u64(&mut out, self.old_schema_id.map(SchemaId::get));
    out.extend_from_slice(&self.table_id.get().to_be_bytes());
    push_opt_u64(&mut out, self.old_table_id.map(TableId::get));
    let len = u32::try_from(self.payload.len()).map_err(|_| Error::CorruptValue)?;
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(&self.payload);
    Ok(out)
  }

  /// Decodes one diff record.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let mut r = wire::Reader::new(raw);
    let version = r.u64()?;
    let kind = SchemaDiffKind::from_repr(r.u8()?).ok_or(Error::CorruptValue)?;
    let tenant_id = TenantId::new(r.u64()?);
    let db_id = DatabaseId::new(r.u64()?);
    let schema_id = SchemaId::new(r.u64()?);
    let old_schema_id = read_opt_u64(&mut r)?.map(SchemaId::new);
    let table_id = TableId::new(r.u64()?);
    let old_table_id = read_opt_u64(&mut r)?.map(TableId::new);
    let payload = r.raw()?.to_vec();
    if !r.is_empty() {
      return Err(Error::CorruptValue);
    }
    Ok(Self {
      version,
      kind,
      tenant_id,
      db_id,
      schema_id,
      old_schema_id,
      table_id,
      old_table_id,
      payload,
    })
  }
}
