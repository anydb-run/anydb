//! Self-describing binary codec for catalog metadata.
//!
//! Every object value starts with the fixed 16-byte [`ObjHeader`], so the CDC
//! invalidation path can decode an epoch without materializing the descriptor.
//! There is exactly one canonical layout: a fixed core body followed by an
//! optional dialect TLV trailer. A malformed value is rejected before any
//! large allocation.

use anydb_base::{
  ColId, DatabaseId, IndexId, JsonbDoc, OrgId, OwnedDatum, RoleId, SchemaId, ScopeId, SqlArray,
  SqlDecimal, SqlInterval, SqlType, StorageEpoch, StorageTier, TableId, TierPolicy,
  TierWritePolicy, Tso,
};
use hipstr::LocalHipByt;
use ipnet::IpNet;
use jiff::Timestamp;
use uuid::Uuid;

use crate::{
  error::{Error, Result},
  model::{
    ColumnMeta, ConstraintKind, ConstraintMeta, DatabaseMeta, EnumOidExt, FkAction, FkMatch,
    ForeignKeyMeta, GeneratedKind, IndexKeyAttr, IndexKind, IndexMeta, IndexState, MariaDbTableExt,
    MetaObject, OBJ_HEADER_LEN, ObjHeader, OracleTableExt, PartitionMeta, PgTableExt,
    ReplicaIdentity, SchemaState, TableExt, TableExtList, TableMeta,
  },
  wire,
};

/// Canonical body layout written by every encoder.
const FORMAT: u8 = 3;
/// Critical TLV carrying the fixed core body of one catalog value.
///
/// The body travels as a length-tagged item instead of the envelope core so a
/// descriptor larger than the 16-bit core field stays encodable, while every
/// writer still shares one forward-compatible envelope.
const TAG_VALUE_BODY: u16 = 0;
/// Tags a plain value decoder accepts; every other critical tag is rejected.
const VALUE_TLV_LI: [u16; 1] = [TAG_VALUE_BODY];
/// Encoded width of the [`TierPolicy`] trailer.
const TIER_TRAILER_LEN: usize = 26;

/// TLV tag of a [`PgTableExt`] record.
const TAG_PG_TABLE_EXT: u16 = 1;
/// TLV tag of a [`MariaDbTableExt`] record.
const TAG_MARIADB_TABLE_EXT: u16 = 2;
/// TLV tag of an [`OracleTableExt`] record.
const TAG_ORACLE_TABLE_EXT: u16 = 3;
/// TLV tag of an [`EnumOidExt`] record.
const TAG_ENUM_OID_EXT: u16 = 4;
/// TLV tag of a [`PartitionMeta`] record.
const TAG_PARTITION_EXT: u16 = 5;
/// TLV tag listing `ColId`s with `has_non_finite_numeric == true`.
const TAG_NON_FINITE_NUMERIC_EXT: u16 = 6;

/// Minimum wire width of one encoded column descriptor.
const COLUMN_MIN_WIRE: usize = 21;
/// Minimum wire width of one encoded constraint descriptor.
const CONSTRAINT_MIN_WIRE: usize = 8;
/// Minimum wire width of one encoded foreign-key descriptor.
const FOREIGN_KEY_MIN_WIRE: usize = 24;
/// Minimum wire width of one encoded index descriptor.
const INDEX_MIN_WIRE: usize = 16;
/// Minimum wire width of one `(col_id, enum_oid)` entry.
const ENUM_ENTRY_WIRE: usize = 8;
/// Minimum wire width of one column identifier.
const COL_ID_WIRE: usize = 4;

/// Tag of one encoded [`OwnedDatum`].
mod datum_tag {
  pub const NULL: u8 = 0;
  pub const BOOL: u8 = 1;
  pub const INT1: u8 = 2;
  pub const UINT1: u8 = 3;
  pub const INT2: u8 = 4;
  pub const UINT2: u8 = 5;
  pub const INT4: u8 = 6;
  pub const UINT4: u8 = 7;
  pub const INT8: u8 = 8;
  pub const UINT8: u8 = 9;
  pub const INT128: u8 = 10;
  pub const UINT128: u8 = 11;
  pub const FLOAT4: u8 = 12;
  pub const FLOAT8: u8 = 13;
  pub const TEXT: u8 = 14;
  pub const BYTEA: u8 = 15;
  pub const UUID: u8 = 16;
  pub const TIMESTAMP: u8 = 17;
  pub const DATE: u8 = 18;
  pub const TIME: u8 = 19;
  pub const TIME_TZ: u8 = 20;
  pub const INTERVAL: u8 = 21;
  pub const VECTOR: u8 = 22;
  pub const OID: u8 = 23;
  pub const JSONB: u8 = 24;
  pub const INET: u8 = 25;
  pub const NUMERIC: u8 = 26;
  pub const ARRAY: u8 = 27;
}

mod datum;
mod meta;
mod table;

pub(crate) use datum::{decode_datum, encode_datum};
pub(crate) use meta::{decode_database, decode_meta_object, encode_database, encode_meta_object};
pub(crate) use table::{
  decode_table_meta, decode_table_meta_ext, decode_table_meta_ext_epoch, decode_table_version,
  encode_table_meta, encode_table_meta_with_ext,
};

/// Wraps one encoded core body in a forward-compatible envelope.
pub(crate) fn seal_value(body: Vec<u8>) -> Result<Vec<u8>> {
  let mut envelope = wire::EnvelopeWriter::new(FORMAT, 0);
  envelope.tlv(wire::tlv_critical(TAG_VALUE_BODY), &body)?;
  Ok(envelope.finish()?)
}

/// Unwraps one plain value body, rejecting an unknown critical trailer item.
pub(crate) fn open_value(raw: &[u8]) -> Result<&[u8]> {
  let mut envelope = wire::EnvelopeReader::parse(raw)?;
  envelope.expect_ver(FORMAT)?;
  let mut body = None;
  while let Some(item) = envelope.next_tlv(&VALUE_TLV_LI)? {
    if item.id() == TAG_VALUE_BODY && body.replace(item.payload()).is_some() {
      return Err(Error::CorruptValue);
    }
  }
  body.ok_or(Error::CorruptValue)
}

/// Reads one boolean byte.
fn read_bool(r: &mut wire::Reader<'_>) -> Result<bool> {
  match r.u8()? {
    0 => Ok(false),
    1 => Ok(true),
    _ => Err(Error::CorruptValue),
  }
}

/// Rejects an element count that cannot fit the remaining bytes at the
/// minimum encoded width of one element.
fn bounded_len(len: u32, remain: usize, min_elem_wire: usize) -> Result<usize> {
  let len = usize::try_from(len).map_err(|_| Error::CorruptValue)?;
  let min_elem_wire = min_elem_wire.max(1);
  if len > remain / min_elem_wire {
    return Err(Error::CorruptValue);
  }
  Ok(len)
}
