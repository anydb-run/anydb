//! Self-describing binary codec for catalog metadata built on `zerocopy` + `icode`.
//!
//! Table descriptors start with the fixed 40-byte little-endian [`ObjHeader`] so
//! the CDC invalidation path can validate and decode an epoch without
//! materializing the body. Every body uses a strict `icode::decode_exact` frame
//! with zero `#[icode(default)]` silent zero-filling.

use anydb_base::{
  ColId, DatabaseId, IndexId, OrgId, OwnedDatum, PhysExtent, RoleId, SchemaId, StorageEpoch,
  StorageTier, TableId, TierPolicy, TierWritePolicy, Tso,
};
use anydb_spi_rel::IndexState;
use anydb_spi_type::SqlType;
use hipstr::LocalHipStr;

use crate::{
  error::{Error, Result},
  model::{
    ColumnMeta, ConstraintKind, ConstraintMeta, DatabaseMeta, FkAction, FkMatch, ForeignKeyMeta,
    GeneratedKind, IndexKeyAttr, IndexKind, IndexMeta, MariaDbTableExt, MetaObject, OBJ_HEADER_LEN,
    ObjHeader, OracleTableExt, PartitionMeta, PgTableExt, ReplicaIdentity, SchemaDiff,
    SchemaDiffKind, SchemaState, TableExt, TableExtList, TableMeta,
  },
  wire,
};

mod datum;
mod meta;
mod table;
mod table_wire;

pub(crate) use datum::{datum_from_bytes, datum_to_bytes};
pub(crate) use meta::{
  decode_database, decode_meta_object, decode_schema_diff, encode_database, encode_meta_object,
  encode_schema_diff,
};
pub(crate) use table::{
  decode_table_meta, decode_table_meta_ext, decode_table_meta_ext_epoch,
  decode_table_meta_ext_epoch_for, decode_table_meta_ext_for, decode_table_meta_for,
  decode_table_version, encode_table_meta, encode_table_meta_in, encode_table_meta_with_ext,
  encode_table_meta_with_ext_in,
};
pub use table_wire::{decode_column, decode_index, encode_column, encode_index};

/// Decodes one `icode` payload strictly, mapping frame/limit/budget/trailing errors
/// to [`Error::CorruptValue`].
#[inline]
pub(crate) fn decode_icode<'a, T: icode::Decode<'a>>(raw: &'a [u8]) -> Result<T> {
  if raw.is_empty() {
    return Err(Error::CorruptValue);
  }
  icode::decode_exact(raw).map_err(|_| Error::CorruptValue)
}
