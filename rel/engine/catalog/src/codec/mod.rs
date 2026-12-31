//! Self-describing binary codec for catalog metadata built on `zerocopy` + `icode`.
//!
//! Table descriptors start with the fixed 16-byte big-endian [`ObjHeader`] so
//! the CDC invalidation path can decode an epoch without materializing the body.
//! Every body uses a single canonical `icode` frame with `#[icode(default)]`
//! trailing evolution fields and zero double-envelope wrapping.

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

pub(crate) use datum::{datum_from_bytes, datum_to_bytes};
pub(crate) use meta::{
  decode_database, decode_meta_object, decode_schema_diff, encode_database, encode_meta_object,
  encode_schema_diff,
};
pub use table::{decode_column, decode_index, encode_column, encode_index};
pub(crate) use table::{
  decode_table_meta, decode_table_meta_ext, decode_table_meta_ext_epoch, decode_table_version,
  encode_table_meta, encode_table_meta_with_ext,
};

/// Decodes one `icode` payload, mapping frame/limit/budget errors to [`Error::CorruptValue`].
#[inline]
pub(crate) fn decode_icode<'a, T: icode::Decode<'a>>(raw: &'a [u8]) -> Result<T> {
  if raw.is_empty() {
    return Err(Error::CorruptValue);
  }
  icode::decode(raw).map_err(|_| Error::CorruptValue)
}
