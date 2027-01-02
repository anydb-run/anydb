//! PostgreSQL 19 aligned catalog metadata.
//!
//! The model stores the logical 4-level identity plus every physical fact the
//! executor needs: Mode A scope, physical table id, catalog epoch, column
//! defaults for Row v2 backfill, expression bytes and online index state.

mod database;
mod ext;
mod foreign;
pub(crate) mod header;
mod index;
mod key;
mod object;
mod partition;
mod schema;
mod table;

pub use database::{DatabaseMeta, OrgPolicy};
pub use ext::{EnumOidExt, MariaDbTableExt, OracleTableExt, PgTableExt, TableExt, TableExtList};
pub use foreign::{FkAction, FkMatch, ForeignKeyMeta};
pub use header::{OBJ_HEADER_FORMAT_VER, OBJ_HEADER_LEN, OBJ_HEADER_MAGIC, ObjHeader};
pub use index::{IndexKeyAttr, IndexKind, IndexMeta};
pub use key::TableKey;
pub use object::{MetaKind, MetaObject, MetaObjectKey};
pub use partition::PartitionMeta;
pub use schema::{SCHEMA_VER_LEN, SchemaDiff, SchemaDiffKind, SchemaVer};
pub use table::{
  ColumnMeta, ConstraintKind, ConstraintMeta, EnumLabelMeta, EnumTypeMeta, GeneratedKind,
  HandleLayout, ReplicaIdentity, SchemaState, TableMeta, handle_col, is_int_handle_type,
  try_handle_col,
};
