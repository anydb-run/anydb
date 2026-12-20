//! PostgreSQL 19 aligned catalog metadata.
//!
//! The model stores the logical 4-level identity plus every physical fact the
//! executor needs: Mode A scope, physical table id, catalog epoch, column
//! defaults for Row v2 backfill, expression bytes and online index state.

mod database;
mod ext;
mod foreign;
mod index;
mod key;
mod object;
mod partition;
mod schema;
mod table;
pub(crate) mod util;

pub use database::{DatabaseMeta, OrgPolicy};
pub use ext::{EnumOidExt, MariaDbTableExt, OracleTableExt, PgTableExt, TableExt, TableExtList};
pub use foreign::{FkAction, FkMatch, ForeignKeyMeta};
pub use index::{IndexKeyAttr, IndexKind, IndexMeta, IndexState};
pub use key::TableKey;
pub use object::{MetaKind, MetaObject, MetaObjectKey};
pub use partition::PartitionMeta;
pub use schema::{SCHEMA_VER_LEN, SchemaDiff, SchemaDiffKind, SchemaVer};
pub use table::{
  ColumnMeta, ConstraintKind, ConstraintMeta, EnumLabelMeta, EnumTypeMeta, GeneratedKind,
  HandleLayout, OBJ_HEADER_LEN, ObjHeader, ReplicaIdentity, SchemaState, TableMeta, handle_col,
  is_int_handle_type, try_handle_col,
};
