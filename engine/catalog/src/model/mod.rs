//! PostgreSQL 19 aligned catalog metadata.
//!
//! The model stores the logical 4-level identity plus every physical fact the
//! executor needs: Mode A scope, physical table id, catalog epoch, column
//! defaults for Row v2 backfill, expression bytes and online index state.

mod database;
mod key;
mod object;
mod partition;
mod role;
mod schema;
mod table;
pub(crate) mod util;

pub use database::{DatabaseMeta, TenantMeta};
pub use key::TableKey;
pub use object::{MetaKind, MetaObject, MetaObjectKey};
pub use partition::PartitionMeta;
pub use role::{RoleMemberMeta, RoleMeta};
pub use schema::{SCHEMA_VER_LEN, SchemaDiff, SchemaDiffKind, SchemaVer};
pub use table::{
  ColumnMeta, ConstraintKind, ConstraintMeta, EnumLabelMeta, EnumOidExt, EnumTypeMeta,
  GeneratedKind, IndexConfig, IndexKeyAttr, IndexKind, IndexMeta, IndexState, MariaDbTableExt,
  OBJ_HEADER_LEN, ObjHeader, OracleTableExt, PgTableExt, ReplicaIdentity, TableExt, TableExtList,
  TableMeta,
};
