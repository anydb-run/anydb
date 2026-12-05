//! PostgreSQL 19 aligned catalog metadata.
//!
//! The model stores the logical 4-level identity plus every physical fact the
//! executor needs: Mode A scope, physical table id, catalog epoch, column
//! defaults for Row v2 backfill, expression bytes and online index state.

use core::fmt;

use anydb_base::{
  ColId, DatabaseId, IndexId, LeaseOwnerId, NodeId, Oid, OwnedDatum, RoleId, RoleScope, SchemaId,
  ScopeId, SqlType, TableId, TenantId, TierPolicy, TimeoutCeiling,
};
use hipstr::LocalHipStr;

use crate::{
  codec,
  error::{Error, Result},
};

/// Width of the encoded object header written before a table value.
pub const OBJ_HEADER_LEN: usize = 16;

/// How a generated column is materialized.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, strum::FromRepr)]
#[repr(u8)]
pub enum GeneratedKind {
  /// Ordinary stored column.
  #[default]
  None = 0,
  /// Computed at write time.
  Stored = 1,
  /// Computed at read time.
  Virtual = 2,
}

impl GeneratedKind {
  /// PostgreSQL `pg_attribute.attgenerated` character.
  #[inline]
  pub const fn as_char(self) -> char {
    match self {
      Self::None => '\0',
      Self::Stored => 's',
      Self::Virtual => 'v',
    }
  }

  /// Parses `pg_attribute.attgenerated`, where the empty value means `None`.
  pub fn from_char(raw: char) -> Result<Self> {
    match raw {
      '\0' => Ok(Self::None),
      's' => Ok(Self::Stored),
      'v' => Ok(Self::Virtual),
      _ => Err(Error::CorruptValue),
    }
  }
}

/// PostgreSQL `pg_class.relreplident` value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, strum::FromRepr)]
#[repr(u8)]
pub enum ReplicaIdentity {
  /// Primary key or first unique index.
  #[default]
  Default = 0,
  /// No identity is recorded.
  Nothing = 1,
  /// Whole row is logged.
  Full = 2,
  /// A named unique index is logged.
  Index = 3,
}

impl ReplicaIdentity {
  /// PostgreSQL identity character.
  #[inline]
  pub const fn as_char(self) -> char {
    match self {
      Self::Default => 'd',
      Self::Nothing => 'n',
      Self::Full => 'f',
      Self::Index => 'i',
    }
  }

  /// Parses a PostgreSQL identity character.
  pub fn from_char(raw: char) -> Result<Self> {
    match raw {
      'd' => Ok(Self::Default),
      'n' => Ok(Self::Nothing),
      'f' => Ok(Self::Full),
      'i' => Ok(Self::Index),
      _ => Err(Error::CorruptValue),
    }
  }
}

/// PostgreSQL `pg_constraint.contype` value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, strum::FromRepr)]
#[repr(u8)]
pub enum ConstraintKind {
  /// `CHECK`.
  Check = 0,
  /// `FOREIGN KEY`.
  ForeignKey = 1,
  /// `PRIMARY KEY`.
  PrimaryKey = 2,
  /// `UNIQUE`.
  Unique = 3,
  /// Constraint trigger.
  Trigger = 4,
  /// `EXCLUDE`.
  Exclusion = 5,
  /// `NOT NULL`, a first-class row since PostgreSQL 17.
  NotNull = 6,
}

impl ConstraintKind {
  /// PostgreSQL `contype` character.
  #[inline]
  pub const fn as_char(self) -> char {
    match self {
      Self::Check => 'c',
      Self::ForeignKey => 'f',
      Self::PrimaryKey => 'p',
      Self::Unique => 'u',
      Self::Trigger => 't',
      Self::Exclusion => 'x',
      Self::NotNull => 'n',
    }
  }

  /// Parses a PostgreSQL `contype` character.
  pub fn from_char(raw: char) -> Result<Self> {
    match raw {
      'c' => Ok(Self::Check),
      'f' => Ok(Self::ForeignKey),
      'p' => Ok(Self::PrimaryKey),
      'u' => Ok(Self::Unique),
      't' => Ok(Self::Trigger),
      'x' => Ok(Self::Exclusion),
      'n' => Ok(Self::NotNull),
      _ => Err(Error::CorruptValue),
    }
  }
}

/// Lifecycle of one secondary index during online DDL.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, strum::FromRepr)]
#[repr(u8)]
pub enum IndexState {
  /// Not present in the catalog.
  Absent = 0,
  /// Old rows may still read it; new writes only delete.
  DeleteOnly = 1,
  /// New writes maintain it; the optimizer cannot see it yet.
  WriteOnly = 2,
  /// New writes maintain it while historical rows are backfilled.
  WriteReorg = 3,
  /// Visible to the optimizer and fully maintained.
  #[default]
  Public = 4,
}

impl IndexState {
  /// Whether the optimizer may use the index.
  #[inline]
  pub const fn is_public(self) -> bool {
    matches!(self, Self::Public)
  }

  /// Whether a DML insert or update must maintain the index.
  #[inline]
  pub const fn maintains_write(self) -> bool {
    matches!(self, Self::WriteOnly | Self::WriteReorg | Self::Public)
  }

  /// Whether a DML delete must remove index entries.
  #[inline]
  pub const fn maintains_delete(self) -> bool {
    matches!(
      self,
      Self::DeleteOnly | Self::WriteOnly | Self::WriteReorg | Self::Public
    )
  }

  /// Whether an online backfill may run in this state.
  #[inline]
  pub const fn permits_backfill(self) -> bool {
    matches!(self, Self::WriteOnly | Self::WriteReorg)
  }

  /// Next state of the forward-only online DDL pipeline.
  #[inline]
  pub const fn next(self) -> Option<Self> {
    match self {
      Self::Absent => Some(Self::DeleteOnly),
      Self::DeleteOnly => Some(Self::WriteOnly),
      Self::WriteOnly => Some(Self::WriteReorg),
      Self::WriteReorg => Some(Self::Public),
      Self::Public => None,
    }
  }

  /// Raw discriminant.
  #[inline]
  pub const fn as_u8(self) -> u8 {
    self as u8
  }

  /// Decodes a raw discriminant.
  pub fn from_u8(raw: u8) -> Result<Self> {
    match raw {
      0 => Ok(Self::Absent),
      1 => Ok(Self::DeleteOnly),
      2 => Ok(Self::WriteOnly),
      3 => Ok(Self::WriteReorg),
      4 => Ok(Self::Public),
      _ => Err(Error::CorruptValue),
    }
  }
}

/// One label of a user-defined enum type.
#[derive(Debug, Clone, PartialEq)]
pub struct EnumLabelMeta {
  /// Label text.
  pub name: LocalHipStr<'static>,
  /// `pg_enum.oid` of this label.
  pub pg_oid: u32,
  /// `pg_enum.enumsortorder`, one-based in declared order.
  pub sort_order: f32,
}

/// One user-defined `CREATE TYPE ... AS ENUM` descriptor.
///
/// The columns of a table still report `text`/`_text` on the wire; the enum
/// OID recorded in [`ColumnMeta::enum_type_oid`] only feeds catalog
/// introspection and DML label validation.
#[derive(Debug, Clone, PartialEq)]
pub struct EnumTypeMeta {
  /// PostgreSQL OID of the enum type.
  pub pg_oid: u32,
  /// PostgreSQL OID of the enum array type.
  pub array_oid: u32,
  /// Owning schema.
  pub schema_id: SchemaId,
  /// Unqualified type name.
  pub name: LocalHipStr<'static>,
  /// Labels in declared order.
  pub label_li: Vec<EnumLabelMeta>,
}

impl EnumTypeMeta {
  /// Whether `label` is one of the declared labels.
  #[inline]
  pub fn has_label(&self, label: &str) -> bool {
    self.label_li.iter().any(|item| item.name.as_str() == label)
  }

  /// Appends one label at the end unless it already exists.
  pub fn push_label(&mut self, name: &str, pg_oid: u32) {
    if self.has_label(name) {
      return;
    }
    let order = self
      .label_li
      .last()
      .map_or(1.0, |last| last.sort_order + 1.0);
    self.label_li.push(EnumLabelMeta {
      name: LocalHipStr::from(name),
      pg_oid,
      sort_order: order,
    });
  }

  /// Renumbers `enumsortorder` to match declaration order.
  pub fn renumber(&mut self) {
    for (slot, label) in self.label_li.iter_mut().enumerate() {
      label.sort_order = slot as f32 + 1.0;
    }
  }
}

/// One `pg_attribute` row.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnMeta {
  /// Column identifier, always `>= 1`.
  pub col_id: ColId,
  /// Column name.
  pub name: LocalHipStr<'static>,
  /// Declared SQL type.
  pub pg_type: SqlType,
  /// Element type when `pg_type` is an array column (`SqlType::AnyArray`).
  pub elem_type: Option<SqlType>,
  /// Type modifier, or `-1` when absent.
  pub typmod: i32,
  /// Whether the column rejects `NULL`.
  pub not_null: bool,
  /// Default value used to backfill rows written before the column existed.
  pub default_val: Option<OwnedDatum>,
  /// Generated-column kind.
  pub attgenerated: GeneratedKind,
  /// Dropped columns keep their slot but are never read.
  pub dropped: bool,
  /// Base enum type OID when the column was declared with a user-defined
  /// `ENUM`; the wire type stays `text`/`_text`.
  pub enum_type_oid: Option<u32>,
}

impl ColumnMeta {
  /// Builds a plain stored column with no default.
  pub fn new(col_id: ColId, name: &str, pg_type: SqlType) -> Self {
    Self {
      col_id,
      name: LocalHipStr::from(name),
      pg_type,
      elem_type: None,
      typmod: -1,
      not_null: false,
      default_val: None,
      attgenerated: GeneratedKind::None,
      dropped: false,
      enum_type_oid: None,
    }
  }

  /// Attaches an array element type to this column metadata.
  #[inline]
  pub const fn with_elem_type(mut self, elem: SqlType) -> Self {
    self.elem_type = Some(elem);
    self
  }

  /// Wire type OID reported in `pg_attribute.atttypid`, `RowDescription`, and `Relation`.
  #[inline]
  pub const fn wire_oid(&self) -> Oid {
    if matches!(self.pg_type, SqlType::AnyArray)
      && let Some(elem) = self.elem_type
      && let Some(arr_oid) = elem.array_oid()
    {
      return arr_oid;
    }
    self.pg_type.oid()
  }

  /// `pg_attribute.atttypid` including a user-defined enum type.
  ///
  /// The wire protocol keeps using [`Self::wire_oid`] so any PG client decodes
  /// the value as `text`; only catalog introspection exposes the enum OID.
  #[inline]
  pub const fn catalog_type_oid(&self, array_oid: Option<u32>) -> Oid {
    let array = self.pg_type.is_array() || matches!(self.pg_type, SqlType::AnyArray);
    match (self.enum_type_oid, array_oid) {
      (Some(_), Some(arr)) if array => Oid::new(arr),
      (Some(oid), _) => Oid::new(oid),
      (None, _) => self.wire_oid(),
    }
  }
}

/// One `pg_constraint` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConstraintMeta {
  /// Constraint name.
  pub name: LocalHipStr<'static>,
  /// PostgreSQL constraint OID (`0` triggers derived catalog OID fallback).
  pub pg_oid: u32,
  /// `contype`.
  pub kind: ConstraintKind,
  /// Whether the constraint is enforced for new rows.
  pub conenforced: bool,
  /// Whether the constraint is a temporal `PERIOD` constraint.
  pub conperiod: bool,
  /// Constrained columns.
  pub col_li: Vec<ColId>,
  /// Serialized expression bytes for `CHECK`, exclusion or NOT NULL.
  pub expr_raw: Option<Vec<u8>>,
}

impl ConstraintMeta {
  /// Builds a PostgreSQL 17+ first-class `NOT NULL` constraint.
  pub fn not_null(name: &str, col_li: Vec<ColId>) -> Self {
    Self {
      name: LocalHipStr::from(name),
      pg_oid: 0,
      kind: ConstraintKind::NotNull,
      conenforced: true,
      conperiod: false,
      col_li,
      expr_raw: None,
    }
  }

  /// Sets the explicit PostgreSQL constraint OID.
  #[must_use]
  pub const fn with_pg_oid(mut self, pg_oid: u32) -> Self {
    self.pg_oid = pg_oid;
    self
  }
}

/// Optional collation and operator class qualifiers for one index key column.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IndexKeyAttr {
  /// Lower-cased collation name, or empty for column default.
  pub collation: LocalHipStr<'static>,
  /// Lower-cased operator class name, or empty for type default.
  pub opclass: LocalHipStr<'static>,
}

impl IndexKeyAttr {
  /// Builds an index key attribute descriptor.
  pub fn new(collation: &str, opclass: &str) -> Self {
    Self {
      collation: LocalHipStr::from(collation),
      opclass: LocalHipStr::from(opclass),
    }
  }

  /// Whether both collation and operator class use defaults.
  pub fn is_default(&self) -> bool {
    self.collation.is_empty() && self.opclass.is_empty()
  }
}

/// One `pg_index` row plus the maintenance facts the index layer needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexMeta {
  /// Index identifier.
  pub index_id: IndexId,
  /// Index name.
  pub name: LocalHipStr<'static>,
  /// PostgreSQL OID.
  pub pg_oid: u32,
  /// Key columns, in index order.
  pub key_col_li: Vec<ColId>,
  /// Optional collation/opclass qualifiers aligned with `key_col_li` (empty when all default).
  pub key_attr_li: Vec<IndexKeyAttr>,
  /// Non-key `INCLUDE` columns.
  pub include_col_li: Vec<ColId>,
  /// Whether the index enforces uniqueness.
  pub unique: bool,
  /// Whether `NULL` compares equal inside the unique constraint.
  pub nulls_not_distinct: bool,
  /// Serialized expression key bytes; replaces the column list when present.
  pub expr_raw: Option<Vec<u8>>,
  /// Serialized partial-index predicate bytes.
  pub pred_raw: Option<Vec<u8>>,
  /// Online lifecycle state.
  pub state: IndexState,
}

impl IndexMeta {
  /// Builds a plain B-tree index over `key_col_li`.
  pub fn new(index_id: IndexId, name: &str, pg_oid: u32, key_col_li: Vec<ColId>) -> Self {
    Self {
      index_id,
      name: LocalHipStr::from(name),
      pg_oid,
      key_col_li,
      key_attr_li: Vec::new(),
      include_col_li: Vec::new(),
      unique: false,
      nulls_not_distinct: false,
      expr_raw: None,
      pred_raw: None,
      state: IndexState::Public,
    }
  }
}

/// PostgreSQL-only facts carried in the optional dialect TLV trailer.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PgTableExt {
  /// Raw `pg_class.reloptions` bytes.
  pub reloption_raw: Vec<u8>,
  /// `pg_class.reltoastrelid`.
  pub toast_rel_id: u32,
}

/// MariaDB-only facts carried in the optional dialect TLV trailer.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct MariaDbTableExt {
  /// Storage engine name such as `InnoDB` or `Aria`.
  pub engine: LocalHipStr<'static>,
  /// `ROW_FORMAT` discriminant.
  pub row_format: u8,
  /// Table-level character set.
  pub charset: LocalHipStr<'static>,
  /// Table-level collation.
  pub collate: LocalHipStr<'static>,
}

/// Oracle-only facts carried in the optional dialect TLV trailer.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct OracleTableExt {
  /// Target tablespace name.
  pub tablespace: LocalHipStr<'static>,
  /// Pluggable database owning the table.
  pub pdb_id: u64,
  /// Whether table compression is enabled.
  pub compress: bool,
  /// Requested parallel degree.
  pub parallel_degree: u16,
}

/// User-defined enum bindings carried in the optional dialect TLV trailer.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct EnumOidExt {
  /// `(column, enum type oid)` pairs for columns declared with an enum type.
  pub entry_li: Vec<(ColId, u32)>,
}

impl EnumOidExt {
  /// Builds the record from `meta`, or `None` when no column is enum-typed.
  pub fn of(meta: &TableMeta) -> Option<Self> {
    let entry_li: Vec<(ColId, u32)> = meta
      .column_li
      .iter()
      .filter_map(|col| col.enum_type_oid.map(|oid| (col.col_id, oid)))
      .collect();
    (!entry_li.is_empty()).then_some(Self { entry_li })
  }

  /// Whether no column carries an enum type.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.entry_li.is_empty()
  }
}

/// One optional dialect extension record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableExt {
  /// PostgreSQL-specific table facts.
  Pg(PgTableExt),
  /// MariaDB-specific table facts.
  MariaDb(MariaDbTableExt),
  /// Oracle-specific table facts.
  Oracle(OracleTableExt),
  /// Per-column user-defined enum bindings.
  EnumOid(EnumOidExt),
}

/// Ordered list of optional dialect extension records.
///
/// An empty list encodes the canonical body without a trailer; any record
/// appends a TLV trailer. The fixed Mode A/B body is never widened by
/// dialect-specific fields.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TableExtList {
  /// Extension records, in write order.
  pub ext_li: Vec<TableExt>,
}

impl TableExtList {
  /// Builds a list from the supplied records.
  #[inline]
  pub fn new(ext_li: Vec<TableExt>) -> Self {
    Self { ext_li }
  }

  /// Number of extension records.
  #[inline]
  pub fn len(&self) -> usize {
    self.ext_li.len()
  }

  /// Whether no extension is present.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.ext_li.is_empty()
  }

  /// Appends one extension record.
  #[inline]
  pub fn push(&mut self, ext: TableExt) {
    self.ext_li.push(ext);
  }

  /// Borrows the PostgreSQL extension, if present.
  #[inline]
  pub fn pg(&self) -> Option<&PgTableExt> {
    self.ext_li.iter().find_map(|ext| match ext {
      TableExt::Pg(pg) => Some(pg),
      _ => None,
    })
  }

  /// Borrows the MariaDB extension, if present.
  #[inline]
  pub fn maria_db(&self) -> Option<&MariaDbTableExt> {
    self.ext_li.iter().find_map(|ext| match ext {
      TableExt::MariaDb(mdb) => Some(mdb),
      _ => None,
    })
  }

  /// Borrows the enum OID extension, if present.
  #[inline]
  pub fn enum_oid(&self) -> Option<&EnumOidExt> {
    self.ext_li.iter().find_map(|ext| match ext {
      TableExt::EnumOid(item) => Some(item),
      _ => None,
    })
  }

  /// Borrows the Oracle extension, if present.
  #[inline]
  pub fn oracle(&self) -> Option<&OracleTableExt> {
    self.ext_li.iter().find_map(|ext| match ext {
      TableExt::Oracle(oracle) => Some(oracle),
      _ => None,
    })
  }
}

/// One `pg_class` table row and its physical placement.
#[derive(Debug, Clone, PartialEq)]
pub struct TableMeta {
  /// Tenant owning the table.
  pub tenant_id: TenantId,
  /// Database owning the table.
  pub db_id: DatabaseId,
  /// Schema owning the table.
  pub schema_id: SchemaId,
  /// Logical table identifier.
  pub table_id: TableId,
  /// Unqualified table name.
  pub name: LocalHipStr<'static>,
  /// PostgreSQL OID.
  pub pg_oid: u32,
  /// Mode B dedicated physical table, or the Mode A shared template id.
  pub phys_table_id: i64,
  /// Mode A isolation scope; `None` for Mode B.
  pub scope_id: Option<ScopeId>,
  /// Temporary table.
  pub temporary: bool,
  /// Unlogged table.
  pub unlogged: bool,
  /// `pg_class.relreplident`.
  pub replica_identity: ReplicaIdentity,
  /// `pg_class.relallfrozen`.
  pub relallfrozen: i64,
  /// Monotonic table schema version.
  pub table_version: u64,
  /// Columns in `col_id` order.
  pub column_li: Vec<ColumnMeta>,
  /// Constraints.
  pub constraint_li: Vec<ConstraintMeta>,
  /// Secondary indexes.
  pub index_li: Vec<IndexMeta>,
  /// Physical placement and write admission of the rows.
  pub tier_policy: TierPolicy,
  /// Whether row-level security is enabled (`pg_class.relrowsecurity`).
  pub rls: bool,
  /// Whether row-level security applies even to the table owner (`pg_class.relforcerowsecurity`).
  pub force_rls: bool,
  /// Role identifier owning the table (`pg_class.relowner`).
  pub owner: RoleId,
}

impl TableMeta {
  /// Whether this table uses a Mode A shared physical template.
  #[inline]
  pub fn is_shared(&self) -> bool {
    self.scope_id.is_some()
  }

  /// Looks up one column by identifier.
  #[inline]
  pub fn column(&self, col_id: ColId) -> Option<&ColumnMeta> {
    self.column_li.iter().find(|col| col.col_id == col_id)
  }

  /// Looks up one index by identifier.
  #[inline]
  pub fn index(&self, index_id: IndexId) -> Option<&IndexMeta> {
    self.index_li.iter().find(|idx| idx.index_id == index_id)
  }

  /// Header written before every object value; the CDC stream reads only this.
  #[inline]
  pub fn obj_header(&self, catalog_epoch: u64) -> ObjHeader {
    ObjHeader {
      table_version: self.table_version,
      catalog_epoch,
    }
  }

  /// Encodes the full descriptor behind the fixed object header.
  ///
  /// Enum OID bindings travel in the optional TLV trailer when a column uses a
  /// user-defined `ENUM` type.
  pub fn encode(&self, catalog_epoch: u64) -> Result<Vec<u8>> {
    codec::encode_table_meta(self, catalog_epoch)
  }

  /// Encodes the descriptor with an optional dialect TLV trailer.
  pub fn encode_with_ext(&self, catalog_epoch: u64, ext_li: &TableExtList) -> Result<Vec<u8>> {
    codec::encode_table_meta_with_ext(self, catalog_epoch, ext_li)
  }

  /// Decodes a full descriptor, ignoring any optional dialect extension.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    codec::decode_table_meta(raw)
  }

  /// Decodes a full descriptor and its optional dialect extensions.
  pub fn decode_with_ext(raw: &[u8]) -> Result<(Self, TableExtList)> {
    codec::decode_table_meta_ext(raw)
  }
}

/// Fixed 16-byte prefix of a stored table value.
///
/// Keeping the version and epoch first lets the CDC invalidation path decode
/// an event without materializing the whole metadata row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ObjHeader {
  /// Table schema version.
  pub table_version: u64,
  /// Tenant catalog epoch at publication time.
  pub catalog_epoch: u64,
}

impl ObjHeader {
  /// Encodes the fixed header.
  #[inline]
  pub fn encode(&self) -> [u8; OBJ_HEADER_LEN] {
    let mut out = [0_u8; OBJ_HEADER_LEN];
    out[..8].copy_from_slice(&self.table_version.to_be_bytes());
    out[8..].copy_from_slice(&self.catalog_epoch.to_be_bytes());
    out
  }

  /// Decodes the fixed header from the start of `raw`.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let head = raw.get(..OBJ_HEADER_LEN).ok_or(Error::CorruptValue)?;
    let mut version = [0_u8; 8];
    version.copy_from_slice(head.get(..8).ok_or(Error::CorruptValue)?);
    let mut epoch = [0_u8; 8];
    epoch.copy_from_slice(head.get(8..).ok_or(Error::CorruptValue)?);
    Ok(Self {
      table_version: u64::from_be_bytes(version),
      catalog_epoch: u64::from_be_bytes(epoch),
    })
  }
}

/// One `pg_database` row.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DatabaseMeta {
  /// PostgreSQL OID.
  pub pg_oid: u32,
  /// Logical database identifier inside the tenant.
  pub db_id: DatabaseId,
  /// Owner role.
  pub owner_role_id: RoleId,
  /// Database name.
  pub name: LocalHipStr<'static>,
  /// `datlocale`.
  pub datlocale: LocalHipStr<'static>,
  /// `datlocprovider`: `'i'`, `'c'` or `'b'`.
  pub datlocprovider: char,
  /// `pg_encoding_to_char(encoding)`.
  pub encoding: i32,
  /// `datcollate`.
  pub collate: LocalHipStr<'static>,
  /// `datctype`.
  pub ctype: LocalHipStr<'static>,
  /// Hard upper bounds this database imposes on its roles and sessions.
  pub timeout_ceiling: TimeoutCeiling,
  /// Connection cap of this database; zero inherits the tenant cap.
  pub max_conn: u32,
}

impl DatabaseMeta {
  /// Encodes the descriptor.
  pub fn encode(&self) -> Result<Vec<u8>> {
    codec::encode_database(self)
  }

  /// Decodes the descriptor.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    codec::decode_database(raw)
  }
}

/// One tenant row and its non-bypassable timeout policy.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TenantMeta {
  /// Tenant identifier.
  pub tenant_id: TenantId,
  /// Tenant name.
  pub name: LocalHipStr<'static>,
  /// Logical catalog epoch bumped on every tenant-level DDL.
  pub catalog_epoch: u64,
  /// Hard upper bounds resolved against database, role and session policy.
  pub timeout_ceiling: TimeoutCeiling,
  /// Connection cap of this tenant; zero means unlimited.
  pub max_conn: u32,
  /// Whether every session of this tenant must negotiate TLS.
  pub require_tls: bool,
}

impl TenantMeta {
  /// Encodes the descriptor.
  pub fn encode(&self) -> Result<Vec<u8>> {
    codec::encode_tenant(self)
  }

  /// Decodes the descriptor.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    codec::decode_tenant(raw)
  }
}

/// One tenant-scoped PG role or login user.
///
/// The primary key is `(tenant_id, role_id)` and the name index is
/// `(tenant_id, name)`, so different tenants own independent namespaces and
/// can each define `app`, `readonly` or `admin` without conflicting.
#[derive(Clone, PartialEq, Eq)]
pub struct RoleMeta {
  /// Logical role identifier.
  pub role_id: RoleId,
  /// Tenant owning the role; the platform superuser uses tenant zero.
  pub tenant_id: TenantId,
  /// PostgreSQL OID exposed on the wire.
  pub pg_oid: u32,
  /// Role name inside the tenant namespace.
  pub name: LocalHipStr<'static>,
  /// Administrative breadth of the role.
  pub scope: RoleScope,
  /// Database the role is confined to, if any.
  pub allowed_db_id: Option<DatabaseId>,
  /// `rolcanlogin`.
  pub can_login: bool,
  /// `rolcreatedb`.
  pub can_create_db: bool,
  /// `rolcreaterole`.
  pub can_create_role: bool,
  /// `rolbypassrls`.
  pub bypass_rls: bool,
  /// `rolreplication`.
  pub can_replicate: bool,
  /// `rolconnlimit`; `-1` inherits the tenant connection cap.
  pub conn_limit: i32,
  /// `rolvaliduntil` in microseconds since the Unix epoch.
  pub valid_until_us: Option<i64>,
  /// SCRAM-SHA-256 verifier; `None` disables password login.
  pub scram_verifier: Option<Vec<u8>>,
  /// Hard upper bounds this role imposes on its own sessions.
  pub timeout_ceiling: TimeoutCeiling,
}

impl fmt::Debug for RoleMeta {
  #[inline]
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    // The SCRAM verifier is a credential, so it is never rendered by `{:?}`.
    f.debug_struct("RoleMeta")
      .field("role_id", &self.role_id)
      .field("tenant_id", &self.tenant_id)
      .field("pg_oid", &self.pg_oid)
      .field("name", &self.name)
      .field("scope", &self.scope)
      .field("allowed_db_id", &self.allowed_db_id)
      .field("can_login", &self.can_login)
      .field("can_create_db", &self.can_create_db)
      .field("can_create_role", &self.can_create_role)
      .field("bypass_rls", &self.bypass_rls)
      .field("can_replicate", &self.can_replicate)
      .field("conn_limit", &self.conn_limit)
      .field("valid_until_us", &self.valid_until_us)
      .field("timeout_ceiling", &self.timeout_ceiling)
      .finish_non_exhaustive()
  }
}

impl RoleMeta {
  /// Encodes the descriptor.
  pub fn encode(&self) -> Result<Vec<u8>> {
    codec::encode_role(self)
  }

  /// Decodes the descriptor.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    codec::decode_role(raw)
  }
}

/// Flags of one `pg_auth_members` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RoleMemberMeta {
  /// `admin_option`.
  pub admin_option: bool,
  /// `inherit_option`, added in PostgreSQL 16.
  pub inherit_option: bool,
  /// `set_option`, added in PostgreSQL 16.
  pub set_option: bool,
}

impl RoleMemberMeta {
  /// Encodes the flags.
  pub fn encode(&self) -> [u8; 3] {
    codec::encode_role_member(self)
  }

  /// Decodes the flags.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    codec::decode_role_member(raw)
  }
}

/// Encoded width of one GC lease row.
pub const GC_LEASE_LEN: usize = 32;
/// Encoded width of one compute node lease row.
pub const NODE_LEASE_LEN: usize = 48;
/// Encoded width of one online DDL lease row.
pub const DDL_LEASE_LEN: usize = 32;
/// Encoded width of one advisory lock lease row.
pub const ADVISORY_LOCK_LEN: usize = 32;
/// Encoded width of one subscription lease row.
pub const SUB_LEASE_LEN: usize = 32;
/// Encoded width of one cancel signal row.
pub const CANCEL_SIGNAL_LEN: usize = 33;
/// Encoded width of one connection lease row.
pub const CONN_LEASE_LEN: usize = 48;
/// Encoded width of one schema version fence row.
pub const SCHEMA_VER_LEN: usize = 16;

/// Milliseconds of the PD TSO physical clock encoded in a timestamp.
#[inline]
pub const fn tso_physical_ms(ts: u64) -> u64 {
  ts >> anydb_base::TSO_LOGICAL_BITS
}

/// Per-keyspace GC coordinator lease.
///
/// The holder is a process-unique 128-bit nonce and expiry is a PD TSO physical
/// millisecond, so two stateless compute nodes can never both believe they own
/// the same lease because of a reused core number or local clock drift.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct GcLease {
  /// Process-unique lease owner.
  pub owner_id: LeaseOwnerId,
  /// Monotonic lease generation used to fence stale owners.
  pub lease_epoch: u64,
  /// PD TSO physical expiry in milliseconds.
  pub expire_ts_ms: u64,
}

impl GcLease {
  /// Encodes the fixed-width lease value.
  #[inline]
  pub fn encode(&self) -> [u8; GC_LEASE_LEN] {
    let mut out = [0_u8; GC_LEASE_LEN];
    out[..16].copy_from_slice(self.owner_id.as_bytes());
    out[16..24].copy_from_slice(&self.lease_epoch.to_be_bytes());
    out[24..].copy_from_slice(&self.expire_ts_ms.to_be_bytes());
    out
  }

  /// Decodes the fixed-width lease value.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    if raw.len() != GC_LEASE_LEN {
      return Err(Error::CorruptValue);
    }
    Ok(Self {
      owner_id: read_owner(raw.get(..16).ok_or(Error::CorruptValue)?)?,
      lease_epoch: read_u64_at(raw, 16)?,
      expire_ts_ms: read_u64_at(raw, 24)?,
    })
  }

  /// Whether the lease is still valid at a PD TSO physical millisecond.
  #[inline]
  pub const fn is_live(&self, now_ms: u64) -> bool {
    self.expire_ts_ms > now_ms
  }
}

/// Cluster-wide liveness and activity watermark of one compute node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NodeLease {
  /// Globally assigned node identifier.
  pub node_id: NodeId,
  /// Process-unique owner nonce.
  pub owner_id: LeaseOwnerId,
  /// PD TSO physical expiry in milliseconds.
  pub expire_ts_ms: u64,
  /// Schema version this node has applied.
  pub applied_schema_ver: u64,
  /// Oldest active transaction `start_ts` of this node.
  pub oldest_active_start_ts: u64,
}

impl NodeLease {
  /// Encodes the fixed-width lease value.
  pub fn encode(&self) -> [u8; NODE_LEASE_LEN] {
    let mut out = [0_u8; NODE_LEASE_LEN];
    out[..8].copy_from_slice(&self.node_id.get().to_be_bytes());
    out[8..24].copy_from_slice(self.owner_id.as_bytes());
    out[24..32].copy_from_slice(&self.expire_ts_ms.to_be_bytes());
    out[32..40].copy_from_slice(&self.applied_schema_ver.to_be_bytes());
    out[40..].copy_from_slice(&self.oldest_active_start_ts.to_be_bytes());
    out
  }

  /// Decodes the fixed-width lease value.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    if raw.len() != NODE_LEASE_LEN {
      return Err(Error::CorruptValue);
    }
    Ok(Self {
      node_id: NodeId::new(read_u64_at(raw, 0)?).ok_or(Error::CorruptValue)?,
      owner_id: read_owner(raw.get(8..24).ok_or(Error::CorruptValue)?)?,
      expire_ts_ms: read_u64_at(raw, 24)?,
      applied_schema_ver: read_u64_at(raw, 32)?,
      oldest_active_start_ts: read_u64_at(raw, 40)?,
    })
  }

  /// Whether the node heartbeat is still live.
  #[inline]
  pub const fn is_live(&self, now_ms: u64) -> bool {
    self.expire_ts_ms > now_ms
  }
}

/// Cross-node online DDL scheduler lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DdlLease {
  /// Process-unique lease owner.
  pub owner_id: LeaseOwnerId,
  /// PD TSO physical expiry in milliseconds.
  pub expire_ts_ms: u64,
  /// Job currently scheduled by the owner.
  pub job_id: u64,
}

impl DdlLease {
  /// Encodes the fixed-width lease value.
  pub fn encode(&self) -> [u8; DDL_LEASE_LEN] {
    let mut out = [0_u8; DDL_LEASE_LEN];
    out[..16].copy_from_slice(self.owner_id.as_bytes());
    out[16..24].copy_from_slice(&self.expire_ts_ms.to_be_bytes());
    out[24..].copy_from_slice(&self.job_id.to_be_bytes());
    out
  }

  /// Decodes the fixed-width lease value.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    if raw.len() != DDL_LEASE_LEN {
      return Err(Error::CorruptValue);
    }
    Ok(Self {
      owner_id: read_owner(raw.get(..16).ok_or(Error::CorruptValue)?)?,
      expire_ts_ms: read_u64_at(raw, 16)?,
      job_id: read_u64_at(raw, 24)?,
    })
  }

  /// Whether the lease is live at `now_ms`.
  #[inline]
  pub const fn is_live(&self, now_ms: u64) -> bool {
    self.expire_ts_ms > now_ms
  }
}

/// Advisory lock lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct AdvisoryLock {
  /// Process-unique lease owner.
  pub owner_id: LeaseOwnerId,
  /// PD TSO physical expiry in milliseconds.
  pub expire_ts_ms: u64,
  /// Stable hash of the advisory lock key.
  pub lock_id: u64,
}

impl AdvisoryLock {
  /// Encodes the fixed-width lease value.
  pub fn encode(&self) -> [u8; ADVISORY_LOCK_LEN] {
    let mut out = [0_u8; ADVISORY_LOCK_LEN];
    out[..16].copy_from_slice(self.owner_id.as_bytes());
    out[16..24].copy_from_slice(&self.expire_ts_ms.to_be_bytes());
    out[24..].copy_from_slice(&self.lock_id.to_be_bytes());
    out
  }

  /// Decodes the fixed-width lease value.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    if raw.len() != ADVISORY_LOCK_LEN {
      return Err(Error::CorruptValue);
    }
    Ok(Self {
      owner_id: read_owner(raw.get(..16).ok_or(Error::CorruptValue)?)?,
      expire_ts_ms: read_u64_at(raw, 16)?,
      lock_id: read_u64_at(raw, 24)?,
    })
  }
}

/// Inbound replication subscription lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SubLease {
  /// Process-unique lease owner.
  pub owner_id: LeaseOwnerId,
  /// PD TSO physical expiry in milliseconds.
  pub expire_ts_ms: u64,
  /// Subscription slot identifier.
  pub slot_id: u64,
}

impl SubLease {
  /// Encodes the fixed-width lease value.
  pub fn encode(&self) -> [u8; SUB_LEASE_LEN] {
    let mut out = [0_u8; SUB_LEASE_LEN];
    out[..16].copy_from_slice(self.owner_id.as_bytes());
    out[16..24].copy_from_slice(&self.expire_ts_ms.to_be_bytes());
    out[24..].copy_from_slice(&self.slot_id.to_be_bytes());
    out
  }

  /// Decodes the fixed-width lease value.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    if raw.len() != SUB_LEASE_LEN {
      return Err(Error::CorruptValue);
    }
    Ok(Self {
      owner_id: read_owner(raw.get(..16).ok_or(Error::CorruptValue)?)?,
      expire_ts_ms: read_u64_at(raw, 16)?,
      slot_id: read_u64_at(raw, 24)?,
    })
  }
}

/// Reason carried by one cross-node cancel signal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, strum::FromRepr)]
#[repr(u8)]
pub enum CancelReason {
  /// Statement or transaction deadline.
  #[default]
  Timeout = 0,
  /// Explicit `pg_cancel_backend`.
  Cancel = 1,
  /// Explicit `pg_terminate_backend`.
  Terminate = 2,
  /// Idle session eviction.
  Idle = 3,
}

impl CancelReason {
  /// Decodes a raw discriminant.
  pub const fn from_u8(raw: u8) -> Option<Self> {
    match raw {
      0 => Some(Self::Timeout),
      1 => Some(Self::Cancel),
      2 => Some(Self::Terminate),
      3 => Some(Self::Idle),
      _ => None,
    }
  }
}

/// Cross-node query cancel signal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CancelSignal {
  /// Process-unique origin nonce.
  pub origin_id: LeaseOwnerId,
  /// PD TSO physical expiry in milliseconds.
  pub expire_ts_ms: u64,
  /// Target process identifier.
  pub pid: u64,
  /// Cancellation reason.
  pub reason: CancelReason,
}

impl CancelSignal {
  /// Encodes the fixed-width signal value.
  pub fn encode(&self) -> [u8; CANCEL_SIGNAL_LEN] {
    let mut out = [0_u8; CANCEL_SIGNAL_LEN];
    out[..16].copy_from_slice(self.origin_id.as_bytes());
    out[16..24].copy_from_slice(&self.expire_ts_ms.to_be_bytes());
    out[24..32].copy_from_slice(&self.pid.to_be_bytes());
    out[32] = self.reason as u8;
    out
  }

  /// Decodes the fixed-width signal value.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    if raw.len() != CANCEL_SIGNAL_LEN {
      return Err(Error::CorruptValue);
    }
    Ok(Self {
      origin_id: read_owner(raw.get(..16).ok_or(Error::CorruptValue)?)?,
      expire_ts_ms: read_u64_at(raw, 16)?,
      pid: read_u64_at(raw, 24)?,
      reason: CancelReason::from_u8(*raw.get(32).ok_or(Error::CorruptValue)?)
        .ok_or(Error::CorruptValue)?,
    })
  }
}

/// Global connection slot lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnLease {
  /// Process-unique lease owner.
  pub owner_id: LeaseOwnerId,
  /// PD TSO physical expiry in milliseconds.
  pub expire_ts_ms: u64,
  /// Node owning the connection.
  pub node_id: NodeId,
  /// Role the connection authenticated as.
  pub role_id: RoleId,
  /// Monotonic connection sequence of the node.
  pub conn_seq: u64,
}

impl ConnLease {
  /// Encodes the fixed-width lease value.
  pub fn encode(&self) -> [u8; CONN_LEASE_LEN] {
    let mut out = [0_u8; CONN_LEASE_LEN];
    out[..16].copy_from_slice(self.owner_id.as_bytes());
    out[16..24].copy_from_slice(&self.expire_ts_ms.to_be_bytes());
    out[24..32].copy_from_slice(&self.node_id.get().to_be_bytes());
    out[32..40].copy_from_slice(&self.role_id.get().to_be_bytes());
    out[40..].copy_from_slice(&self.conn_seq.to_be_bytes());
    out
  }

  /// Decodes the fixed-width lease value.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    if raw.len() != CONN_LEASE_LEN {
      return Err(Error::CorruptValue);
    }
    Ok(Self {
      owner_id: read_owner(raw.get(..16).ok_or(Error::CorruptValue)?)?,
      expire_ts_ms: read_u64_at(raw, 16)?,
      node_id: NodeId::new(read_u64_at(raw, 24)?).ok_or(Error::CorruptValue)?,
      role_id: RoleId::new(read_u64_at(raw, 32)?),
      conn_seq: read_u64_at(raw, 40)?,
    })
  }
}

/// Per-database monotonic schema version fence.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SchemaVer {
  /// Latest committed schema version.
  pub version: u64,
  /// PD TSO physical publication time in milliseconds.
  pub updated_ts_ms: u64,
}

impl SchemaVer {
  /// Encodes the fixed-width version value.
  pub fn encode(&self) -> [u8; SCHEMA_VER_LEN] {
    let mut out = [0_u8; SCHEMA_VER_LEN];
    out[..8].copy_from_slice(&self.version.to_be_bytes());
    out[8..].copy_from_slice(&self.updated_ts_ms.to_be_bytes());
    out
  }

  /// Decodes the fixed-width version value.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    if raw.len() != SCHEMA_VER_LEN {
      return Err(Error::CorruptValue);
    }
    Ok(Self {
      version: read_u64_at(raw, 0)?,
      updated_ts_ms: read_u64_at(raw, 8)?,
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

impl SchemaDiffKind {
  /// Decodes a raw discriminant.
  pub const fn from_u8(raw: u8) -> Option<Self> {
    match raw {
      0 => Some(Self::Create),
      1 => Some(Self::Alter),
      2 => Some(Self::Drop),
      _ => None,
    }
  }
}

/// One incremental schema diff record.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SchemaDiff {
  /// Schema version this record advances to.
  pub version: u64,
  /// Kind of change.
  pub kind: SchemaDiffKind,
  /// Logical table affected by the change.
  pub table_id: TableId,
  /// Opaque diff payload.
  pub payload: Vec<u8>,
}

impl SchemaDiff {
  /// Encodes one diff record.
  pub fn encode(&self) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(17 + self.payload.len());
    out.extend_from_slice(&self.version.to_be_bytes());
    out.push(self.kind as u8);
    out.extend_from_slice(&self.table_id.get().to_be_bytes());
    let len = u32::try_from(self.payload.len()).map_err(|_| Error::CorruptValue)?;
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(&self.payload);
    Ok(out)
  }

  /// Decodes one diff record.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    if raw.len() < 21 {
      return Err(Error::CorruptValue);
    }
    let version = read_u64_at(raw, 0)?;
    let kind = SchemaDiffKind::from_u8(*raw.get(8).ok_or(Error::CorruptValue)?)
      .ok_or(Error::CorruptValue)?;
    let table_id = TableId::new(read_u64_at(raw, 9)?);
    let len = u32::from_be_bytes(
      raw
        .get(17..21)
        .ok_or(Error::CorruptValue)?
        .try_into()
        .map_err(|_| Error::CorruptValue)?,
    ) as usize;
    let end = 21usize.checked_add(len).ok_or(Error::CorruptValue)?;
    let payload = raw.get(21..end).ok_or(Error::CorruptValue)?.to_vec();
    if end != raw.len() {
      return Err(Error::CorruptValue);
    }
    Ok(Self {
      version,
      kind,
      table_id,
      payload,
    })
  }
}

/// Reads one 128-bit lease owner at the start of `raw`.
#[inline]
fn read_owner(raw: &[u8]) -> Result<LeaseOwnerId> {
  let bytes: [u8; 16] = raw.try_into().map_err(|_| Error::CorruptValue)?;
  Ok(LeaseOwnerId::new(bytes))
}

/// Reads one big-endian `u64` at `offset`.
#[inline]
fn read_u64_at(raw: &[u8], offset: usize) -> Result<u64> {
  let end = offset.checked_add(8).ok_or(Error::CorruptValue)?;
  let bytes: [u8; 8] = raw
    .get(offset..end)
    .ok_or(Error::CorruptValue)?
    .try_into()
    .map_err(|_| Error::CorruptValue)?;
  Ok(u64::from_be_bytes(bytes))
}

/// Object identity of one catalog cache entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TableKey {
  /// Tenant identifier.
  pub tenant_id: u64,
  /// Database identifier.
  pub db_id: u64,
  /// Schema identifier.
  pub schema_id: u64,
  /// Table identifier.
  pub table_id: u64,
}

impl TableKey {
  /// Builds a key from the four-level identity.
  #[inline]
  pub fn new(
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    table_id: TableId,
  ) -> Self {
    Self {
      tenant_id: tenant_id.get(),
      db_id: db_id.get(),
      schema_id: schema_id.get(),
      table_id: table_id.get(),
    }
  }

  /// Borrows the identity as typed identifiers.
  #[inline]
  pub fn typed(self) -> (TenantId, DatabaseId, SchemaId, TableId) {
    (
      TenantId::new(self.tenant_id),
      DatabaseId::new(self.db_id),
      SchemaId::new(self.schema_id),
      TableId::new(self.table_id),
    )
  }
}
