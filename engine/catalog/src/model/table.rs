//! Table, column and index descriptors.

use anydb_base::{
  ColId, DatabaseId, IndexId, OwnedDatum, RoleId, SchemaId, ScopeId, SqlType, TableId, TenantId,
  TierPolicy,
};
use hipstr::LocalHipStr;

use super::partition::PartitionMeta;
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

/// Physical index family.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, strum::FromRepr)]
#[repr(u8)]
pub enum IndexKind {
  /// Ordered B-tree index.
  #[default]
  BTree = 0,
  /// Inverted GIN index.
  Gin = 1,
  /// Hierarchical navigable small-world vector index.
  Hnsw = 2,
}

impl IndexKind {
  /// Raw discriminant.
  #[inline]
  pub const fn as_u8(self) -> u8 {
    self as u8
  }

  /// Decodes a raw discriminant.
  pub fn from_u8(raw: u8) -> Result<Self> {
    match raw {
      0 => Ok(Self::BTree),
      1 => Ok(Self::Gin),
      2 => Ok(Self::Hnsw),
      _ => Err(Error::CorruptValue),
    }
  }
}

/// Engine-specific configuration of one index.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IndexConfig {
  /// Opaque bytes interpreted by the owning [`IndexKind`].
  pub raw: Vec<u8>,
}

impl IndexConfig {
  /// Builds a configuration from raw bytes.
  #[inline]
  pub fn new(raw: Vec<u8>) -> Self {
    Self { raw }
  }

  /// Whether no configuration was stored.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.raw.is_empty()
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
  /// F1 online lifecycle state, shared with index DDL.
  pub state: IndexState,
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
      state: IndexState::Public,
    }
  }

  /// Attaches an array element type to this column metadata.
  #[inline]
  pub const fn with_elem_type(mut self, elem: SqlType) -> Self {
    self.elem_type = Some(elem);
    self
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
  /// Physical index family.
  pub kind: IndexKind,
  /// Family-specific configuration (tokenizer, distance metric, beam width).
  pub config: IndexConfig,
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
      kind: IndexKind::BTree,
      config: IndexConfig::default(),
    }
  }

  /// Selects the physical index family and configuration.
  #[must_use]
  pub fn with_kind(mut self, kind: IndexKind, config: IndexConfig) -> Self {
    self.kind = kind;
    self.config = config;
    self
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
  /// Durable partition scheme.
  Partition(PartitionMeta),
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

  /// Borrows the persisted partition scheme, if present.
  #[inline]
  pub fn partition(&self) -> Option<&PartitionMeta> {
    self.ext_li.iter().find_map(|ext| match ext {
      TableExt::Partition(part) => Some(part),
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
