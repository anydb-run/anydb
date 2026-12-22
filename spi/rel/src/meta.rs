//! Pure relational catalog, schema, partition, DDL, and fence descriptors.

use alloc::borrow::Cow;
use core::{fmt, slice};

use anydb_spi_type::{
  ColId, ColSchema, DatabaseId, IndexId, OrgId, OwnedDatum, PartitionId, SchemaId, SchemaVer,
  SqlType, TableId, TenantId,
};

/// Identifier of one physical colocation group shared by colocated tables.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct ColocationId(pub u64);

impl ColocationId {
  /// Wraps a raw colocation identifier.
  #[inline]
  pub const fn new(raw: u64) -> Self {
    Self(raw)
  }

  /// Returns the raw colocation identifier.
  #[inline]
  pub const fn get(self) -> u64 {
    self.0
  }
}

impl fmt::Display for ColocationId {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Display::fmt(&self.0, f)
  }
}

impl From<u64> for ColocationId {
  #[inline]
  fn from(raw: u64) -> Self {
    Self(raw)
  }
}

impl From<ColocationId> for u64 {
  #[inline]
  fn from(value: ColocationId) -> Self {
    value.0
  }
}

/// Logical kind of one catalog table object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(u8)]
pub enum TableKind {
  /// Ordinary user table.
  #[default]
  User = 0,
  /// Reserved static catalog or control-plane table (`TableId <= 4095`).
  Static = 1,
  /// Virtual view definition.
  View = 2,
  /// Materialized view backed by storage.
  MatView = 3,
  /// Session-local temporary table.
  Temp = 4,
  /// Leaf partition table attached to a partitioned parent.
  Partition = 5,
}

/// Validated physical row-handle layout derived from a table primary key.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum HandleLayout {
  /// Table declares no primary key and allocates signed row identifiers.
  #[default]
  RowId,
  /// Single signed-integer primary key stored as an 8-byte integer handle.
  IntPk(ColId),
  /// Composite or non-integer primary key stored as an order-preserving handle.
  CommonPk(Vec<ColId>),
}

impl HandleLayout {
  /// Declared primary-key columns, or `None` for a keyless row-id table.
  #[inline]
  pub fn pk_col_li(&self) -> Option<&[ColId]> {
    match self {
      Self::RowId => None,
      Self::IntPk(col_id) => Some(slice::from_ref(col_id)),
      Self::CommonPk(col_li) => Some(col_li.as_slice()),
    }
  }

  /// Leading primary-key column, if declared.
  #[inline]
  pub fn lead_pk_col(&self) -> Option<ColId> {
    match self {
      Self::RowId => None,
      Self::IntPk(col_id) => Some(*col_id),
      Self::CommonPk(col_li) => col_li.first().copied(),
    }
  }

  /// Whether rows use an integer handle rather than a composite common handle.
  #[inline]
  pub const fn is_int_handle(&self) -> bool {
    matches!(self, Self::RowId | Self::IntPk(_))
  }
}

/// Const-constructible handle layout used by [`TableSchema`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StaticHandleLayout {
  /// Keyless row-id table.
  #[default]
  RowId,
  /// Single integer primary-key column.
  IntPk(ColId),
  /// Composite or non-integer primary-key columns.
  CommonPk(&'static [ColId]),
}

impl StaticHandleLayout {
  /// Converts into the owned runtime [`HandleLayout`].
  pub fn to_handle_layout(self) -> HandleLayout {
    match self {
      Self::RowId => HandleLayout::RowId,
      Self::IntPk(col_id) => HandleLayout::IntPk(col_id),
      Self::CommonPk(col_li) => HandleLayout::CommonPk(col_li.to_vec()),
    }
  }
}

/// Physical secondary index family and its opaque family configuration.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum IndexKind {
  /// Order-preserving B-tree index.
  #[default]
  BTree,
  /// Inverted GIN / full-text index.
  Gin {
    /// Family-specific tokenizer or posting configuration bytes.
    raw: Vec<u8>,
  },
  /// HNSW vector similarity index.
  Hnsw {
    /// Family-specific metric and graph configuration bytes.
    raw: Vec<u8>,
  },
}

impl IndexKind {
  /// Raw discriminant tag.
  #[inline]
  pub const fn tag(&self) -> u8 {
    match self {
      Self::BTree => 0,
      Self::Gin { .. } => 1,
      Self::Hnsw { .. } => 2,
    }
  }

  /// Family-specific configuration bytes; empty for B-tree.
  #[inline]
  pub fn raw(&self) -> &[u8] {
    match self {
      Self::BTree => &[],
      Self::Gin { raw } | Self::Hnsw { raw } => raw,
    }
  }

  /// Whether this index uses an inverted posting layout.
  #[inline]
  pub const fn is_gin(&self) -> bool {
    matches!(self, Self::Gin { .. })
  }
}

/// Online DDL lifecycle state of one schema object (column or table change).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(u8)]
pub enum SchemaState {
  /// Not present in the catalog.
  Absent = 0,
  /// Old readers may ignore it; new writes only delete stale entries.
  DeleteOnly = 1,
  /// New writes maintain it; optimizer cannot read it yet.
  WriteOnly = 2,
  /// New writes maintain it while historical rows are backfilled.
  WriteReorg = 3,
  /// Visible to readers and optimizer, fully maintained.
  #[default]
  Public = 4,
}

impl SchemaState {
  /// Whether the optimizer and readers may observe this object.
  #[inline]
  pub const fn is_public(self) -> bool {
    matches!(self, Self::Public)
  }

  /// Whether DML inserts and updates must maintain this object.
  #[inline]
  pub const fn maintains_write(self) -> bool {
    matches!(self, Self::WriteOnly | Self::WriteReorg | Self::Public)
  }

  /// Whether DML deletes must clean up this object.
  #[inline]
  pub const fn maintains_delete(self) -> bool {
    matches!(
      self,
      Self::DeleteOnly | Self::WriteOnly | Self::WriteReorg | Self::Public
    )
  }

  /// Whether online backfill is permitted in this state.
  #[inline]
  pub const fn permits_backfill(self) -> bool {
    matches!(self, Self::WriteOnly | Self::WriteReorg)
  }

  /// Next state in the monotonic forward-only online DDL pipeline.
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

  /// Raw discriminant byte.
  #[inline]
  pub const fn as_u8(self) -> u8 {
    self as u8
  }

  /// Parses a raw discriminant byte.
  #[inline]
  pub const fn from_u8(raw: u8) -> Option<Self> {
    Some(match raw {
      0 => Self::Absent,
      1 => Self::DeleteOnly,
      2 => Self::WriteOnly,
      3 => Self::WriteReorg,
      4 => Self::Public,
      _ => return None,
    })
  }
}

/// Online DDL lifecycle state of one secondary index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(u8)]
pub enum IndexState {
  /// Not present in the catalog.
  Absent = 0,
  /// New writes only delete entries from this index.
  DeleteOnly = 1,
  /// New writes maintain entries; optimizer cannot use this index yet.
  WriteOnly = 2,
  /// New writes maintain entries while historical rows are backfilled.
  WriteReorg = 3,
  /// Visible to optimizer and fully maintained.
  #[default]
  Public = 4,
}

impl IndexState {
  /// Whether the optimizer may choose this index.
  #[inline]
  pub const fn is_public(self) -> bool {
    matches!(self, Self::Public)
  }

  /// Whether DML inserts and updates must maintain this index.
  #[inline]
  pub const fn maintains_write(self) -> bool {
    matches!(self, Self::WriteOnly | Self::WriteReorg | Self::Public)
  }

  /// Whether DML deletes must remove entries from this index.
  #[inline]
  pub const fn maintains_delete(self) -> bool {
    matches!(
      self,
      Self::DeleteOnly | Self::WriteOnly | Self::WriteReorg | Self::Public
    )
  }

  /// Whether online backfill may run in this state.
  #[inline]
  pub const fn permits_backfill(self) -> bool {
    matches!(self, Self::WriteOnly | Self::WriteReorg)
  }

  /// Next state in the forward-only online DDL pipeline.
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

  /// Projects onto the shared [`SchemaState`] enum.
  #[inline]
  pub const fn schema_state(self) -> SchemaState {
    match self {
      Self::Absent => SchemaState::Absent,
      Self::DeleteOnly => SchemaState::DeleteOnly,
      Self::WriteOnly => SchemaState::WriteOnly,
      Self::WriteReorg => SchemaState::WriteReorg,
      Self::Public => SchemaState::Public,
    }
  }

  /// Raw discriminant byte.
  #[inline]
  pub const fn as_u8(self) -> u8 {
    self as u8
  }
}

/// Execution lifecycle state of one queued DDL job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(u8)]
pub enum DdlJobState {
  /// Waiting for worker execution.
  #[default]
  Pending = 0,
  /// Actively stepping through schema states or backfill.
  Running = 1,
  /// Completed and published.
  Done = 2,
  /// Aborted with an error.
  Failed = 3,
}

impl DdlJobState {
  /// Whether the job has reached a terminal state.
  #[inline]
  pub const fn is_terminal(self) -> bool {
    matches!(self, Self::Done | Self::Failed)
  }

  /// Parses a raw discriminant byte.
  #[inline]
  pub const fn from_u8(raw: u8) -> Option<Self> {
    Some(match raw {
      0 => Self::Pending,
      1 => Self::Running,
      2 => Self::Done,
      3 => Self::Failed,
      _ => return None,
    })
  }
}

/// Pure catalog descriptor for one table column.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnMeta {
  /// Stable column identifier (`>= 1`).
  pub col_id: ColId,
  /// Column name (borrowed static for built-in tables, owned for user tables).
  pub name: Cow<'static, str>,
  /// Declared SQL scalar type.
  pub ty: SqlType,
  /// Element type when `ty` is an array column.
  pub elem_type: Option<SqlType>,
  /// Optional SQL type modifier (`-1` when absent).
  pub typmod: i32,
  /// Whether `NULL` is rejected.
  pub not_null: bool,
  /// Default expression value for new writes.
  pub default_val: Option<OwnedDatum>,
  /// Missing value applied to historical rows written before `ADD COLUMN`.
  pub missing_val: Option<OwnedDatum>,
  /// Whether the column has been dropped from visible schema.
  pub dropped: bool,
  /// Online lifecycle state.
  pub state: SchemaState,
}

impl ColumnMeta {
  /// Builds a plain public column with no default.
  pub fn new(col_id: ColId, name: impl Into<Cow<'static, str>>, ty: SqlType) -> Self {
    Self {
      col_id,
      name: name.into(),
      ty,
      elem_type: None,
      typmod: -1,
      not_null: false,
      default_val: None,
      missing_val: None,
      dropped: false,
      state: SchemaState::Public,
    }
  }

  /// Projects this descriptor onto the compact [`ColSchema`] codec view.
  #[inline]
  pub fn to_col_schema(&self) -> ColSchema {
    let static_name = match &self.name {
      Cow::Borrowed(s) => s,
      Cow::Owned(_) => "",
    };
    ColSchema {
      col_id: self.col_id,
      name: static_name,
      ty: self.ty,
      not_null: self.not_null,
    }
  }
}

/// Pure catalog descriptor for one secondary index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexMeta {
  /// Stable index identifier.
  pub index_id: IndexId,
  /// Index name.
  pub name: String,
  /// Indexed key columns in key order.
  pub key_col_li: Vec<ColId>,
  /// Non-key covering `INCLUDE` columns.
  pub include_col_li: Vec<ColId>,
  /// Whether the index enforces uniqueness.
  pub unique: bool,
  /// Whether `NULL` compares equal inside a unique constraint.
  pub null_not_distinct: bool,
  /// Optional serialized expression key definition.
  pub expr_raw: Option<Vec<u8>>,
  /// Optional serialized partial-index predicate.
  pub pred_raw: Option<Vec<u8>>,
  /// Online DDL lifecycle state.
  pub state: IndexState,
  /// Physical index family.
  pub kind: IndexKind,
}

impl IndexMeta {
  /// Builds a public B-tree index over `key_col_li`.
  pub fn new(index_id: IndexId, name: impl Into<String>, key_col_li: Vec<ColId>) -> Self {
    Self {
      index_id,
      name: name.into(),
      key_col_li,
      include_col_li: Vec::new(),
      unique: false,
      null_not_distinct: false,
      expr_raw: None,
      pred_raw: None,
      state: IndexState::Public,
      kind: IndexKind::BTree,
    }
  }

  /// Marks this index as unique.
  pub fn with_unique(mut self, unique: bool) -> Self {
    self.unique = unique;
    self
  }

  /// Selects the physical index family.
  pub fn with_kind(mut self, kind: IndexKind) -> Self {
    self.kind = kind;
    self
  }
}

/// Const-constructible index descriptor embedded in [`TableSchema`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexSchema {
  /// Stable index identifier.
  pub index_id: IndexId,
  /// Index name.
  pub name: &'static str,
  /// Key columns in index order.
  pub key_col_li: &'static [ColId],
  /// Non-key covering columns.
  pub include_col_li: &'static [ColId],
  /// Whether the index enforces uniqueness.
  pub unique: bool,
  /// Physical index tag (`0` B-tree, `1` GIN/FTS, `2` HNSW).
  pub kind_tag: u8,
}

/// Partitioning strategy of a table level.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionStrategy {
  /// Ordered non-overlapping `[lower, upper)` ranges.
  Range,
  /// Explicit value lists.
  List,
  /// Hash remainder across `modulus` buckets.
  Hash {
    /// Number of hash buckets.
    modulus: u32,
  },
}

/// One partition routing bound.
#[derive(Debug, Clone, PartialEq)]
pub enum PartBound {
  /// Half-open `[lower, upper)` tuple range; empty side means unbounded.
  Range {
    /// Inclusive lower bound tuple.
    lower: Vec<OwnedDatum>,
    /// Exclusive upper bound tuple.
    upper: Vec<OwnedDatum>,
  },
  /// Explicit list of key tuples captured by this partition.
  List {
    /// Matching key tuples.
    value_li: Vec<Vec<OwnedDatum>>,
  },
  /// Hash bucket remainder.
  Hash {
    /// Bucket count.
    modulus: u32,
    /// Remainder captured by this partition.
    remainder: u32,
  },
  /// Catch-all default partition.
  Default,
}

impl PartBound {
  /// Whether this is the default catch-all bound.
  #[inline]
  pub const fn is_default(&self) -> bool {
    matches!(self, Self::Default)
  }
}

/// One leaf partition attached to a [`PartitionMeta`].
#[derive(Debug, Clone, PartialEq)]
pub struct PartitionDef {
  /// Partition identifier.
  pub id: PartitionId,
  /// Partition name.
  pub name: String,
  /// Routing bound for this partition.
  pub bound: PartBound,
}

/// Pure catalog partition specification attached to a [`TableMeta`].
#[derive(Debug, Clone, PartialEq)]
pub struct PartitionMeta {
  /// Partitioning strategy.
  pub strategy: PartitionStrategy,
  /// Partition key columns in declaration order.
  pub key_col_li: Vec<ColId>,
  /// Partition definitions in routing order.
  pub part_li: Vec<PartitionDef>,
  /// Schema version at which this partition scheme was published.
  pub schema_ver: SchemaVer,
}

/// Pure catalog descriptor for one relational table.
#[derive(Debug, Clone, PartialEq)]
pub struct TableMeta {
  /// Owning organization identifier.
  pub org_id: OrgId,
  /// Owning database identifier.
  pub db_id: DatabaseId,
  /// Owning schema identifier.
  pub schema_id: SchemaId,
  /// Logical table identifier.
  pub table_id: TableId,
  /// Unqualified table name.
  pub name: String,
  /// Logical table kind.
  pub kind: TableKind,
  /// Monotonic table schema version.
  pub version: SchemaVer,
  /// Row handle layout derived from the primary key.
  pub handle: HandleLayout,
  /// Columns forming the colocation shard prefix (`b's' || len || shard`).
  pub shard_by: Vec<ColId>,
  /// Optional logical colocation group identifier.
  pub colocation_group: Option<ColocationId>,
  /// Column descriptors in `col_id` order.
  pub column_li: Vec<ColumnMeta>,
  /// Secondary index descriptors.
  pub index_li: Vec<IndexMeta>,
  /// Optional partition routing specification.
  pub partition: Option<PartitionMeta>,
  /// Whether row-level security is enabled.
  pub rls: bool,
  /// Whether row-level security applies to the table owner.
  pub force_rls: bool,
}

impl TableMeta {
  /// Looks up a column descriptor by identifier.
  #[inline]
  pub fn column(&self, col_id: ColId) -> Option<&ColumnMeta> {
    self.column_li.iter().find(|col| col.col_id == col_id)
  }

  /// Looks up an index descriptor by identifier.
  #[inline]
  pub fn index(&self, index_id: IndexId) -> Option<&IndexMeta> {
    self.index_li.iter().find(|idx| idx.index_id == index_id)
  }

  /// Whether this table declares a single-shard colocation key.
  #[inline]
  pub fn is_colocated(&self) -> bool {
    !self.shard_by.is_empty()
  }

  /// Projects live columns into a caller-reused [`ColSchema`] slice buffer.
  pub fn col_schema_li(&self, out: &mut Vec<ColSchema>) {
    out.clear();
    out.reserve(self.column_li.len());
    for col in &self.column_li {
      if !col.dropped {
        out.push(col.to_col_schema());
      }
    }
  }
}

/// Pure catalog descriptor for one database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatabaseMeta {
  /// Owning organization identifier.
  pub org_id: OrgId,
  /// Logical database identifier.
  pub db_id: DatabaseId,
  /// Database name.
  pub name: String,
  /// Character encoding id.
  pub encoding: i32,
  /// Collation name.
  pub collate: String,
  /// Character classification name.
  pub ctype: String,
  /// Whether this database may be cloned as a template.
  pub is_template: bool,
  /// Whether new client connections are permitted.
  pub allow_conn: bool,
}

/// Change-data-capture projection mode of one static table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(u8)]
pub enum CdcMode {
  /// Hot internal table excluded from CDC projection.
  None = 0,
  /// Standard row-level CDC projection.
  #[default]
  Row = 1,
  /// Coalesced tenant-gate CDC projection.
  Gate = 2,
}

/// SQL write permission policy for a static control-plane table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(u8)]
pub enum WritePolicy {
  /// Strictly read-only from SQL frontends.
  #[default]
  ReadOnly = 0,
  /// Direct SQL writes allowed through shared validation in the same transaction.
  ControlledDirect = 1,
  /// Mutated only through control-plane functions or Rust SPIs.
  ControlPlaneOnly = 2,
}

/// Compile-time descriptor of a reserved static catalog or system table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TableSchema {
  /// Reserved static table identifier (`0..=4095`).
  pub table_id: TableId,
  /// Static table name.
  pub name: &'static str,
  /// Table kind (typically [`TableKind::Static`]).
  pub kind: TableKind,
  /// Columns forming the colocation shard prefix.
  pub shard_by: &'static [ColId],
  /// Static column schemas compatible with `anydb_spi_type::RowCodec`.
  pub col_li: &'static [ColSchema],
  /// Row handle layout.
  pub handle: StaticHandleLayout,
  /// Static secondary index definitions.
  pub index_li: &'static [IndexSchema],
  /// Change-data-capture projection mode.
  pub cdc_mode: CdcMode,
  /// SQL write permission policy.
  pub write_policy: WritePolicy,
  /// Columns hidden from SQL projections (for example credential verifiers).
  pub hidden_col_li: &'static [ColId],
}

impl TableSchema {
  /// Whether `col_id` is hidden from SQL projections.
  #[inline]
  pub fn is_hidden(&self, col_id: ColId) -> bool {
    self.hidden_col_li.contains(&col_id)
  }
}

/// Implemented by strongly-typed rows of reserved static tables.
pub trait StaticTable {
  /// Compile-time schema constant shared by direct Rust callers and SQL frontends.
  const SCHEMA: TableSchema;
}

/// Version fence pinning a transaction or DDL transition to one table version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SchemaFence {
  /// Owning tenant identifier.
  pub tenant: TenantId,
  /// Owning database identifier.
  pub db: DatabaseId,
  /// Owning schema identifier.
  pub schema: SchemaId,
  /// Target table identifier.
  pub table: TableId,
  /// Schema version observed by the caller.
  pub ver: SchemaVer,
}

impl SchemaFence {
  /// Creates a new schema fence.
  #[inline]
  pub const fn new(
    tenant: TenantId,
    db: DatabaseId,
    schema: SchemaId,
    table: TableId,
    ver: SchemaVer,
  ) -> Self {
    Self {
      tenant,
      db,
      schema,
      table,
      ver,
    }
  }

  /// Builds a fence pinned to the current version of `meta`.
  #[inline]
  pub const fn from_meta(tenant: TenantId, meta: &TableMeta) -> Self {
    Self {
      tenant,
      db: meta.db_id,
      schema: meta.schema_id,
      table: meta.table_id,
      ver: meta.version,
    }
  }
}
