//! Table, column, constraint and lifecycle descriptors.

use core::{mem::size_of, num::NonZeroU32, slice};

use anydb_base::{
  ColId, DatabaseId, HandleKind, IndexId, OrgId, OwnedDatum, RoleId, SchemaId, ScopeId, SqlType,
  TableId, TierPolicy,
};
use hipstr::LocalHipStr;
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, byteorder::big_endian::U64, transmute,
};

use super::{ext::TableExtList, foreign::ForeignKeyMeta, index::IndexMeta};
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

/// Online lifecycle state of one schema object.
///
/// Columns and indexes share the forward-only online DDL pipeline, but a column
/// is not an index: the dedicated enum keeps column visibility independent from
/// the index family and prevents an index-only transition from leaking into a
/// column descriptor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, strum::FromRepr)]
#[repr(u8)]
pub enum SchemaState {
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

impl SchemaState {
  /// Whether the optimizer may use the object.
  #[inline]
  pub const fn is_public(self) -> bool {
    matches!(self, Self::Public)
  }

  /// Whether a DML insert or update must maintain the object.
  #[inline]
  pub const fn maintains_write(self) -> bool {
    matches!(self, Self::WriteOnly | Self::WriteReorg | Self::Public)
  }

  /// Raw discriminant.
  #[inline]
  pub const fn as_u8(self) -> u8 {
    self as u8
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
  /// Mutable default expression for `INSERT`/`UPDATE DEFAULT`, or the
  /// expression source of a generated column.
  pub default_val: Option<OwnedDatum>,
  /// Immutable value typed to `pg_type` used to fill rows written before the
  /// column was added; untouched by later `SET/DROP DEFAULT`.
  pub missing_val: Option<OwnedDatum>,
  /// Generated-column kind.
  pub attgenerated: GeneratedKind,
  /// Dropped columns keep their slot but are never read.
  pub dropped: bool,
  /// Base enum type OID when the column was declared with a user-defined
  /// `ENUM`; the wire type stays `text`/`_text`.
  pub enum_type_oid: Option<u32>,
  /// F1 online lifecycle state.
  pub state: SchemaState,
  /// Monotonic flag set once any non-finite `numeric` (`NaN`, `±Infinity`) has
  /// been stored in this column, keeping TiKV `TableScan` pushdown off it.
  pub has_non_finite_numeric: bool,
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
      missing_val: None,
      attgenerated: GeneratedKind::None,
      dropped: false,
      enum_type_oid: None,
      state: SchemaState::Public,
      has_non_finite_numeric: false,
    }
  }

  /// Attaches an array element type to this column metadata.
  #[inline]
  pub const fn with_elem_type(mut self, elem: SqlType) -> Self {
    self.elem_type = Some(elem);
    self
  }

  /// Whether this column is the table identity column.
  #[inline]
  pub fn is_identity(&self, identity_col: Option<ColId>) -> bool {
    identity_col == Some(self.col_id)
  }

  /// Declared scale of a `numeric(precision, scale)` column.
  ///
  /// PostgreSQL packs `numeric` modifiers as `((precision << 16) | scale) + 4`.
  /// Returns `None` for an unconstrained `numeric`, for other types and for
  /// negative scales, which the decimal representation cannot express.
  pub fn numeric_scale(&self) -> Option<u16> {
    if self.pg_type != SqlType::Numeric {
      return None;
    }
    let raw = self.typmod.checked_sub(4)?;
    if raw < 0 {
      return None;
    }
    let scale = i16::try_from((raw & 0xffff) as u16).ok()?;
    u16::try_from(scale).ok()
  }
}

/// One `pg_constraint` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConstraintMeta {
  /// Constraint name.
  pub name: LocalHipStr<'static>,
  /// PostgreSQL constraint OID assigned at creation.
  pub pg_oid: NonZeroU32,
  /// `contype`.
  pub kind: ConstraintKind,
  /// Whether the constraint is enforced for new rows.
  pub conenforced: bool,
  /// Whether existing rows have been validated against the constraint.
  pub convalidated: bool,
  /// Whether the constraint is a temporal `PERIOD` constraint.
  pub conperiod: bool,
  /// Constrained columns.
  pub col_li: Vec<ColId>,
  /// Serialized expression bytes for `CHECK`, exclusion or NOT NULL.
  pub expr_raw: Option<Vec<u8>>,
}

impl ConstraintMeta {
  /// Builds a PostgreSQL 17+ first-class `NOT NULL` constraint.
  pub fn not_null(name: &str, pg_oid: NonZeroU32, col_li: Vec<ColId>) -> Self {
    Self {
      name: LocalHipStr::from(name),
      pg_oid,
      kind: ConstraintKind::NotNull,
      conenforced: true,
      convalidated: true,
      conperiod: false,
      col_li,
      expr_raw: None,
    }
  }
}

/// Whether a primary-key column uses TiKV's native signed-integer handle.
///
/// This mirrors the DML handle chooser: the signed integer widths address a
/// row through the bare eight-byte `IntHandle`.
#[inline]
pub const fn is_int_handle_type(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8 | SqlType::Year
  )
}

/// Validated physical row-handle layout derived from a table's primary key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HandleLayout {
  /// Table declares no primary key and allocates signed row identifiers.
  RowId,
  /// Single signed-integer primary key stored as TiKV's native `IntHandle`.
  IntPk(ColId),
  /// Composite or non-signed primary key stored as a memcomparable `CommonHandle`.
  CommonPk(Vec<ColId>),
}

impl HandleLayout {
  /// Physical handle representation used in row and index keys.
  #[inline]
  pub const fn handle_kind(&self) -> HandleKind {
    match self {
      Self::RowId | Self::IntPk(_) => HandleKind::IntHandle,
      Self::CommonPk(_) => HandleKind::CommonHandle,
    }
  }

  /// Declared primary-key columns, or `None` for a keyless row-id table.
  #[inline]
  pub fn pk_col_li(&self) -> Option<&[ColId]> {
    match self {
      Self::RowId => None,
      Self::IntPk(col_id) => Some(slice::from_ref(col_id)),
      Self::CommonPk(col_li) => Some(col_li.as_slice()),
    }
  }

  /// Leading primary-key column, if the table declares one.
  #[inline]
  pub fn lead_pk_col(&self) -> Option<ColId> {
    match self {
      Self::RowId => None,
      Self::IntPk(col_id) => Some(*col_id),
      Self::CommonPk(col_li) => col_li.first().copied(),
    }
  }
}

/// Resolves the leading row-handle column after validating the primary key.
///
/// A malformed primary-key constraint (empty, missing or dropped column) fails
/// explicitly instead of falling back to a unique index or first live column.
pub fn try_handle_col(meta: &TableMeta) -> Result<ColId> {
  let layout = meta.handle_layout()?;
  let is_active = |cid: ColId| meta.column(cid).is_some_and(|column| !column.dropped);
  if let Some(pk_col) = layout.lead_pk_col() {
    return Ok(pk_col);
  }
  Ok(
    meta
      .constraint_li
      .iter()
      .find(|constraint| constraint.kind == ConstraintKind::Unique)
      .and_then(|constraint| constraint.col_li.first().copied())
      .filter(|cid| is_active(*cid))
      .or_else(|| {
        meta
          .index_li
          .iter()
          .find(|index| index.unique)
          .and_then(|index| index.key_col_li.first().copied())
          .filter(|cid| is_active(*cid))
      })
      .or_else(|| {
        meta
          .column_li
          .iter()
          .find(|column| !column.dropped)
          .map(|column| column.col_id)
      })
      .unwrap_or_else(|| ColId::new(1)),
  )
}

/// Primary key or leading column used as the row handle of a table.
///
/// Kept for callers outside the current layout-hardening write scope
/// (`pl_host::spi`). New callers must use [`try_handle_col`] or
/// [`TableMeta::handle_layout`]; `TableStore::new` still rejects every
/// invalid primary-key descriptor before touching rows or indexes.
pub fn handle_col(meta: &TableMeta) -> ColId {
  let is_active = |cid: ColId| meta.column(cid).is_some_and(|column| !column.dropped);
  meta
    .pk_col_li()
    .ok()
    .flatten()
    .and_then(<[ColId]>::first)
    .copied()
    .filter(|cid| is_active(*cid))
    .or_else(|| {
      meta
        .constraint_li
        .iter()
        .find(|constraint| constraint.kind == ConstraintKind::Unique)
        .and_then(|constraint| constraint.col_li.first().copied())
        .filter(|cid| is_active(*cid))
    })
    .or_else(|| {
      meta
        .index_li
        .iter()
        .find(|index| index.unique)
        .and_then(|index| index.key_col_li.first().copied())
        .filter(|cid| is_active(*cid))
    })
    .or_else(|| {
      meta
        .column_li
        .iter()
        .find(|column| !column.dropped)
        .map(|column| column.col_id)
    })
    .unwrap_or_else(|| ColId::new(1))
}

/// One `pg_class` table row and its physical placement.
#[derive(Debug, Clone, PartialEq)]
pub struct TableMeta {
  /// Org owning the table.
  pub org_id: OrgId,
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
  /// Index selected by `REPLICA IDENTITY USING INDEX`.
  ///
  /// Only meaningful when `replica_identity` is [`ReplicaIdentity::Index`].
  pub replica_identity_index_id: Option<IndexId>,
  /// `pg_class.relallfrozen`.
  pub relallfrozen: i64,
  /// Monotonic table schema version.
  pub table_version: u64,
  /// Identity column used for row identity and replication.
  pub identity_col: Option<ColId>,
  /// Columns in `col_id` order.
  pub column_li: Vec<ColumnMeta>,
  /// Constraints.
  pub constraint_li: Vec<ConstraintMeta>,
  /// First-class foreign keys.
  pub foreign_key_li: Vec<ForeignKeyMeta>,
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
  /// Declared primary-key columns in declaration order.
  ///
  /// `Ok(None)` is returned only when the table declares no primary key. A
  /// malformed primary-key constraint (empty or referencing a missing or
  /// dropped column) is an error so callers never confuse it with a
  /// primary-key-less table.
  pub fn pk_col_li(&self) -> Result<Option<&[ColId]>> {
    let Some(constraint) = self
      .constraint_li
      .iter()
      .find(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
    else {
      return Ok(None);
    };
    if constraint.col_li.is_empty() {
      return Err(Error::InvalidTable {
        reason: "primary key constraint has no columns",
      });
    }
    for &col_id in &constraint.col_li {
      match self.column(col_id) {
        Some(column) if !column.dropped => {}
        Some(_) => {
          return Err(Error::InvalidTable {
            reason: "primary key references a dropped column",
          });
        }
        None => {
          return Err(Error::InvalidTable {
            reason: "primary key references a missing column",
          });
        }
      }
    }
    Ok(Some(constraint.col_li.as_slice()))
  }

  /// Whether this table uses a Mode A shared physical template.
  #[inline]
  pub fn is_shared(&self) -> bool {
    self.scope_id.is_some()
  }

  /// Validated physical row-handle layout derived from the persisted primary key.
  ///
  /// Returns `Ok(HandleLayout::RowId)` only when the table declares no primary
  /// key. Empty primary-key constraints and missing or dropped key columns are
  /// rejected with [`Error::InvalidTable`].
  pub fn handle_layout(&self) -> Result<HandleLayout> {
    let Some(pk_col_li) = self.pk_col_li()? else {
      return Ok(HandleLayout::RowId);
    };
    if let [single] = pk_col_li {
      let column = self.column(*single).ok_or(Error::InvalidTable {
        reason: "primary key references a missing column",
      })?;
      if is_int_handle_type(column.pg_type) {
        return Ok(HandleLayout::IntPk(*single));
      }
      return Ok(HandleLayout::CommonPk(vec![*single]));
    }
    Ok(HandleLayout::CommonPk(pk_col_li.to_vec()))
  }

  /// Physical row-handle form implied by the persisted primary key.
  ///
  /// Fails explicitly on empty, missing or dropped primary-key columns instead
  /// of treating a malformed descriptor as a keyless `IntHandle` table.
  pub fn try_handle_kind(&self) -> Result<HandleKind> {
    self.handle_layout().map(|layout| layout.handle_kind())
  }

  /// Physical row-handle form kept for the out-of-scope optimizer caller
  /// (`sql/plan/src/opt/index_merge/branch.rs`).
  ///
  /// Storage, DML and new callers must use [`Self::handle_layout`] or
  /// [`Self::try_handle_kind`].
  pub fn handle_kind(&self) -> HandleKind {
    let Ok(layout) = self.handle_layout() else {
      return HandleKind::IntHandle;
    };
    layout.handle_kind()
  }

  /// Looks up one column by identifier.
  ///
  /// Columns are usually dense with `col_id == slot + 1`, so the common path is
  /// one bounds check and one comparison. A sparse or non-dense descriptor falls
  /// back to a keyed binary search over the `col_id`-ordered array.
  #[inline]
  pub fn column(&self, col_id: ColId) -> Option<&ColumnMeta> {
    if let Some(slot) = usize::try_from(col_id.get())
      .ok()
      .and_then(|raw| raw.checked_sub(1))
      && let Some(column) = self.column_li.get(slot)
      && column.col_id == col_id
    {
      return Some(column);
    }
    self
      .column_li
      .binary_search_by_key(&col_id, |column| column.col_id)
      .ok()
      .map(|slot| &self.column_li[slot])
  }

  /// Looks up one index by identifier.
  ///
  /// Index identifiers are usually dense with `index_id == slot + 1`; the sparse
  /// fallback is a keyed binary search over the `index_id`-ordered array.
  #[inline]
  pub fn index(&self, index_id: IndexId) -> Option<&IndexMeta> {
    if let Some(slot) = usize::try_from(index_id.get())
      .ok()
      .and_then(|raw| raw.checked_sub(1))
      && let Some(index) = self.index_li.get(slot)
      && index.index_id == index_id
    {
      return Some(index);
    }
    self
      .index_li
      .binary_search_by_key(&index_id, |index| index.index_id)
      .ok()
      .map(|slot| &self.index_li[slot])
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

  /// Decodes only the published version from a stored descriptor.
  ///
  /// The body format byte is validated, but the payload is never
  /// materialized, so a version fence costs one header read.
  pub fn decode_version(raw: &[u8]) -> Result<u64> {
    codec::decode_table_version(raw)
  }

  /// Decodes a full descriptor and its optional dialect extensions.
  pub fn decode_with_ext(raw: &[u8]) -> Result<(Self, TableExtList)> {
    codec::decode_table_meta_ext(raw)
  }

  /// Decodes a full descriptor, its dialect extensions and the catalog epoch
  /// its value was published under in a single pass.
  ///
  /// The header is validated once here instead of being decoded again by a
  /// separate epoch or version probe, and a malformed header is an error
  /// rather than a silently dropped epoch.
  pub fn decode_with_ext_epoch(raw: &[u8]) -> Result<(Self, TableExtList, u64)> {
    codec::decode_table_meta_ext_epoch(raw)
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
  /// Org catalog epoch at publication time.
  pub catalog_epoch: u64,
}

/// Fixed big-endian wire layout of [`ObjHeader`].
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct ObjHeaderWire {
  table_version: U64,
  catalog_epoch: U64,
}

const _: () = assert!(size_of::<ObjHeaderWire>() == OBJ_HEADER_LEN);

impl ObjHeader {
  /// Encodes the fixed header.
  #[inline]
  pub fn encode(&self) -> [u8; OBJ_HEADER_LEN] {
    transmute!(ObjHeaderWire {
      table_version: U64::new(self.table_version),
      catalog_epoch: U64::new(self.catalog_epoch),
    })
  }

  /// Decodes the fixed header from the start of `raw`.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let (wire, _) = ObjHeaderWire::ref_from_prefix(raw).map_err(|_| Error::CorruptValue)?;
    Ok(Self {
      table_version: wire.table_version.get(),
      catalog_epoch: wire.catalog_epoch.get(),
    })
  }
}
