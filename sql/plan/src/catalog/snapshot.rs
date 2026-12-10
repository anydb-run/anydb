//! Detached catalog snapshots and their lookup indexes.

use super::*;

/// Catalog view over already-materialized snapshots.
#[derive(Debug, Clone, Copy)]
pub struct CatalogSnapshotView<'a> {
  db_li: &'a [DatabaseMeta],
  schema_li: &'a [SchemaMeta],
  table_li: &'a [TableSnapshot],
  view_li: &'a [ViewMeta],
  sequence_li: &'a [SequenceMeta],
  enum_li: &'a [EnumTypeMeta],
  role_member_li: &'a [(LocalHipStr<'static>, LocalHipStr<'static>)],
}

impl<'a> CatalogSnapshotView<'a> {
  /// Builds a view over detached snapshots.
  pub const fn new(
    db_li: &'a [DatabaseMeta],
    schema_li: &'a [SchemaMeta],
    table_li: &'a [TableSnapshot],
    view_li: &'a [ViewMeta],
    sequence_li: &'a [SequenceMeta],
  ) -> Self {
    Self {
      db_li,
      schema_li,
      table_li,
      view_li,
      sequence_li,
      enum_li: &[],
      role_member_li: &[],
    }
  }

  /// Attaches user-defined enum type descriptors.
  #[must_use]
  pub const fn with_enum_li(mut self, enum_li: &'a [EnumTypeMeta]) -> Self {
    self.enum_li = enum_li;
    self
  }

  /// Attaches `(role, member)` grants used when expanding RLS policy roles.
  #[must_use]
  pub const fn with_role_member_li(
    mut self,
    role_member_li: &'a [(LocalHipStr<'static>, LocalHipStr<'static>)],
  ) -> Self {
    self.role_member_li = role_member_li;
    self
  }
}

impl CatalogView for CatalogSnapshotView<'_> {
  fn database_by_id(&self, db_id: DatabaseId) -> Option<&DatabaseMeta> {
    self.db_li.iter().find(|db| db.db_id == db_id)
  }

  fn database_by_name(&self, name: &str) -> Option<&DatabaseMeta> {
    self.db_li.iter().find(|db| db.name.as_str() == name)
  }

  fn schema_by_name(&self, db_id: DatabaseId, name: &str) -> Option<&SchemaMeta> {
    self
      .schema_li
      .iter()
      .find(|schema| schema.db_id == db_id && schema.name.as_str() == name)
  }

  fn schema_by_id(&self, schema_id: SchemaId) -> Option<&SchemaMeta> {
    self
      .schema_li
      .iter()
      .find(|schema| schema.schema_id == schema_id)
  }

  fn table_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&TableSnapshot> {
    self
      .table_li
      .iter()
      .find(|table| table.meta.schema_id == schema_id && table.meta.name.as_str() == name)
  }

  fn table_by_name_fold(&self, schema_id: SchemaId, name: &str) -> Option<&TableSnapshot> {
    self.table_li.iter().find(|table| {
      table.meta.schema_id == schema_id && table.meta.name.as_str().eq_ignore_ascii_case(name)
    })
  }

  fn table_by_id(&self, table_id: TableId) -> Option<&TableSnapshot> {
    self
      .table_li
      .iter()
      .find(|table| table.meta.table_id == table_id)
  }

  fn view_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&ViewMeta> {
    self
      .view_li
      .iter()
      .find(|view| view.schema_id == schema_id && view.name.as_str() == name)
  }

  fn view_by_name_fold(&self, schema_id: SchemaId, name: &str) -> Option<&ViewMeta> {
    self
      .view_li
      .iter()
      .find(|view| view.schema_id == schema_id && view.name.as_str().eq_ignore_ascii_case(name))
  }

  fn sequence_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&SequenceMeta> {
    self
      .sequence_li
      .iter()
      .find(|sequence| sequence.schema_id == schema_id && sequence.name.as_str() == name)
  }

  fn enum_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&EnumTypeMeta> {
    self
      .enum_li
      .iter()
      .find(|item| item.schema_id == schema_id && item.name.as_str() == name)
  }

  fn enum_by_oid(&self, oid: u32) -> Option<&EnumTypeMeta> {
    self.enum_li.iter().find(|item| item.pg_oid == oid)
  }

  fn is_role_member(&self, user: &str, target_role: &str) -> bool {
    resolve_role_member(self.role_member_li, user, target_role)
  }

  fn resolve_plugin_func(
    &self,
    _schema: Option<&str>,
    _name: &str,
    _arg_ty_li: &[SqlType],
  ) -> Option<PluginFuncDef> {
    None
  }

  fn func_arg_name_li(
    &self,
    _schema: Option<&str>,
    _name: &str,
    _arg_cnt: usize,
  ) -> Option<Vec<String>> {
    None
  }

  fn plugin_op(
    &self,
    _symbol: &str,
    _left_ty: Option<SqlType>,
    _right_ty: SqlType,
  ) -> Option<PluginOpDef> {
    None
  }

  fn plugin_type(&self, _name: &str) -> Option<PluginTypeDef> {
    None
  }
}

/// Hash indexes giving every snapshot lookup O(1) amortized time.
#[derive(Debug, Clone, Default, PartialEq)]
struct SnapshotIndex {
  db_by_id: HashMap<u64, usize>,
  db_by_name: HashMap<LocalHipStr<'static>, usize>,
  schema_by_id: HashMap<u64, usize>,
  schema_by_name: HashMap<u64, HashMap<LocalHipStr<'static>, usize>>,
  table_by_id: HashMap<u64, usize>,
  table_by_name: HashMap<u64, HashMap<LocalHipStr<'static>, usize>>,
  view_by_name: HashMap<u64, HashMap<LocalHipStr<'static>, usize>>,
  sequence_by_name: HashMap<u64, HashMap<LocalHipStr<'static>, usize>>,
  enum_by_name: HashMap<u64, HashMap<LocalHipStr<'static>, usize>>,
  enum_by_oid: HashMap<u32, usize>,
}

impl SnapshotIndex {
  fn from_content(content: &SchemaSnapshotContent) -> Self {
    let mut index = Self::default();
    for (position, db) in content.db_li.iter().enumerate() {
      index.db_by_id.insert(db.db_id.get(), position);
      index.db_by_name.insert(db.name.clone(), position);
    }
    for (position, schema) in content.schema_li.iter().enumerate() {
      index.schema_by_id.insert(schema.schema_id.get(), position);
      index
        .schema_by_name
        .entry(schema.db_id.get())
        .or_default()
        .insert(schema.name.clone(), position);
    }
    for (position, table) in content.table_li.iter().enumerate() {
      index.index_table(position, table);
    }
    for (position, view) in content.view_li.iter().enumerate() {
      index
        .view_by_name
        .entry(view.schema_id.get())
        .or_default()
        .insert(view.name.clone(), position);
    }
    for (position, sequence) in content.sequence_li.iter().enumerate() {
      index
        .sequence_by_name
        .entry(sequence.schema_id.get())
        .or_default()
        .insert(sequence.name.clone(), position);
    }
    index
  }

  fn index_table(&mut self, position: usize, table: &TableSnapshot) {
    self.table_by_id.insert(table.meta.table_id.get(), position);
    self
      .table_by_name
      .entry(table.meta.schema_id.get())
      .or_default()
      .insert(table.meta.name.clone(), position);
  }

  fn index_enum_li(&mut self, enum_li: &[EnumTypeMeta]) {
    self.enum_by_name.clear();
    self.enum_by_oid.clear();
    for (position, item) in enum_li.iter().enumerate() {
      self
        .enum_by_name
        .entry(item.schema_id.get())
        .or_default()
        .insert(item.name.clone(), position);
      self.enum_by_oid.insert(item.pg_oid, position);
    }
  }
}

fn hip(text: impl AsRef<str>) -> LocalHipStr<'static> {
  LocalHipStr::from(text.as_ref())
}

/// Fully materialized offline schema built from a DDL script.
#[derive(Debug, Clone, PartialEq)]
pub struct SchemaSnapshot {
  tenant_id: TenantId,
  db_li: Vec<DatabaseMeta>,
  schema_li: Vec<SchemaMeta>,
  table_li: Vec<TableSnapshot>,
  view_li: Vec<ViewMeta>,
  sequence_li: Vec<SequenceMeta>,
  enum_li: Vec<EnumTypeMeta>,
  default_li: Vec<DefaultValue>,
  role_member_li: Vec<(LocalHipStr<'static>, LocalHipStr<'static>)>,
  index: SnapshotIndex,
}

/// Materialized rows used to assemble a [`SchemaSnapshot`].
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SchemaSnapshotContent {
  /// Tenant the snapshot models.
  pub tenant_id: TenantId,
  /// Database rows.
  pub db_li: Vec<DatabaseMeta>,
  /// Schema rows.
  pub schema_li: Vec<SchemaMeta>,
  /// Table snapshots.
  pub table_li: Vec<TableSnapshot>,
  /// View metadata.
  pub view_li: Vec<ViewMeta>,
  /// Sequence metadata.
  pub sequence_li: Vec<SequenceMeta>,
  /// Recorded `DEFAULT` expressions.
  pub default_li: Vec<DefaultValue>,
  /// Recorded `(role, member)` grants.
  pub role_member_li: Vec<(LocalHipStr<'static>, LocalHipStr<'static>)>,
}

impl SchemaSnapshot {
  /// Assembles a snapshot from already materialized catalog rows.
  pub fn from_parts(content: SchemaSnapshotContent) -> Self {
    let index = SnapshotIndex::from_content(&content);
    Self {
      tenant_id: content.tenant_id,
      db_li: content.db_li,
      schema_li: content.schema_li,
      table_li: content.table_li,
      view_li: content.view_li,
      sequence_li: content.sequence_li,
      enum_li: Vec::new(),
      default_li: content.default_li,
      role_member_li: content.role_member_li,
      index,
    }
  }

  /// Attaches user-defined enum type metadata.
  #[must_use]
  pub fn with_enum_li(mut self, enum_li: Vec<EnumTypeMeta>) -> Self {
    self.index.index_enum_li(&enum_li);
    self.enum_li = enum_li;
    self
  }

  /// Adds one detached table, returning the snapshot for fluent test setup.
  pub fn with_table(&mut self, table: TableSnapshot) {
    let position = self.table_li.len();
    self.index.index_table(position, &table);
    self.table_li.push(table);
  }

  /// Records a `(role, member)` grant edge so RLS policy role resolution sees membership.
  pub fn with_role_member(&mut self, role: &str, member: &str) {
    self.role_member_li.push((hip(role), hip(member)));
  }

  /// Database identifier this snapshot models.
  pub fn db_id(&self) -> DatabaseId {
    self.db_li.first().map_or(OFFLINE_DB_ID, |db| db.db_id)
  }

  /// Tenant identifier this snapshot models.
  pub fn tenant_id(&self) -> TenantId {
    self.tenant_id
  }

  /// Database rows.
  pub fn db_li(&self) -> &[DatabaseMeta] {
    &self.db_li
  }

  /// Schema rows.
  pub fn schema_li(&self) -> &[SchemaMeta] {
    &self.schema_li
  }

  /// Table snapshots.
  pub fn table_li(&self) -> &[TableSnapshot] {
    &self.table_li
  }

  /// View metadata.
  pub fn view_li(&self) -> &[ViewMeta] {
    &self.view_li
  }

  /// Sequence metadata.
  pub fn sequence_li(&self) -> &[SequenceMeta] {
    &self.sequence_li
  }

  /// User-defined enum type metadata.
  pub fn enum_li(&self) -> &[EnumTypeMeta] {
    &self.enum_li
  }

  /// Recorded `DEFAULT` expressions.
  pub fn default_li(&self) -> &[DefaultValue] {
    &self.default_li
  }
}

impl CatalogView for SchemaSnapshot {
  fn database_by_id(&self, db_id: DatabaseId) -> Option<&DatabaseMeta> {
    self
      .index
      .db_by_id
      .get(&db_id.get())
      .and_then(|position| self.db_li.get(*position))
  }

  fn database_by_name(&self, name: &str) -> Option<&DatabaseMeta> {
    self
      .index
      .db_by_name
      .get(name)
      .and_then(|position| self.db_li.get(*position))
  }

  fn schema_by_name(&self, db_id: DatabaseId, name: &str) -> Option<&SchemaMeta> {
    self
      .index
      .schema_by_name
      .get(&db_id.get())
      .and_then(|by_name| by_name.get(name))
      .and_then(|position| self.schema_li.get(*position))
  }

  fn schema_by_id(&self, schema_id: SchemaId) -> Option<&SchemaMeta> {
    self
      .index
      .schema_by_id
      .get(&schema_id.get())
      .and_then(|position| self.schema_li.get(*position))
  }

  fn table_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&TableSnapshot> {
    self
      .index
      .table_by_name
      .get(&schema_id.get())
      .and_then(|by_name| by_name.get(name))
      .and_then(|position| self.table_li.get(*position))
  }

  fn table_by_name_fold(&self, schema_id: SchemaId, name: &str) -> Option<&TableSnapshot> {
    self.table_li.iter().find(|table| {
      table.meta.schema_id == schema_id && table.meta.name.as_str().eq_ignore_ascii_case(name)
    })
  }

  fn table_by_id(&self, table_id: TableId) -> Option<&TableSnapshot> {
    self
      .index
      .table_by_id
      .get(&table_id.get())
      .and_then(|position| self.table_li.get(*position))
  }

  fn view_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&ViewMeta> {
    self
      .index
      .view_by_name
      .get(&schema_id.get())
      .and_then(|by_name| by_name.get(name))
      .and_then(|position| self.view_li.get(*position))
  }

  fn view_by_name_fold(&self, schema_id: SchemaId, name: &str) -> Option<&ViewMeta> {
    self
      .view_li
      .iter()
      .find(|view| view.schema_id == schema_id && view.name.as_str().eq_ignore_ascii_case(name))
  }

  fn sequence_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&SequenceMeta> {
    self
      .index
      .sequence_by_name
      .get(&schema_id.get())
      .and_then(|by_name| by_name.get(name))
      .and_then(|position| self.sequence_li.get(*position))
  }

  fn enum_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&EnumTypeMeta> {
    self
      .index
      .enum_by_name
      .get(&schema_id.get())
      .and_then(|by_name| by_name.get(name))
      .and_then(|position| self.enum_li.get(*position))
  }

  fn enum_by_oid(&self, oid: u32) -> Option<&EnumTypeMeta> {
    self
      .index
      .enum_by_oid
      .get(&oid)
      .and_then(|position| self.enum_li.get(*position))
  }

  fn is_role_member(&self, user: &str, target_role: &str) -> bool {
    resolve_role_member(&self.role_member_li, user, target_role)
  }

  fn resolve_plugin_func(
    &self,
    _schema: Option<&str>,
    _name: &str,
    _arg_ty_li: &[SqlType],
  ) -> Option<PluginFuncDef> {
    None
  }

  fn func_arg_name_li(
    &self,
    _schema: Option<&str>,
    _name: &str,
    _arg_cnt: usize,
  ) -> Option<Vec<String>> {
    None
  }

  fn plugin_op(
    &self,
    _symbol: &str,
    _left_ty: Option<SqlType>,
    _right_ty: SqlType,
  ) -> Option<PluginOpDef> {
    None
  }

  fn plugin_type(&self, _name: &str) -> Option<PluginTypeDef> {
    None
  }
}
