//! Per-server MariaDB storage engine: shared catalog, two-level namespace and
//! `AUTO_INCREMENT` sequencing over the shared TiKV-backed storage layer.
//!
//! MariaDB maps `Database` and `Schema` onto the same object, so every database
//! owns exactly one schema whose name is the database name. Tables are stored
//! in `engine/catalog` and rows in `engine/store`; this module only owns the
//! name table and identifier allocation of one listener.

use core::{
  cell::{Cell, Ref, RefCell, RefMut},
  result::Result as CoreResult,
};
use std::rc::Rc;

#[cfg(feature = "mock")]
use anydb_autoid::{AutoIdCfg, BoundedAutoIdCache, TiKvAutoIdStore};
use anydb_base::{
  ColId, DatabaseId, IndexId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TenantId, TierPolicy,
  TimeoutBudget, TimeoutCeiling,
};
use anydb_catalog::{
  Catalog, ColumnMeta, ConstraintKind, ConstraintMeta, DatabaseMeta, Error as CatalogError,
  IndexMeta, MariaDbTableExt, MetaObject, ReplicaIdentity, SchemaState, TableExt, TableExtList,
  TableKey, TableMeta, TenantPolicy,
};
use anydb_exec::AutoIdCache;
#[cfg(feature = "mock")]
use anydb_kv::KeyspaceCodec;
use anydb_kv::KvBackend;
#[cfg(feature = "mock")]
use anydb_kv::{MockCluster, MockTiKvClient};
use anydb_plan::{CatalogView, SchemaMeta, SequenceMeta, TableSnapshot, ViewMeta};
use anydb_sql_ir::{
  ConstraintKind as IrConstraintKind, IrExpr, ObjectName, TableConstraint, TableDef, TypeMod,
};
use anydb_store::SqlTxn;
#[cfg(feature = "mock")]
use anydb_store::SqlTxnCfg;
use anydb_tenant::{EnabledEngineSet, TenantMeta, TiKvTenantStore};
use hipstr::LocalHipStr;

use crate::{acl::AclStore, error::Error};

/// Default keyspace of the deterministic mock backend.
#[cfg(feature = "mock")]
const MOCK_KEYSPACE: &str = "anydb";
/// First physical table identifier accepted by the storage layer.
#[cfg(feature = "mock")]
const FIRST_PHYS_TABLE_ID: i64 = 1024;
/// Name of the implicit primary key of a table declared without one.
pub(crate) const IMPLICIT_PK_NAME: &str = "_rowid";

/// One engine-level SQL failure carrying its native MariaDB diagnostic.
#[derive(Debug, Clone)]
pub struct SqlErr {
  /// Native `errno`.
  pub code: u16,
  /// Five-character `SQLSTATE`.
  pub state: &'static str,
  /// Human readable message.
  pub message: String,
}

impl SqlErr {
  /// Builds one engine failure.
  pub fn new(code: u16, state: &'static str, message: impl Into<String>) -> Self {
    Self {
      code,
      state,
      message: message.into(),
    }
  }

  /// Generic internal failure.
  pub fn internal(message: impl Into<String>) -> Self {
    Self::new(1105, "HY000", message)
  }
}

/// Result of one engine operation.
pub type SqlResult<T> = CoreResult<T, SqlErr>;

/// Owned catalog snapshot served to the shared binder.
#[derive(Debug, Default, Clone)]
pub struct Directory {
  /// Databases of every tenant served by this listener.
  db_li: Vec<(TenantId, DatabaseMeta)>,
  /// One schema per database.
  schema_li: Vec<SchemaMeta>,
  /// Tables of every database.
  table_li: Vec<TableSnapshot>,
  /// `AUTO_INCREMENT` column of every table.
  auto_li: Vec<(TableId, ColId)>,
}

impl Directory {
  /// Databases of every tenant served by this listener.
  #[must_use]
  pub fn database_li(&self) -> &[(TenantId, DatabaseMeta)] {
    &self.db_li
  }

  /// Tables of every database.
  #[must_use]
  pub fn table_snapshot_li(&self) -> &[TableSnapshot] {
    &self.table_li
  }

  /// Looks up one database of `tenant_id` by name.
  pub fn database(&self, tenant_id: TenantId, name: &str) -> Option<&DatabaseMeta> {
    self
      .db_li
      .iter()
      .find(|(tenant, meta)| *tenant == tenant_id && meta.name.as_str() == name)
      .map(|(_, meta)| meta)
  }

  /// Looks up one database by identifier.
  pub fn database_by_id(&self, db_id: DatabaseId) -> Option<&DatabaseMeta> {
    self
      .db_li
      .iter()
      .find(|(_, meta)| meta.db_id == db_id)
      .map(|(_, meta)| meta)
  }

  /// Looks up one table inside `schema_id` by name.
  pub fn table(&self, schema_id: SchemaId, name: &str) -> Option<&TableSnapshot> {
    self
      .table_li
      .iter()
      .find(|table| table.meta.schema_id == schema_id && table.meta.name.as_str() == name)
  }

  /// Looks up one table by identifier.
  pub fn table_by_id(&self, table_id: TableId) -> Option<&TableSnapshot> {
    self
      .table_li
      .iter()
      .find(|table| table.meta.table_id == table_id)
  }

  /// `AUTO_INCREMENT` column of one table.
  pub fn auto_col(&self, table_id: TableId) -> Option<ColId> {
    self
      .auto_li
      .iter()
      .find(|(table, _)| *table == table_id)
      .map(|(_, col)| *col)
  }

  /// Removes every table of one database.
  fn remove_db(&mut self, db_id: DatabaseId) {
    self.schema_li.retain(|schema| schema.db_id != db_id);
    self.table_li.retain(|table| table.meta.db_id != db_id);
    let live_li: Vec<TableId> = self
      .table_li
      .iter()
      .map(|table| table.meta.table_id)
      .collect();
    self
      .auto_li
      .retain(|(table_id, _)| live_li.contains(table_id));
  }
}

/// Read-only view filtered to one tenant.
pub struct TenantCatalog<'a> {
  dir: &'a Directory,
  tenant_id: TenantId,
}

impl<'a> TenantCatalog<'a> {
  /// Binds one directory snapshot to a tenant.
  pub const fn new(dir: &'a Directory, tenant_id: TenantId) -> Self {
    Self { dir, tenant_id }
  }
}

impl CatalogView for TenantCatalog<'_> {
  fn database_by_id(&self, db_id: DatabaseId) -> Option<&DatabaseMeta> {
    self.dir.database_by_id(db_id)
  }

  fn database_by_name(&self, name: &str) -> Option<&DatabaseMeta> {
    self.dir.database(self.tenant_id, name)
  }

  fn schema_by_name(&self, db_id: DatabaseId, name: &str) -> Option<&SchemaMeta> {
    self
      .dir
      .schema_li
      .iter()
      .find(|schema| schema.db_id == db_id && schema.name.as_str() == name)
  }

  fn schema_by_id(&self, schema_id: SchemaId) -> Option<&SchemaMeta> {
    self
      .dir
      .schema_li
      .iter()
      .find(|schema| schema.schema_id == schema_id)
  }

  fn table_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&TableSnapshot> {
    self.dir.table(schema_id, name)
  }

  fn table_by_name_fold(&self, schema_id: SchemaId, name: &str) -> Option<&TableSnapshot> {
    self.dir.table_li.iter().find(|table| {
      table.meta.schema_id == schema_id && table.meta.name.as_str().eq_ignore_ascii_case(name)
    })
  }

  fn table_by_id(&self, table_id: TableId) -> Option<&TableSnapshot> {
    self.dir.table_by_id(table_id)
  }

  fn view_by_name(&self, _schema_id: SchemaId, _name: &str) -> Option<&ViewMeta> {
    None
  }

  fn sequence_by_name(&self, _schema_id: SchemaId, _name: &str) -> Option<&SequenceMeta> {
    None
  }
}

/// One `CREATE TABLE` request.
#[derive(Clone, Copy)]
pub struct CreateTableReq<'a> {
  /// Tenant owning the table.
  pub tenant_id: TenantId,
  /// Target database.
  pub db: &'a DatabaseMeta,
  /// Relation name.
  pub name: &'a str,
  /// Parsed table definition.
  pub def: &'a TableDef,
  /// `AUTO_INCREMENT` column name detected in the raw statement.
  pub auto_col: Option<&'a str>,
  /// Declared storage engine.
  pub engine_name: &'a str,
  /// Whether `IF NOT EXISTS` was present.
  pub if_not_exists: bool,
  /// Owning role.
  pub owner: RoleId,
}

/// One listener's shared storage handles.
pub struct MariaDbEngine {
  #[cfg(feature = "mock")]
  cluster: MockCluster,
  acl: RefCell<AclStore>,
  #[cfg(feature = "mock")]
  codec: KeyspaceCodec,
  catalog: Catalog<KvBackend>,
  auto_id: Rc<AutoIdCache>,
  dir: RefCell<Directory>,
  next_db: Cell<u64>,
  next_table: Cell<u64>,
  next_index: Cell<u64>,
  next_phys: Cell<i64>,
}

impl MariaDbEngine {
  /// Builds the engine over the deterministic mock backend.
  ///
  /// Returns `None` only when the reserved keyspace or the auto-id cache is
  /// unavailable, which cannot happen for a fresh mock cluster.
  #[cfg(feature = "mock")]
  pub fn try_new() -> Option<Self> {
    let cluster = MockCluster::new();
    let codec = cluster.codec(MOCK_KEYSPACE).ok()?;
    let backend = KvBackend::Mock(MockTiKvClient::new(cluster.clone(), codec.clone()));
    let catalog = Catalog::new(backend).ok()?;
    let auto_client = KvBackend::Mock(MockTiKvClient::new(cluster.clone(), codec.clone()));
    let auto_store = TiKvAutoIdStore::new(Rc::new(auto_client));
    let auto_id = Rc::new(AutoIdCache::new(
      BoundedAutoIdCache::new(auto_store, AutoIdCfg::default()).ok()?,
    ));
    Some(Self {
      cluster,
      acl: RefCell::new(AclStore::new()),
      codec,
      catalog,
      auto_id,
      dir: RefCell::new(Directory::default()),
      next_db: Cell::new(1),
      next_table: Cell::new(1),
      next_index: Cell::new(1),
      next_phys: Cell::new(FIRST_PHYS_TABLE_ID),
    })
  }

  /// Reports the storage engine unavailable in a production build.
  #[cfg(not(feature = "mock"))]
  pub const fn try_new() -> Option<Self> {
    None
  }

  /// Borrows the owned name table of this listener.
  pub fn directory(&self) -> Ref<'_, Directory> {
    self.dir.borrow()
  }

  /// Clones the name table so a statement never holds a `RefCell` guard across
  /// an await point.
  pub fn directory_snapshot(&self) -> Directory {
    self.dir.borrow().clone()
  }

  /// Starts one storage transaction for a statement.
  ///
  /// # Errors
  ///
  /// Returns the storage failure of the mock backend.
  #[cfg(feature = "mock")]
  pub async fn begin(&self) -> Result<SqlTxn, Error> {
    SqlTxn::begin_mock(self.cluster.clone(), self.codec.clone(), SqlTxnCfg::new())
      .await
      .map_err(|_| Error::Protocol("storage transaction failed"))
  }

  /// Rejects a statement when no storage backend is compiled in.
  #[cfg(not(feature = "mock"))]
  pub async fn begin(&self) -> Result<SqlTxn, Error> {
    Err(Error::Unsupported(
      "storage engine requires the mock feature",
    ))
  }

  /// Shared auto-increment cache of this listener.
  pub fn auto_id(&self) -> Rc<AutoIdCache> {
    Rc::clone(&self.auto_id)
  }

  /// Shared account and privilege snapshot.
  #[must_use]
  pub(crate) fn acl(&self) -> Ref<'_, AclStore> {
    self.acl.borrow()
  }

  /// Mutable account and privilege snapshot.
  #[must_use]
  pub(crate) fn acl_mut(&self) -> RefMut<'_, AclStore> {
    self.acl.borrow_mut()
  }

  /// Looks up one database of `tenant_id` by name.
  pub fn database(&self, tenant_id: TenantId, name: &str) -> Option<DatabaseMeta> {
    self.dir.borrow().database(tenant_id, name).cloned()
  }

  /// Looks up one table of `db` by unqualified name.
  pub fn table(&self, db: &DatabaseMeta, name: &str) -> Option<TableMeta> {
    self
      .dir
      .borrow()
      .table(SchemaId::new(db.db_id.get()), name)
      .map(|table| table.meta.clone())
  }

  /// Ensures `name` exists for `tenant_id`, creating it on first use.
  ///
  /// # Errors
  ///
  /// Returns the catalog failure when the database row cannot be created.
  pub async fn ensure_database(
    &self,
    tenant_id: TenantId,
    name: &str,
    budget: TimeoutBudget,
  ) -> SqlResult<DatabaseMeta> {
    if let Some(existing) = self.database(tenant_id, name) {
      return Ok(existing);
    }
    self.create_database(tenant_id, name, true, budget).await?;
    self
      .database(tenant_id, name)
      .ok_or_else(|| SqlErr::internal("database vanished after creation"))
  }

  /// Creates one database unless it already exists.
  ///
  /// # Errors
  ///
  /// Returns `1007` when the database exists and `if_not_exists` is unset.
  pub async fn create_database(
    &self,
    tenant_id: TenantId,
    name: &str,
    if_not_exists: bool,
    budget: TimeoutBudget,
  ) -> SqlResult<()> {
    if self.database(tenant_id, name).is_some() {
      if if_not_exists {
        return Ok(());
      }
      return Err(SqlErr::new(
        1007,
        "HY000",
        format!("Can't create database '{name}'; database exists"),
      ));
    }
    let db_id = DatabaseId::new(self.next_db.get());
    self.next_db.set(self.next_db.get().saturating_add(1));
    let schema_id = SchemaId::new(db_id.get());
    let meta = DatabaseMeta {
      pg_oid: 0,
      db_id,
      owner_role_id: RoleId::new(1),
      name: LocalHipStr::from(name),
      datlocale: LocalHipStr::from("en_US"),
      datlocprovider: 'i',
      encoding: 33,
      collate: LocalHipStr::from("utf8mb4_general_ci"),
      ctype: LocalHipStr::from("utf8mb4_general_ci"),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
      is_template: false,
      allow_connections: true,
    };
    let tenant_store = TiKvTenantStore::new(self.catalog.backend().clone());
    let tenant = tenant_store
      .get_tenant(tenant_id, budget)
      .await
      .map_err(|err| SqlErr::internal(format!("tenant failure: {err}")))?;
    if tenant.is_none() {
      let tenant = TenantMeta {
        tenant_id,
        name: LocalHipStr::from(tenant_id.get().to_string()),
        enabled_engine_set: EnabledEngineSet::ALL,
        ..TenantMeta::default()
      };
      tenant_store
        .upsert_tenant(&tenant, budget)
        .await
        .map_err(|err| SqlErr::internal(format!("tenant failure: {err}")))?;
    }
    let tenant_policy =
      tenant.map(|tenant| TenantPolicy::new(tenant.timeout_ceiling, tenant.max_conn));
    self
      .catalog
      .register_database(tenant_id, &meta, tenant_policy, budget)
      .await
      .map_err(catalog_err)?;
    let schema = MetaObject {
      tenant_id,
      db_id,
      schema_id,
      object_id: schema_id.get(),
      name: LocalHipStr::from(name),
      pg_oid: 0,
      version: 1,
      payload: Vec::new(),
    };
    self
      .catalog
      .register_schema(&schema, budget)
      .await
      .map_err(catalog_err)?;
    let schema_meta = SchemaMeta {
      schema_id,
      db_id,
      name: LocalHipStr::from(name),
      owner_role_id: RoleId::new(1),
    };
    let mut dir = self.dir.borrow_mut();
    dir.db_li.push((tenant_id, meta));
    dir.schema_li.push(schema_meta);
    Ok(())
  }

  /// Drops one database and every table it owns.
  ///
  /// # Errors
  ///
  /// Returns `1008` when the database is missing and `if_exists` is unset.
  pub async fn drop_database(
    &self,
    tenant_id: TenantId,
    name: &str,
    if_exists: bool,
    budget: TimeoutBudget,
  ) -> SqlResult<()> {
    let Some(meta) = self.database(tenant_id, name) else {
      if if_exists {
        return Ok(());
      }
      return Err(SqlErr::new(
        1008,
        "HY000",
        format!("Can't drop database '{name}'; database doesn't exist"),
      ));
    };
    self
      .catalog
      .delete_database(tenant_id, meta.db_id, budget)
      .await
      .map_err(catalog_err)?;
    let mut dir = self.dir.borrow_mut();
    dir.db_li.retain(|(_, item)| item.db_id != meta.db_id);
    dir.remove_db(meta.db_id);
    Ok(())
  }

  /// Creates one table inside `db`.
  ///
  /// # Errors
  ///
  /// Returns `1050` when the table exists and `if_not_exists` is unset, or the
  /// catalog failure when the descriptor cannot be persisted.
  pub async fn create_table(
    &self,
    req: &CreateTableReq<'_>,
    budget: TimeoutBudget,
  ) -> SqlResult<TableMeta> {
    let CreateTableReq {
      tenant_id,
      db,
      name,
      def,
      auto_col,
      engine_name,
      if_not_exists,
      owner,
    } = *req;
    let schema_id = SchemaId::new(db.db_id.get());
    if let Some(existing) = self.table(db, name) {
      if if_not_exists {
        return Ok(existing);
      }
      return Err(SqlErr::new(
        1050,
        "42S01",
        format!("Table '{name}' already exists"),
      ));
    }
    let table_id = TableId::new(self.next_table.get());
    self.next_table.set(self.next_table.get().saturating_add(1));
    let phys_table_id = self.next_phys.get();
    self.next_phys.set(phys_table_id.saturating_add(1));
    let mut column_li = Vec::with_capacity(def.column_li.len().saturating_add(1));
    let mut by_name = Vec::with_capacity(def.column_li.len());
    for (slot, column) in def.column_li.iter().enumerate() {
      let col_id = ColId::new(
        u32::try_from(slot)
          .unwrap_or(u32::MAX - 1)
          .saturating_add(1),
      );
      let mut meta = ColumnMeta::new(col_id, column.name.as_str(), column.type_name.sql_type);
      meta.not_null = !column.nullable;
      meta.typmod = type_mod(&column.type_name.typmod);
      meta.default_val = column.default.as_ref().and_then(literal_datum);
      column_li.push(meta);
      by_name.push((col_id, column.name.as_str()));
    }
    let mut pk_col_li = primary_key_col_li(&def.constraint_li, &by_name);
    let index_li = unique_index_li(&def.constraint_li, &by_name, self);
    let mut constraint_li = primary_constraint(&def.constraint_li, &by_name);
    let mut auto_id_col = auto_col.and_then(|auto_name| {
      by_name
        .iter()
        .find(|(_, item)| item.eq_ignore_ascii_case(auto_name))
        .map(|(col_id, _)| *col_id)
    });
    if pk_col_li.is_empty() {
      let col_id = ColId::new(
        u32::try_from(column_li.len())
          .unwrap_or(u32::MAX - 1)
          .saturating_add(1),
      );
      let mut hidden = ColumnMeta::new(col_id, IMPLICIT_PK_NAME, SqlType::Int8);
      hidden.not_null = true;
      hidden.state = SchemaState::Absent;
      column_li.push(hidden);
      pk_col_li.push(col_id);
      auto_id_col = Some(col_id);
      constraint_li.push(ConstraintMeta {
        name: LocalHipStr::from("PRIMARY"),
        pg_oid: 0,
        kind: ConstraintKind::PrimaryKey,
        conenforced: true,
        conperiod: false,
        col_li: vec![col_id],
        expr_raw: None,
      });
    }
    let meta = TableMeta {
      tenant_id,
      db_id: db.db_id,
      schema_id,
      table_id,
      name: LocalHipStr::from(name),
      pg_oid: 0,
      phys_table_id,
      scope_id: None,
      temporary: def.temporary,
      unlogged: false,
      replica_identity: ReplicaIdentity::Default,
      relallfrozen: 0,
      table_version: 1,
      identity_col: None,
      column_li,
      constraint_li,
      foreign_key_li: Vec::new(),
      index_li,
      tier_policy: TierPolicy::HOT_ONLY,
      rls: false,
      force_rls: false,
      owner,
    };
    let ext = TableExtList::new(vec![TableExt::MariaDb(MariaDbTableExt {
      engine: LocalHipStr::from(engine_name),
      row_format: 0,
      charset: LocalHipStr::from("utf8mb4"),
      collate: LocalHipStr::from("utf8mb4_general_ci"),
    })]);
    self
      .catalog
      .register_table_with_ext(&meta, 0, &ext, budget)
      .await
      .map_err(catalog_err)?;
    {
      let mut dir = self.dir.borrow_mut();
      dir.table_li.push(TableSnapshot::from_meta(meta.clone()));
      if let Some(col_id) = auto_id_col {
        dir.auto_li.push((table_id, col_id));
      }
    }
    Ok(meta)
  }

  /// Drops one table of `db`.
  ///
  /// # Errors
  ///
  /// Returns `1146` when the table is missing and `if_exists` is unset.
  pub async fn drop_table(
    &self,
    db: &DatabaseMeta,
    name: &str,
    if_exists: bool,
    budget: TimeoutBudget,
  ) -> SqlResult<()> {
    let Some(meta) = self.table(db, name) else {
      if if_exists {
        return Ok(());
      }
      return Err(SqlErr::new(
        1146,
        "42S02",
        format!("Table '{}.{name}' doesn't exist", db.name.as_str()),
      ));
    };
    let key = TableKey::new(meta.tenant_id, meta.db_id, meta.schema_id, meta.table_id);
    self
      .catalog
      .delete_table(key, 0, budget)
      .await
      .map_err(catalog_err)?;
    {
      let mut dir = self.dir.borrow_mut();
      dir
        .table_li
        .retain(|table| table.meta.table_id != meta.table_id);
      dir
        .auto_li
        .retain(|(table_id, _)| *table_id != meta.table_id);
    }
    Ok(())
  }

  /// Allocates one index identifier.
  fn next_index_id(&self) -> IndexId {
    let id = self.next_index.get();
    self.next_index.set(id.saturating_add(1));
    IndexId::new(id)
  }
}

/// Maps one catalog failure onto its native diagnostic.
fn catalog_err(err: CatalogError) -> SqlErr {
  SqlErr::internal(format!("catalog failure: {err}"))
}

/// Encodes the dialect type modifier of one column.
fn type_mod(typmod: &TypeMod) -> i32 {
  match typmod {
    TypeMod::None => -1,
    TypeMod::Length(len) => i32::try_from(*len).unwrap_or(-1),
    TypeMod::PrecisionScale { precision, scale } => {
      (i32::from(*precision) << 16) | i32::from(*scale)
    }
    TypeMod::MemberList(_) => -1,
  }
}

/// Converts one literal `DEFAULT` expression into its stored datum.
fn literal_datum(expr: &IrExpr) -> Option<OwnedDatum> {
  match expr {
    IrExpr::Null => Some(OwnedDatum::Null),
    IrExpr::Bool(value) => Some(OwnedDatum::Bool(*value)),
    IrExpr::Int(value) => Some(OwnedDatum::Int8(i64::try_from(*value).ok()?)),
    IrExpr::Uint(value) => Some(OwnedDatum::Uint8(u64::try_from(*value).ok()?)),
    IrExpr::Float(value) => Some(OwnedDatum::Float8(*value)),
    IrExpr::Text(value) => Some(OwnedDatum::Text(value.clone())),
    IrExpr::Bytea(value) => Some(OwnedDatum::Bytea(value.clone().into())),
    _ => None,
  }
}

/// Resolves the declared primary-key columns of one table definition.
fn primary_key_col_li(constraint_li: &[TableConstraint], by_name: &[(ColId, &str)]) -> Vec<ColId> {
  for constraint in constraint_li {
    let TableConstraint {
      kind: IrConstraintKind::PrimaryKey(column_li),
      ..
    } = constraint
    else {
      continue;
    };
    let mut out = Vec::with_capacity(column_li.len());
    for ident in column_li {
      if let Some((col_id, _)) = by_name
        .iter()
        .find(|(_, name)| name.eq_ignore_ascii_case(ident.as_str()))
      {
        out.push(*col_id);
      }
    }
    if !out.is_empty() {
      return out;
    }
  }
  Vec::new()
}

/// Builds the primary-key constraint row of one table definition.
fn primary_constraint(
  constraint_li: &[TableConstraint],
  by_name: &[(ColId, &str)],
) -> Vec<ConstraintMeta> {
  let col_li = primary_key_col_li(constraint_li, by_name);
  if col_li.is_empty() {
    return Vec::new();
  }
  vec![ConstraintMeta {
    name: LocalHipStr::from("PRIMARY"),
    pg_oid: 0,
    kind: ConstraintKind::PrimaryKey,
    conenforced: true,
    conperiod: false,
    col_li,
    expr_raw: None,
  }]
}

/// Builds one unique index per `UNIQUE` constraint.
fn unique_index_li(
  constraint_li: &[TableConstraint],
  by_name: &[(ColId, &str)],
  engine: &MariaDbEngine,
) -> Vec<IndexMeta> {
  let mut out = Vec::new();
  for (pos, constraint) in constraint_li.iter().enumerate() {
    let TableConstraint {
      name,
      kind: IrConstraintKind::Unique(column_li),
    } = constraint
    else {
      continue;
    };
    let mut key_col_li = Vec::with_capacity(column_li.len());
    for ident in column_li {
      if let Some((col_id, _)) = by_name
        .iter()
        .find(|(_, item)| item.eq_ignore_ascii_case(ident.as_str()))
      {
        key_col_li.push(*col_id);
      }
    }
    if key_col_li.is_empty() {
      continue;
    }
    let index_name = match name {
      Some(ident) => ident.as_str().to_owned(),
      None => format!("uniq_{pos}"),
    };
    let mut index = IndexMeta::new(engine.next_index_id(), &index_name, 0, key_col_li);
    index.unique = true;
    out.push(index);
  }
  out
}

/// Resolves one object name to its unqualified relation name.
pub(crate) fn object_name_tail(name: &ObjectName) -> &str {
  name.part_li.last().map_or("", |ident| ident.as_str())
}
