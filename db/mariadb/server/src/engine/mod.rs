//! Per-server MariaDB storage engine: shared catalog, two-level namespace and
//! `AUTO_INCREMENT` sequencing over the shared TiKV-backed storage layer.
//!
//! MariaDB maps `Database` and `Schema` onto the same object, so every database
//! owns exactly one schema whose name is the database name. Tables are stored
//! in `engine/catalog` and rows in `engine/store`; this module only owns the
//! name table and identifier allocation of one listener.

use core::{
  cell::{Ref, RefCell, RefMut},
  num::NonZeroU32,
  result::Result as CoreResult,
};
use std::rc::Rc;

use anydb_autoid::{AutoIdCfg, AutoIdErr, BoundedAutoIdCache, SysIdAllocator, TiKvAutoIdStore};
use anydb_base::{
  ColId, DatabaseId, EngineKind, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TenantId,
  TierPolicy, TimeoutBudget, TimeoutCeiling, now_ms,
};
use anydb_catalog::{
  Catalog, ColumnMeta, ConstraintKind, ConstraintMeta, DatabaseMeta, EnumTypeMeta,
  Error as CatalogError, IndexMeta, MariaDbTableExt, MetaObject, ReplicaIdentity, SchemaState,
  TableExt, TableExtList, TableKey, TableMeta, TenantPolicy,
};
use anydb_exec::AutoIdCache;
use anydb_kv::{KvClient, TiKvClient};
use anydb_plan::{
  BindContext, CatalogView, IrBinder, RoleContext, SchemaMeta, SequenceMeta, TableSnapshot,
  ViewColumn, ViewMeta,
};
use anydb_plugin_spi::{PluginFuncDef, PluginOpDef, PluginTypeDef};
use anydb_sql_dialect::MariaDbDialect;
use anydb_sql_ir::{
  ConstraintKind as IrConstraintKind, DdlAction, IrExpr, IrStmt, ObjectName, TableConstraint,
  TableDef, TypeMod,
};
use anydb_store::{SqlTxn, SqlTxnCfg};
use anydb_tenant::{EnabledEngineSet, TenantMeta, TiKvTenantStore};
use hipstr::LocalHipStr;

use crate::{
  acl::AclStore,
  error::Error,
  exec::{
    parse_statement,
    program::{Program, ProgramKind},
  },
  sysview::MariaDbSysCatalog,
};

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
pub struct MariaDbEngine<B: KvClient = TiKvClient> {
  acl: RefCell<AclStore>,
  catalog: Catalog<B>,
  /// Tenant control plane of `<prefix>_sys`, never the data keyspace.
  tenant_store: TiKvTenantStore<B>,
  auto_id: Rc<AutoIdCache<B>>,
  /// Cluster-global identifier allocator over `SYS_AUTOID`.
  sys_id: Rc<SysIdAllocator<TiKvAutoIdStore<B>>>,
  dir: RefCell<Directory>,
  process: RefCell<ProcessRegistry>,
  status: ServerStatus,
}

impl<B: KvClient> MariaDbEngine<B> {
  /// Builds the engine over one injected catalog backend and auto-id client.
  ///
  /// Returns `None` only when the catalog or the auto-id cache rejects its
  /// configuration.
  pub fn try_from_backend(
    backend: B,
    auto_client: B,
    tenant_store: TiKvTenantStore<B>,
  ) -> Option<Self>
  where
    B: Clone,
  {
    let catalog = Catalog::new(backend).ok()?;
    let auto_store = TiKvAutoIdStore::new(auto_client.clone());
    let auto_id = Rc::new(AutoIdCache::new(
      BoundedAutoIdCache::new(auto_store, AutoIdCfg::default()).ok()?,
    ));
    let sys_id =
      Rc::new(SysIdAllocator::new(TiKvAutoIdStore::new(auto_client), AutoIdCfg::default()).ok()?);
    Some(Self {
      acl: RefCell::new(AclStore::new()),
      catalog,
      tenant_store,
      auto_id,
      sys_id,
      dir: RefCell::new(Directory::default()),
      process: RefCell::new(ProcessRegistry::default()),
      status: ServerStatus::new(),
    })
  }

  /// Server-wide runtime counters exposed via `SHOW STATUS`.
  #[inline]
  #[must_use]
  pub fn status(&self) -> &ServerStatus {
    &self.status
  }

  /// Table open and immediate lock counters of the resident directory.
  pub(crate) fn dir_open_stat(&self) -> (u64, u64) {
    let dir = self.dir.borrow();
    (dir.opened_table_cnt(), dir.lock_immediate_cnt())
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

  /// Shared storage backend of this listener.
  #[inline]
  pub fn backend(&self) -> &B {
    self.catalog.backend()
  }

  /// Starts one storage transaction for an administrative engine operation.
  ///
  /// The caller owns the deadline policy: a session statement attaches its
  /// resolved budget with [`SqlTxn::set_budget`], while a replication or admin
  /// loop bounds the work itself. The engine-level default therefore carries no
  /// deadline instead of silently capping a long apply at the statement default.
  ///
  /// # Errors
  ///
  /// Returns the storage failure of the backend.
  pub async fn begin(&self) -> Result<SqlTxn<B>, Error> {
    SqlTxn::begin(
      self.catalog.backend().clone(),
      SqlTxnCfg::new().with_budget(TimeoutBudget::empty()),
    )
    .await
    .map_err(|_| Error::Protocol("storage transaction failed"))
  }

  /// Shared auto-increment cache of this listener.
  pub fn auto_id(&self) -> Rc<AutoIdCache<B>> {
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

  /// Loads the database list of one tenant from the catalog on first touch.
  ///
  /// The load is a single point range scan over the tenant's database rows, so
  /// a cold core observes the databases a peer already created.
  ///
  /// # Errors
  ///
  /// Returns the catalog failure of the database scan.
  pub async fn ensure_tenant(&self, tenant_id: TenantId, budget: TimeoutBudget) -> SqlResult<()> {
    let tenant = self
      .tenant_store
      .get_tenant(tenant_id, budget)
      .await
      .map_err(|err| SqlErr::internal(format!("tenant failure: {err}")))?;
    if tenant.is_none() {
      // A tenant without a control-plane row is registered in `<prefix>_sys`
      // so the data keyspace never carries a fabricated tenant row.
      let tenant = TenantMeta {
        tenant_id,
        name: LocalHipStr::from(tenant_id.get().to_string()),
        enabled_engine_set: EnabledEngineSet::ALL,
        ..TenantMeta::default()
      };
      self
        .tenant_store
        .upsert_tenant(&tenant, budget)
        .await
        .map_err(|err| SqlErr::internal(format!("tenant failure: {err}")))?;
    }
    let db_li = self
      .catalog
      .list_database_li(tenant_id, budget)
      .await
      .map_err(catalog_err)?;
    let live_li: Vec<DatabaseId> = db_li.iter().map(|meta| meta.db_id).collect();
    let mut dir = self.dir.borrow_mut();
    dir.touch_tenant(tenant_id);
    let dropped_li: Vec<DatabaseId> = dir
      .db_li
      .iter()
      .filter(|(tenant, meta)| *tenant == tenant_id && !live_li.contains(&meta.db_id))
      .map(|(_, meta)| meta.db_id)
      .collect();
    for db_id in dropped_li {
      dir.remove_db(db_id);
    }
    dir
      .db_li_mut()
      .retain(|(tenant, meta)| *tenant != tenant_id || live_li.contains(&meta.db_id));
    for meta in db_li {
      dir.ingest_database(tenant_id, meta);
    }
    Ok(())
  }

  /// Loads the table list of one database from the catalog on first touch.
  ///
  /// A cold core therefore observes the tables a peer already created, and a
  /// hot core serves every name lookup from the resident snapshot.
  ///
  /// # Errors
  ///
  /// Returns the catalog failure of the table scan.
  pub async fn ensure_namespace(
    &self,
    tenant_id: TenantId,
    db: &DatabaseMeta,
    budget: TimeoutBudget,
  ) -> SqlResult<()> {
    let pair_li = self
      .catalog
      .list_table_with_ext_li(tenant_id, db.db_id, budget)
      .await
      .map_err(catalog_err)?;
    let live_li: Vec<TableId> = pair_li.iter().map(|(meta, _)| meta.table_id).collect();
    {
      let mut dir = self.dir.borrow_mut();
      let dropped_li: Vec<TableId> = dir
        .table_li
        .iter()
        .filter(|table| table.meta.db_id == db.db_id && !live_li.contains(&table.meta.table_id))
        .map(|table| table.meta.table_id)
        .collect();
      dir
        .table_li_mut()
        .retain(|table| table.meta.db_id != db.db_id || live_li.contains(&table.meta.table_id));
      dir
        .auto_li_mut()
        .retain(|(table_id, _)| !dropped_li.contains(table_id));
      dir.ingest_database(tenant_id, db.clone());
      for (meta, _ext) in pair_li {
        dir.ingest_table(meta);
      }
    }
    self.load_view_li(tenant_id, db, budget).await
  }

  /// Loads and binds every view of one database into the name table.
  ///
  /// A view whose definition this build cannot bind is left out so an
  /// unrelated query in the same database still succeeds. The view then
  /// behaves like a missing relation until the definition is supported.
  async fn load_view_li(
    &self,
    tenant_id: TenantId,
    db: &DatabaseMeta,
    budget: TimeoutBudget,
  ) -> SqlResult<()> {
    let schema_id = SchemaId::new(db.db_id.get());
    let meta_li = self
      .catalog
      .list_view_li(tenant_id, db.db_id, schema_id, budget)
      .await
      .map_err(catalog_err)?;
    let snapshot = self.dir.borrow().clone();
    let catalog_view = TenantCatalog::new(&snapshot, tenant_id);
    let mut loaded_li = Vec::new();
    for meta in meta_li {
      let Ok(Some(program)) = Program::decode(&meta.payload) else {
        continue;
      };
      if program.kind != ProgramKind::View {
        continue;
      }
      let Ok(stmt_li) = parse_statement(&program.raw) else {
        continue;
      };
      let Some(IrStmt::Ddl(ddl)) = stmt_li.into_iter().next() else {
        continue;
      };
      let DdlAction::CreateView { def, .. } = ddl.action else {
        continue;
      };
      let bind_ctx = BindContext::<MariaDbDialect>::new(tenant_id, db.db_id, db.name.as_str(), "");
      let Ok(plan) = IrBinder::<_, MariaDbDialect, MariaDbSysCatalog>::new(
        &catalog_view,
        bind_ctx,
        RoleContext::superuser(RoleId::default()),
      )
      .bind(&IrStmt::Select(def.query.clone())) else {
        continue;
      };
      let Some(view_id) = u32::try_from(meta.object_id).ok() else {
        continue;
      };
      let col_li = plan
        .output_li()
        .iter()
        .enumerate()
        .map(|(index, col)| {
          let name = def
            .column_li
            .get(index)
            .map(|name| name.as_str().to_owned())
            .or_else(|| {
              plan
                .name_li
                .get(col.name_id as usize)
                .map(|name| name.as_str().to_owned())
            })
            .unwrap_or_else(|| format!("?column{}?", index + 1));
          ViewColumn {
            name: LocalHipStr::from(name),
            sql_type: col.sql_type,
            nullable: col.nullable,
          }
        })
        .collect();
      loaded_li.push((
        ViewMeta {
          view_id,
          schema_id,
          name: meta.name.clone(),
          col_li,
        },
        program.raw,
      ));
    }
    let mut dir = self.dir.borrow_mut();
    dir
      .view_li_mut()
      .retain(|(view, _)| view.schema_id != schema_id);
    dir.view_li_mut().extend(loaded_li);
    Ok(())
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
    self.ensure_tenant(tenant_id, budget).await?;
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
    self.ensure_tenant(tenant_id, budget).await?;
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
    let db_id = self
      .sys_id
      .next_database_id(now_ms(), budget)
      .await
      .map_err(auto_err)?;
    let owner_role_id = self
      .sys_id
      .next_role_id(tenant_id, EngineKind::MariaDb, now_ms(), budget)
      .await
      .map_err(auto_err)?;
    let schema_id = SchemaId::new(db_id.get());
    let meta = DatabaseMeta {
      pg_oid: 0,
      db_id,
      owner_role_id,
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
    let tenant = self
      .tenant_store
      .get_tenant(tenant_id, budget)
      .await
      .map_err(|err| SqlErr::internal(format!("tenant failure: {err}")))?;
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
      owner_role_id,
    };
    let mut dir = self.dir.borrow_mut();
    dir.db_li_mut().push((tenant_id, meta));
    dir.schema_li_mut().push(schema_meta);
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
    self.ensure_tenant(tenant_id, budget).await?;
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
    dir.db_li_mut().retain(|(_, item)| item.db_id != meta.db_id);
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
    self.ensure_namespace(tenant_id, db, budget).await?;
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
    let now = now_ms();
    let table_id = self
      .sys_id
      .next_table_id(now, budget)
      .await
      .map_err(auto_err)?;
    let phys_table_id = self
      .sys_id
      .next_phys_table_id(now, budget)
      .await
      .map_err(auto_err)?;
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
    // One OID per declared constraint covers every unique index and the
    // primary key; the implicit primary key of a table without one takes the
    // next slot.
    let mut oid_li = Vec::with_capacity(def.constraint_li.len().saturating_add(2));
    for _ in 0..def.constraint_li.len().saturating_add(2) {
      oid_li.push(self.alloc_oid(tenant_id, db.db_id, budget).await?);
    }
    let mut oid_iter = oid_li.into_iter();
    let mut pk_col_li = primary_key_col_li(&def.constraint_li, &by_name);
    let index_li = unique_index_li(&def.constraint_li, &by_name, &mut oid_iter)?;
    let mut constraint_li = primary_constraint(&def.constraint_li, &by_name, &mut oid_iter)?;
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
      let pg_oid = oid_iter
        .next()
        .ok_or_else(|| SqlErr::internal("implicit primary key has no identifier"))?;
      constraint_li.push(ConstraintMeta {
        name: LocalHipStr::from("PRIMARY"),
        pg_oid,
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
      identity_col: auto_id_col,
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
      dir
        .table_li_mut()
        .push(TableSnapshot::from_meta(meta.clone()));
      if let Some(col_id) = auto_id_col {
        dir.auto_li_mut().push((table_id, col_id));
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
    tenant_id: TenantId,
    db: &DatabaseMeta,
    name: &str,
    if_exists: bool,
    budget: TimeoutBudget,
  ) -> SqlResult<()> {
    self.ensure_namespace(tenant_id, db, budget).await?;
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
        .table_li_mut()
        .retain(|table| table.meta.table_id != meta.table_id);
      dir
        .auto_li_mut()
        .retain(|(table_id, _)| *table_id != meta.table_id);
    }
    Ok(())
  }

  /// Allocates one cluster-global user OID inside `(tenant_id, db_id)`.
  async fn alloc_oid(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> SqlResult<NonZeroU32> {
    let oid = self
      .sys_id
      .next_oid(tenant_id, db_id, now_ms(), budget)
      .await
      .map_err(auto_err)?;
    NonZeroU32::new(oid).ok_or_else(|| SqlErr::internal("allocated OID is zero"))
  }
}

/// Maps one distributed identifier failure onto its native diagnostic.
fn auto_err(err: AutoIdErr) -> SqlErr {
  SqlErr::internal(format!("identifier allocation failed: {err}"))
}

mod dir;
mod process;
mod status;
mod util;

pub use dir::{Directory, RESIDENT_TENANT_CAP, TenantCatalog};
pub(crate) use process::{COMMAND_QUERY, COMMAND_SLEEP, ProcessRegistry, ProcessRow};
pub use status::ServerStatus;
pub(crate) use util::object_name_tail;
use util::*;
