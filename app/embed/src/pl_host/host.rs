//! PL/pgSQL host construction and transition-table management.

use super::*;

impl PlSessionHost {
  /// Empty standalone host for `DO` blocks or functions without table state.
  pub fn empty() -> Self {
    let role_id = RoleId::new(1);
    let tenant_id = TenantId::new(1);
    let db_id = DatabaseId::new(1);
    let mut catalog = EmbedCatalog::default();
    catalog.schema_li.push(anydb_plan::SchemaMeta {
      schema_id: DEFAULT_SCHEMA_ID,
      db_id,
      name: LocalHipStr::from("public"),
      owner_role_id: role_id,
    });
    Self {
      catalog,
      bind_ctx: BindContext::<PgDialect>::new(tenant_id, db_id, "anydb", "anydb"),
      role_ctx: RoleContext {
        role_id,
        is_superuser: true,
        bypass_rls: true,
        scope: RoleScope::ClusterSuperuser,
      },
      table_map: HashMap::new(),
      dirty_set: BTreeSet::new(),
      undo_li: Vec::new(),
      savepoint_li: Vec::new(),
      plan_li: Vec::new(),
      plan_cache: HashMap::new(),
      sys_host: None,
      stmt_now_micro: None,
      table_acl: PlTableAcl::default(),
      transition_table_id_set: HashSet::default(),
      pending_ddl_li: Vec::new(),
      notice_li: Vec::new(),
      txn_commit: false,
      txn_rollback: false,
      sql_call_depth: 0,
      cte_stack: Vec::new(),
    }
  }

  /// Attaches the session system-function host.
  #[must_use]
  pub fn with_sys_host(mut self, sys_host: Option<Rc<PgHost>>) -> Self {
    self.sys_host = sys_host;
    self
  }

  /// Attaches the precomputed table ACL snapshot for this session identity.
  #[must_use]
  pub fn with_table_acl(mut self, table_acl: PlTableAcl) -> Self {
    self.table_acl = table_acl;
    self
  }

  /// Borrows the attached system-function host mutably while uniquely owned.
  pub(crate) fn sys_host_mut(&mut self) -> Option<&mut Rc<PgHost>> {
    self.sys_host.as_mut()
  }

  /// Session-bound host backed by `catalog` and preloaded mutable tables.
  pub fn new(
    catalog: EmbedCatalog,
    bind_ctx: BindContext<PgDialect>,
    role_ctx: RoleContext,
    table_map: HashMap<String, PlMemTable>,
  ) -> Self {
    Self {
      catalog,
      bind_ctx,
      role_ctx,
      table_map,
      dirty_set: BTreeSet::new(),
      undo_li: Vec::new(),
      savepoint_li: Vec::new(),
      plan_li: Vec::new(),
      plan_cache: HashMap::new(),
      sys_host: None,
      stmt_now_micro: None,
      table_acl: PlTableAcl::default(),
      transition_table_id_set: HashSet::default(),
      pending_ddl_li: Vec::new(),
      notice_li: Vec::new(),
      txn_commit: false,
      txn_rollback: false,
      sql_call_depth: 0,
      cte_stack: Vec::new(),
    }
  }

  /// Returns modified table names alongside their surviving rows.
  pub fn take_dirty(&mut self) -> Vec<PlMemTable> {
    let mut out = Vec::with_capacity(self.dirty_set.len());
    for name in take(&mut self.dirty_set) {
      if let Some(table) = self.table_map.get(&name) {
        out.push(table.clone());
      }
    }
    out
  }

  /// Mounts an ephemeral read-only transition table under `alias` (`OLD TABLE`/`NEW TABLE`).
  pub fn mount_transition_table(
    &mut self,
    alias: &str,
    base_meta: &TableMeta,
    row_li: Vec<DataRow>,
  ) {
    let lower = alias.to_ascii_lowercase();
    let mut meta = base_meta.clone();
    meta.name = LocalHipStr::from(lower.as_str());
    meta.table_id = TableId::new(u64::MAX - self.catalog.table_li.len() as u64);
    meta.rls = false;
    meta.force_rls = false;
    self
      .catalog
      .table_li
      .retain(|snap| !snap.meta.name.as_str().eq_ignore_ascii_case(&lower));
    self.catalog.table_li.push(TableSnapshot {
      meta: meta.clone(),
      policy_li: Vec::new(),
      fk_li: Vec::new(),
      auto_id_col_li: Vec::new(),
    });
    self.transition_table_id_set.insert(meta.table_id);
    self.table_map.insert(lower, PlMemTable { meta, row_li });
    self.plan_cache.clear();
  }

  /// Removes a previously mounted transition table alias.
  pub fn unmount_transition_table(&mut self, alias: &str) {
    let lower = alias.to_ascii_lowercase();
    if let Some(removed) = self.table_map.remove(&lower) {
      self.transition_table_id_set.remove(&removed.meta.table_id);
    }
    self
      .catalog
      .table_li
      .retain(|snap| !snap.meta.name.as_str().eq_ignore_ascii_case(&lower));
    self.dirty_set.remove(&lower);
    self.plan_cache.clear();
  }

  /// Evaluates a trigger `WHEN (...)` expression against optional `OLD`/`NEW` row images.
  pub fn eval_row_expr(
    &mut self,
    meta: &TableMeta,
    expr_sql: &str,
    old: Option<&RowImage>,
    new: Option<&RowImage>,
  ) -> PlResult<OwnedDatum> {
    let mut cte_li = Vec::new();
    let mut from_li = Vec::new();
    if let Some(img) = new {
      cte_li.push(format!("new AS ({})", select_row_sql(meta, img)));
      // `CHECK (table.column)` is valid PostgreSQL, so expose the new row under
      // the checked table's own name. Trigger expressions keep the `new` alias
      // they were written against.
      if old.is_none()
        && word_in_text(expr_sql, meta.name.as_str())
        && !word_in_text(expr_sql, "new")
      {
        from_li.push(format!("new AS \"{}\"", meta.name.as_str()));
      } else {
        from_li.push(String::from("new"));
      }
    }
    if let Some(img) = old {
      cte_li.push(format!("old AS ({})", select_row_sql(meta, img)));
      from_li.push(String::from("old"));
    }
    let query = if cte_li.is_empty() {
      format!("SELECT ({expr_sql})")
    } else {
      format!(
        "WITH {} SELECT ({expr_sql}) FROM {}",
        cte_li.join(", "),
        from_li.join(" CROSS JOIN ")
      )
    };
    let outcome = self.execute_sql(&query, &[])?;
    Ok(
      outcome
        .row_li
        .first()
        .and_then(|row| row.first())
        .cloned()
        .unwrap_or(OwnedDatum::Null),
    )
  }

  pub(crate) fn table_name_for(&self, table_id: TableId) -> PlResult<String> {
    self
      .catalog
      .table_by_id(table_id)
      .map(|snap| snap.meta.name.as_str().to_ascii_lowercase())
      .ok_or_else(|| PlError::raise("42P01", "relation does not exist in PL/pgSQL host"))
  }
}
