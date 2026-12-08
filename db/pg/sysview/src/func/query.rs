use anydb_base::DatabaseId;

use super::{misc::role_is_member, *};

impl<'a, S: MetaSource> SysFuncEval<'a, S> {
  /// Commits transaction-local GUC overrides into the session overlay.
  pub fn commit_local(&self) {
    self.ctx.guc.borrow_mut().commit_local();
  }

  /// Rolls back transaction-local GUC overrides.
  pub fn rollback_local(&self) {
    self.ctx.guc.borrow_mut().rollback_local();
  }

  pub(super) fn tenant(&self) -> TenantId {
    self.ctx.session.tenant_id
  }

  pub(super) fn db(&self) -> DatabaseId {
    self.ctx.session.db_id
  }

  pub(super) fn view_definition(&self, oid: u32) -> Option<String> {
    self.source.view_definition(self.tenant(), self.db(), oid)
  }

  pub(super) fn relation_exists(&self, oid: u32) -> bool {
    if relation_by_oid(oid).is_some() {
      return true;
    }
    let tenant = self.tenant();
    let db = self.db();
    if self.source.table_by_oid(tenant, db, oid).is_some()
      || self.source.view_by_oid(tenant, db, oid).is_some()
    {
      return true;
    }
    let mut index = 0;
    while let Some(sequence) = self.source.sequence_at(tenant, db, index) {
      if sequence.pg_oid == oid {
        return true;
      }
      index += 1;
    }
    false
  }

  pub(super) fn format_type(&self, oid: u32, typmod: i32) -> String {
    if oid == 0 {
      return String::from("-");
    }
    if let Some(item) = self.source.enum_by_oid(self.tenant(), self.db(), oid) {
      return item.name.to_string();
    }
    match OidMap::from_oid(Oid(oid)) {
      Some(sql_type) => format_type(sql_type, typmod),
      None => String::from("???"),
    }
  }

  /// Finds an index by its PostgreSQL OID across every visible scope.
  pub(super) fn find_in_scope<T>(
    &self,
    mut find: impl FnMut(TenantId, anydb_base::DatabaseId) -> Option<T>,
  ) -> Option<T> {
    for (tenant, db) in self.ctx.scope_li(self.source) {
      if let Some(value) = find(tenant, db) {
        return Some(value);
      }
    }
    None
  }

  pub(super) fn find_index(&self, oid: u32) -> Option<(String, TableMeta, IndexMeta)> {
    let oid_map = snapshot_oid_map(self.source, self.ctx);
    for (tenant, db) in self.ctx.scope_li(self.source) {
      let mut index = 0;
      while let Some(table) = self.source.table_at(tenant, db, index) {
        let found = effective_index_li(&table, &oid_map)
          .into_iter()
          .find(|(item, _)| item.pg_oid == oid)
          .map(|(item, _)| item);
        if let Some(found) = found {
          let schema = self
            .source
            .schema_by_id(tenant, db, table.meta.schema_id)
            .map_or_else(|| String::from("public"), |schema| schema.name.to_string());
          return Some((schema, table.meta, found));
        }
        index += 1;
      }
    }
    None
  }

  /// Finds a constraint by its derived PostgreSQL OID.
  pub(super) fn find_constraint(&self, oid: u32) -> Option<(String, TableMeta, ConstraintMeta)> {
    let oid_map = snapshot_oid_map(self.source, self.ctx);
    for (tenant, db) in self.ctx.scope_li(self.source) {
      let mut index = 0;
      while let Some(table) = self.source.table_at(tenant, db, index) {
        let found = table
          .meta
          .constraint_li
          .iter()
          .enumerate()
          .find(|(slot, _)| {
            oid_map.constraint(tenant, db, table.meta.pg_oid, *slot as u32) == Some(oid)
          })
          .map(|(_, constraint)| constraint.clone());
        if let Some(found) = found {
          let schema = self
            .source
            .schema_by_id(tenant, db, table.meta.schema_id)
            .map_or_else(|| String::from("public"), |schema| schema.name.to_string());
          return Some((schema, table.meta, found));
        }
        index += 1;
      }
    }
    None
  }

  /// Builds a function descriptor from `pg_proc` dictionary or user routines.
  pub(super) fn function_meta(&self, oid: u32) -> Result<FunctionMeta> {
    if let Some(row) = dict::proc_by_oid(oid) {
      let arg_li = row
        .arg_li
        .iter()
        .map(|arg_oid| FunctionArgMeta {
          mode: ArgMode::In,
          name: None,
          sql_type: OidMap::from_oid(Oid(*arg_oid)).unwrap_or(SqlType::Unknown),
          typmod: -1,
          default_expr: None,
        })
        .collect();
      return Ok(FunctionMeta {
        schema: String::from("pg_catalog"),
        name: String::from(row.name),
        arg_li,
        return_type: OidMap::from_oid(Oid(row.rettype)).unwrap_or(SqlType::Unknown),
        language: if row.lang == 13 {
          String::from("c")
        } else {
          String::from("internal")
        },
        body: String::from(row.src),
        expression_body: false,
      });
    }
    let routine = self
      .ctx
      .scope_li(self.source)
      .into_iter()
      .find_map(|(tenant, db)| {
        self
          .source
          .routine_li(tenant, db)
          .into_iter()
          .find(|routine| routine.oid == oid)
      })
      .ok_or_else(|| Error::NotFound(format!("function {oid}")))?;
    let schema = self.routine_schema_name(routine.namespace_oid);
    let language = dict::LANGUAGE_LI
      .iter()
      .find(|lang| lang.oid == routine.lang)
      .map_or_else(|| String::from("sql"), |lang| String::from(lang.name));
    let arg_li = routine
      .arg_ty_li
      .iter()
      .enumerate()
      .map(|(idx, arg_oid)| FunctionArgMeta {
        mode: ArgMode::In,
        name: routine
          .arg_name_li
          .get(idx)
          .filter(|n| !n.is_empty())
          .cloned(),
        sql_type: oid_to_sql_type(*arg_oid),
        typmod: -1,
        default_expr: None,
      })
      .collect();
    Ok(FunctionMeta {
      schema,
      name: routine.name,
      arg_li,
      return_type: oid_to_sql_type(routine.rettype),
      language,
      body: routine.src,
      expression_body: false,
    })
  }

  pub(super) fn routine_schema_name(&self, namespace_oid: u32) -> String {
    if namespace_oid == 11 {
      return String::from(PG_CATALOG);
    }
    if namespace_oid == 0 || namespace_oid == 2_200 {
      return String::from("public");
    }
    for (tenant, db) in self.ctx.scope_li(self.source) {
      let mut index = 0;
      while let Some(schema) = self.source.schema_at(tenant, db, index) {
        if schema_pg_oid(schema.schema_id) == namespace_oid {
          return schema.name.to_string();
        }
        index += 1;
      }
    }
    String::from("public")
  }

  /// Resolves a table by OID and returns its storage size.
  pub(super) fn relation_byte(&self, oid: u32, total: bool) -> u64 {
    let tenant = self.tenant();
    let db = self.db();
    let Some(table) = self.source.table_by_oid(tenant, db, oid) else {
      return 0;
    };
    let heap_byte = self
      .ctx
      .usage
      .table_li
      .iter()
      .filter(|row| {
        row.tenant_id == tenant && row.db_id == db && row.table_id == table.meta.table_id
      })
      .map(|row| row.storage_byte)
      .fold(0_u64, u64::saturating_add);
    if !total {
      return heap_byte;
    }
    heap_byte.saturating_add(
      self
        .ctx
        .usage
        .table_li
        .iter()
        .filter(|row| {
          row.tenant_id == tenant && row.db_id == db && row.table_id == table.meta.table_id
        })
        .map(|row| row.index_byte)
        .fold(0_u64, u64::saturating_add),
    )
  }

  /// Builds the `current_schemas` array of existing schema names.
  pub(super) fn current_schema_array(&self, include_implicit: bool) -> Result<SqlArray> {
    let mut item_li: Vec<OwnedDatum> = Vec::new();
    let mut push = |name: &str| {
      if item_li
        .iter()
        .any(|item| datum::as_text(item) == Some(name))
      {
        return;
      }
      item_li.push(OwnedDatum::Text(name.into()));
    };
    if include_implicit {
      push(PG_CATALOG);
    }
    for schema in self.explicit_search_path() {
      if self.schema_id(&schema).is_some() {
        push(&schema);
      }
    }
    SqlArray::from_owned_slice(SqlType::Name, &item_li).map_err(|_| Error::InvalidArgument {
      function: String::from("current_schemas"),
      reason: "cannot encode schema array",
    })
  }

  /// Resolves a sequence by its possibly qualified name.
  pub(super) fn sequence_by_name(&self, text: &str) -> Option<(SchemaId, String)> {
    let (schema_name, seq_name) = split_qualified(text)?;
    let tenant = self.tenant();
    let db = self.db();
    let schema_li: Vec<SchemaId> = match schema_name {
      Some(schema) => vec![self.schema_id(&schema)?],
      None => self
        .search_path()
        .into_iter()
        .filter_map(|schema| self.schema_id(&schema))
        .collect(),
    };
    for schema_id in schema_li {
      let mut index = 0;
      while let Some(meta) = self.source.sequence_at(tenant, db, index) {
        index += 1;
        if meta.schema_id == schema_id && meta.name.as_str() == seq_name {
          return Some((schema_id, seq_name));
        }
      }
    }
    None
  }

  /// Resolves a sequence by its PostgreSQL OID.
  pub(super) fn sequence_by_oid(&self, oid: u32) -> Option<(SchemaId, String)> {
    let tenant = self.tenant();
    let db = self.db();
    let mut index = 0;
    while let Some(meta) = self.source.sequence_at(tenant, db, index) {
      index += 1;
      if meta.pg_oid == oid {
        return Some((meta.schema_id, meta.name.as_str().to_owned()));
      }
    }
    None
  }

  /// Resolves a possibly qualified relation name (table, view, index, sequence) to its OID.
  pub fn regclass_oid(&self, text: &str) -> Option<u32> {
    if let Ok(oid) = text.trim().parse::<u32>() {
      return self.relation_exists(oid).then_some(oid);
    }
    let (schema_name, rel_name) = split_qualified(text)?;
    if let Some(schema) = schema_name {
      if let Some(spec) = relation_in(&schema, &rel_name) {
        return Some(spec.oid);
      }
      let schema_id = self.schema_id(&schema)?;
      return self.relation_oid_in_schema(schema_id, &rel_name);
    }
    for schema in self.search_path() {
      if let Some(spec) = relation_in(&schema, &rel_name) {
        return Some(spec.oid);
      }
      if let Some(schema_id) = self.schema_id(&schema)
        && let Some(oid) = self.relation_oid_in_schema(schema_id, &rel_name)
      {
        return Some(oid);
      }
    }
    None
  }

  pub(super) fn relation_oid_in_schema(&self, schema_id: SchemaId, rel_name: &str) -> Option<u32> {
    let tenant = self.tenant();
    let db = self.db();
    if let Some(table) = self.source.table_by_name(tenant, db, schema_id, rel_name) {
      return Some(table.meta.pg_oid);
    }
    let mut view_idx = 0;
    while let Some(view) = self.source.view_at(tenant, db, view_idx) {
      if view.schema_id == schema_id && view.name.as_str() == rel_name {
        return Some(view.view_id);
      }
      view_idx += 1;
    }
    let oid_map = snapshot_oid_map(self.source, self.ctx);
    let mut seq_idx = 0;
    while let Some(sequence) = self.source.sequence_at(tenant, db, seq_idx) {
      if sequence.schema_id == schema_id && sequence.name.as_str() == rel_name {
        return if sequence.pg_oid > 0 {
          Some(sequence.pg_oid)
        } else {
          oid_map.sequence(tenant, db, schema_id, seq_idx as u32)
        };
      }
      seq_idx += 1;
    }
    let mut table_idx = 0;
    while let Some(table) = self.source.table_at(tenant, db, table_idx) {
      if table.meta.schema_id == schema_id
        && let Some((idx, _)) = effective_index_li(&table, &oid_map)
          .into_iter()
          .find(|(idx, _)| idx.name.as_str() == rel_name)
      {
        return Some(idx.pg_oid);
      }
      table_idx += 1;
    }
    None
  }

  /// Resolves the first existing schema along `search_path`.
  pub(super) fn resolve_current_schema(&self) -> Option<String> {
    for candidate in self.explicit_search_path() {
      if candidate.is_empty() {
        continue;
      }
      if self.schema_id(&candidate).is_some() {
        return Some(candidate);
      }
    }
    None
  }

  /// Explicit `search_path` entries without the implicit `pg_catalog`.
  pub(super) fn explicit_search_path(&self) -> Vec<String> {
    let raw = self
      .ctx
      .guc
      .borrow()
      .get("search_path")
      .map_or_else(|| String::from("public"), str::to_owned);
    raw
      .split(',')
      .map(|part| self.expand_schema(part.trim().trim_matches('"')))
      .collect()
  }

  pub(super) fn expand_schema(&self, schema: &str) -> String {
    if schema == "$user" {
      self.ctx.session.user_name.clone()
    } else {
      String::from(schema)
    }
  }

  /// Resolves an explicit schema name in the session database.
  pub(super) fn schema_id(&self, name: &str) -> Option<SchemaId> {
    if name.eq_ignore_ascii_case(PG_CATALOG) {
      return Some(SchemaId::new(0));
    }
    if name.eq_ignore_ascii_case(INFORMATION_SCHEMA) {
      return Some(SchemaId::new(u64::MAX));
    }
    let tenant = self.tenant();
    let db = self.db();
    let mut index = 0;
    while let Some(schema) = self.source.schema_at(tenant, db, index) {
      if schema.name.as_str().eq_ignore_ascii_case(name) {
        return Some(schema.schema_id);
      }
      index += 1;
    }
    None
  }

  /// Schemas of the implicit and explicit `search_path`, in lookup order.
  pub(super) fn search_path(&self) -> Vec<String> {
    let mut path = vec![String::from(PG_CATALOG)];
    let raw = self.ctx.guc.borrow().get("search_path").map(str::to_owned);
    if let Some(raw) = raw {
      for part in raw.split(',') {
        let schema = self.expand_schema(part.trim().trim_matches('"'));
        if schema.is_empty() || schema.eq_ignore_ascii_case(PG_CATALOG) {
          continue;
        }
        path.push(schema);
      }
    }
    path
  }

  /// Implements both `pg_database_size(oid)` and `pg_database_size(name)`.
  pub(super) fn database_size(&self, arg_li: &[OwnedDatum]) -> Result<OwnedDatum> {
    let target = match arg_li.first() {
      Some(OwnedDatum::Text(name)) => Some((None, Some(name.to_string()))),
      Some(other) => datum::as_i64(other)
        .and_then(|raw| u32::try_from(raw).ok())
        .map(|oid| (Some(oid), None)),
      None => None,
    };
    let Some((oid, name)) = target else {
      return Err(Error::InvalidArgument {
        function: String::from("pg_database_size"),
        reason: "argument is not a database OID or name",
      });
    };
    for tenant in self.visible_tenant_li() {
      let mut index = 0;
      while let Some(meta) = self.source.database_at(tenant, index) {
        let matched = match (&oid, &name) {
          (Some(oid), _) => meta.pg_oid == *oid,
          (_, Some(name)) => meta.name.as_str() == name.as_str(),
          _ => false,
        };
        if matched && self.ctx.session.admits(tenant, meta.db_id) {
          return Ok(OwnedDatum::Int8(self.ctx.usage.database_byte(
            &self.ctx.session,
            tenant,
            meta.db_id,
            self.ctx.now_ts,
          ) as i64));
        }
        index += 1;
      }
    }
    match name {
      Some(name) => Err(Error::UndefinedDatabase(name)),
      None => Ok(OwnedDatum::Null),
    }
  }

  /// Tenants the session may enumerate.
  pub(super) fn visible_tenant_li(&self) -> Vec<TenantId> {
    if !matches!(self.ctx.session.scope, RoleScope::ClusterSuperuser) {
      return vec![self.ctx.session.tenant_id];
    }
    let mut tenant_li = Vec::new();
    let mut index = 0;
    while let Some(tenant) = self.source.tenant_at(index) {
      tenant_li.push(tenant);
      index += 1;
    }
    if tenant_li.is_empty() {
      tenant_li.push(self.ctx.session.tenant_id);
    }
    tenant_li
  }

  /// Looks up a table descriptor by OID under the session clamp.
  pub fn table_by_oid(&self, oid: u32) -> Option<TableMeta> {
    self
      .source
      .table_by_oid(self.tenant(), self.db(), oid)
      .map(|table| table.meta)
  }

  pub(super) fn current_setting(&self, arg_li: &[OwnedDatum]) -> Result<OwnedDatum> {
    let name = self.text_arg(arg_li, 0, "current_setting")?.to_owned();
    let missing_ok = arg_li.get(1).and_then(datum::as_bool).unwrap_or(false);
    let value = self.ctx.guc.borrow().get(&name).map(str::to_owned);
    match value {
      Some(value) => Ok(datum::text(value)),
      None if missing_ok => Ok(OwnedDatum::Null),
      None => Err(Error::InvalidArgument {
        function: String::from("current_setting"),
        reason: "unrecognized configuration parameter",
      }),
    }
  }

  pub(super) fn set_config(&self, arg_li: &[OwnedDatum]) -> Result<OwnedDatum> {
    let name = self.text_arg(arg_li, 0, "set_config")?.to_owned();
    let value = arg_li.get(1).and_then(datum::to_text);
    let is_local = arg_li.get(2).and_then(datum::as_bool).unwrap_or(false);
    if name.eq_ignore_ascii_case("role")
      && let Some(target) = value
        .as_deref()
        .filter(|target| !target.eq_ignore_ascii_case("none"))
      && !self.ctx.session.is_superuser
      && !role_is_member(
        &self.ctx.role_member_li,
        &self.ctx.session.login_user_name,
        target,
      )
    {
      return Err(Error::InvalidArgument {
        function: String::from("set_config"),
        reason: "permission denied to set role",
      });
    }
    let changed = self
      .ctx
      .guc
      .borrow_mut()
      .set(&name, value.as_deref(), is_local);
    if let Some(sink) = &self.ctx.guc_write_li {
      sink.borrow_mut().push(GucWrite {
        key: name.to_ascii_lowercase(),
        value: changed.clone(),
        is_local,
      });
    }
    Ok(changed.map_or(OwnedDatum::Null, |value| datum::text(value.as_str())))
  }

  pub(super) fn advisory_scope(&self) -> AdvisoryScope {
    AdvisoryScope::new(self.ctx.session.tenant_id, self.ctx.session.db_id)
  }

  pub(super) fn advisory_session(&self) -> u64 {
    u64::try_from(self.ctx.backend_pid).unwrap_or(0)
  }

  pub(super) fn advisory_state(&self, function: &str) -> Result<&Rc<RefCell<AdvisoryLockState>>> {
    self
      .ctx
      .advisory
      .as_ref()
      .ok_or_else(|| Error::InvalidArgument {
        function: String::from(function),
        reason: "advisory lock table is not attached",
      })
  }

  /// Cluster lease-store facade attached to this session, when the host wires one.
  pub(super) fn advisory_remote(&self) -> Option<&Rc<AdvisoryRemote>> {
    self.ctx.advisory_remote.as_ref()
  }

  /// Replays one completed lease-store reply for the current expression.
  pub(super) fn advisory_remote_reply(&self, op: AdvisoryOp) -> Option<AdvisoryReply> {
    self.advisory_remote()?.take_reply(op)
  }

  /// Parks one lease-store request and reports the cooperative retry signal.
  pub(super) fn advisory_remote_request(&self, op: AdvisoryOp) -> Result<()> {
    let remote = self
      .advisory_remote()
      .ok_or_else(|| Error::InvalidArgument {
        function: String::from("advisory lock"),
        reason: "advisory lock table is not attached",
      })?;
    remote.request(op)
  }

  pub(super) fn advisory_key(&self, function: &str, arg_li: &[OwnedDatum]) -> Result<AdvisoryKey> {
    match arg_li.len() {
      1 => Ok(AdvisoryKey::Big(self.int_arg(arg_li, 0, function)?)),
      2 => {
        let left = self.int_arg(arg_li, 0, function)?;
        let right = self.int_arg(arg_li, 1, function)?;
        let left = i32::try_from(left).map_err(|_| Error::InvalidArgument {
          function: String::from(function),
          reason: "first key exceeds int4",
        })?;
        let right = i32::try_from(right).map_err(|_| Error::InvalidArgument {
          function: String::from(function),
          reason: "second key exceeds int4",
        })?;
        Ok(AdvisoryKey::Pair(left, right))
      }
      _ => Err(Error::InvalidArgument {
        function: String::from(function),
        reason: "advisory lock takes one or two keys",
      }),
    }
  }

  pub(super) fn advisory(
    &self,
    arg_li: &[OwnedDatum],
    xact: bool,
    blocking: bool,
    shared: bool,
  ) -> Result<OwnedDatum> {
    let fn_name = match (xact, blocking, shared) {
      (false, true, false) => "pg_advisory_lock",
      (false, false, false) => "pg_try_advisory_lock",
      (true, true, false) => "pg_advisory_xact_lock",
      (true, false, false) => "pg_try_advisory_xact_lock",
      (false, true, true) => "pg_advisory_lock_shared",
      (false, false, true) => "pg_try_advisory_lock_shared",
      (true, true, true) => "pg_advisory_xact_lock_shared",
      (true, false, true) => "pg_try_advisory_xact_lock_shared",
    };
    if arg_li.iter().any(OwnedDatum::is_null) {
      return Ok(OwnedDatum::Null);
    }
    let key = self.advisory_key(fn_name, arg_li)?;
    // Shared acquisitions only need compatibility on this core, and the cluster
    // lease-store request variant carries no mode, so they stay on the local
    // table instead of parking an exclusive remote request.
    if !shared && self.advisory_remote().is_some() {
      let op = AdvisoryOp::Acquire {
        key,
        xact,
        blocking,
      };
      if let Some(reply) = self.advisory_remote_reply(op) {
        return match reply {
          AdvisoryReply::Granted => Ok(if blocking {
            OwnedDatum::Null
          } else {
            OwnedDatum::Bool(true)
          }),
          // The reply is already resolved, so reusing the retry signal would
          // park the executor in an endless replay loop.
          AdvisoryReply::Denied if blocking => Err(Error::LockTimeout),
          AdvisoryReply::Denied => Ok(OwnedDatum::Bool(false)),
          AdvisoryReply::Unlocked(_) => self.advisory_remote_request(op).map(|()| OwnedDatum::Null),
        };
      }
      return self.advisory_remote_request(op).map(|()| OwnedDatum::Null);
    }
    let scope = self.advisory_scope();
    let state_rc = self.advisory_state(fn_name)?;
    let mut state = state_rc.borrow_mut();
    match state.acquire(
      scope,
      self.advisory_session(),
      key,
      AdvisoryMode {
        xact,
        blocking,
        shared,
      },
    ) {
      Ok(granted) => {
        if blocking {
          Ok(OwnedDatum::Null)
        } else {
          Ok(OwnedDatum::Bool(granted))
        }
      }
      Err(err @ Error::LockNotAvailable(_)) => {
        *self.ctx.advisory_wait.borrow_mut() = Some(state.notify_for(scope, key));
        Err(err)
      }
      Err(err) => Err(err),
    }
  }

  /// Validates one backend signal against cluster evidence and delegates it.
  pub(super) fn backend_signal(&self, function: &str, arg_li: &[OwnedDatum]) -> Result<OwnedDatum> {
    let pid = self.int_arg(arg_li, 0, function)?;
    let Ok(pid) = i32::try_from(pid) else {
      return Ok(OwnedDatum::Bool(false));
    };
    if pid <= 0 {
      return Ok(OwnedDatum::Bool(false));
    }
    let kind = if function == "pg_terminate_backend" {
      BackendSignalKind::Terminate
    } else {
      BackendSignalKind::Cancel
    };
    let activity_li = self.source.activity_li();
    if let Some(target) = activity_li.iter().find(|item| item.pid == pid) {
      if !self.signal_allowed(target) {
        return Ok(OwnedDatum::Bool(false));
      }
      let request = BackendSignal {
        tenant_id: target.tenant_id,
        db_id: target.db_id,
        pid,
        kind,
      };
      return Ok(OwnedDatum::Bool(self.source.signal_backend(request)));
    }
    if pid != self.ctx.backend_pid {
      return Ok(OwnedDatum::Bool(false));
    }
    // A self-signal still goes through the cluster hook so a wired source can
    // observe the request. Only an offline catalog may answer it locally.
    let request = BackendSignal {
      tenant_id: self.ctx.session.tenant_id,
      db_id: self.ctx.session.db_id,
      pid,
      kind,
    };
    if self.source.signal_backend(request) {
      return Ok(OwnedDatum::Bool(true));
    }
    Ok(OwnedDatum::Bool(activity_li.is_empty()))
  }

  /// Whether the session may signal one backend of the cluster evidence.
  fn signal_allowed(&self, target: &ActivityMeta) -> bool {
    if self.ctx.session.is_superuser {
      return true;
    }
    if !self.ctx.session.admits(target.tenant_id, target.db_id) {
      return false;
    }
    target.usename == self.ctx.session.user_name
      || u32::try_from(self.ctx.session.role_id.get()).ok() == Some(target.usesysid)
  }

  pub(super) fn int_arg(&self, arg_li: &[OwnedDatum], index: usize, function: &str) -> Result<i64> {
    arg_li
      .get(index)
      .and_then(datum::as_i64)
      .ok_or_else(|| Error::InvalidArgument {
        function: String::from(function),
        reason: "argument is not an integer",
      })
  }

  pub(super) fn uint_arg(
    &self,
    arg_li: &[OwnedDatum],
    index: usize,
    function: &str,
  ) -> Result<u32> {
    let raw = self.int_arg(arg_li, index, function)?;
    u32::try_from(raw).map_err(|_| Error::InvalidArgument {
      function: String::from(function),
      reason: "argument is not a valid OID",
    })
  }

  pub(super) fn text_arg<'b>(
    &'b self,
    arg_li: &'b [OwnedDatum],
    index: usize,
    function: &str,
  ) -> Result<&'b str> {
    arg_li
      .get(index)
      .and_then(datum::as_text)
      .ok_or_else(|| Error::InvalidArgument {
        function: String::from(function),
        reason: "argument is not text",
      })
  }
}
