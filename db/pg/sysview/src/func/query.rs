use anydb_base::DatabaseId;
use anydb_pg_err::SQLSTATE_CANT_CHANGE_RUNTIME_PARAM;
use anydb_sql_dialect::PgDialect;

use super::{
  misc::{SchemaCache, role_is_member},
  *,
};

impl<'a, S: MetaSource> SysFuncEval<'a, S> {
  /// Commits transaction-local GUC overrides into the session overlay.
  pub fn commit_local(&self) {
    self.ctx.guc.borrow_mut().commit_local();
  }

  /// Rolls back transaction-local GUC overrides.
  pub fn rollback_local(&self) {
    self.ctx.guc.borrow_mut().rollback_local();
  }

  pub(super) fn org(&self) -> OrgId {
    self.ctx.session.org_id
  }

  pub(super) fn db(&self) -> DatabaseId {
    self.ctx.session.db_id
  }

  pub(super) fn view_definition(&self, oid: u32) -> Option<String> {
    self.source.view_definition(self.org(), self.db(), oid)
  }

  /// Resolves a `pg_class` entry's `(schema_id, relname)` if `oid` exists.
  pub(super) fn relation_identity(&self, oid: u32) -> Option<(SchemaId, String)> {
    if let Some(spec) = relation_by_oid(oid) {
      let schema_id = self.schema_id(spec.schema)?;
      return Some((schema_id, String::from(spec.name)));
    }
    let org = self.org();
    let db = self.db();
    if let Some(table) = self.source.table_by_oid(org, db, oid) {
      return Some((table.meta.schema_id, table.meta.name.to_string()));
    }
    if let Some(view) = self.source.view_by_oid(org, db, oid) {
      return Some((view.schema_id, view.name.to_string()));
    }
    let mut seq_index = 0;
    while let Some(sequence) = self.source.sequence_at(org, db, seq_index) {
      if sequence.pg_oid.get() == oid {
        return Some((sequence.schema_id, sequence.name.to_string()));
      }
      seq_index += 1;
    }
    let mut scope_oid_map: Option<Rc<DerivedOidMap>> = None;
    let mut table_index = 0;
    while let Some(table) = self.source.table_at(org, db, table_index) {
      if let Some(idx) = table.meta.index_li.iter().find(|idx| idx.pg_oid == oid) {
        return Some((table.meta.schema_id, idx.name.to_string()));
      }
      if missing_pk_constraint(&table).is_some() {
        let oid_map =
          scope_oid_map.get_or_insert_with(|| cached_db_oid_map(self.ctx, self.source, org, db));
        if let Some((idx, _)) = effective_index_li(&table, oid_map)
          .into_iter()
          .find(|(idx, _)| idx.pg_oid == oid)
        {
          return Some((table.meta.schema_id, idx.name.to_string()));
        }
      }
      table_index += 1;
    }
    None
  }

  pub(super) fn relation_exists(&self, oid: u32) -> bool {
    self.relation_identity(oid).is_some()
  }

  /// Whether one relation OID exists and is visible in the current `search_path`.
  pub(super) fn table_is_visible(&self, oid: u32) -> Option<bool> {
    let (rel_schema_id, rel_name) = self.relation_identity(oid)?;
    let mut schema_cache: Option<SchemaCache> = None;
    let path_ids = self.search_path_schema_ids(&mut schema_cache);
    // Quick exit: unless the relation lives in pg_catalog or an active
    // search_path schema, it cannot be visible (matches PG RelationIsVisibleExt).
    if rel_schema_id != PG_CATALOG_SCHEMA_ID && !path_ids.contains(&rel_schema_id) {
      return Some(false);
    }
    for schema_id in path_ids {
      if schema_id == rel_schema_id {
        return Some(true);
      }
      let shadowed = system_schema_name(schema_id).is_some_and(|sys_schema| {
        relation_in(sys_schema, &rel_name).is_some_and(|spec| spec.name == rel_name)
      }) || self.relation_oid_in_schema(schema_id, &rel_name).is_some();
      if shadowed {
        return Some(false);
      }
    }
    Some(false)
  }

  pub(super) fn format_type(&self, oid: u32, typmod: i32) -> String {
    if oid == 0 {
      return String::from("-");
    }
    if let Some(item) = self.source.enum_by_oid(self.org(), self.db(), oid) {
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
    mut find: impl FnMut(OrgId, anydb_base::DatabaseId) -> Option<T>,
  ) -> Option<T> {
    for (org, db) in self.ctx.scope_li(self.source) {
      if let Some(value) = find(org, db) {
        return Some(value);
      }
    }
    None
  }

  pub(super) fn routine_schema_name(&self, namespace_oid: u32) -> String {
    if namespace_oid == 11 {
      return String::from(PG_CATALOG);
    }
    if namespace_oid == 0 || namespace_oid == 2_200 {
      return String::from("public");
    }
    for (org, db) in self.ctx.scope_li(self.source) {
      let mut index = 0;
      while let Some(schema) = self.source.schema_at(org, db, index) {
        if schema_pg_oid(schema.schema_id) == namespace_oid {
          return schema.name.to_string();
        }
        index += 1;
      }
    }
    String::from("public")
  }

  fn table_usage_sum(
    &self,
    org: OrgId,
    db: DatabaseId,
    table_id: anydb_base::TableId,
    field: impl Fn(&crate::TableUsage) -> u64,
  ) -> u64 {
    self
      .ctx
      .usage
      .table_li
      .iter()
      .filter(|row| row.org_id == org && row.db_id == db && row.table_id == table_id)
      .map(field)
      .fold(0_u64, u64::saturating_add)
  }

  /// Resolves a table by OID and returns its storage size.
  pub(super) fn relation_byte(&self, oid: u32, total: bool) -> u64 {
    let org = self.org();
    let db = self.db();
    let Some(table) = self.source.table_by_oid(org, db, oid) else {
      return 0;
    };
    let heap_byte = self.table_usage_sum(org, db, table.meta.table_id, |row| row.storage_byte);
    if !total {
      return heap_byte;
    }
    heap_byte
      .saturating_add(self.table_usage_sum(org, db, table.meta.table_id, |row| row.index_byte))
  }

  /// Resolves a table by OID and returns the total size of its indexes.
  pub(super) fn relation_indexes_byte(&self, oid: u32) -> u64 {
    let org = self.org();
    let db = self.db();
    let Some(table) = self.source.table_by_oid(org, db, oid) else {
      return 0;
    };
    self.table_usage_sum(org, db, table.meta.table_id, |row| row.index_byte)
  }

  /// Builds the `current_schemas` array of existing schema names.
  pub(super) fn current_schema_array(&self, include_implicit: bool) -> Result<SqlArray> {
    let item_li: Vec<OwnedDatum> = self
      .resolved_search_path(include_implicit)
      .into_iter()
      .map(|schema| OwnedDatum::Text(schema.into()))
      .collect();
    SqlArray::from_owned_slice(SqlType::Name, &item_li).map_err(|_| Error::InvalidArgument {
      function: String::from("current_schemas"),
      reason: "cannot encode schema array",
    })
  }

  /// Resolves a sequence by its possibly qualified name.
  pub(super) fn sequence_by_name(&self, text: &str) -> Option<(SchemaId, String)> {
    let (schema_name, seq_name) = split_qualified(text)?;
    let org = self.org();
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
      while let Some(meta) = self.source.sequence_at(org, db, index) {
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
    let org = self.org();
    let db = self.db();
    let mut index = 0;
    while let Some(meta) = self.source.sequence_at(org, db, index) {
      index += 1;
      if meta.pg_oid.get() == oid {
        return Some((meta.schema_id, meta.name.as_str().to_owned()));
      }
    }
    None
  }

  /// Resolves a possibly qualified relation name (table, view, index, sequence) to its OID.
  ///
  /// A numeric argument is accepted only when it names a visible relation.
  /// Quoted segments keep their exact case; unquoted segments fold before the
  /// catalog lookup.
  pub fn regclass_oid(&self, text: &str) -> Option<u32> {
    let raw = text.trim();
    if raw.bytes().all(|byte| byte.is_ascii_digit()) {
      let oid = raw.parse::<u32>().ok()?;
      return self.relation_exists(oid).then_some(oid);
    }
    let part_li = ident_part_li(raw, 2)?;
    let (schema, rel_name) = split_name_part(&part_li)?;
    if let Some(schema_part) = schema {
      let schema_id = self.schema_id_matching(schema_part)?;
      if let Some(system_schema) = system_schema_name(schema_id)
        && let Some(spec) = relation_in(system_schema, &rel_name.text)
      {
        return Some(spec.oid);
      }
      return self.relation_oid_in_schema(schema_id, &rel_name.text);
    }
    for schema in self.search_path() {
      if let Some(spec) = relation_in(&schema, &rel_name.text) {
        return Some(spec.oid);
      }
      if let Some(schema_id) = self.schema_id(&schema)
        && let Some(oid) = self.relation_oid_in_schema(schema_id, &rel_name.text)
      {
        return Some(oid);
      }
    }
    None
  }

  pub(super) fn relation_oid_in_schema(&self, schema_id: SchemaId, rel_name: &str) -> Option<u32> {
    let org = self.org();
    let db = self.db();
    if let Some(table) = self.source.table_by_name(org, db, schema_id, rel_name) {
      return Some(table.meta.pg_oid);
    }
    let mut view_idx = 0;
    while let Some(view) = self.source.view_at(org, db, view_idx) {
      if view.schema_id == schema_id && view.name.as_str() == rel_name {
        return Some(view.view_id);
      }
      view_idx += 1;
    }
    let mut seq_idx = 0;
    while let Some(sequence) = self.source.sequence_at(org, db, seq_idx) {
      if sequence.schema_id == schema_id && sequence.name.as_str() == rel_name {
        return Some(sequence.pg_oid.get());
      }
      seq_idx += 1;
    }
    let mut scope_oid_map: Option<Rc<DerivedOidMap>> = None;
    let mut table_idx = 0;
    while let Some(table) = self.source.table_at(org, db, table_idx) {
      if table.meta.schema_id == schema_id {
        if let Some(idx) = table
          .meta
          .index_li
          .iter()
          .find(|idx| idx.name.as_str() == rel_name)
        {
          return Some(idx.pg_oid);
        }
        if missing_pk_constraint(&table).is_some() {
          let oid_map =
            scope_oid_map.get_or_insert_with(|| cached_db_oid_map(self.ctx, self.source, org, db));
          if let Some((idx, _)) = effective_index_li(&table, oid_map)
            .into_iter()
            .find(|(idx, _)| idx.name.as_str() == rel_name)
          {
            return Some(idx.pg_oid);
          }
        }
      }
      table_idx += 1;
    }
    None
  }

  pub(super) fn session_temp_schema(&self) -> Option<String> {
    let pid = u32::try_from(self.ctx.backend_pid)
      .ok()
      .filter(|pid| *pid > 0)?;
    let name = format!("pg_temp_{pid}");
    self.schema_id(&name).map(|_| name)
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
      let user = self.ctx.session.user_name.as_str();
      if crate::is_system_schema(user)
        || user.eq_ignore_ascii_case(ANYDB_SCHEMA)
        || user.eq_ignore_ascii_case(CRON_SCHEMA)
      {
        String::new()
      } else {
        self.ctx.session.user_name.clone()
      }
    } else if schema.eq_ignore_ascii_case("pg_temp") {
      self.session_temp_schema().unwrap_or_default()
    } else {
      String::from(schema)
    }
  }

  /// Resolves an explicit schema name in the session database.
  pub(super) fn schema_id(&self, name: &str) -> Option<SchemaId> {
    if name.eq_ignore_ascii_case(PG_CATALOG) {
      return Some(PG_CATALOG_SCHEMA_ID);
    }
    if name.eq_ignore_ascii_case(INFORMATION_SCHEMA) {
      return Some(INFORMATION_SCHEMA_ID);
    }
    if name.eq_ignore_ascii_case(ANYDB_SCHEMA) {
      return Some(ANYDB_SCHEMA_ID);
    }
    if name.eq_ignore_ascii_case(CRON_SCHEMA) {
      return Some(CRON_SCHEMA_ID);
    }
    let org = self.org();
    let db = self.db();
    let mut index = 0;
    while let Some(schema) = self.source.schema_at(org, db, index) {
      if schema.name.as_str().eq_ignore_ascii_case(name) {
        return Some(schema.schema_id);
      }
      index += 1;
    }
    None
  }

  fn session_temp_schema_cached(
    &self,
    cache: &mut Option<SchemaCache>,
  ) -> Option<(String, SchemaId)> {
    let pid = u32::try_from(self.ctx.backend_pid)
      .ok()
      .filter(|pid| *pid > 0)?;
    let name = format!("pg_temp_{pid}");
    let id = self.cached_schema_id(&name, cache)?;
    Some((name, id))
  }

  /// Resolves active `search_path` schemas in lookup order.
  ///
  /// Mirrors PostgreSQL `finalNamespacePath` / `fetch_search_path`: explicit
  /// existing schemas keep their declared order (including an explicit
  /// `pg_catalog` or `pg_temp`); when `include_implicit` is true, an active
  /// session `pg_temp_<pid>` and `pg_catalog` are prepended only if absent.
  fn resolved_search_path_entries(
    &self,
    include_implicit: bool,
    cache: &mut Option<SchemaCache>,
  ) -> Vec<(String, SchemaId)> {
    let mut explicit: Vec<(String, SchemaId)> = Vec::new();
    for schema in self.explicit_search_path() {
      if schema.is_empty() {
        continue;
      }
      let Some(schema_id) = self.cached_schema_id(&schema, cache) else {
        continue;
      };
      if !explicit
        .iter()
        .any(|(item, _)| item.eq_ignore_ascii_case(&schema))
      {
        explicit.push((schema, schema_id));
      }
    }
    if !include_implicit {
      return explicit;
    }
    let has_pg_catalog = explicit.iter().any(|(_, id)| *id == PG_CATALOG_SCHEMA_ID);
    let temp_schema = self.session_temp_schema_cached(cache);
    let has_temp = temp_schema
      .as_ref()
      .is_some_and(|(_, temp_id)| explicit.iter().any(|(_, id)| id == temp_id));
    let mut path = Vec::with_capacity(explicit.len() + 2);
    if let Some(temp) = temp_schema
      && !has_temp
    {
      path.push(temp);
    }
    if !has_pg_catalog {
      path.push((String::from(PG_CATALOG), PG_CATALOG_SCHEMA_ID));
    }
    path.extend(explicit);
    path
  }

  fn resolved_search_path(&self, include_implicit: bool) -> Vec<String> {
    let mut cache: Option<SchemaCache> = None;
    self
      .resolved_search_path_entries(include_implicit, &mut cache)
      .into_iter()
      .map(|(name, _)| name)
      .collect()
  }

  pub(super) fn search_path_schema_ids(&self, cache: &mut Option<SchemaCache>) -> Vec<SchemaId> {
    self
      .resolved_search_path_entries(true, cache)
      .into_iter()
      .map(|(_, id)| id)
      .collect()
  }

  /// Schemas of the implicit and explicit `search_path`, in lookup order.
  pub(super) fn search_path(&self) -> Vec<String> {
    self.resolved_search_path(true)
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
    for org in self.visible_org_li() {
      let mut index = 0;
      while let Some(meta) = self.source.database_at(org, index) {
        let matched = match (&oid, &name) {
          (Some(oid), _) => meta.pg_oid == *oid,
          (_, Some(name)) => meta.name.as_str() == name.as_str(),
          _ => false,
        };
        if matched && self.ctx.session.admits(org, meta.db_id) {
          return Ok(OwnedDatum::Int8(self.ctx.usage.database_byte(
            &self.ctx.session,
            org,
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

  /// Orgs the session may enumerate.
  pub(super) fn visible_org_li(&self) -> Vec<OrgId> {
    if !self.ctx.session.is_superuser {
      return vec![self.ctx.session.org_id];
    }
    let mut org_li = Vec::new();
    let mut index = 0;
    while let Some(org) = self.source.org_at(index) {
      org_li.push(org);
      index += 1;
    }
    if org_li.is_empty() {
      org_li.push(self.ctx.session.org_id);
    }
    org_li
  }

  /// Looks up a table descriptor by OID under the session clamp.
  pub fn table_by_oid(&self, oid: u32) -> Option<TableMeta> {
    self
      .source
      .table_by_oid(self.org(), self.db(), oid)
      .map(|table| table.meta)
  }

  pub(super) fn current_setting(&self, arg_li: &[OwnedDatum]) -> Result<OwnedDatum> {
    let name = self.text_arg(arg_li, 0, "current_setting")?;
    let missing_ok = arg_li.get(1).and_then(datum::as_bool).unwrap_or(false);
    let value = self.ctx.setting(name);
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
    let name = self.text_arg(arg_li, 0, "set_config")?;
    if PgDialect::read_only_setting(name) {
      return Err(Error::Backend {
        sqlstate: SQLSTATE_CANT_CHANGE_RUNTIME_PARAM,
        message: format!("parameter \"{name}\" cannot be changed"),
      });
    }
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
      .set(name, value.as_deref(), is_local);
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
    AdvisoryScope::new(self.ctx.session.org_id, self.ctx.session.db_id)
  }

  pub(super) fn advisory_session(&self) -> u64 {
    u64::try_from(self.ctx.backend_pid).unwrap_or(0)
  }

  pub(super) fn advisory_state(&self, _function: &str) -> Result<&Rc<RefCell<AdvisoryLockState>>> {
    self.ctx.advisory.as_ref().ok_or(Error::FeatureNotSupported(
      "advisory locks require a distributed coordination host",
    ))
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
    // Every acquisition, shared included, goes through the cluster lease store
    // when a remote coordinator is attached; silently falling back to this
    // core would break cross-node compatibility.
    if self.advisory_remote().is_some() {
      let op = AdvisoryOp::Acquire {
        key,
        xact,
        blocking,
        shared,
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
