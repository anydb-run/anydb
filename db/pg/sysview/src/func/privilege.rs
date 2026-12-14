//! Object privilege, updatability and comment introspection functions.

use anydb_base::{RoleId, RoleScope};
use anydb_catalog::DatabaseMeta;
use anydb_plan::SchemaMeta;
use anydb_tenant::TenantRole;

use super::*;
use crate::{
  scan::rewrite::view_base_table,
  source::{
    PRIV_ALL, PRIV_COLUMN_ALL, PRIV_DELETE, PRIV_INSERT, PRIV_REFERENCES, PRIV_SELECT,
    PRIV_TRIGGER, PRIV_TRUNCATE, PRIV_UPDATE,
  },
};

/// One resolved ACL subject.
pub(super) struct PrivilegeSubject {
  role_id: u64,
  name: String,
  superuser: bool,
}

/// Role id of PostgreSQL's implicit `PUBLIC` grantee.
///
/// The empty grantee list of a recorded ACL means no entry grants anything
/// (the post-`REVOKE ALL` shape); `PUBLIC` must appear as this explicit id.
const PUBLIC_ROLE_ID: u64 = 0;

impl<'a, S: MetaSource> SysFuncEval<'a, S> {
  /// Evaluates one `has_*_privilege` overload.
  pub(super) fn eval_has_object_privilege(
    &self,
    function: &str,
    arg_li: &[OwnedDatum],
  ) -> Result<OwnedDatum> {
    let (role_arg, object_arg, priv_arg) = privilege_args(function, arg_li)?;
    let priv_text =
      datum::as_text(priv_arg).ok_or_else(|| invalid(function, "privilege is not text"))?;
    let token_li = validate_privilege_li(function, priv_text)?;
    let subject = self.privilege_subject(role_arg)?;
    // A superuser holds every privilege on every existing object, but it must
    // still fail the same object-existence check as an ordinary role: a typo in
    // a database, schema, function, sequence or parameter name reports `false`
    // instead of silently succeeding.
    let granted = if subject.superuser {
      self.privilege_object_exists(function, object_arg)
    } else {
      match function {
        "has_database_privilege" => self.database_privilege(object_arg, &subject, &token_li),
        "has_schema_privilege" => self.schema_privilege(object_arg, &subject, &token_li),
        "has_function_privilege" => self.function_privilege(object_arg, &subject, &token_li),
        "has_sequence_privilege" => self.sequence_privilege(object_arg, &subject),
        "has_parameter_privilege" => self.parameter_privilege(object_arg, &token_li),
        _ => false,
      }
    };
    Ok(OwnedDatum::Bool(granted))
  }

  /// Whether the target object named by `object` exists in the directory.
  fn privilege_object_exists(&self, function: &str, object: &OwnedDatum) -> bool {
    match function {
      "has_database_privilege" => self.database_object(object).is_some(),
      "has_schema_privilege" => self
        .schema_object(object)
        .and_then(|schema_id| self.schema_meta(schema_id))
        .is_some(),
      "has_function_privilege" => self
        .function_object(object)
        .is_some_and(|oid| self.function_exists(oid)),
      "has_sequence_privilege" => self.sequence_object(object).is_some(),
      "has_parameter_privilege" => {
        datum::as_text(object).is_some_and(|name| self.parameter_exists(name))
      }
      _ => false,
    }
  }

  /// Evaluates `pg_relation_is_updatable(relation, include_triggers)`.
  pub(super) fn eval_relation_is_updatable(&self, arg_li: &[OwnedDatum]) -> Result<OwnedDatum> {
    let oid = self.relation_oid_arg(arg_li.first());
    if oid == 0 {
      return Ok(OwnedDatum::Int4(0));
    }
    let tenant = self.tenant();
    let db = self.db();
    if self.source.table_by_oid(tenant, db, oid).is_some() {
      return Ok(OwnedDatum::Int4(UPDATABLE_ALL));
    }
    let Some(view) = self.source.view_by_oid(tenant, db, oid) else {
      return Ok(OwnedDatum::Int4(0));
    };
    let scope = Scope { tenant, db };
    let definition = self.view_definition(view.view_id).unwrap_or_default();
    let mut bits = if view_base_table(self.source, scope, &definition).is_some() {
      UPDATABLE_ALL
    } else {
      0
    };
    if arg_li.get(1).and_then(datum::as_bool).unwrap_or(false) {
      bits |= self.instead_of_trigger_bits(&view);
    }
    Ok(OwnedDatum::Int4(bits))
  }

  /// Evaluates `obj_description`, `shobj_description` and `col_description`.
  pub(super) fn eval_description(
    &self,
    function: &str,
    arg_li: &[OwnedDatum],
  ) -> Result<OwnedDatum> {
    let oid = match arg_li.first() {
      Some(OwnedDatum::Text(text)) => text.as_str().trim().parse::<u32>().ok(),
      Some(other) => datum::as_i64(other).and_then(|raw| u32::try_from(raw).ok()),
      None => None,
    };
    let Some(oid) = oid.filter(|oid| *oid != 0) else {
      return Ok(OwnedDatum::Null);
    };
    match function {
      // Column, schema, routine and shared-object comments have no persisted
      // storage in the catalog model; only installed extensions carry a
      // manifest comment, which `obj_description` serves.
      "col_description" | "shobj_description" => Ok(OwnedDatum::Null),
      _ => {
        let catalog = arg_li.get(1).and_then(datum::as_text);
        if catalog.is_some_and(|name| !name.eq_ignore_ascii_case("pg_extension")) {
          return Ok(OwnedDatum::Null);
        }
        Ok(
          self
            .extension_comment(oid)
            .map_or(OwnedDatum::Null, datum::text),
        )
      }
    }
  }

  /// Comment recorded by the manifest of the installed extension `oid`.
  fn extension_comment(&self, oid: u32) -> Option<String> {
    for (tenant, db) in self.ctx.scope_li(self.source) {
      let Some(extension) = self
        .source
        .extension_li(tenant, db)
        .into_iter()
        .find(|extension| extension.oid == oid)
      else {
        continue;
      };
      return self
        .source
        .available_extension_li(tenant, db)
        .into_iter()
        .find(|item| item.name == extension.name)
        .map(|item| item.comment)
        .filter(|comment| !comment.is_empty());
    }
    None
  }

  /// Resolves the ACL subject, defaulting to the session role.
  pub(super) fn privilege_subject(&self, arg: Option<&OwnedDatum>) -> Result<PrivilegeSubject> {
    let session = PrivilegeSubject {
      role_id: self.ctx.session.role_id.get(),
      name: self.ctx.session.user_name.clone(),
      superuser: self.ctx.session.is_superuser,
    };
    let Some(arg) = arg else {
      return Ok(session);
    };
    match arg {
      OwnedDatum::Text(name) => {
        let role = self
          .source
          .role_li(self.tenant())
          .iter()
          .find(|role| role.name.as_str().eq_ignore_ascii_case(name.as_str()))
          .ok_or_else(|| Error::NotFound(String::from("role")))?;
        Ok(PrivilegeSubject {
          role_id: role.role_id.get(),
          name: role.name.to_string(),
          superuser: role.scope == RoleScope::ClusterSuperuser,
        })
      }
      other => {
        let oid = datum::as_i64(other)
          .and_then(|raw| u32::try_from(raw).ok())
          .ok_or_else(|| invalid("has_privilege", "role is not an OID or name"))?;
        let role = self
          .find_in_scope(|tenant, _| self.source.role_by_oid(tenant, oid))
          .ok_or_else(|| Error::NotFound(String::from("role")))?;
        Ok(PrivilegeSubject {
          role_id: role.role_id.get(),
          name: role.name.to_string(),
          superuser: role.scope == RoleScope::ClusterSuperuser,
        })
      }
    }
  }

  fn database_privilege(
    &self,
    object: &OwnedDatum,
    subject: &PrivilegeSubject,
    token_li: &[String],
  ) -> bool {
    let Some(meta) = self.database_object(object) else {
      return false;
    };
    let owner = meta.owner_role_id.get() == subject.role_id;
    token_li.iter().any(|token| match token.as_str() {
      // The connect matrix mirrors the login check: `datallowconn` gates
      // every role, and a non-owner needs a tenant-wide scope, the database
      // boundary grant, or inheritance of a role that holds either or is
      // the database owner.
      "connect" | "temporary" | "temp" => {
        meta.allow_connections && (owner || self.connect_role_reaches(&meta, subject))
      }
      _ => owner,
    })
  }

  /// Whether the subject reaches `meta` through a role boundary, a scope or
  /// ownership on its inheritance chain.
  ///
  /// This mirrors the engine login check: the chain may stop at the database
  /// owner role just like at a boundary grant or a tenant-wide scope.
  fn connect_role_reaches(&self, meta: &DatabaseMeta, subject: &PrivilegeSubject) -> bool {
    let tenant = self.tenant();
    let reaches = |role: &TenantRole| {
      matches!(
        role.scope,
        RoleScope::TenantAdmin | RoleScope::ClusterSuperuser
      ) || role.allowed_db_id == Some(meta.db_id)
        || role.role_id == meta.owner_role_id
    };
    if self
      .source
      .role_by_id(tenant, RoleId::new(subject.role_id))
      .is_some_and(|role| reaches(&role))
    {
      return true;
    }
    let pair_li = self.source.role_member_li(tenant);
    self.source.role_li(tenant).iter().any(|role| {
      reaches(role) && inherits_role(pair_li, subject.name.as_str(), role.name.as_str())
    })
  }

  fn schema_privilege(
    &self,
    object: &OwnedDatum,
    subject: &PrivilegeSubject,
    token_li: &[String],
  ) -> bool {
    let Some(schema_id) = self.schema_object(object) else {
      return false;
    };
    let Some(meta) = self.schema_meta(schema_id) else {
      return false;
    };
    if meta.owner_role_id.get() == subject.role_id {
      return true;
    }
    let public_usage = matches!(
      meta.name.as_str(),
      "public" | PG_CATALOG | INFORMATION_SCHEMA
    );
    token_li
      .iter()
      .any(|token| token == "usage" && public_usage)
  }

  /// Directory schema row, including the synthetic catalog schemas.
  fn schema_meta(&self, schema_id: SchemaId) -> Option<SchemaMeta> {
    self
      .source
      .schema_by_id(self.tenant(), self.db(), schema_id)
      .or_else(|| {
        (schema_id == SchemaId::new(0) || schema_id == SchemaId::new(u64::MAX))
          .then(|| self.synthetic_schema(schema_id))
      })
  }

  fn synthetic_schema(&self, schema_id: SchemaId) -> SchemaMeta {
    let name = if schema_id == SchemaId::new(u64::MAX) {
      INFORMATION_SCHEMA
    } else {
      PG_CATALOG
    };
    SchemaMeta {
      schema_id,
      db_id: self.db(),
      name: name.into(),
      owner_role_id: RoleId::new(10),
    }
  }

  fn function_privilege(
    &self,
    object: &OwnedDatum,
    subject: &PrivilegeSubject,
    token_li: &[String],
  ) -> bool {
    if !token_li
      .iter()
      .any(|token| token == "execute" || token == "all")
    {
      return false;
    }
    let Some(oid) = self.function_object(object) else {
      return false;
    };
    // Built-in functions carry PostgreSQL's default `PUBLIC` execute grant.
    if dict::proc_by_oid(oid).is_some() {
      return true;
    }
    let Some(routine) = self.find_in_scope(|tenant, db| {
      self
        .source
        .routine_li(tenant, db)
        .into_iter()
        .find(|routine| routine.oid == oid)
    }) else {
      return false;
    };
    // An empty grantee list is the fully revoked ACL: no entry grants
    // anything. `PUBLIC` must be recorded as an explicit grantee instead.
    if routine.execute_grantee_li.is_empty() {
      return false;
    }
    if routine
      .execute_grantee_li
      .iter()
      .any(|role_id| role_id.get() == PUBLIC_ROLE_ID || role_id.get() == subject.role_id)
    {
      return true;
    }
    let tenant = self.tenant();
    let pair_li = self.source.role_member_li(tenant);
    routine.execute_grantee_li.iter().any(|role_id| {
      self
        .source
        .role_by_id(tenant, *role_id)
        .is_some_and(|role| inherits_role(pair_li, subject.name.as_str(), role.name.as_str()))
    })
  }

  /// Whether `pg_proc` exposes a function with `oid`.
  fn function_exists(&self, oid: u32) -> bool {
    dict::proc_by_oid(oid).is_some()
      || self
        .find_in_scope(|tenant, db| {
          self
            .source
            .routine_li(tenant, db)
            .into_iter()
            .find(|routine| routine.oid == oid)
        })
        .is_some()
  }

  /// Checks one sequence privilege against the sequence's own ACL domain.
  ///
  /// The catalog records no per-sequence grants, so the only holders are the
  /// roles on the sequence's ownership chain: its schema owner, falling back
  /// to the database owner, reached directly or through inheritance.
  fn sequence_privilege(&self, object: &OwnedDatum, subject: &PrivilegeSubject) -> bool {
    let Some((schema_id, _)) = self.sequence_object(object) else {
      return false;
    };
    let scope = Scope {
      tenant: self.tenant(),
      db: self.db(),
    };
    let Some(owner_id) = schema_owner_id(self.source, scope, schema_id) else {
      return false;
    };
    if owner_id.get() == subject.role_id {
      return true;
    }
    let pair_li = self.source.role_member_li(scope.tenant);
    self
      .source
      .role_by_id(scope.tenant, owner_id)
      .is_some_and(|role| inherits_role(pair_li, subject.name.as_str(), role.name.as_str()))
  }

  /// Evaluates one table or column privilege against the stored ACL.
  pub(super) fn table_privilege(
    &self,
    function: &str,
    object: &OwnedDatum,
    subject: &PrivilegeSubject,
    token_li: &[String],
  ) -> bool {
    let Some((scope, table)) = self.table_object(object) else {
      return false;
    };
    if subject.superuser || table.meta.owner.get() == subject.role_id {
      return true;
    }
    let tenant = scope.tenant;
    let acl = self
      .source
      .table_acl_li(tenant, scope.db, table.meta.table_id);
    let pair_li = self.source.role_member_li(tenant);
    let column_level = function != "has_table_privilege";
    token_li.iter().any(|token| {
      let bit = table_privilege_bit(token, column_level);
      bit != 0
        && acl.iter().any(|(grantee, bits)| {
          bits & bit != 0 && self.grant_applies(tenant, subject, *grantee, pair_li)
        })
    })
  }

  /// Resolves a relation name or OID to one table snapshot.
  fn table_object(&self, object: &OwnedDatum) -> Option<(Scope, anydb_plan::TableSnapshot)> {
    let oid = self.relation_oid_arg(Some(object));
    if oid == 0 {
      return None;
    }
    self.find_in_scope(|tenant, db| {
      self
        .source
        .table_by_oid(tenant, db, oid)
        .map(|table| (Scope { tenant, db }, table))
    })
  }

  /// Whether one ACL grantee covers `subject`, directly or by inheritance.
  fn grant_applies(
    &self,
    tenant: anydb_base::TenantId,
    subject: &PrivilegeSubject,
    grantee: RoleId,
    pair_li: &[(String, String)],
  ) -> bool {
    if grantee.get() == PUBLIC_ROLE_ID || grantee.get() == subject.role_id {
      return true;
    }
    self
      .source
      .role_by_id(tenant, grantee)
      .is_some_and(|role| inherits_role(pair_li, subject.name.as_str(), role.name.as_str()))
  }

  fn parameter_privilege(&self, object: &OwnedDatum, token_li: &[String]) -> bool {
    let Some(name) = datum::as_text(object) else {
      return false;
    };
    if !self.parameter_exists(name) {
      return false;
    }
    token_li.iter().any(|token| token == "set")
  }

  fn parameter_exists(&self, name: &str) -> bool {
    self
      .ctx
      .setting_li
      .iter()
      .any(|(key, _)| key.eq_ignore_ascii_case(name))
      || self.ctx.guc.borrow().get(name).is_some()
  }

  fn database_object(&self, object: &OwnedDatum) -> Option<DatabaseMeta> {
    let (oid, name) = match object {
      OwnedDatum::Text(name) => (None, Some(name.as_str())),
      other => (
        datum::as_i64(other).and_then(|raw| u32::try_from(raw).ok()),
        None,
      ),
    };
    let tenant = self.tenant();
    let mut index = 0;
    while let Some(meta) = self.source.database_at(tenant, index) {
      let matched = match (oid, name) {
        (Some(oid), _) => meta.pg_oid == oid,
        (_, Some(name)) => meta.name.as_str() == name,
        _ => false,
      };
      if matched {
        return Some(meta);
      }
      index += 1;
    }
    None
  }

  fn schema_object(&self, object: &OwnedDatum) -> Option<SchemaId> {
    match object {
      OwnedDatum::Text(text) => {
        let part_li = ident_part_li(text, 1)?;
        self.schema_id_matching(part_li.first()?)
      }
      other => {
        let oid = datum::as_i64(other).and_then(|raw| u32::try_from(raw).ok())?;
        self.schema_by_pg_oid(oid)
      }
    }
  }

  fn function_object(&self, object: &OwnedDatum) -> Option<u32> {
    match object {
      OwnedDatum::Text(text) => self.resolve_reg_id(SqlType::Regproc, text).ok(),
      other => datum::as_i64(other).and_then(|raw| u32::try_from(raw).ok()),
    }
  }

  fn sequence_object(&self, object: &OwnedDatum) -> Option<(SchemaId, String)> {
    match object {
      OwnedDatum::Text(text) => self.sequence_by_name(text),
      other => {
        let oid = datum::as_i64(other).and_then(|raw| u32::try_from(raw).ok())?;
        self.sequence_by_oid(oid)
      }
    }
  }

  /// Bits granted by `INSTEAD OF` triggers of one view.
  fn instead_of_trigger_bits(&self, view: &anydb_plan::ViewMeta) -> i32 {
    let schema_name = self
      .source
      .schema_by_id(self.tenant(), self.db(), view.schema_id)
      .map_or_else(|| String::from("public"), |schema| schema.name.to_string());
    let mut bits = 0;
    for trigger in self.source.trigger_li(self.tenant(), self.db()) {
      if trigger.timing != 'I'
        || trigger.table != view.name.as_str()
        || trigger.schema != schema_name
        || trigger.enabled == 'D'
      {
        continue;
      }
      for event in &trigger.event_li {
        bits |= match event {
          'I' => UPDATABLE_INSERT,
          'U' => UPDATABLE_UPDATE,
          'D' => UPDATABLE_DELETE,
          _ => 0,
        };
      }
    }
    bits
  }
}

/// `INSERT | UPDATE | DELETE` bitmask reported by `pg_relation_is_updatable`.
const UPDATABLE_INSERT: i32 = 8;
const UPDATABLE_UPDATE: i32 = 4;
const UPDATABLE_DELETE: i32 = 16;
const UPDATABLE_ALL: i32 = UPDATABLE_INSERT | UPDATABLE_UPDATE | UPDATABLE_DELETE;

type PrivilegeArgLi<'a> = (Option<&'a OwnedDatum>, &'a OwnedDatum, &'a OwnedDatum);

fn privilege_args<'b>(function: &str, arg_li: &'b [OwnedDatum]) -> Result<PrivilegeArgLi<'b>> {
  match arg_li {
    [object, privilege] => Ok((None, object, privilege)),
    [role, object, privilege] => Ok((Some(role), object, privilege)),
    _ => Err(invalid(function, "expected two or three arguments")),
  }
}

/// Validates a comma-separated privilege list for the target object class.
fn validate_privilege_li(function: &str, raw: &str) -> Result<Vec<String>> {
  let mut out = Vec::new();
  for part in raw.split(',') {
    let token = part.trim().to_ascii_lowercase();
    if token.is_empty() {
      continue;
    }
    let allowed = match function {
      "has_database_privilege" => matches!(
        token.as_str(),
        "connect" | "create" | "temporary" | "temp" | "all" | "all privileges"
      ),
      "has_schema_privilege" => {
        matches!(
          token.as_str(),
          "create" | "usage" | "all" | "all privileges"
        )
      }
      "has_function_privilege" => matches!(token.as_str(), "execute" | "all" | "all privileges"),
      "has_sequence_privilege" => matches!(
        token.as_str(),
        "usage" | "select" | "update" | "all" | "all privileges"
      ),
      "has_parameter_privilege" => matches!(
        token.as_str(),
        "set" | "alter system" | "all" | "all privileges"
      ),
      _ => false,
    };
    if !allowed {
      return Err(invalid(function, "invalid privilege type"));
    }
    if token == "all privileges" {
      out.push(String::from("all"));
    } else {
      out.push(token);
    }
  }
  if out.is_empty() {
    return Err(invalid(function, "privilege list is empty"));
  }
  Ok(out)
}

/// Resolved `(role, object, privilege)` of one table-privilege call.
pub(super) type TablePrivilegeArgLi<'a> = (Option<&'a OwnedDatum>, &'a OwnedDatum, &'a OwnedDatum);

/// Splits the overloaded table-privilege argument forms.
pub(super) fn table_privilege_args<'b>(
  function: &str,
  arg_li: &'b [OwnedDatum],
) -> Result<TablePrivilegeArgLi<'b>> {
  match arg_li {
    [object, privilege] => Ok((None, object, privilege)),
    [object, _column, privilege] if function == "has_column_privilege" => {
      Ok((None, object, privilege))
    }
    [role, object, privilege] => Ok((Some(role), object, privilege)),
    [role, object, _, privilege] if function == "has_column_privilege" => {
      Ok((Some(role), object, privilege))
    }
    _ => Err(invalid(function, "expected two to four arguments")),
  }
}

/// Validates a table or column privilege list.
pub(super) fn validate_table_privilege_li(function: &str, raw: &str) -> Result<Vec<String>> {
  let column_level = function != "has_table_privilege";
  let mut out = Vec::new();
  for part in raw.split(',') {
    let token = part.trim().to_ascii_lowercase();
    if token.is_empty() {
      continue;
    }
    if table_privilege_bit(&token, column_level) == 0 {
      return Err(invalid(function, "invalid privilege type"));
    }
    if token == "all privileges" {
      out.push(String::from("all"));
    } else {
      out.push(token);
    }
  }
  if out.is_empty() {
    return Err(invalid(function, "privilege list is empty"));
  }
  Ok(out)
}

/// Bit of one table privilege token, or zero when the token is invalid.
fn table_privilege_bit(token: &str, column_level: bool) -> u16 {
  if column_level {
    return match token {
      "select" => PRIV_SELECT,
      "insert" => PRIV_INSERT,
      "update" => PRIV_UPDATE,
      "references" => PRIV_REFERENCES,
      "all" | "all privileges" => PRIV_COLUMN_ALL,
      _ => 0,
    };
  }
  match token {
    "select" => PRIV_SELECT,
    "insert" => PRIV_INSERT,
    "update" => PRIV_UPDATE,
    "delete" => PRIV_DELETE,
    "truncate" => PRIV_TRUNCATE,
    "references" => PRIV_REFERENCES,
    "trigger" => PRIV_TRIGGER,
    "all" | "all privileges" => PRIV_ALL,
    _ => 0,
  }
}

/// Whether `user` inherits `target` through the role membership edges.
fn inherits_role(pair_li: &[(String, String)], user: &str, target: &str) -> bool {
  if user == target {
    return true;
  }
  let mut visited = vec![user];
  let mut frontier = vec![user];
  while let Some(current) = frontier.pop() {
    for (role, member) in pair_li {
      if member != current {
        continue;
      }
      if role == target {
        return true;
      }
      if !visited.contains(&role.as_str()) {
        visited.push(role.as_str());
        frontier.push(role.as_str());
      }
    }
  }
  false
}

pub(super) fn invalid(function: &str, reason: &'static str) -> Error {
  Error::InvalidArgument {
    function: String::from(function),
    reason,
  }
}

/// Owning role of one schema-scoped object: its schema owner, or the database
/// owner when the schema row is unavailable.
pub(super) fn schema_owner_id<S: MetaSource>(
  source: &S,
  scope: Scope,
  schema_id: SchemaId,
) -> Option<RoleId> {
  source
    .schema_by_id(scope.tenant, scope.db, schema_id)
    .map(|schema| schema.owner_role_id)
    .or_else(|| {
      source
        .database_by_id(scope.tenant, scope.db)
        .map(|database| database.owner_role_id)
    })
}
