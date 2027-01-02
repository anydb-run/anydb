//! Epoch-cached `pg_catalog` snapshot source assembly.

use std::borrow::Cow;

use anydb_base::{DatabaseId, SQLSTATE_UNDEFINED_SCHEMA, SchemaId};
use anydb_pg_parser::Node;
use anydb_pg_plpgsql::ParamMode;
use anydb_pg_sysview::{
  ANYDB_SCHEMA, ANYDB_SCHEMA_ID, CRON_SCHEMA, CRON_SCHEMA_ID, DefaultAclMeta, INFORMATION_SCHEMA,
  INFORMATION_SCHEMA_ID, PG_CATALOG, PG_CATALOG_SCHEMA_ID,
};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;

use super::*;
use crate::{
  engine::{EngineCtx, ObjAclKind, PgRoleRecord, SysViewSnapKey},
  tier2::{execute_grantee_li, pl_ret_oid_cached},
};

/// Maps a PL/pgSQL parameter mode onto its `pg_proc.proargmodes` character.
fn param_mode_char(mode: ParamMode, table_output: bool) -> char {
  match mode {
    ParamMode::In => 'i',
    ParamMode::Out if table_output => 't',
    ParamMode::Out => 'o',
    ParamMode::InOut => 'b',
    ParamMode::Variadic => 'v',
  }
}

/// Fixed `(name, oid)` pairs of the system schemas.
const SYSTEM_SCHEMA_OID_LI: [(&str, u32); 4] = [
  (PG_CATALOG, schema_pg_oid(PG_CATALOG_SCHEMA_ID)),
  (INFORMATION_SCHEMA, schema_pg_oid(INFORMATION_SCHEMA_ID)),
  (ANYDB_SCHEMA, schema_pg_oid(ANYDB_SCHEMA_ID)),
  (CRON_SCHEMA, schema_pg_oid(CRON_SCHEMA_ID)),
];

/// Schema OID lookup of one snapshot build, resolved once per `pg_catalog` walk.
///
/// Every routine, extension and inheritance row resolves its namespace through
/// this map instead of rescanning `schema_li` per row.
struct SchemaOidMap {
  oid_by_name: HashMap<String, u32>,
  oid_by_lower: HashMap<String, u32>,
}

impl SchemaOidMap {
  /// Indexes the fixed system schemas plus the resident schema list.
  fn build(catalog: &EmbedCatalog) -> Self {
    let cap = catalog
      .schema_li
      .len()
      .saturating_add(SYSTEM_SCHEMA_OID_LI.len());
    let mut oid_by_name: HashMap<String, u32> = HashMap::with_capacity(cap);
    let mut oid_by_lower: HashMap<String, u32> = HashMap::with_capacity(cap);
    for (name, oid) in SYSTEM_SCHEMA_OID_LI {
      oid_by_name.insert(String::from(name), oid);
      oid_by_lower.insert(String::from(name), oid);
    }
    for schema in &catalog.schema_li {
      let oid = schema_pg_oid(schema.schema_id);
      oid_by_name
        .entry(schema.name.as_str().to_owned())
        .or_insert(oid);
      oid_by_lower
        .entry(schema.name.as_str().to_ascii_lowercase())
        .or_insert(oid);
    }
    Self {
      oid_by_name,
      oid_by_lower,
    }
  }

  /// Resolves one schema name without falling back to `public` on missing schemas.
  fn oid_of(&self, name: &str) -> Option<u32> {
    if name.is_empty() {
      return None;
    }
    for &(sys_name, oid) in &SYSTEM_SCHEMA_OID_LI {
      if name.eq_ignore_ascii_case(sys_name) {
        return Some(oid);
      }
    }
    if let Some(&oid) = self.oid_by_name.get(name) {
      return Some(oid);
    }
    self
      .oid_by_lower
      .get(name.to_ascii_lowercase().as_str())
      .copied()
  }
}

/// Resolves the schema name for `schema_id` against system and catalog schemas.
fn schema_name_of_id(catalog: &EmbedCatalog, schema_id: SchemaId) -> Option<&str> {
  if schema_id == PG_CATALOG_SCHEMA_ID {
    return Some(PG_CATALOG);
  }
  if schema_id == INFORMATION_SCHEMA_ID {
    return Some(INFORMATION_SCHEMA);
  }
  if schema_id == ANYDB_SCHEMA_ID {
    return Some(ANYDB_SCHEMA);
  }
  if schema_id == CRON_SCHEMA_ID {
    return Some(CRON_SCHEMA);
  }
  catalog
    .schema_li
    .iter()
    .find(|schema| schema.schema_id == schema_id)
    .map(|schema| schema.name.as_str())
}

/// Resolves a PL/pgSQL parameter type string to its PostgreSQL `pg_type.oid`.
///
/// Checks built-in scalar/array types, `%ROWTYPE` composite markers, and
/// catalog enum scalar/array types, failing closed on unknown type names.
fn resolve_pl_param_pg_oid(catalog: &EmbedCatalog, raw: &str) -> Option<u32> {
  if let Some((ty, elem)) = resolve_exact_type_and_elem(raw) {
    return Some(type_pg_oid(ty, elem));
  }
  let trimmed = raw.trim();
  if trimmed
    .to_ascii_lowercase()
    .strip_suffix("rowtype")
    .is_some_and(|prefix| prefix.trim_end().ends_with('%'))
  {
    return Some(OidMap::oid(SqlType::Record).0);
  }
  let parsed = anydb_pg_parser::parse_type(raw).ok()?;
  let ty = parsed.type_name();
  let mut part_li = Vec::new();
  for &id in parsed.arena().list_slice(ty.name) {
    let Node::Ident(ident) = parsed.arena().node(id) else {
      return None;
    };
    part_li.push(ident.as_str());
  }
  let (schema_filter, type_ident) = match part_li.as_slice() {
    [name] => (None, *name),
    [schema, name] => (Some(*schema), *name),
    _ => return None,
  };
  let mut is_array = ty.array_dim > 0;
  let lookup_name = if !is_array && let Some(stripped) = type_ident.strip_prefix('_') {
    is_array = true;
    stripped
  } else {
    type_ident
  };
  let schema_matches = |schema_id: SchemaId| match schema_filter {
    None => true,
    Some(target) => {
      schema_name_of_id(catalog, schema_id).is_some_and(|name| name.eq_ignore_ascii_case(target))
    }
  };
  catalog
    .enum_li
    .iter()
    .find(|item| {
      item.name.as_str().eq_ignore_ascii_case(lookup_name) && schema_matches(item.schema_id)
    })
    .map(|item| {
      if is_array {
        item.array_oid
      } else {
        item.pg_oid
      }
    })
}

pub(super) fn build_snapshot_source<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  auth: &SessionIdentity,
  catalog: &EmbedCatalog,
) -> PgResult<SnapshotSource> {
  let org_id = OrgId::new(auth.tenant_id.get());
  let db_id = DatabaseId::new(auth.db_id.get());
  let role_id = RoleId::new(auth.principal_id.get());
  let dir = engine.catalog.dir.borrow();
  let schema_oids = SchemaOidMap::build(catalog);
  let source = SnapshotSource::from_shared(
    org_id,
    Rc::clone(&catalog.db_li),
    Rc::clone(&catalog.schema_li),
    Rc::clone(&catalog.table_li),
    Rc::clone(&catalog.view_li),
    Rc::clone(&catalog.sequence_li),
    Rc::clone(&catalog.enum_li),
  )
  .with_catalog_epoch(engine.db_epoch(org_id, db_id));
  let role_member_li: Vec<(String, String)> = catalog
    .role_member_li
    .iter()
    .map(|(grant, member)| (grant.to_string(), member.to_string()))
    .collect();
  let role_oid: HashMap<_, _> = catalog
    .role_li
    .iter()
    .map(|role| (role.role_id, role.pg_oid))
    .collect();
  let edges = catalog
    .role_edge_li
    .iter()
    .filter_map(|edge| {
      Some(anydb_pg_sysview::PgRoleEdge {
        role: *role_oid.get(&edge.role_id)?,
        member: *role_oid.get(&edge.member_id)?,
        grantor: role_oid.get(&edge.grantor_id).copied(),
        admin: edge.admin_option,
        inherit: edge.inherit_option,
        can_set: edge.set_option,
      })
    })
    .collect();
  let mut source = source
    .with_role_member_li(role_member_li)
    .with_role_edge_li(edges)
    .with_db_grant_set(Rc::clone(&catalog.db_grant_set));
  for view in dir.view_li(org_id, db_id) {
    source = source.with_view_definition(view.meta.view_id, view.query_sql.clone());
  }
  let (ext_meta_li, avail_meta_li, ext_func_li, ext_installed_li) = {
    let reg = engine.plugin.reg.borrow();
    let installed_li = engine
      .plugin
      .host
      .installed_extension_li(&reg, org_id, db_id);
    let owner_oid = u32::try_from(role_id.get()).unwrap_or(10);
    let mut ext_meta_li = Vec::with_capacity(installed_li.len());
    for ext in &installed_li {
      let schema_oid = if let Some(oid) = schema_oids.oid_of(&ext.schema) {
        oid
      } else if engine
        .plugin
        .host
        .ext_meta_of(org_id, db_id, &ext.name)
        .is_none()
      {
        // Unpersisted core-wide preinstalled plugins may declare a manifest
        // schema that has not been created in this database; keep InvalidOid.
        0
      } else {
        return Err(pg_error(
          SQLSTATE_UNDEFINED_SCHEMA,
          format!(
            "extension \"{}\" references missing schema \"{}\"",
            ext.name, ext.schema
          ),
        ));
      };
      ext_meta_li.push(ExtensionMeta {
        oid: ext.oid,
        name: ext.name.clone(),
        owner: owner_oid,
        schema_oid,
        relocatable: ext.relocatable,
        version: ext.version.clone(),
      });
    }
    let avail_meta_li: Vec<AvailableExtensionMeta> = engine
      .plugin
      .host
      .available_extension_li(&reg)?
      .into_iter()
      .map(|ext| AvailableExtensionMeta {
        name: ext.name,
        default_version: ext.default_version,
        installed_version: ext.installed_version,
        comment: ext.comment,
      })
      .collect();
    let scope = engine.plugin_scope_for_tenant(auth.tenant_id, db_id);
    let ext_func_li = reg.all_func_li_in(scope);
    (ext_meta_li, avail_meta_li, ext_func_li, installed_li)
  };
  let mut used_routine_oids: HashSet<u32> = HashSet::default();
  for table in &catalog.table_li {
    used_routine_oids.insert(table.meta.pg_oid);
    for index in &table.meta.index_li {
      used_routine_oids.insert(index.pg_oid);
    }
  }
  for view in &catalog.view_li {
    used_routine_oids.insert(view.view_id);
  }
  for seq in &catalog.sequence_li {
    used_routine_oids.insert(seq.pg_oid.get());
  }
  for ext in &ext_meta_li {
    used_routine_oids.insert(ext.oid);
  }
  let mut routine_li: Vec<RoutineMeta> = Vec::new();
  for routine in engine.tier2.sql_function_li(org_id, db_id) {
    let sig_text = routine.sig_text();
    let namespace_oid = schema_oids.oid_of(&routine.schema).ok_or_else(|| {
      pg_error(
        SQLSTATE_UNDEFINED_SCHEMA,
        format!(
          "routine \"{}\" references missing schema \"{}\"",
          routine.name, routine.schema
        ),
      )
    })?;
    let arg_ty_li = routine.pg_arg_oid_li();
    let rettype = routine.pg_ret_oid();
    let (all_arg_ty_li, all_arg_name_li, arg_mode_li) = if routine.out_col_li.is_empty() {
      (Vec::new(), routine.arg_name_li.clone(), Vec::new())
    } else {
      let mut out_ty = Vec::with_capacity(arg_ty_li.len() + routine.out_col_li.len());
      out_ty.extend_from_slice(&arg_ty_li);
      let mut out_names = Vec::with_capacity(routine.arg_name_li.len() + routine.out_col_li.len());
      out_names.extend_from_slice(&routine.arg_name_li);
      let mut out_modes = Vec::with_capacity(arg_ty_li.len() + routine.out_col_li.len());
      out_modes.resize(arg_ty_li.len(), 'i');
      for (name, out_ty_item) in &routine.out_col_li {
        out_ty.push(OidMap::oid(*out_ty_item).0);
        out_names.push(name.clone());
        out_modes.push('t');
      }
      (out_ty, out_names, out_modes)
    };
    let mut execute_li = execute_grantee_li(engine, org_id, db_id, &sig_text);
    if let Some(owner) = engine.tier2.routine_owner_of(org_id, db_id, &sig_text)
      && !execute_li.contains(&owner)
    {
      execute_li.push(owner);
    }
    let oid = match engine
      .tier2
      .routine_meta_of(org_id, db_id, &sig_text)
      .and_then(|(_, raw_id)| nonzero_u32(raw_id))
    {
      Some(persisted) => {
        used_routine_oids.insert(persisted);
        persisted
      }
      None => alloc_noncolliding_oid(&mut used_routine_oids, sig_text.as_bytes()),
    };
    routine_li.push(RoutineMeta {
      oid,
      name: routine.name,
      namespace_oid,
      arg_ty_li,
      all_arg_ty_li,
      arg_mode_li,
      arg_name_li: all_arg_name_li,
      arg_default_li: Vec::new(),
      narg_defaults: 0,
      config_li: Vec::new(),
      rettype,
      kind: 'f',
      retset: routine.returns_set,
      volatile: routine.volatile,
      strict: routine.strict,
      secdef: routine.security_definer,
      lang: 14,
      src: routine.body,
      execute_grantee_li: execute_li,
    });
  }
  for (sig, func) in engine.tier2.pl_function_entry_li(org_id, db_id) {
    let namespace_oid = schema_oids.oid_of(&sig.schema).ok_or_else(|| {
      pg_error(
        SQLSTATE_UNDEFINED_SCHEMA,
        format!(
          "routine \"{}\" references missing schema \"{}\"",
          sig.name, sig.schema
        ),
      )
    })?;
    let arg_ty_li = sig
      .arg_ty_li
      .iter()
      .map(|(ty, elem)| type_pg_oid(*ty, *elem))
      .collect();
    let all_arg_name_li: Vec<String> = func
      .param_li
      .iter()
      .map(|p| p.name.clone().unwrap_or_default())
      .collect();
    let volatile = match func.volatility {
      Volatility::Immutable => 'i',
      Volatility::Stable => 's',
      Volatility::Volatile => 'v',
    };
    let kind = if matches!(func.kind, FunctionKind::Procedure) {
      'p'
    } else {
      'f'
    };
    let retset = matches!(func.ret, RetKind::SetOfScalar | RetKind::Table);
    let rettype = pl_ret_oid_cached(&engine.tier2, &func.source, func.ret);
    let sig_text = sig.sig_text();
    let mut execute_li = execute_grantee_li(engine, org_id, db_id, &sig_text);
    if let Some(owner) = engine.tier2.routine_owner_of(org_id, db_id, &sig_text)
      && !execute_li.contains(&owner)
    {
      execute_li.push(owner);
    }
    let mut all_arg_ty_li = Vec::with_capacity(func.param_li.len());
    let mut arg_mode_li = Vec::with_capacity(func.param_li.len());
    for param in &func.param_li {
      let param_oid = resolve_pl_param_pg_oid(catalog, &param.type_name).ok_or_else(|| {
        pg_error(
          "42704",
          format!(
            "PL/pgSQL function \"{}\" parameter type \"{}\" does not exist",
            sig.name, param.type_name
          ),
        )
      })?;
      all_arg_ty_li.push(param_oid);
      arg_mode_li.push(param_mode_char(param.mode, func.ret == RetKind::Table));
    }
    // PostgreSQL leaves `proallargtypes` NULL when every parameter is `IN`.
    if arg_mode_li.iter().all(|mode| *mode == 'i') {
      all_arg_ty_li.clear();
      arg_mode_li.clear();
    }
    let oid = match engine
      .tier2
      .routine_meta_of(org_id, db_id, &sig_text)
      .and_then(|(_, raw_id)| nonzero_u32(raw_id))
    {
      Some(persisted) => {
        used_routine_oids.insert(persisted);
        persisted
      }
      None => alloc_noncolliding_oid(&mut used_routine_oids, sig_text.as_bytes()),
    };
    routine_li.push(RoutineMeta {
      oid,
      name: sig.name,
      namespace_oid,
      arg_ty_li,
      all_arg_ty_li,
      arg_mode_li,
      arg_name_li: all_arg_name_li,
      arg_default_li: Vec::new(),
      narg_defaults: i16::try_from(
        func
          .param_li
          .iter()
          .filter(|param| param.has_default)
          .count(),
      )
      .unwrap_or(i16::MAX),
      config_li: Vec::new(),
      rettype,
      kind,
      retset,
      volatile,
      strict: func.strict,
      secdef: func.security_definer,
      lang: 9_020,
      src: func.body_src,
      execute_grantee_li: execute_li,
    });
  }
  let mut ext_schema_by_func: HashMap<&str, (&str, bool)> = HashMap::default();
  for ext in &ext_installed_li {
    let is_persisted = engine
      .plugin
      .host
      .ext_meta_of(org_id, db_id, &ext.name)
      .is_some();
    for func_name in ext.func_name_li.iter() {
      ext_schema_by_func
        .entry(func_name.as_str())
        .or_insert((ext.schema.as_str(), is_persisted));
    }
  }
  for func in ext_func_li {
    let (schema_name, namespace_oid, c_persisted_oid) =
      if let Some(&(ext_schema, is_persisted)) = ext_schema_by_func.get(func.name.as_ref()) {
        let oid = if let Some(oid) = schema_oids.oid_of(ext_schema) {
          oid
        } else if !is_persisted {
          0
        } else {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_SCHEMA,
            format!(
              "extension function \"{}\" references missing schema \"{}\"",
              func.name, ext_schema
            ),
          ));
        };
        (Cow::Borrowed(ext_schema), oid, None)
      } else if let Some((schema_id, object_id)) =
        engine.plugin.host.c_func_meta_of(org_id, db_id, &func.name)
      {
        let resolved_name = schema_name_of_id(catalog, schema_id).ok_or_else(|| {
          pg_error(
            SQLSTATE_UNDEFINED_SCHEMA,
            format!(
              "C function \"{}\" references missing schema id {}",
              func.name,
              schema_id.get()
            ),
          )
        })?;
        (
          Cow::Borrowed(resolved_name),
          schema_pg_oid(schema_id),
          nonzero_u32(object_id),
        )
      } else {
        // Direct host/internal plugin functions registered without an extension
        // or `CREATE FUNCTION ... LANGUAGE C` metadata row keep `InvalidOid`.
        (Cow::Borrowed(""), 0, None)
      };
    let arg_ty_li: Vec<u32> = func.arg_ty_li.iter().map(|t| OidMap::oid(*t).0).collect();
    let volatile = match func.volatility {
      PluginVolatility::Immutable => 'i',
      PluginVolatility::Stable => 's',
      PluginVolatility::Volatile => 'v',
    };
    let mut sig_tag = format!("routine.ext.{}.{}(", schema_name, func.name);
    for (idx, oid) in arg_ty_li.iter().enumerate() {
      if idx != 0 {
        sig_tag.push(',');
      }
      sig_tag.push_str(&oid.to_string());
    }
    sig_tag.push(')');
    let oid = match c_persisted_oid {
      Some(persisted) => {
        used_routine_oids.insert(persisted);
        persisted
      }
      None => alloc_noncolliding_oid(&mut used_routine_oids, sig_tag.as_bytes()),
    };
    routine_li.push(RoutineMeta {
      oid,
      name: func.name.to_string(),
      namespace_oid,
      arg_ty_li,
      all_arg_ty_li: Vec::new(),
      arg_mode_li: Vec::new(),
      arg_name_li: Vec::new(),
      arg_default_li: Vec::new(),
      narg_defaults: 0,
      config_li: Vec::new(),
      rettype: OidMap::oid(func.ret_ty).0,
      kind: 'f',
      retset: func.returns_set(),
      volatile,
      strict: func.strict,
      secdef: false,
      lang: 13,
      src: func.name.to_string(),
      execute_grantee_li: Vec::new(),
    });
  }
  let mut inherit_li: Vec<(u32, u32, i32, bool)> = Vec::new();
  let mut table_oid_by_id: Option<HashMap<u64, u32>> = None;
  for table in catalog.table_li.iter() {
    let children = engine
      .tier2
      .partition_child_li(org_id, db_id, table.meta.table_id);
    if children.is_empty() {
      continue;
    }
    let oid_map = table_oid_by_id.get_or_insert_with(|| {
      catalog
        .table_li
        .iter()
        .map(|entry| (entry.meta.table_id.get(), entry.meta.pg_oid))
        .collect()
    });
    for (slot, route) in children.iter().enumerate() {
      if let Some(child_oid) = oid_map.get(&route.table_id) {
        inherit_li.push((
          *child_oid,
          table.meta.pg_oid,
          i32::try_from(slot + 1).unwrap_or(i32::MAX),
          false,
        ));
      }
    }
  }
  {
    let acl = engine.catalog.acl.borrow();
    for table in &catalog.table_li {
      if !table.fk_li.is_empty()
        && let Some(embed) = dir.table_by_id(org_id, db_id, table.meta.table_id)
      {
        for &(con_oid, idx_oid, is_pk) in &embed.fk_conindid_li {
          source.push_fk_conindid(db_id, table.meta.table_id, con_oid, idx_oid, is_pk);
        }
      }
      for grant in acl.table_acl_grant_li(org_id, db_id, table.meta.table_id) {
        source.push_table_acl_grant(
          db_id,
          table.meta.table_id,
          (
            grant.role_id,
            grant.bits,
            grant.grant_option_bits,
            grant.grantor,
          ),
        );
      }
      for col_id in acl.table_col_acl_ids(org_id, db_id, table.meta.table_id) {
        for grant in acl.col_acl_grant_li(org_id, db_id, table.meta.table_id, col_id) {
          source.push_col_acl_grant(
            db_id,
            table.meta.table_id,
            col_id,
            (
              grant.role_id,
              grant.bits,
              grant.grant_option_bits,
              grant.grantor,
            ),
          );
        }
      }
    }
    for db in &catalog.db_li {
      for grant in acl.obj_acl_grant_li(org_id, db.db_id, ObjAclKind::Database, db.db_id.get()) {
        source.push_obj_acl_grant(
          db.db_id,
          ObjAclKind::Database.tag(),
          db.db_id.get(),
          (
            grant.role_id,
            grant.bits,
            grant.grant_option_bits,
            grant.grantor,
          ),
        );
      }
    }
    for item in acl.db_obj_acl_li(org_id, db_id) {
      source.mark_obj_acl_explicit(db_id, item.kind.tag(), item.obj_id);
      for grant in item.grant_li {
        source.push_obj_acl_grant(
          db_id,
          item.kind.tag(),
          item.obj_id,
          (
            grant.role_id,
            grant.bits,
            grant.grant_option_bits,
            grant.grantor,
          ),
        );
      }
    }
    for item in acl.db_obj_owner_li(org_id, db_id) {
      source.set_obj_owner(db_id, item.kind.tag(), item.obj_id, item.owner_role_id);
    }
    for (role, db, setting) in acl.role_setting_iter(org_id) {
      let mut config = Vec::with_capacity(2);
      if let Some((_, target)) = &setting.target {
        config.push(format!("role={target}"));
      }
      if let Some(path) = &setting.search_path {
        config.push(format!("search_path={path}"));
      }
      source.push_role_setting(role, db, config);
    }
    for item in acl.default_acl_entry_li(org_id, db_id) {
      source.push_default_acl(
        db_id,
        DefaultAclMeta {
          owner_id: item.owner_id,
          schema_id: item.schema_id,
          obj_kind: item.obj_kind,
          grantee_id: item.grantee_id,
          bits: item.bits,
        },
      );
    }
  }
  Ok(
    source
      .with_inherit_li_for(db_id, inherit_li)
      .with_role_li(
        catalog
          .role_li
          .iter()
          .map(PgRoleRecord::to_pg_role_meta)
          .collect(),
      )
      .with_trigger_li(catalog.trigger_li.clone())
      .with_publication_li(catalog.publication_li.clone())
      .with_subscription_li(catalog.subscription_li.clone())
      .with_replication_slot_li(catalog.replication_slot_li.clone())
      .with_extension_li(ext_meta_li)
      .with_available_extension_li(avail_meta_li)
      .with_routine_li(routine_li),
  )
}

/// Returns an epoch-cached shared [`SnapshotSource`] for `catalog`, rebuilding
/// only when one of the governing catalog, ACL, routine, partition, or plugin epochs changed.
pub(super) fn cached_snapshot_source<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  auth: &SessionIdentity,
  catalog: &EmbedCatalog,
) -> PgResult<Rc<SnapshotSource>> {
  if !catalog.is_shared {
    return Ok(Rc::new(build_snapshot_source(engine, auth, catalog)?));
  }
  let org_id = OrgId::new(auth.tenant_id.get());
  let db_id = DatabaseId::new(auth.db_id.get());
  let role_id = RoleId::new(auth.principal_id.get());
  let (routine_epoch, part_epoch) = engine.tier2.sysview_epoch();
  let key = SysViewSnapKey {
    org_id,
    db_id,
    role_id,
    catalog_epoch: engine.db_epoch(org_id, db_id),
    acl_epoch: engine.catalog.acl.borrow().epoch(),
    routine_epoch,
    part_epoch,
    plugin_epoch: engine.plugin.host.epoch(),
  };
  if let Some(cached) = engine.catalog.sysview_snap_cache.get(&key) {
    return Ok(cached);
  }
  let built = Rc::new(build_snapshot_source(engine, auth, catalog)?);
  if let Err(err) =
    engine
      .catalog
      .sysview_snap_cache
      .insert(key, Rc::clone(&built), catalog.approx_bytes())
  {
    log::debug!("sysview snapshot cache insert skipped: {err:?}");
  }
  Ok(built)
}
