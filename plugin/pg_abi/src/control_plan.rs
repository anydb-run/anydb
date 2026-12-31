//! Control manifest planning, extension install/upgrade orchestration, and `CREATE TYPE` extraction.

use std::{borrow::Cow, fs::read_to_string, path::PathBuf, rc::Rc};

use anydb_plugin_core::{InstallExtOpt, InstalledExtension, PluginRegistry, normalize_ext_name};
use anydb_spi_plugin::{PluginHost, PluginTypeDef};
use anydb_spi_type::SqlType;
use ihash::{HashMap, HashMapExt};

use crate::{
  PgAbiHost,
  control::{
    ControlInstallPlanInput, ControlInstallReq, ControlUpdatePlanInput, ControlUpdateReq, PgControl,
  },
  error::{AbiError, Result},
  install_diff::{
    new_function_contribution, new_guc_contribution, new_index_am_contribution, new_op_contribution,
  },
  script::{find_upgrade_chain, load_install_script, prepare_script_stmt_li, validate_pg_ident},
};

/// Parsed `.control` metadata and SQL installation statements ready for async execution.
#[derive(Debug, Clone)]
pub struct PreparedControlInstall {
  /// Normalized extension name.
  pub name: String,
  /// Resolved target schema name.
  pub schema: String,
  /// Resolved extension version.
  pub version: String,
  /// Whether schema relocation is permitted.
  pub relocatable: bool,
  /// Extension comment.
  pub comment: String,
  /// Prerequisite extension names.
  pub require_li: Vec<String>,
  /// Parsed SQL statements to execute in order.
  pub stmt_li: Vec<String>,
}

impl PgAbiHost {
  /// Parses `.control` and installation `--ver.sql` statements without holding mutable borrows.
  fn resolve_control_plan(&self, req: ControlInstallReq<'_>) -> Result<(PgControl, String)> {
    resolve_control_plan_in_dirs(req.name, req.schema, &self.control_dir_li)
  }

  /// Prepares install script statements without executing them.
  pub fn prepare_control_install(
    &self,
    req: ControlInstallReq<'_>,
    registry: &PluginRegistry,
  ) -> Result<PreparedControlInstall> {
    let (ctrl, schema) = self.resolve_control_plan(req)?;
    let dep_schema_map = build_dep_schema_map(&ctrl.require_li, registry);
    prepare_install_with_map(
      &ctrl,
      req.version,
      schema,
      &self.lib_dir_li,
      &dep_schema_map,
    )
  }

  /// Prepares upgrade script statements (`ALTER EXTENSION name UPDATE [TO ver]`).
  pub fn prepare_control_update(
    &self,
    req: ControlUpdateReq<'_>,
    registry: &PluginRegistry,
  ) -> Result<(String, Vec<String>)> {
    validate_pg_ident(req.schema, "schema")?;
    let ctrl = self.find_control(req.name)?.ok_or_else(|| {
      AbiError::ControlParse(format!("extension \"{}\" control file not found", req.name))
    })?;
    let dep_schema_map = build_dep_schema_map(&ctrl.require_li, registry);
    prepare_update_with_map(
      &ctrl,
      req.from_ver,
      req.to_ver,
      req.schema,
      &self.lib_dir_li,
      &dep_schema_map,
    )
  }

  /// Installs a `.control` + `--ver.sql` native extension by running its SQL installation statements
  /// through `host` and recording it in `registry`.
  pub fn install_control_extension<H: PluginHost>(
    &mut self,
    req: ControlInstallReq<'_>,
    host: &mut H,
    registry: &mut PluginRegistry,
  ) -> Result<InstalledExtension> {
    let mut stack = Vec::new();
    self.install_control_extension_inner(req, host, registry, &mut stack)
  }

  /// Recursive install body tracking the prerequisite chain to reject dependency cycles.
  fn install_control_extension_inner<H: PluginHost>(
    &mut self,
    req: ControlInstallReq<'_>,
    host: &mut H,
    registry: &mut PluginRegistry,
    stack: &mut Vec<String>,
  ) -> Result<InstalledExtension> {
    let key = normalize_ext_name(req.name);
    if stack.iter().any(|name| name == &key) {
      return Err(AbiError::ControlParse(format!(
        "dependency cycle detected while installing \"{key}\": {}",
        stack.join(" -> ")
      )));
    }
    stack.push(key);
    let result = self.install_control_extension_body(req, host, registry, stack);
    stack.pop();
    result
  }

  fn install_control_extension_body<H: PluginHost>(
    &mut self,
    req: ControlInstallReq<'_>,
    host: &mut H,
    registry: &mut PluginRegistry,
    stack: &mut Vec<String>,
  ) -> Result<InstalledExtension> {
    let (ctrl, schema) = self.resolve_control_plan(req)?;
    for dep in &ctrl.require_li {
      if !registry.is_installed(dep) {
        if req.cascade {
          if registry.has_builtin(dep) {
            registry
              .install_builtin_with_host(
                dep,
                InstallExtOpt {
                  schema: Some(&schema),
                  version: None,
                  if_not_exists: true,
                  cascade: true,
                },
                Some(&mut *host),
              )
              .map_err(AbiError::from)?;
          } else {
            self.install_control_extension_inner(
              ControlInstallReq {
                name: dep,
                schema: Some(&schema),
                version: None,
                cascade: true,
              },
              host,
              registry,
              stack,
            )?;
          }
        } else {
          return Err(AbiError::ControlParse(format!(
            "required extension \"{dep}\" is not installed"
          )));
        }
      }
    }

    let dep_schema_map = build_dep_schema_map(&ctrl.require_li, registry);
    let (version, stmt_li) = load_install_script(
      &ctrl,
      req.version,
      &schema,
      &self.lib_dir_li,
      &dep_schema_map,
    )?;

    let scope = registry.active_scope();
    // Snapshot the explicit view only: the preinstalled catalog never changes
    // during an install, and excluding it keeps a new overload that matches a
    // preinstalled signature visible to the diff.
    let before_func_li = registry.explicit_func_li_in(scope);
    let before_op_li = registry.explicit_op_li_in(scope);
    let before_guc_li = registry.explicit_guc_def_li_in(scope);
    let before_am_li = registry.explicit_index_am_li_in(scope);
    let type_def_li = parse_created_type_li(&stmt_li);

    for stmt in stmt_li {
      host.exec_sql(&stmt, false, 0).map_err(AbiError::from)?;
    }

    for ty in &type_def_li {
      registry.register_type(ty.clone());
    }

    let (new_func_li, new_sig_li) =
      new_function_contribution(&before_func_li, &registry.explicit_func_li_in(scope));
    let op_def_li = new_op_contribution(&before_op_li, &registry.explicit_op_li_in(scope));
    let guc_name_li = new_guc_contribution(&before_guc_li, &registry.explicit_guc_def_li_in(scope));
    let index_am_li =
      new_index_am_contribution(&before_am_li, &registry.explicit_index_am_li_in(scope));

    let type_name_li: Vec<String> = type_def_li.iter().map(|ty| ty.name.to_string()).collect();
    let ext = InstalledExtension {
      oid: 0,
      name: normalize_ext_name(&ctrl.name),
      schema,
      version,
      relocatable: ctrl.relocatable,
      comment: ctrl.comment,
      from_native_abi: true,
      func_name_li: Rc::from(new_func_li),
      func_sig_li: Rc::from(new_sig_li),
      type_name_li: Rc::from(type_name_li),
      op_def_li: Rc::from(op_def_li.into_iter().map(Rc::new).collect::<Vec<_>>()),
      guc_name_li: Rc::from(guc_name_li),
      index_am_li: Rc::from(index_am_li),
      require_li: Rc::from(ctrl.require_li),
    };
    let oid = registry.record_installed(ext.clone())?;
    Ok(InstalledExtension { oid, ..ext })
  }

  /// Runs an extension upgrade script chain (`ALTER EXTENSION name UPDATE [TO ver]`).
  pub fn update_control_extension<H: PluginHost + ?Sized>(
    &mut self,
    req: ControlUpdateReq<'_>,
    host: &mut H,
    registry: &PluginRegistry,
  ) -> Result<String> {
    let (dest, stmt_li) = self.prepare_control_update(req, registry)?;
    for stmt in stmt_li {
      host.exec_sql(&stmt, false, 0).map_err(AbiError::from)?;
    }
    Ok(dest)
  }
}

fn build_dep_schema_map(
  require_li: &[String],
  registry: &PluginRegistry,
) -> HashMap<String, String> {
  let mut dep_schema_map = HashMap::new();
  for dep in require_li {
    if let Some(ext) = registry.installed(dep) {
      dep_schema_map.insert(dep.clone(), ext.schema.clone());
      dep_schema_map.insert(ext.name.clone(), ext.schema.clone());
    }
  }
  dep_schema_map
}

fn build_dep_schema_map_from_pairs(
  require_li: &[String],
  dep_schema_li: &[(String, String)],
) -> HashMap<String, String> {
  let mut dep_schema_map = HashMap::new();
  for dep in require_li {
    let norm_dep = normalize_ext_name(dep);
    if let Some((_, schema)) = dep_schema_li
      .iter()
      .find(|(name, _)| normalize_ext_name(name) == norm_dep)
    {
      dep_schema_map.insert(dep.clone(), schema.clone());
      dep_schema_map.insert(norm_dep, schema.clone());
    }
  }
  dep_schema_map
}

fn resolve_control_plan_in_dirs(
  name: &str,
  req_schema: Option<&str>,
  control_dir_li: &[PathBuf],
) -> Result<(PgControl, String)> {
  let ctrl = PgControl::find(name, control_dir_li)?
    .ok_or_else(|| AbiError::ControlParse(format!("extension \"{name}\" is not available")))?;
  let schema = req_schema
    .map(str::to_owned)
    .or_else(|| ctrl.schema.clone())
    .unwrap_or_else(|| String::from("public"));
  validate_pg_ident(&schema, "schema").map_err(|err| AbiError::ControlParse(err.to_string()))?;
  // A non-relocatable extension can only be installed in its declared schema.
  if !ctrl.relocatable
    && let Some(requested) = req_schema
    && ctrl
      .schema
      .as_deref()
      .is_some_and(|declared| declared != requested)
  {
    return Err(AbiError::ControlParse(format!(
      "extension \"{name}\" is not relocatable and must use schema \"{}\"",
      ctrl.schema.as_deref().unwrap_or("public")
    )));
  }
  Ok((ctrl, schema))
}

fn prepare_install_with_map(
  ctrl: &PgControl,
  version: Option<&str>,
  schema: String,
  lib_dir_li: &[PathBuf],
  dep_schema_map: &HashMap<String, String>,
) -> Result<PreparedControlInstall> {
  let (resolved_ver, stmt_li) =
    load_install_script(ctrl, version, &schema, lib_dir_li, dep_schema_map)?;
  Ok(PreparedControlInstall {
    name: normalize_ext_name(&ctrl.name),
    schema,
    version: resolved_ver,
    relocatable: ctrl.relocatable,
    comment: ctrl.comment.clone(),
    require_li: ctrl.require_li.clone(),
    stmt_li,
  })
}

fn prepare_update_with_map(
  ctrl: &PgControl,
  from_ver: &str,
  to_ver: Option<&str>,
  schema: &str,
  lib_dir_li: &[PathBuf],
  dep_schema_map: &HashMap<String, String>,
) -> Result<(String, Vec<String>)> {
  let dest = to_ver.unwrap_or(&ctrl.default_version);
  let chain = find_upgrade_chain(&ctrl.script_dir(), &ctrl.name, Some(from_ver), dest)?;
  let mut stmt_li = Vec::new();
  for step_path in chain {
    let raw = read_to_string(&step_path)?;
    stmt_li.extend(prepare_script_stmt_li(
      &raw,
      ctrl,
      schema,
      lib_dir_li,
      dep_schema_map,
    )?);
  }
  Ok((dest.to_owned(), stmt_li))
}

/// Resolves and parses a `.control` + install script bundle from owned `Send` inputs.
pub fn prepare_control_install_from_input(
  input: ControlInstallPlanInput,
) -> Result<PreparedControlInstall> {
  let (ctrl, schema) =
    resolve_control_plan_in_dirs(&input.name, input.schema.as_deref(), &input.control_dir_li)?;
  let dep_schema_map = build_dep_schema_map_from_pairs(&ctrl.require_li, &input.dep_schema_li);
  prepare_install_with_map(
    &ctrl,
    input.version.as_deref(),
    schema,
    &input.lib_dir_li,
    &dep_schema_map,
  )
}

/// Resolves and parses an extension upgrade chain from owned `Send` inputs.
pub fn prepare_control_update_from_input(
  input: ControlUpdatePlanInput,
) -> Result<(String, Vec<String>)> {
  validate_pg_ident(&input.schema, "schema")?;
  let ctrl = PgControl::find(&input.name, &input.control_dir_li)?.ok_or_else(|| {
    AbiError::ControlParse(format!(
      "extension \"{}\" control file not found",
      input.name
    ))
  })?;
  let dep_schema_map = build_dep_schema_map_from_pairs(&ctrl.require_li, &input.dep_schema_li);
  prepare_update_with_map(
    &ctrl,
    &input.from_ver,
    input.to_ver.as_deref(),
    &input.schema,
    &input.lib_dir_li,
    &dep_schema_map,
  )
}

/// Extracts `CREATE TYPE` declarations from an extension install script so the registry can
/// describe the extension's SQL types (`citext`, `ltree`, `ean13`, ...).
fn parse_created_type_li(stmt_li: &[String]) -> Vec<PluginTypeDef> {
  let mut type_li: Vec<PluginTypeDef> = Vec::new();
  for stmt in stmt_li {
    let Some(def) = parse_created_type_def(stmt) else {
      continue;
    };
    match type_li.iter_mut().find(|prev| prev.name == def.name) {
      // A shell `CREATE TYPE name;` precedes the full definition; keep the richer record.
      Some(existing) if def.input_func.is_some() => *existing = def,
      Some(_) => {}
      None => type_li.push(def),
    }
  }
  type_li
}

/// Parses one `CREATE TYPE name (...)` / shell `CREATE TYPE name;` statement.
///
/// Custom extension types are mapped onto the closest host storage type: `LIKE = int8`
/// becomes [`SqlType::Int8`], every other declaration stays [`SqlType::Text`] (the varlena
/// family used by `ltree`, `citext`, and `hstore`).
#[must_use]
pub fn parse_created_type_def(stmt: &str) -> Option<PluginTypeDef> {
  const PREFIX: &str = "create type ";
  let trimmed = stmt.trim_start();
  let lower = trimmed.to_ascii_lowercase();
  if !lower.starts_with(PREFIX) {
    return None;
  }
  let rest = trimmed.get(PREFIX.len()..)?;
  let rest_lower = lower.get(PREFIX.len()..).unwrap_or_default();
  let name = parse_identifier(rest, 0)?.to_ascii_lowercase();
  if name.is_empty() {
    return None;
  }
  let base_ty = if lower.contains("like = pg_catalog.int8") || lower.contains("like = int8") {
    SqlType::Int8
  } else {
    SqlType::Text
  };
  Some(PluginTypeDef {
    case_insensitive: name == "citext",
    input_func: type_routine_name(rest, rest_lower, "input").map(Cow::Owned),
    output_func: type_routine_name(rest, rest_lower, "output").map(Cow::Owned),
    base_ty,
    name: Cow::Owned(name),
  })
}

/// Reads `KEY = routine` from a `CREATE TYPE (...)` option list with word boundaries.
fn type_routine_name(original: &str, lower: &str, key: &str) -> Option<String> {
  let key_pos = find_word(lower, key)?;
  let after_key = lower.get(key_pos + key.len()..)?;
  let eq_pos = after_key.find('=')?;
  let value_start = key_pos + key.len() + eq_pos + 1;
  let value_offset = original.get(..value_start)?.len();
  // `to_ascii_lowercase` preserves byte offsets, so the original can be sliced at the same point.
  let tail = original.get(value_offset..)?;
  let skip = tail.len() - tail.trim_start().len();
  let ident = parse_identifier(tail, skip)?;
  (!ident.is_empty()).then(|| ident.to_ascii_lowercase())
}

/// Parses an identifier at `offset`, stripping a schema qualifier and double quotes.
fn parse_identifier(text: &str, offset: usize) -> Option<&str> {
  let rest = text.get(offset..)?.trim_start();
  let raw = if let Some(stripped) = rest.strip_prefix('"') {
    &stripped[..stripped.find('"')?]
  } else {
    let end = rest
      .find(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_' || ch == '.'))
      .unwrap_or(rest.len());
    &rest[..end]
  };
  Some(raw.rsplit('.').next().unwrap_or(raw))
}

/// Finds a standalone SQL keyword/identifier `word` in `haystack`.
fn find_word(haystack: &str, word: &str) -> Option<usize> {
  let bytes = haystack.as_bytes();
  let mut from = 0usize;
  while let Some(rel) = haystack.get(from..)?.find(word) {
    let start = from + rel;
    let before_ok = start == 0
      || !bytes
        .get(start - 1)
        .is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_');
    let after = start + word.len();
    let after_ok = after >= bytes.len()
      || !bytes
        .get(after)
        .is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_');
    if before_ok && after_ok {
      return Some(start);
    }
    from = start + word.len();
  }
  None
}
