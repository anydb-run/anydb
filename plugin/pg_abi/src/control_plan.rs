//! Control manifest planning, extension install/upgrade orchestration, and `CREATE TYPE` extraction.

use std::{borrow::Cow, fs::read_to_string, path::PathBuf, rc::Rc};

use anydb_plugin_core::{InstallExtOpt, InstalledExtension, PluginRegistry, normalize_ext_name};
use anydb_spi_plugin::{PluginHost, PluginTypeDef};
use anydb_spi_type::SqlType;
use ihash::{HashMap, HashMapExt};
use pg_sql_lex::{Lexer, TokenKind};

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
    let type_def_li = parse_created_type_li(&stmt_li)?;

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
fn parse_created_type_li(stmt_li: &[String]) -> Result<Vec<PluginTypeDef>> {
  let mut type_li: Vec<PluginTypeDef> = Vec::new();
  for stmt in stmt_li {
    let Some(def) = parse_created_type_def(stmt)? else {
      continue;
    };
    match type_li.iter_mut().find(|prev| prev.name == def.name) {
      // A shell `CREATE TYPE name;` precedes the full definition; keep the richer record.
      Some(existing) if def.input_func.is_some() => *existing = def,
      Some(_) => {}
      None => type_li.push(def),
    }
  }
  Ok(type_li)
}

fn token_word<'a>(tok: &'a TokenKind<'a>) -> Option<&'a str> {
  match tok {
    TokenKind::Ident { name, .. } => Some(name.as_ref()),
    TokenKind::Keyword { text, .. } => Some(*text),
    _ => None,
  }
}

fn parse_qualified_name<'a>(tokens: &[TokenKind<'a>], idx: &mut usize) -> Option<String> {
  let mut last = token_word(tokens.get(*idx)?)?.to_ascii_lowercase();
  *idx += 1;
  while matches!(tokens.get(*idx), Some(TokenKind::Dot)) {
    *idx += 1;
    let next = token_word(tokens.get(*idx)?)?;
    last = next.to_ascii_lowercase();
    *idx += 1;
  }
  (!last.is_empty()).then_some(last)
}

fn map_like_base_type(like_name: &str, type_name: &str) -> Result<SqlType> {
  match like_name {
    "int8" | "bigint" => Ok(SqlType::Int8),
    "int4" | "integer" => Ok(SqlType::Int4),
    "int2" | "smallint" => Ok(SqlType::Int2),
    "float8" => Ok(SqlType::Float8),
    "float4" => Ok(SqlType::Float4),
    "bool" | "boolean" => Ok(SqlType::Bool),
    "bytea" => Ok(SqlType::Bytea),
    "text" | "varchar" | "cstring" | "any" => Ok(SqlType::Text),
    _ => Err(AbiError::ControlParse(format!(
      "unsupported LIKE base type \"{like_name}\" in CREATE TYPE \"{type_name}\""
    ))),
  }
}

/// Parses one `CREATE TYPE name (...)` / shell `CREATE TYPE name;` statement using
/// `pg_sql_lex` tokens rather than substring matching.
///
/// Custom extension types are mapped onto the closest host storage type (`LIKE = int8` ->
/// [`SqlType::Int8`], default [`SqlType::Text`]); unrecognized `LIKE` base types return an
/// error instead of silently collapsing to `SqlType::Text`.
pub fn parse_created_type_def(stmt: &str) -> Result<Option<PluginTypeDef>> {
  let mut lexer = Lexer::new(stmt);
  let mut tokens = Vec::new();
  loop {
    let tok = lexer
      .next_token()
      .map_err(|err| AbiError::ControlParse(format!("CREATE TYPE lex error: {err}")))?;
    if matches!(tok.kind, TokenKind::Eof) {
      break;
    }
    tokens.push(tok.kind);
  }
  if !tokens
    .first()
    .and_then(token_word)
    .is_some_and(|w| w.eq_ignore_ascii_case("create"))
    || !tokens
      .get(1)
      .and_then(token_word)
      .is_some_and(|w| w.eq_ignore_ascii_case("type"))
  {
    return Ok(None);
  }
  let mut idx = 2_usize;
  let Some(name) = parse_qualified_name(&tokens, &mut idx) else {
    return Err(AbiError::ControlParse(String::from(
      "CREATE TYPE missing type name",
    )));
  };
  let case_insensitive = name == "citext";
  match tokens.get(idx) {
    None | Some(TokenKind::Semicolon) => {
      return Ok(Some(PluginTypeDef {
        case_insensitive,
        input_func: None,
        output_func: None,
        base_ty: SqlType::Text,
        name: Cow::Owned(name),
      }));
    }
    Some(TokenKind::LParen) => idx += 1,
    Some(_) => return Ok(None),
  }

  let mut input_func = None;
  let mut output_func = None;
  let mut base_ty = SqlType::Text;
  let mut depth = 1_usize;
  while idx < tokens.len() && depth > 0 {
    if matches!(tokens[idx], TokenKind::RParen) {
      depth -= 1;
      idx += 1;
      continue;
    }
    if matches!(tokens[idx], TokenKind::Comma) {
      idx += 1;
      continue;
    }
    if depth != 1 {
      match tokens[idx] {
        TokenKind::LParen => depth += 1,
        TokenKind::RParen => depth -= 1,
        _ => {}
      }
      idx += 1;
      continue;
    }
    let Some(opt_key) = token_word(&tokens[idx]).map(str::to_ascii_lowercase) else {
      idx += 1;
      continue;
    };
    idx += 1;
    if !matches!(tokens.get(idx), Some(TokenKind::Eq)) {
      continue;
    }
    idx += 1;
    match opt_key.as_str() {
      "input" => {
        let Some(routine) = parse_qualified_name(&tokens, &mut idx) else {
          return Err(AbiError::ControlParse(format!(
            "CREATE TYPE \"{name}\" INPUT option missing function name"
          )));
        };
        input_func = Some(Cow::Owned(routine));
      }
      "output" => {
        let Some(routine) = parse_qualified_name(&tokens, &mut idx) else {
          return Err(AbiError::ControlParse(format!(
            "CREATE TYPE \"{name}\" OUTPUT option missing function name"
          )));
        };
        output_func = Some(Cow::Owned(routine));
      }
      "like" => {
        let Some(like_name) = parse_qualified_name(&tokens, &mut idx) else {
          return Err(AbiError::ControlParse(format!(
            "CREATE TYPE \"{name}\" LIKE option missing base type"
          )));
        };
        base_ty = map_like_base_type(&like_name, &name)?;
      }
      _ => {
        while idx < tokens.len() {
          match tokens[idx] {
            TokenKind::LParen => depth += 1,
            TokenKind::RParen if depth > 1 => depth -= 1,
            TokenKind::RParen => break,
            TokenKind::Comma if depth == 1 => break,
            _ => {}
          }
          idx += 1;
        }
      }
    }
  }
  if depth != 0 {
    return Err(AbiError::ControlParse(format!(
      "CREATE TYPE \"{name}\" has unterminated option list"
    )));
  }
  Ok(Some(PluginTypeDef {
    case_insensitive,
    input_func,
    output_func,
    base_ty,
    name: Cow::Owned(name),
  }))
}
