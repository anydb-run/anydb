//! Shared SQL host, extension install helpers and datum assertions for the live contrib suite.

use std::{
  borrow::Cow,
  env::temp_dir,
  error::Error as StdError,
  fs::{copy, create_dir, read_dir, remove_dir_all},
  io::ErrorKind,
  mem::take,
  path::{Path, PathBuf},
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_pg_abi::{
  AbiScope, CFuncSpec, ControlInstallReq, PgAbiHost, UPSTREAM_EXT_BUILD, UPSTREAM_EXT_NAME_LI,
  error::AbiError, parse_created_type_def,
};
use anydb_plugin_core::{InstalledExtension, PluginFuncDef, PluginRegistry};
use anydb_spi_plugin::{
  PluginErr, PluginHost, PluginResult as SpiResult, PluginScope, PluginSqlResult, PluginSqlRow,
  PluginVolatility,
};
use anydb_spi_type::{DatabaseId, OwnedDatum, SqlType, TenantId};
use hio_sync::{AbortSource, AbortToken};
use ihash::{HashMap, HashMapExt};

use crate::fixture_path;

fn borrow_args(arg_li: &[OwnedDatum]) -> Vec<anydb_spi_type::Datum<'_>> {
  arg_li.iter().map(OwnedDatum::as_datum).collect()
}

pub type TestResult = Result<(), Box<dyn StdError>>;

/// Scope installed around every C ABI call from this test binary.
pub fn test_scope() -> AbiScope {
  AbiScope::new(
    TenantId::new(1).expect("non-zero tenant id"),
    DatabaseId::new(1),
  )
}

/// Temporary extension directory holding copied `.so` files plus `.control`/`.sql` assets.
pub struct TempExtDir {
  pub path: PathBuf,
}

impl TempExtDir {
  pub fn create(upstream_dir: &Path) -> Result<Self, Box<dyn StdError>> {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let pid = process::id();
    // Nextest starts test processes concurrently, so several of them can observe the same
    // clock tick. Create the directory atomically and retry a fresh suffix on collision;
    // a shared path would let one test's `Drop` delete files another test is still loading.
    let mut attempt = 0_u32;
    let path = loop {
      let candidate = temp_dir().join(format!("anydb_pg19_contrib_{pid}_{nanos}_{attempt}"));
      match create_dir(&candidate) {
        Ok(()) => break candidate,
        Err(err) if err.kind() == ErrorKind::AlreadyExists => attempt += 1,
        Err(err) => return Err(Box::new(err)),
      }
    };
    for sub in [upstream_dir.to_path_buf(), upstream_dir.join("share")] {
      let Ok(entry_li) = read_dir(&sub) else {
        continue;
      };
      for entry in entry_li.flatten() {
        let src = entry.path();
        let Some(name) = src.file_name() else {
          continue;
        };
        if src.is_file() {
          copy(&src, path.join(name))?;
        }
      }
    }
    Ok(Self { path })
  }
}

impl Drop for TempExtDir {
  fn drop(&mut self) {
    let _ = remove_dir_all(&self.path);
  }
}

/// Resolves the upstream artifact directory, failing loudly when the build advertised it.
pub fn upstream_dir() -> Result<Option<TempExtDir>, Box<dyn StdError>> {
  if !UPSTREAM_EXT_BUILD {
    return Ok(None);
  }
  let dir = fixture_path::upstream_ext_dir()
    .expect("upstream build advertised, but no upstream extension directory was found");
  let temp = TempExtDir::create(&dir)?;
  for name in UPSTREAM_EXT_NAME_LI {
    let so_path = temp.path.join(format!("{name}.so"));
    assert!(
      so_path.is_file(),
      "upstream module `{name}` was not compiled to {}",
      so_path.display()
    );
  }
  Ok(Some(temp))
}

/// SQL host that executes extension install scripts and routes SPI callbacks.
pub struct ContribHost {
  pub abi: PgAbiHost,
  pub registry: PluginRegistry,
  pub stmt_log: Vec<String>,
  table_map: HashMap<String, Vec<Vec<OwnedDatum>>>,
}

impl ContribHost {
  pub fn new(dir: &Path) -> Self {
    let mut abi = PgAbiHost::new();
    abi.add_search_dir(dir);
    Self {
      abi,
      registry: PluginRegistry::new(),
      stmt_log: Vec::new(),
      table_map: HashMap::new(),
    }
  }

  pub fn func(&self, name: &str, nargs: usize) -> PluginFuncDef {
    self
      .registry
      .resolve_func(name, nargs)
      .cloned()
      .unwrap_or_else(|| panic!("missing function {name}/{nargs}"))
  }

  fn apply_set(&mut self, stmt: &str) {
    let lower = stmt.to_ascii_lowercase();
    let rest = lower.strip_prefix("set ").unwrap_or(stmt).trim();
    let Some((name, value)) = rest.split_once('=').or_else(|| rest.split_once(" to ")) else {
      return;
    };
    let value = value.trim().trim_matches('\'').trim_matches('"');
    self.set_guc(name.trim(), value);
  }

  fn create_table(&mut self, stmt: &str) {
    let Some(open) = stmt.find('(') else {
      return;
    };
    if matching_paren(stmt, open).is_none() {
      return;
    }
    let name = stmt
      .get("create table".len()..open)
      .unwrap_or_default()
      .trim()
      .trim_start_matches("if not exists")
      .trim()
      .trim_matches('"')
      .to_ascii_lowercase();
    self.table_map.entry(name).or_default();
  }

  fn insert_rows(&mut self, stmt: &str) {
    let Some(values_pos) = find_word(&stmt.to_ascii_lowercase(), "values") else {
      return;
    };
    let head = stmt
      .get("insert into".len()..values_pos)
      .unwrap_or_default()
      .trim()
      .trim_matches('"')
      .to_ascii_lowercase();
    let row_li = self.table_map.entry(head).or_default();
    let tail = stmt.get(values_pos + "values".len()..).unwrap_or_default();
    for tuple in tuple_body_li(tail) {
      let mut row = Vec::new();
      for value in split_top_level(tuple) {
        row.push(parse_literal(value.trim()));
      }
      row_li.push(row);
    }
  }

  fn select(&self, stmt: &str) -> SpiResult<PluginSqlResult> {
    let lower = stmt.to_ascii_lowercase();
    if let Some(rest) = lower.strip_prefix("select count(*) from ") {
      let name = rest.trim().trim_matches(';').trim().trim_matches('"');
      let count = self.table_map.get(name).map_or(0, Vec::len);
      return Ok(PluginSqlResult {
        col_name_li: vec![Box::from("count")],
        col_ty_li: vec![SqlType::Int8],
        row_li: vec![PluginSqlRow {
          value_li: vec![OwnedDatum::Int8(count as i64)],
        }],
        affected_row_cnt: 1,
      });
    }
    if lower.starts_with("select ") {
      let expr = stmt.get("select".len()..).unwrap_or_default().trim();
      let datum = parse_literal(expr.trim_end_matches(';').trim());
      let col_ty = datum.sql_type().unwrap_or(SqlType::Text);
      return Ok(PluginSqlResult {
        col_name_li: vec![Box::from("?column?")],
        col_ty_li: vec![col_ty],
        row_li: vec![PluginSqlRow {
          value_li: vec![datum],
        }],
        affected_row_cnt: 1,
      });
    }
    Err(plugin_err("0A000", format!("unsupported SELECT: {stmt}")))
  }

  fn load_or_skip_function(&mut self, stmt: &str) -> SpiResult<()> {
    let lower = stmt.to_ascii_lowercase();
    if ["internal", "sql", "plpgsql", "c"]
      .iter()
      .filter(|lang| **lang != "c")
      .any(|lang| has_language(&lower, lang))
    {
      return Ok(());
    }
    if !has_language(&lower, "c") {
      return Ok(());
    }
    parse_create_function(stmt, &mut self.abi, &mut self.registry)
  }
}

impl PluginHost for ContribHost {
  fn tenant_id(&self) -> TenantId {
    test_scope().plugin.tenant_id
  }

  fn db_id(&self) -> DatabaseId {
    test_scope().plugin.db_id
  }

  fn scope(&self) -> PluginScope {
    test_scope().plugin
  }

  fn exec_sql(&mut self, sql: &str, _read_only: bool, _max_row: u64) -> SpiResult<PluginSqlResult> {
    let stmt = sql.trim();
    if stmt.is_empty() {
      return Ok(PluginSqlResult::default());
    }
    self.stmt_log.push(stmt.to_owned());
    if let Some(def) = parse_created_type_def(stmt)? {
      self.registry.register_type(def);
      return Ok(PluginSqlResult::default());
    }
    let lower = stmt.to_ascii_lowercase();
    if is_create_function(stmt) {
      self.load_or_skip_function(stmt)?;
      return Ok(PluginSqlResult::default());
    }
    if lower.starts_with("create operator class")
      || lower.starts_with("create operator family")
      || lower.starts_with("create operator ")
      || lower.starts_with("create cast")
      || lower.starts_with("create aggregate")
      || lower.starts_with("create domain")
      || lower.starts_with("create view")
      || lower.starts_with("create or replace view")
      || lower.starts_with("create index")
      || lower.starts_with("create unique index")
      || lower.starts_with("create text search")
      || lower.starts_with("alter ")
      || lower.starts_with("drop ")
      || lower.starts_with("comment ")
      || lower.starts_with("grant ")
      || lower.starts_with("revoke ")
      || lower.starts_with("reset ")
    {
      return Ok(PluginSqlResult::default());
    }
    if lower.starts_with("create table") {
      self.create_table(stmt);
      return Ok(PluginSqlResult::default());
    }
    if lower.starts_with("insert into") {
      self.insert_rows(stmt);
      return Ok(PluginSqlResult::default());
    }
    if lower.starts_with("set ") {
      self.apply_set(stmt);
      return Ok(PluginSqlResult::default());
    }
    if lower.starts_with("select") {
      return self.select(stmt);
    }
    Err(plugin_err(
      "0A000",
      format!("unsupported extension script statement: {stmt}"),
    ))
  }

  fn get_guc(&self, name: &str) -> Option<Cow<'_, str>> {
    self.registry.get_guc(name).map(Cow::Borrowed)
  }

  fn set_guc(&mut self, name: &str, value: &str) {
    let _ = self.abi.update_guc(name, value);
    self.registry.set_guc(name, value);
  }

  fn abort_token(&self) -> AbortToken {
    AbortSource::new().token()
  }
}

fn is_create_function(sql: &str) -> bool {
  let lower = sql.trim_start().to_ascii_lowercase();
  lower.starts_with("create function") || lower.starts_with("create or replace function")
}

fn parse_create_function(
  sql: &str,
  abi: &mut PgAbiHost,
  registry: &mut PluginRegistry,
) -> SpiResult<()> {
  let trimmed = sql.trim();
  let lower = trimmed.to_ascii_lowercase();
  let keyword_end = lower
    .find("function")
    .ok_or_else(|| plugin_err("0A000", "CREATE FUNCTION keyword missing"))?
    + "function".len();
  let rest = trimmed.get(keyword_end..).unwrap_or_default().trim_start();
  let open = rest
    .find('(')
    .ok_or_else(|| plugin_err("0A000", "CREATE FUNCTION argument list missing"))?;
  let sql_name = rest[..open].trim().trim_matches('"').to_ascii_lowercase();
  let close = matching_paren(rest, open)
    .ok_or_else(|| plugin_err("0A000", "CREATE FUNCTION argument list is unbalanced"))?;
  let arg_body = rest.get(open + 1..close).unwrap_or_default();
  let tail = rest.get(close + 1..).unwrap_or_default();
  let tail_lower = tail.to_ascii_lowercase();
  let ret_decl = returns_decl(tail)?;
  let ret_lower = ret_decl.to_ascii_lowercase();
  let (returns_set, ret_name) = match ret_lower.strip_prefix("setof ") {
    Some(_) => (
      true,
      ret_decl.get("setof ".len()..).unwrap_or_default().trim(),
    ),
    None => (false, ret_decl.trim()),
  };
  let as_pos = find_word(&tail_lower, "as")
    .ok_or_else(|| plugin_err("0A000", "CREATE FUNCTION AS clause missing"))?;
  let as_tail = tail.get(as_pos + 2..).unwrap_or_default();
  let literal_li = single_quote_li(as_tail);
  let module = literal_li
    .first()
    .ok_or_else(|| plugin_err("0A000", "CREATE FUNCTION module path missing"))?;
  let symbol = literal_li
    .get(1)
    .map_or_else(|| sql_name.clone(), |sym| sym.to_ascii_lowercase());
  let arg_ty_li = split_arg_ty_li(arg_body);
  let strict = tail_lower.contains("strict");
  let volatility = if tail_lower.contains("immutable") {
    PluginVolatility::Immutable
  } else if tail_lower.contains("stable") {
    PluginVolatility::Stable
  } else {
    PluginVolatility::Volatile
  };
  let spec = CFuncSpec {
    sql_name: &sql_name,
    mod_spec: module,
    link_symbol: &symbol,
    arg_ty_li,
    ret_ty: map_sql_type(ret_name),
    strict,
    returns_set,
    volatility,
    scope: test_scope(),
  };
  let def = abi.load_c_func(spec, registry).map_err(PluginErr::from)?;
  registry.register_func(def);
  Ok(())
}

fn matching_paren(text: &str, open: usize) -> Option<usize> {
  let mut depth = 0usize;
  for (idx, ch) in text.char_indices().skip(open) {
    match ch {
      '(' => depth += 1,
      ')' => {
        depth = depth.checked_sub(1)?;
        if depth == 0 {
          return Some(idx);
        }
      }
      _ => {}
    }
  }
  None
}

fn has_language(tail_lower: &str, language: &str) -> bool {
  find_word(tail_lower, "language").is_some_and(|pos| {
    tail_lower
      .get(pos + "language".len()..)
      .is_some_and(|rest| {
        let rest = rest.trim_start();
        rest
          .strip_prefix('\'')
          .unwrap_or(rest)
          .starts_with(language)
      })
  })
}

fn find_word(haystack: &str, word: &str) -> Option<usize> {
  let bytes = haystack.as_bytes();
  let start = haystack.find(word)?;
  let before_ok = start == 0
    || !bytes
      .get(start - 1)
      .is_some_and(|byte| byte.is_ascii_alphanumeric() || *byte == b'_');
  let after = start + word.len();
  let after_ok = after >= bytes.len()
    || !bytes
      .get(after)
      .is_some_and(|byte| byte.is_ascii_alphanumeric() || *byte == b'_');
  if before_ok && after_ok {
    Some(start)
  } else {
    find_word(&haystack[start + 1..], word).map(|idx| idx + start + 1)
  }
}

fn returns_decl(tail: &str) -> SpiResult<&str> {
  let lower = tail.to_ascii_lowercase();
  let start = find_word(&lower, "returns")
    .ok_or_else(|| plugin_err("0A000", "CREATE FUNCTION RETURNS clause missing"))?
    + "returns".len();
  let body = tail.get(start..).unwrap_or_default();
  let body_lower = body.to_ascii_lowercase();
  let end = ["as", "language"]
    .iter()
    .filter_map(|marker| find_word(&body_lower, marker))
    .min()
    .unwrap_or(body.len());
  Ok(body[..end].trim())
}

fn single_quote_li(text: &str) -> Vec<String> {
  let mut out_li = Vec::new();
  let mut current = String::new();
  let mut inside = false;
  let mut chars = text.chars().peekable();
  while let Some(ch) = chars.next() {
    if inside {
      if ch == '\'' {
        if chars.peek() == Some(&'\'') {
          let _ = chars.next();
          current.push('\'');
        } else {
          inside = false;
          out_li.push(take(&mut current));
        }
      } else {
        current.push(ch);
      }
    } else if ch == '\'' {
      inside = true;
    }
  }
  out_li
}

/// Splits a function argument list, skipping `OUT` parameters like PostgreSQL does.
fn split_arg_ty_li(body: &str) -> Vec<SqlType> {
  if body.trim().is_empty() {
    return Vec::new();
  }
  body
    .split(',')
    .filter_map(|part| {
      let trimmed = part.trim();
      let lowered = trimmed.to_ascii_lowercase();
      if lowered.starts_with("out ") {
        return None;
      }
      let ty_name = trimmed
        .split_whitespace()
        .last()
        .unwrap_or_default()
        .trim_matches('"');
      Some(map_sql_type(ty_name))
    })
    .collect()
}

fn map_sql_type(name: &str) -> SqlType {
  let lower = name.trim().to_ascii_lowercase();
  match lower.as_str() {
    "int2" | "smallint" => SqlType::Int2,
    "int4" | "integer" => SqlType::Int4,
    "int8" | "bigint" => SqlType::Int8,
    "oid" => SqlType::Oid,
    "bool" | "boolean" => SqlType::Bool,
    "float4" | "real" => SqlType::Float4,
    "float8" | "double precision" => SqlType::Float8,
    "numeric" => SqlType::Numeric,
    "text" => SqlType::Text,
    "cstring" => SqlType::Cstring,
    "internal" => SqlType::Internal,
    "void" => SqlType::Void,
    "record" => SqlType::Text,
    "bytea" => SqlType::Bytea,
    "uuid" => SqlType::Uuid,
    "point" => SqlType::Point,
    "citext" => SqlType::Text,
    "int4[]" | "_int4" => SqlType::AnyArray,
    "_ltree" | "_lquery" | "_ltxtquery" | "ltree[]" | "lquery[]" => SqlType::AnyArray,
    "anyarray" | "anyelement" => SqlType::AnyArray,
    "ean13" | "isbn13" | "ismn13" | "issn13" | "isbn" | "ismn" | "issn" | "upc" => SqlType::Int8,
    "ltree" | "lquery" | "ltxtquery" | "ltree_gist" => SqlType::Bytea,
    _ => SqlType::Text,
  }
}

fn plugin_err(sqlstate: &'static str, message: impl Into<String>) -> PluginErr {
  anydb_plugin_core::plugin_err(sqlstate, message.into())
}

fn parse_literal(raw: &str) -> OwnedDatum {
  let trimmed = raw.trim();
  if trimmed.eq_ignore_ascii_case("null") {
    return OwnedDatum::Null;
  }
  if trimmed.len() >= 2 && trimmed.starts_with('\'') && trimmed.ends_with('\'') {
    let inner = trimmed[1..trimmed.len() - 1].replace("''", "'");
    return OwnedDatum::Text(inner.into());
  }
  if let Ok(value) = trimmed.parse::<i64>() {
    return if value >= i64::from(i32::MIN) && value <= i64::from(i32::MAX) {
      OwnedDatum::Int4(value as i32)
    } else {
      OwnedDatum::Int8(value)
    };
  }
  OwnedDatum::Text(trimmed.into())
}

fn split_top_level(body: &str) -> Vec<&str> {
  let mut out_li = Vec::new();
  let mut depth = 0usize;
  let mut start = 0usize;
  let mut in_quote = false;
  for (idx, ch) in body.char_indices() {
    match ch {
      '\'' => in_quote = !in_quote,
      '(' if !in_quote => depth += 1,
      ')' if !in_quote => depth = depth.saturating_sub(1),
      ',' if !in_quote && depth == 0 => {
        out_li.push(&body[start..idx]);
        start = idx + 1;
      }
      _ => {}
    }
  }
  out_li.push(&body[start..]);
  out_li
}

fn tuple_body_li(tail: &str) -> Vec<&str> {
  let mut out_li = Vec::new();
  let mut depth = 0usize;
  let mut start = 0usize;
  let mut in_quote = false;
  for (idx, ch) in tail.char_indices() {
    match ch {
      '\'' => in_quote = !in_quote,
      '(' if !in_quote => {
        if depth == 0 {
          start = idx + 1;
        }
        depth += 1;
      }
      ')' if !in_quote => {
        depth = depth.saturating_sub(1);
        if depth == 0 {
          out_li.push(&tail[start..idx]);
        }
      }
      _ => {}
    }
  }
  out_li
}

pub fn install(
  host: &mut ContribHost,
  dir: &Path,
  name: &str,
) -> Result<InstalledExtension, Box<dyn StdError>> {
  let mut parser = PgAbiHost::new();
  parser.add_search_dir(dir);
  let mut record_reg = PluginRegistry::new();
  let installed = parser
    .install_control_extension(
      ControlInstallReq {
        name,
        schema: Some("public"),
        version: None,
        cascade: false,
      },
      host,
      &mut record_reg,
    )
    .map_err(|err| -> Box<dyn StdError> { Box::new(err) })?;
  Ok(installed)
}

pub fn scalar(
  host: &mut ContribHost,
  name: &str,
  nargs: usize,
  arg_li: &[OwnedDatum],
) -> Result<OwnedDatum, Box<dyn StdError>> {
  let func = host.func(name, nargs);
  func
    .invoke_scalar(&borrow_args(arg_li), host)
    .map_err(|err| -> Box<dyn StdError> { Box::new(AbiError::from(err)) })
}

pub fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

pub fn as_text(value: OwnedDatum) -> String {
  match value {
    OwnedDatum::Text(text) => text.to_string(),
    other => panic!("expected text datum, got {other:?}"),
  }
}

pub fn as_bytea(value: OwnedDatum) -> Vec<u8> {
  match value {
    OwnedDatum::Bytea(bytes) => bytes.to_vec(),
    OwnedDatum::Uuid(uuid) => uuid.as_bytes().to_vec(),
    other => panic!("expected bytea/uuid datum, got {other:?}"),
  }
}

pub fn uuid_text(bytes: &[u8]) -> String {
  use core::fmt::Write as _;
  let mut out = String::with_capacity(36);
  for (idx, byte) in bytes.iter().enumerate() {
    if matches!(idx, 4 | 6 | 8 | 10) {
      out.push('-');
    }
    let _ = write!(out, "{byte:02x}");
  }
  out
}

pub fn as_i64(value: OwnedDatum) -> i64 {
  match value {
    OwnedDatum::Int8(v) => v,
    other => panic!("expected int8 datum, got {other:?}"),
  }
}

pub fn as_bool(value: OwnedDatum) -> bool {
  match value {
    OwnedDatum::Bool(v) => v,
    other => panic!("expected bool datum, got {other:?}"),
  }
}

pub fn abi_sqlstate<'a>(err: &'a (dyn StdError + 'static)) -> &'a str {
  match err.downcast_ref::<AbiError>() {
    Some(AbiError::PgError(diag)) => diag.sqlstate,
    _ => "XX000",
  }
}

pub fn need_dir() -> Result<Option<TempExtDir>, Box<dyn StdError>> {
  upstream_dir()
}
