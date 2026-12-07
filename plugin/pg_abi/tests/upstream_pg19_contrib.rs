//! Live `dlopen` verification against real PostgreSQL 19 `contrib` C extensions.
//!
//! The build script compiles `ltree`, `citext`, `isn`, `earthdistance`, `uuid-ossp`,
//! `btree_gin`, and `pg_stat_statements` from the mirrored upstream sources against a local
//! PostgreSQL 19 server include tree. This test loads those unmodified `.so` files through
//! [`PgAbiHost`], runs their real installation scripts through a small SQL host, and drives
//! exported V1 functions, type registration, GUCs, `varlena`/TOAST helpers, `pq_*` binary I/O,
//! set-returning `FuncCallContext` callbacks, SPI subqueries, and the `palloc`/`MemoryContext`
//! allocation/reset/delete lifecycle without stubbing the C implementation.
//!
//! The upstream build is never silent: when the build script found both the mirrored contrib
//! tree and PG 19 headers, every expected `.so` must exist and load, otherwise the tests fail.

use std::{
  borrow::Cow,
  env::temp_dir,
  error::Error as StdError,
  fs::{copy, create_dir, read_dir, remove_dir_all, write},
  io::ErrorKind,
  mem::take,
  path::{Path, PathBuf},
  process,
  slice::from_ref,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_base::{DatabaseId, OwnedDatum, SqlDiag, SqlType, TenantId};
use anydb_pg_abi::{
  AbiScope, CFuncSpec, ControlInstallReq, PgAbiHost, PgSharedLib, UPSTREAM_EXT_BUILD,
  UPSTREAM_EXT_NAME_LI, error::AbiError, parse_created_type_def,
};
use anydb_plugin_spi::{
  InstalledExtension, PluginErr, PluginFuncDef, PluginHost, PluginRegistry, PluginSqlResult,
  PluginSqlRow, PluginVolatility, Result as SpiResult,
};
use ihash::{HashMap, HashMapExt};

type TestResult = Result<(), Box<dyn StdError>>;

/// Scope installed around every C ABI call from this test binary.
fn test_scope() -> AbiScope {
  AbiScope::new(TenantId::new(1), DatabaseId::new(1))
}

/// Temporary extension directory holding copied `.so` files plus `.control`/`.sql` assets.
struct TempExtDir {
  path: PathBuf,
}

impl TempExtDir {
  fn create(upstream_dir: &Path) -> Result<Self, Box<dyn StdError>> {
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
fn upstream_dir() -> Result<Option<TempExtDir>, Box<dyn StdError>> {
  if !UPSTREAM_EXT_BUILD {
    return Ok(None);
  }
  let dir = PgAbiHost::upstream_ext_dir()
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
struct ContribHost {
  abi: PgAbiHost,
  registry: PluginRegistry,
  stmt_log: Vec<String>,
  table_map: HashMap<String, Vec<Vec<OwnedDatum>>>,
}

impl ContribHost {
  fn new(dir: &Path) -> Self {
    let mut abi = PgAbiHost::new();
    abi.add_search_dir(dir);
    Self {
      abi,
      registry: PluginRegistry::new(),
      stmt_log: Vec::new(),
      table_map: HashMap::new(),
    }
  }

  fn func(&self, name: &str, nargs: usize) -> PluginFuncDef {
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
    self.set_guc(name.trim(), value).ok();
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
        col_name_li: vec![String::from("count")],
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
        col_name_li: vec![String::from("?column?")],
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
  fn exec_sql(&mut self, sql: &str, _read_only: bool, _max_row: u64) -> SpiResult<PluginSqlResult> {
    let stmt = sql.trim();
    if stmt.is_empty() {
      return Ok(PluginSqlResult::default());
    }
    self.stmt_log.push(stmt.to_owned());
    if let Some(def) = parse_created_type_def(stmt) {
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

  fn set_guc(&mut self, name: &str, value: &str) -> SpiResult<()> {
    let _ = self.abi.update_guc(name, value, &mut self.registry);
    self.registry.set_guc(name, value);
    Ok(())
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
  let message: String = message.into();
  Box::new(SqlDiag::new(sqlstate, message))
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

fn install(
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

fn scalar(
  host: &mut ContribHost,
  name: &str,
  nargs: usize,
  arg_li: &[OwnedDatum],
) -> Result<OwnedDatum, Box<dyn StdError>> {
  let func = host.func(name, nargs);
  func
    .eval_scalar(arg_li, host)
    .map_err(|err| -> Box<dyn StdError> { Box::new(AbiError::from(err)) })
}

fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

fn as_text(value: OwnedDatum) -> String {
  match value {
    OwnedDatum::Text(text) => text.to_string(),
    other => panic!("expected text datum, got {other:?}"),
  }
}

fn as_bytea(value: OwnedDatum) -> Vec<u8> {
  match value {
    OwnedDatum::Bytea(bytes) => bytes.to_vec(),
    OwnedDatum::Uuid(uuid) => uuid.as_bytes().to_vec(),
    other => panic!("expected bytea/uuid datum, got {other:?}"),
  }
}

fn uuid_text(bytes: &[u8]) -> String {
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

fn as_i64(value: OwnedDatum) -> i64 {
  match value {
    OwnedDatum::Int8(v) => v,
    other => panic!("expected int8 datum, got {other:?}"),
  }
}

fn as_bool(value: OwnedDatum) -> bool {
  match value {
    OwnedDatum::Bool(v) => v,
    other => panic!("expected bool datum, got {other:?}"),
  }
}

fn abi_sqlstate<'a>(err: &'a (dyn StdError + 'static)) -> &'a str {
  match err.downcast_ref::<AbiError>() {
    Some(AbiError::PgError(diag)) => diag.sqlstate,
    _ => "XX000",
  }
}

fn need_dir() -> Result<Option<TempExtDir>, Box<dyn StdError>> {
  upstream_dir()
}

#[test]
fn upstream_modules_compile_and_load() -> TestResult {
  let Some(dir) = need_dir()? else {
    return Ok(());
  };
  for name in UPSTREAM_EXT_NAME_LI {
    let so_path = dir.path.join(format!("{name}.so"));
    assert!(so_path.is_file(), "missing {name}.so");
    let lib = PgSharedLib::open(&so_path).map_err(|err| -> Box<dyn StdError> { Box::new(err) })?;
    assert!(
      lib.pg_major() >= 1900,
      "module `{name}` reported PostgreSQL major {}",
      lib.pg_major()
    );
  }
  Ok(())
}

#[test]
fn ltree_contrib_live_fmgr_varlena_binary_io_and_errors() -> TestResult {
  let Some(dir) = need_dir()? else {
    return Ok(());
  };
  let mut host = ContribHost::new(&dir.path);
  let installed = install(&mut host, &dir.path, "ltree")?;
  assert_eq!(installed.version, "1.3");
  assert!(installed.type_name_li.iter().any(|name| name == "ltree"));
  assert!(installed.type_name_li.iter().any(|name| name == "lquery"));
  let ltree_ty = host
    .registry
    .resolve_type("ltree")
    .expect("ltree type registration");
  assert_eq!(ltree_ty.base_ty, SqlType::Text);
  assert_eq!(ltree_ty.input_func.as_deref(), Some("ltree_in"));
  assert!(
    installed
      .type_name_li
      .iter()
      .any(|name| name == "ltxtquery")
  );
  // Operator classes and operators from the real script must have reached the host.
  assert!(host.stmt_log.iter().any(|stmt| {
    stmt
      .to_ascii_lowercase()
      .starts_with("create operator class")
  }));
  assert!(
    host
      .stmt_log
      .iter()
      .any(|stmt| stmt.to_ascii_lowercase().starts_with("create operator "))
  );

  let root = scalar(&mut host, "ltree_in", 1, &[text("Top.Science.Astronomy")])?;
  let root_bytes = as_bytea(root.clone());
  assert!(!root_bytes.is_empty());
  // An `lquery` label with the `@` modifier matches case-insensitively via `pg_strfold`.
  let mixed_case = scalar(&mut host, "ltree_in", 1, &[text("Top")])?;
  let folded_query = scalar(&mut host, "lquery_in", 1, &[text("top@")])?;
  assert!(as_bool(scalar(
    &mut host,
    "ltq_regex",
    2,
    &[mixed_case, folded_query]
  )?));
  assert_eq!(
    scalar(&mut host, "nlevel", 1, from_ref(&root))?,
    OwnedDatum::Int4(3)
  );
  assert_eq!(
    as_text(scalar(&mut host, "ltree_out", 1, from_ref(&root))?),
    "Top.Science.Astronomy"
  );

  let sub = scalar(
    &mut host,
    "subltree",
    3,
    &[root.clone(), OwnedDatum::Int4(1), OwnedDatum::Int4(2)],
  )?;
  assert_eq!(
    as_text(scalar(&mut host, "ltree_out", 1, &[sub])?),
    "Science"
  );

  let physics = scalar(&mut host, "ltree_in", 1, &[text("Top.Science.Physics")])?;
  assert!(as_bool(scalar(
    &mut host,
    "ltree_eq",
    2,
    &[root.clone(), root.clone()]
  )?));
  let child = scalar(&mut host, "ltree_in", 1, &[text("Physics")])?;
  let joined = scalar(&mut host, "ltree_addltree", 2, &[root.clone(), child])?;
  assert_eq!(
    as_text(scalar(&mut host, "ltree_out", 1, &[joined])?),
    "Top.Science.Astronomy.Physics"
  );
  let science = scalar(&mut host, "ltree_in", 1, &[text("Top.Science")])?;
  assert!(as_bool(scalar(
    &mut host,
    "ltree_isparent",
    2,
    &[science, root.clone()]
  )?));

  let common = scalar(&mut host, "lca", 2, &[root.clone(), physics])?;
  assert_eq!(
    as_text(scalar(&mut host, "ltree_out", 1, &[common])?),
    "Top.Science"
  );

  let hash_a = scalar(&mut host, "hash_ltree", 1, from_ref(&root))?;
  let duplicate = scalar(&mut host, "ltree_in", 1, &[text("Top.Science.Astronomy")])?;
  let hash_b = scalar(&mut host, "hash_ltree", 1, &[duplicate])?;
  assert_eq!(hash_a, hash_b);
  let extended = scalar(
    &mut host,
    "hash_ltree_extended",
    2,
    &[root.clone(), OwnedDatum::Int8(7)],
  )?;
  assert!(matches!(extended, OwnedDatum::Int8(_)));

  let query = scalar(&mut host, "lquery_in", 1, &[text("Top.Science.Astronomy")])?;
  assert!(as_bool(scalar(
    &mut host,
    "ltq_regex",
    2,
    &[root.clone(), query]
  )?));
  let miss = scalar(&mut host, "lquery_in", 1, &[text("Top.Other")])?;
  assert!(!as_bool(scalar(
    &mut host,
    "ltq_regex",
    2,
    &[root.clone(), miss]
  )?));

  let txt_query = scalar(&mut host, "ltxtq_in", 1, &[text("Top & Science")])?;
  assert!(as_bool(scalar(
    &mut host,
    "ltxtq_exec",
    2,
    &[root.clone(), txt_query]
  )?));

  let wire = as_bytea(scalar(&mut host, "ltree_send", 1, from_ref(&root))?);
  assert!(wire.len() > 8);

  let err = scalar(&mut host, "ltree_in", 1, &[text("Top..Science")])
    .expect_err("invalid ltree literal must raise ereport(ERROR)");
  assert_eq!(abi_sqlstate(err.as_ref()), "42601");
  Ok(())
}

#[test]
fn citext_contrib_live_case_folding_hashing_and_types() -> TestResult {
  let Some(dir) = need_dir()? else {
    return Ok(());
  };
  let mut host = ContribHost::new(&dir.path);
  let installed = install(&mut host, &dir.path, "citext")?;
  assert_eq!(installed.version, "1.8");
  assert!(installed.type_name_li.iter().any(|name| name == "citext"));
  let citext_ty = host
    .registry
    .resolve_type("citext")
    .expect("citext type registration");
  assert!(citext_ty.case_insensitive);
  assert_eq!(citext_ty.base_ty, SqlType::Text);
  assert_eq!(citext_ty.input_func.as_deref(), Some("citextin"));

  // `citextin` / `citextout` are `LANGUAGE internal` aliases of `textin` / `textout`,
  // so citext varlena arguments are supplied directly as host `text` datums.
  let upper = text("Alice@Example.COM");
  let lower = text("alice@example.com");
  assert!(as_bool(scalar(
    &mut host,
    "citext_eq",
    2,
    &[upper.clone(), lower.clone()]
  )?));
  assert!(!as_bool(scalar(
    &mut host,
    "citext_ne",
    2,
    &[upper.clone(), lower.clone()]
  )?));
  assert_eq!(
    scalar(&mut host, "citext_cmp", 2, &[upper.clone(), lower.clone()])?,
    OwnedDatum::Int4(0)
  );
  assert!(as_bool(scalar(
    &mut host,
    "citext_lt",
    2,
    &[text("Alpha"), text("beta")]
  )?));

  let hash_a = scalar(&mut host, "citext_hash", 1, from_ref(&upper))?;
  let hash_b = scalar(&mut host, "citext_hash", 1, from_ref(&lower))?;
  assert_eq!(hash_a, hash_b);
  let hash_ext_a = scalar(
    &mut host,
    "citext_hash_extended",
    2,
    &[upper.clone(), OwnedDatum::Int8(0)],
  )?;
  let hash_ext_b = scalar(
    &mut host,
    "citext_hash_extended",
    2,
    &[lower.clone(), OwnedDatum::Int8(0)],
  )?;
  assert_eq!(hash_ext_a, hash_ext_b);

  let smaller = scalar(&mut host, "citext_smaller", 2, &[upper, lower.clone()])?;
  assert_eq!(as_text(smaller), "alice@example.com");
  let larger = scalar(&mut host, "citext_larger", 2, &[lower, text("Zed")]);
  assert!(larger.is_ok());
  Ok(())
}

#[test]
fn isn_contrib_live_guc_ereport_and_int8_storage() -> TestResult {
  let Some(dir) = need_dir()? else {
    return Ok(());
  };
  let mut host = ContribHost::new(&dir.path);
  let installed = install(&mut host, &dir.path, "isn")?;
  assert_eq!(installed.version, "1.3");
  for name in ["ean13", "isbn", "upc"] {
    assert!(installed.type_name_li.iter().any(|item| item == name));
  }
  assert!(
    host
      .stmt_log
      .iter()
      .any(|stmt| stmt.to_ascii_lowercase().starts_with("create cast"))
  );
  let ean_ty = host
    .registry
    .resolve_type("ean13")
    .expect("ean13 type registration");
  assert_eq!(ean_ty.base_ty, SqlType::Int8);
  assert_eq!(ean_ty.input_func.as_deref(), Some("ean13_in"));
  assert_eq!(host.registry.get_guc("isn.weak"), Some("off"));

  let ean = scalar(&mut host, "ean13_in", 1, &[text("9780123456786")])?;
  let ean_val = as_i64(ean.clone());
  assert_eq!(
    as_text(scalar(&mut host, "ean13_out", 1, from_ref(&ean))?),
    "978-0-12-345678-6"
  );
  assert!(as_bool(scalar(&mut host, "is_valid", 1, from_ref(&ean))?));

  let isbn = scalar(&mut host, "isbn_in", 1, &[text("123456789X")])?;
  assert_eq!(
    as_text(scalar(&mut host, "isn_out", 1, &[isbn])?),
    "1-234-56789-X"
  );

  let err = scalar(&mut host, "ean13_in", 1, &[text("9780123456780")])
    .expect_err("invalid check digit must raise ereport(ERROR)");
  assert_eq!(abi_sqlstate(err.as_ref()), "22P02");

  {
    host
      .set_guc("isn.weak", "on")
      .map_err(|err| -> Box<dyn StdError> { Box::new(AbiError::from(err)) })?;
  }
  let weak = scalar(&mut host, "ean13_in", 1, &[text("9780123456780")])?;
  assert!(!as_bool(scalar(&mut host, "is_valid", 1, from_ref(&weak))?));
  let fixed = scalar(&mut host, "make_valid", 1, &[weak])?;
  assert!(as_bool(scalar(&mut host, "is_valid", 1, &[fixed])?));
  assert!(!as_bool(scalar(
    &mut host,
    "isn_weak",
    1,
    &[OwnedDatum::Bool(false)]
  )?));
  assert!(!as_bool(scalar(&mut host, "isn_weak", 0, &[])?));
  assert_eq!(ean_val & 1, 0);
  Ok(())
}

#[test]
fn uuid_ossp_contrib_live_md5_sha1_cryptohash() -> TestResult {
  let Some(dir) = need_dir()? else {
    return Ok(());
  };
  let mut host = ContribHost::new(&dir.path);
  let installed = install(&mut host, &dir.path, "uuid-ossp")?;
  assert_eq!(installed.version, "1.1");

  // The ABI host carries fixed 16-byte `uuid` values as `bytea` payloads because
  // `OwnedDatum` has no raw UUID constructor outside its own crate.
  let nil = as_bytea(scalar(&mut host, "uuid_nil", 0, &[])?);
  assert_eq!(nil, vec![0u8; 16]);

  let ns = scalar(&mut host, "uuid_ns_dns", 0, &[])?;
  assert_eq!(
    uuid_text(&as_bytea(ns.clone())),
    "6ba7b810-9dad-11d1-80b4-00c04fd430c8"
  );

  let v3 = scalar(
    &mut host,
    "uuid_generate_v3",
    2,
    &[ns.clone(), text("www.widgets.com")],
  )?;
  assert_eq!(
    uuid_text(&as_bytea(v3)),
    "3d813cbb-47fb-32ba-91df-831e1593ac29"
  );

  let v5 = scalar(
    &mut host,
    "uuid_generate_v5",
    2,
    &[ns, text("www.widgets.com")],
  )?;
  assert_eq!(
    uuid_text(&as_bytea(v5)),
    "21f7f8de-8051-5b89-8680-0195ef798b6a"
  );

  let bytes = as_bytea(scalar(&mut host, "uuid_generate_v4", 0, &[])?);
  assert_eq!(bytes[6] >> 4, 4);
  assert_eq!(bytes[8] >> 6, 2);
  Ok(())
}

#[test]
fn earthdistance_contrib_live_point_and_math() -> TestResult {
  let Some(dir) = need_dir()? else {
    return Ok(());
  };
  let so_path = dir.path.join("earthdistance.so");
  assert!(so_path.is_file(), "earthdistance.so missing");
  let mut host = ContribHost::new(&dir.path);
  let geo = host
    .abi
    .load_c_func(
      CFuncSpec {
        sql_name: "geo_distance",
        mod_spec: so_path.to_str().ok_or("earthdistance path is not UTF-8")?,
        link_symbol: "geo_distance",
        arg_ty_li: vec![SqlType::Point, SqlType::Point],
        ret_ty: SqlType::Float8,
        strict: true,
        returns_set: false,
        volatility: PluginVolatility::Immutable,
        scope: test_scope(),
      },
      &mut host.registry,
    )
    .map_err(|err| -> Box<dyn StdError> { Box::new(err) })?;
  let same = geo
    .eval_scalar(&[text("(0,0)"), text("(0,0)")], &mut host)
    .map_err(|err| -> Box<dyn StdError> { Box::new(AbiError::from(err)) })?;
  assert_eq!(same, OwnedDatum::Float8(0.0));
  let one_degree = geo
    .eval_scalar(&[text("(0,0)"), text("(0,1)")], &mut host)
    .map_err(|err| -> Box<dyn StdError> { Box::new(AbiError::from(err)) })?;
  let OwnedDatum::Float8(miles) = one_degree else {
    panic!("geo_distance must return float8");
  };
  assert!((miles - 69.093).abs() < 0.01, "miles={miles}");
  Ok(())
}

#[test]
fn btree_gin_contrib_live_operator_classes_and_consistency() -> TestResult {
  let Some(dir) = need_dir()? else {
    return Ok(());
  };
  let mut host = ContribHost::new(&dir.path);
  let installed = install(&mut host, &dir.path, "btree_gin")?;
  assert_eq!(installed.version, "1.4");
  assert!(
    host.stmt_log.iter().any(|stmt| stmt
      .to_ascii_lowercase()
      .starts_with("create operator class")),
    "btree_gin install script never declared its GIN operator classes"
  );

  let so_path = dir.path.join("btree_gin.so");
  let consistent = host
    .abi
    .load_c_func(
      CFuncSpec {
        sql_name: "gin_btree_consistent",
        mod_spec: so_path.to_str().ok_or("btree_gin path is not UTF-8")?,
        link_symbol: "gin_btree_consistent",
        arg_ty_li: vec![
          SqlType::Internal,
          SqlType::Int2,
          SqlType::Text,
          SqlType::Int4,
          SqlType::Internal,
          SqlType::Internal,
        ],
        ret_ty: SqlType::Bool,
        strict: false,
        returns_set: false,
        volatility: PluginVolatility::Immutable,
        scope: test_scope(),
      },
      &mut host.registry,
    )
    .map_err(|err| -> Box<dyn StdError> { Box::new(err) })?;
  let recheck = consistent
    .eval_scalar(
      &[
        text(""),
        OwnedDatum::Int2(0),
        text(""),
        OwnedDatum::Int4(0),
        text(""),
        text(""),
      ],
      &mut host,
    )
    .map_err(|err| -> Box<dyn StdError> { Box::new(AbiError::from(err)) })?;
  assert!(as_bool(recheck));
  Ok(())
}

#[test]
fn pg_stat_statements_contrib_live_load_guc_and_preload_error() -> TestResult {
  let Some(dir) = need_dir()? else {
    return Ok(());
  };
  let mut host = ContribHost::new(&dir.path);
  let installed = install(&mut host, &dir.path, "pg_stat_statements")?;
  assert_eq!(installed.version, "1.13");
  assert!(
    host
      .stmt_log
      .iter()
      .any(|stmt| stmt.to_ascii_lowercase().starts_with("create view")),
    "pg_stat_statements install script never declared its view"
  );
  assert!(
    host
      .stmt_log
      .iter()
      .any(|stmt| stmt.to_ascii_lowercase().contains("drop view")),
    "pg_stat_statements upgrade chain never executed its DROP VIEW"
  );

  let so_path = dir.path.join("pg_stat_statements.so");
  let reset = host
    .abi
    .load_c_func(
      CFuncSpec {
        sql_name: "pg_stat_statements_reset",
        mod_spec: so_path
          .to_str()
          .ok_or("pg_stat_statements path is not UTF-8")?,
        link_symbol: "pg_stat_statements_reset",
        arg_ty_li: Vec::new(),
        ret_ty: SqlType::Void,
        strict: false,
        returns_set: false,
        volatility: PluginVolatility::Volatile,
        scope: test_scope(),
      },
      &mut host.registry,
    )
    .map_err(|err| -> Box<dyn StdError> { Box::new(err) })?;
  let err = reset
    .eval_scalar(&[], &mut host)
    .map_err(AbiError::from)
    .expect_err("pg_stat_statements must reject calls without shared preload");
  assert_eq!(abi_sqlstate(&err), "55000");
  assert!(
    format!("{err}").contains("shared_preload_libraries"),
    "unexpected error: {err}"
  );

  // The real set-returning entry point is loaded too; it must fail the same way
  // before materializing any tuples.
  let stats = host
    .abi
    .load_c_func(
      CFuncSpec {
        sql_name: "pg_stat_statements",
        mod_spec: so_path
          .to_str()
          .ok_or("pg_stat_statements path is not UTF-8")?,
        link_symbol: "pg_stat_statements_1_13",
        arg_ty_li: vec![SqlType::Bool],
        ret_ty: SqlType::Text,
        strict: true,
        returns_set: true,
        volatility: PluginVolatility::Volatile,
        scope: test_scope(),
      },
      &mut host.registry,
    )
    .map_err(|err| -> Box<dyn StdError> { Box::new(err) })?;
  let srf_err = stats
    .eval_set(&[OwnedDatum::Bool(true)], &mut host)
    .map_err(AbiError::from)
    .expect_err("pg_stat_statements SRF must reject calls without shared preload");
  assert_eq!(abi_sqlstate(&srf_err), "55000");
  Ok(())
}

#[test]
fn c_fixture_sql_host_exercises_srf_spi_guc_and_memory_contexts() -> TestResult {
  let Some(fixture) = PgAbiHost::fixture_so_path() else {
    return Err("the C ABI fixture was not compiled by plugin/pg_abi/build.rs".into());
  };
  assert!(
    fixture.is_file(),
    "fixture .so missing at {}",
    fixture.display()
  );
  let Some(dir) = need_dir()? else {
    return Ok(());
  };
  let fixture_path = fixture.to_str().ok_or("fixture path is not valid UTF-8")?;
  write(
    dir.path.join("c_ext_fixture.control"),
    format!(
      "comment = 'C ABI fixture'\ndefault_version = '1.0'\nrelocatable = true\nmodule_pathname = '{fixture_path}'\n"
    ),
  )?;
  write(
    dir.path.join("c_ext_fixture--1.0.sql"),
    "
CREATE FUNCTION c_add_mul(int4, int4) RETURNS int4 AS 'MODULE_PATHNAME', 'add_mul' LANGUAGE C STRICT;
CREATE FUNCTION c_gen_squares(int4) RETURNS SETOF int4 AS 'MODULE_PATHNAME', 'gen_squares' LANGUAGE C STRICT;
CREATE FUNCTION c_spi_eval_int(text) RETURNS int4 AS 'MODULE_PATHNAME', 'spi_eval_int' LANGUAGE C STRICT;
CREATE FUNCTION c_memctx_roundtrip(int4) RETURNS int4 AS 'MODULE_PATHNAME', 'memctx_roundtrip' LANGUAGE C STRICT;
",
  )?;

  let mut host = ContribHost::new(&dir.path);
  if let Some(fixture_dir) = fixture.parent() {
    host.abi.add_search_dir(fixture_dir);
  }
  let installed = install(&mut host, &dir.path, "c_ext_fixture")?;
  assert_eq!(installed.version, "1.0");
  assert_eq!(
    host.registry.get_guc("c_ext_fixture.multiplier"),
    Some("10")
  );
  assert_eq!(host.stmt_log.len(), 4);

  host
    .exec_sql(
      "CREATE TABLE items (id int4 PRIMARY KEY, name text)",
      false,
      0,
    )
    .map_err(|err| -> Box<dyn StdError> { Box::new(AbiError::from(err)) })?;
  host
    .exec_sql(
      "INSERT INTO items VALUES (1, 'a'), (2, 'b'), (3, 'c')",
      false,
      0,
    )
    .map_err(|err| -> Box<dyn StdError> { Box::new(AbiError::from(err)) })?;

  assert_eq!(
    scalar(
      &mut host,
      "c_add_mul",
      2,
      &[OwnedDatum::Int4(3), OwnedDatum::Int4(4)]
    )?,
    OwnedDatum::Int4(70)
  );
  {
    host
      .set_guc("c_ext_fixture.multiplier", "3")
      .map_err(|err| -> Box<dyn StdError> { Box::new(AbiError::from(err)) })?;
  }
  assert_eq!(
    scalar(
      &mut host,
      "c_add_mul",
      2,
      &[OwnedDatum::Int4(3), OwnedDatum::Int4(4)]
    )?,
    OwnedDatum::Int4(21)
  );

  let srf = host.func("c_gen_squares", 1);
  let square_row_li = srf
    .eval_set(&[OwnedDatum::Int4(4)], &mut host)
    .map_err(|err| -> Box<dyn StdError> { Box::new(AbiError::from(err)) })?;
  assert_eq!(
    square_row_li,
    vec![
      vec![OwnedDatum::Int4(1)],
      vec![OwnedDatum::Int4(4)],
      vec![OwnedDatum::Int4(9)],
      vec![OwnedDatum::Int4(16)],
    ]
  );

  let spi = host.func("c_spi_eval_int", 1);
  let count = spi
    .eval_scalar(&[text("SELECT count(*) FROM items")], &mut host)
    .map_err(|err| -> Box<dyn StdError> { Box::new(AbiError::from(err)) })?;
  assert_eq!(count, OwnedDatum::Int4(3));
  assert!(
    host
      .stmt_log
      .iter()
      .any(|stmt| stmt == "SELECT count(*) FROM items"),
    "SPI subquery never reached the SQL host"
  );

  let memctx = host.func("c_memctx_roundtrip", 1);
  let ok = memctx
    .eval_scalar(&[OwnedDatum::Int4(256)], &mut host)
    .map_err(|err| -> Box<dyn StdError> { Box::new(AbiError::from(err)) })?;
  assert_eq!(ok, OwnedDatum::Int4(1));
  Ok(())
}
