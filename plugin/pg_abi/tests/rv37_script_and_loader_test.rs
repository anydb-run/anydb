//! RV37_04 & RV37_05 security, lexical preprocessing, and symlink sandbox tests for `anydb_pg_abi`.

pub mod fixture_path;

use std::{
  borrow::Cow,
  env::temp_dir,
  error::Error,
  fs::{copy, create_dir_all, remove_dir_all, write},
  os::unix::fs::symlink,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_pg_abi::{
  AbiError, ControlInstallReq, ControlUpdateReq, PgAbiHost, get_abi_guc, has_pending_error,
};
use anydb_plugin_core::PluginRegistry;
use anydb_spi_plugin::{PluginHost, PluginResult as SpiResult, PluginScope, PluginSqlResult};
use anydb_spi_type::{DatabaseId, TenantId};
use hio_sync::{AbortSource, AbortToken};

type TestResult = Result<(), Box<dyn Error>>;

struct TempRoot(PathBuf);

impl TempRoot {
  fn new(tag: &str) -> Result<Self, Box<dyn Error>> {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let dir = temp_dir().join(format!("anydb-rv37-{tag}-{}-{nanos}", process::id()));
    create_dir_all(&dir)?;
    Ok(Self(dir))
  }
}

impl Drop for TempRoot {
  fn drop(&mut self) {
    let _ = remove_dir_all(&self.0);
  }
}

struct RecordingSqlHost {
  scope: PluginScope,
  abort_src: AbortSource,
  sql_li: Vec<String>,
}

impl RecordingSqlHost {
  fn new() -> Self {
    Self {
      scope: PluginScope {
        tenant_id: TenantId::new(1).expect("tenant id"),
        db_id: DatabaseId::new(1),
        db_gen: 1,
      },
      abort_src: AbortSource::new(),
      sql_li: Vec::new(),
    }
  }
}

impl PluginHost for RecordingSqlHost {
  fn exec_sql(&mut self, sql: &str, _read_only: bool, _max_row: u64) -> SpiResult<PluginSqlResult> {
    self.sql_li.push(sql.to_owned());
    Ok(PluginSqlResult::default())
  }

  fn get_guc(&self, _name: &str) -> Option<Cow<'_, str>> {
    None
  }

  fn set_guc(&mut self, _name: &str, _value: &str) {}

  fn abort_token(&self) -> AbortToken {
    self.abort_src.token()
  }

  fn tenant_id(&self) -> TenantId {
    self.scope.tenant_id
  }

  fn db_id(&self) -> DatabaseId {
    self.scope.db_id
  }

  fn scope(&self) -> PluginScope {
    self.scope
  }
}

#[test]
fn script_escapes_single_quote_in_module_path_and_splits_single_statement() -> TestResult {
  let root = TempRoot::new("quote-mod")?;
  let ext_dir = root.0.join("ext");
  let lib_dir = root.0.join("lib");
  create_dir_all(&ext_dir)?;
  create_dir_all(&lib_dir)?;

  let fixture_so = fixture_path::fixture_so_path().ok_or("missing fixture .so")?;
  let quoted_so = lib_dir.join("libo'hare.so");
  copy(&fixture_so, &quoted_so)?;

  write(
    ext_dir.join("quotemod.control"),
    "default_version = '1.0'\nrelocatable = true\nmodule_pathname = $libdir/o'hare\n",
  )?;
  write(
    ext_dir.join("quotemod--1.0.sql"),
    "CREATE FUNCTION q_add(int4, int4) RETURNS int4 AS 'MODULE_PATHNAME', 'add_mul' LANGUAGE C STRICT;\n",
  )?;

  let mut abi = PgAbiHost::new();
  abi.add_search_dir(&lib_dir);
  abi.add_search_dir(&ext_dir);
  let empty_reg = PluginRegistry::new();
  let prepared = abi.prepare_control_install(
    ControlInstallReq {
      name: "quotemod",
      schema: Some("public"),
      version: None,
      cascade: false,
    },
    &empty_reg,
  )?;
  assert_eq!(prepared.stmt_li.len(), 1);
  let expected_lit = format!(
    "'{}'",
    quoted_so
      .canonicalize()?
      .to_string_lossy()
      .replace('\'', "''")
  );
  assert!(
    prepared.stmt_li[0].contains(&expected_lit),
    "escaped literal {expected_lit} missing in {}",
    prepared.stmt_li[0]
  );
  Ok(())
}

#[test]
fn script_distinguishes_extschema_and_cross_dep_schema_and_rejects_missing_dep() -> TestResult {
  let root = TempRoot::new("extschema")?;
  let ext_dir = root.0.join("ext");
  create_dir_all(&ext_dir)?;

  write(
    ext_dir.join("dep_b.control"),
    "default_version = '1.0'\nrelocatable = true\n",
  )?;
  write(
    ext_dir.join("dep_b--1.0.sql"),
    "CREATE TABLE @extschema@.t_b(id int);\n",
  )?;
  write(
    ext_dir.join("ext_a.control"),
    "default_version = '1.0'\nrelocatable = true\nrequires = 'dep_b'\n",
  )?;
  write(
    ext_dir.join("ext_a--1.0.sql"),
    "CREATE FUNCTION @extschema@.call_b() RETURNS int AS $$ SELECT count(*) FROM @extschema:dep_b@.t_b $$ LANGUAGE SQL;\n",
  )?;

  let mut abi = PgAbiHost::new();
  abi.add_search_dir(&ext_dir);

  // Without installed dependency schema mapping, `prepare_control_install` rejects `@extschema:dep_b@`.
  let empty_reg = PluginRegistry::new();
  let err = abi
    .prepare_control_install(
      ControlInstallReq {
        name: "ext_a",
        schema: Some("schema_a"),
        version: None,
        cascade: false,
      },
      &empty_reg,
    )
    .expect_err("missing dep_b schema must fail instead of mis-substituting schema_a");
  assert!(matches!(err, AbiError::ScriptExec(_)), "{err:?}");

  // Install `dep_b` into `schema_b`, then install `ext_a` into `schema_a`.
  let mut host = RecordingSqlHost::new();
  let mut reg = PluginRegistry::new();
  abi.install_control_extension(
    ControlInstallReq {
      name: "dep_b",
      schema: Some("schema_b"),
      version: None,
      cascade: false,
    },
    &mut host,
    &mut reg,
  )?;
  host.sql_li.clear();
  abi.install_control_extension(
    ControlInstallReq {
      name: "ext_a",
      schema: Some("schema_a"),
      version: None,
      cascade: false,
    },
    &mut host,
    &mut reg,
  )?;
  assert_eq!(host.sql_li.len(), 1);
  assert!(host.sql_li[0].contains("CREATE FUNCTION schema_a.call_b()"));
  assert!(host.sql_li[0].contains("FROM schema_b.t_b"));
  assert!(!host.sql_li[0].contains("schema_a.t_b"));
  Ok(())
}

#[test]
fn script_ignores_dollar_tags_in_comments_and_quotes_when_stripping_meta_commands() -> TestResult {
  let root = TempRoot::new("lex-meta")?;
  let ext_dir = root.0.join("ext");
  create_dir_all(&ext_dir)?;

  write(
    ext_dir.join("lexext.control"),
    "default_version = '1.0'\nrelocatable = true\n",
  )?;
  let script = "\
-- comment containing $$ and @extschema@
SELECT '$$' AS literal_dollars, E'\\\\\\'$$' AS esc_dollars;
/* block comment $$ @extschema@ */
\\echo should be stripped because quotes and comments did not open dollar-quote
CREATE TABLE @extschema@.t_ok(v text);
CREATE FUNCTION @extschema@.f_ok() RETURNS text AS $$
BEGIN
  RETURN '@extschema@';
END;
$$ LANGUAGE plpgsql;
";
  write(ext_dir.join("lexext--1.0.sql"), script)?;

  let mut abi = PgAbiHost::new();
  abi.add_search_dir(&ext_dir);
  let empty_reg = PluginRegistry::new();
  let prepared = abi.prepare_control_install(
    ControlInstallReq {
      name: "lexext",
      schema: Some("my_sch"),
      version: None,
      cascade: false,
    },
    &empty_reg,
  )?;
  let joined = prepared.stmt_li.join("\n");
  assert!(!joined.contains("\\echo"), "meta-command leaked: {joined}");
  assert!(joined.contains("CREATE TABLE my_sch.t_ok"));
  assert!(joined.contains("CREATE FUNCTION my_sch.f_ok()"));
  assert!(joined.contains("RETURN 'my_sch'"));
  // Comment placeholder must remain untouched.
  assert!(!joined.contains("comment containing $$ and my_sch"));
  Ok(())
}

#[test]
fn prepare_control_install_propagates_module_traversal_error() -> TestResult {
  let root = TempRoot::new("traversal")?;
  let ext_dir = root.0.join("ext");
  create_dir_all(&ext_dir)?;

  write(
    ext_dir.join("badmod.control"),
    "default_version = '1.0'\nrelocatable = true\nmodule_pathname = '../evil.so'\n",
  )?;
  write(ext_dir.join("badmod--1.0.sql"), "SELECT 1;\n")?;

  let mut abi = PgAbiHost::new();
  abi.add_search_dir(&ext_dir);
  let empty_reg = PluginRegistry::new();
  let err = abi
    .prepare_control_install(
      ControlInstallReq {
        name: "badmod",
        schema: Some("public"),
        version: None,
        cascade: false,
      },
      &empty_reg,
    )
    .expect_err("traversal module_pathname must error");
  assert!(matches!(err, AbiError::DynamicLoad(_)), "{err:?}");
  Ok(())
}

#[test]
fn resolve_so_path_and_open_library_reject_symlink_escape_outside_root() -> TestResult {
  let root = TempRoot::new("symlink-escape")?;
  let allowed = root.0.join("allowed");
  let outside = root.0.join("outside");
  create_dir_all(&allowed)?;
  create_dir_all(&outside)?;

  let fixture_so = fixture_path::fixture_so_path().ok_or("missing fixture .so")?;
  let outside_so = outside.join("evil.so");
  copy(&fixture_so, &outside_so)?;
  let link_so = allowed.join("evil.so");
  symlink(&outside_so, &link_so)?;

  let mut abi = PgAbiHost::new();
  abi.add_search_dir(&allowed);

  let err1 = abi
    .resolve_so_path("$libdir/evil")
    .expect_err("symlink escaping $libdir must be rejected");
  assert!(matches!(err1, AbiError::DynamicLoad(_)), "{err1:?}");

  let mut reg = PluginRegistry::new();
  let err2 = match abi.open_library(link_so.to_str().ok_or("utf8")?, &mut reg) {
    Ok(_) => return Err("absolute symlink escaping root must be rejected".into()),
    Err(err) => err,
  };
  assert!(matches!(err2, AbiError::DynamicLoad(_)), "{err2:?}");
  Ok(())
}

#[test]
fn open_library_canonicalizes_symlink_cache_key_and_closes_failed_magic_handle() -> TestResult {
  let root = TempRoot::new("symlink-canon")?;
  let allowed = root.0.join("allowed");
  create_dir_all(&allowed)?;

  let fixture_so = fixture_path::fixture_so_path().ok_or("missing fixture .so")?;
  let real_so = allowed.join("real_fixture.so");
  let alias_so = allowed.join("alias_fixture.so");
  copy(&fixture_so, &real_so)?;
  symlink(&real_so, &alias_so)?;

  let mut abi = PgAbiHost::new();
  abi.add_search_dir(&allowed);
  let mut reg = PluginRegistry::new();

  let lib1 = abi.open_library(real_so.to_str().ok_or("utf8")?, &mut reg)?;
  let lib2 = abi.open_library(alias_so.to_str().ok_or("utf8")?, &mut reg)?;
  assert!(
    Rc::ptr_eq(&lib1, &lib2),
    "real and symlinked paths must share one canonical cache entry"
  );
  assert_eq!(lib1.path(), real_so.canonicalize()?);

  // Verify `verify_magic` failure rejects a valid non-PG system shared object
  // cleanly without leaking/pinning a usable handle.
  for sys_so in [
    Path::new("/lib/x86_64-linux-gnu/libc.so.6"),
    Path::new("/lib64/libc.so.6"),
  ] {
    if sys_so.is_file() {
      let mut sys_abi = PgAbiHost::new();
      if let Some(parent) = sys_so.parent() {
        sys_abi.add_search_dir(parent);
      }
      let err = match sys_abi.open_library(sys_so.to_str().ok_or("utf8")?, &mut reg) {
        Ok(_) => return Err("libc lacks Pg_magic_func".into()),
        Err(err) => err,
      };
      assert!(matches!(err, AbiError::MagicMismatch(_)), "{err:?}");
      break;
    }
  }
  Ok(())
}

#[test]
fn script_escapes_extschema_and_dep_schema_and_rejects_dollar_breakout() -> TestResult {
  let root = TempRoot::new("rv57-schema-escape")?;
  let ext_dir = root.0.join("ext");
  create_dir_all(&ext_dir)?;

  write(
    ext_dir.join("dep_x.control"),
    "default_version = '1.0'\nrelocatable = true\n",
  )?;
  write(
    ext_dir.join("dep_x--1.0.sql"),
    "CREATE TABLE @extschema@.t_dep(id int);\n",
  )?;
  write(
    ext_dir.join("ext_y.control"),
    "default_version = '1.0'\nrelocatable = true\nrequires = 'dep_x'\n",
  )?;
  write(
    ext_dir.join("ext_y--1.0.sql"),
    "CREATE TABLE @extschema@.t_main(id int);\n\
     CREATE FUNCTION @extschema@.fn_y() RETURNS int AS $body$ SELECT count(*) FROM @extschema@.t_main, @extschema:dep_x@.t_dep $body$ LANGUAGE SQL;\n",
  )?;

  let mut abi = PgAbiHost::new();
  abi.add_search_dir(&ext_dir);
  let mut host = RecordingSqlHost::new();
  let mut reg = PluginRegistry::new();

  let nasty_dep_schema = "dep\"x; DROP TABLE dep_victim; --";
  abi.install_control_extension(
    ControlInstallReq {
      name: "dep_x",
      schema: Some(nasty_dep_schema),
      version: None,
      cascade: false,
    },
    &mut host,
    &mut reg,
  )?;

  let nasty_schema = "public; DROP TABLE victim; --";
  let prepared = abi.prepare_control_install(
    ControlInstallReq {
      name: "ext_y",
      schema: Some(nasty_schema),
      version: None,
      cascade: false,
    },
    &reg,
  )?;
  assert_eq!(prepared.stmt_li.len(), 2);
  assert!(prepared.stmt_li[0].contains("\"public; DROP TABLE victim; --\".t_main"));
  assert!(prepared.stmt_li[1].contains("\"dep\"\"x; DROP TABLE dep_victim; --\".t_dep"));

  // Single quote or dollar-tag delimiter inside dollar-quoted body must be rejected cleanly.
  for bad_schema in [
    "evil'; DROP TABLE victim; --",
    "evil$body$; DROP TABLE victim; --",
  ] {
    let err_dollar = abi
      .prepare_control_install(
        ControlInstallReq {
          name: "ext_y",
          schema: Some(bad_schema),
          version: None,
          cascade: false,
        },
        &reg,
      )
      .expect_err("quote or dollar tag in schema inside dollar-quoted body must fail");
    assert!(
      matches!(err_dollar, AbiError::ScriptExec(_)),
      "{err_dollar:?}"
    );
  }

  // NUL / control characters must fail validation upfront.
  let err_nul = abi
    .prepare_control_install(
      ControlInstallReq {
        name: "dep_x",
        schema: Some("bad\0schema"),
        version: None,
        cascade: false,
      },
      &reg,
    )
    .expect_err("NUL in schema must fail");
  assert!(matches!(err_nul, AbiError::ControlParse(_)), "{err_nul:?}");
  Ok(())
}

#[test]
fn update_control_extension_resolves_dep_schema_and_utf8_escape_lexer() -> TestResult {
  let root = TempRoot::new("rv57-update-lex")?;
  let ext_dir = root.0.join("ext");
  create_dir_all(&ext_dir)?;

  write(
    ext_dir.join("dep_u.control"),
    "default_version = '1.0'\nrelocatable = true\n",
  )?;
  write(
    ext_dir.join("dep_u--1.0.sql"),
    "CREATE TABLE @extschema@.u_tbl(id int);\n",
  )?;
  write(
    ext_dir.join("ext_u.control"),
    "default_version = '1.1'\nrelocatable = true\nrequires = 'dep_u'\n",
  )?;
  write(
    ext_dir.join("ext_u--1.0.sql"),
    "CREATE TABLE @extschema@.v_tbl(id int);\n",
  )?;
  write(
    ext_dir.join("ext_u--1.0--1.1.sql"),
    "\
SELECT E'\\中' AS utf8_esc;
/* outer /* nested */ comment ; */
\\echo skip meta line
CREATE FUNCTION @extschema@.u_fn() RETURNS int AS $$
SELECT count(*) FROM @extschema:dep_u@.u_tbl;
$$ LANGUAGE SQL;
SELECT E'trailing\\",
  )?;

  let mut abi = PgAbiHost::new();
  abi.add_search_dir(&ext_dir);
  let mut host = RecordingSqlHost::new();
  let mut reg = PluginRegistry::new();

  abi.install_control_extension(
    ControlInstallReq {
      name: "dep_u",
      schema: Some("dep_sch"),
      version: None,
      cascade: false,
    },
    &mut host,
    &mut reg,
  )?;
  abi.install_control_extension(
    ControlInstallReq {
      name: "ext_u",
      schema: Some("app_sch"),
      version: Some("1.0"),
      cascade: false,
    },
    &mut host,
    &mut reg,
  )?;
  host.sql_li.clear();

  let dest = abi.update_control_extension(
    ControlUpdateReq {
      name: "ext_u",
      from_ver: "1.0",
      to_ver: Some("1.1"),
      schema: "app_sch",
    },
    &mut host,
    &reg,
  )?;
  assert_eq!(dest, "1.1");
  assert_eq!(host.sql_li.len(), 3);
  assert_eq!(host.sql_li[0], "SELECT E'\\中' AS utf8_esc");
  assert!(!host.sql_li[1].contains("\\echo"));
  assert!(host.sql_li[1].contains("CREATE FUNCTION app_sch.u_fn()"));
  assert!(host.sql_li[1].contains("FROM dep_sch.u_tbl"));
  assert_eq!(host.sql_li[2], "SELECT E'trailing\\");
  Ok(())
}

#[test]
fn failed_pg_init_rolls_back_custom_guc_and_pending_error() -> TestResult {
  let root = TempRoot::new("rv57-init-rollback")?;
  let lib_dir = root.0.join("lib");
  create_dir_all(&lib_dir)?;

  let fail_fixture_so = fixture_path::fixture_so_path()
    .ok_or("missing fixture .so")?
    .with_file_name("c_ext_fail_init_fixture.so");
  let so_path = lib_dir.join("fail_init.so");
  copy(&fail_fixture_so, &so_path)?;

  let mut abi = PgAbiHost::new();
  abi.add_search_dir(&lib_dir);
  let mut reg = PluginRegistry::new();
  let err = match abi.open_library(so_path.to_str().ok_or("utf8")?, &mut reg) {
    Ok(_) => return Err("_PG_init failure must error".into()),
    Err(err) => err,
  };
  assert!(
    err.to_string().contains("intentional _PG_init failure"),
    "{err:?}"
  );
  // Verify BOTH the GUC registered before the error AND earlier ones from the failing
  // `_PG_init` are rolled back with zero lingering pending error.
  assert_eq!(get_abi_guc("rv57.fail_guc"), None);
  assert_eq!(get_abi_guc("c_ext_fixture.multiplier"), None);
  assert!(!has_pending_error());
  Ok(())
}
