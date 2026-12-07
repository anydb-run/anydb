//! End-to-end tests for Rust-as-config `PgPlugin`, built-in feature plugins, and PG 19 C-ABI extensions.

use std::error;
#[cfg(feature = "pg_abi")]
use std::{
  env::temp_dir,
  fs::{create_dir_all, remove_dir_all, write},
  path::{Path, PathBuf},
  process::id as process_id,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb::{AnyDbConfig, AnyDbInstance, QueryOutcome};
#[cfg(feature = "builtin_all")]
use anydb_base::TimeoutBudget;
use anydb_base::{OwnedDatum, SqlType};
#[cfg(feature = "pg_abi")]
use anydb_pg_abi::{PgAbiHost, UPSTREAM_EXT_BUILD};
use anydb_pg_proto::PgResult;
use anydb_plugin_spi::{
  PgPlugin, PluginFuncDef, PluginGucDef, PluginHost, PluginManifest, PluginOpDef,
};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(out: PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn cell_text(out: &QueryOutcome, row: usize, col: usize) -> String {
  out.row_li[row][col]
    .as_deref()
    .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
    .unwrap_or_default()
}

#[derive(Clone, Default)]
struct CustomMathPlugin;

impl PgPlugin for CustomMathPlugin {
  fn manifest(&self) -> PluginManifest {
    PluginManifest::simple("custom_math", "1.0", "Custom Rust plugin test extension")
  }

  fn func_li(&self) -> Vec<PluginFuncDef> {
    vec![PluginFuncDef::scalar_fn(
      "custom_scale_add",
      vec![SqlType::Int4, SqlType::Int4],
      SqlType::Int8,
      fn_custom_scale_add,
    )]
  }

  fn op_li(&self) -> Vec<PluginOpDef> {
    vec![PluginOpDef {
      symbol: String::from("#+#"),
      left_ty: Some(SqlType::Int4),
      right_ty: SqlType::Int4,
      ret_ty: SqlType::Int8,
      func_name: String::from("custom_scale_add"),
    }]
  }

  fn guc_li(&self) -> Vec<PluginGucDef> {
    vec![PluginGucDef {
      name: String::from("custom_math.scale"),
      default_val: String::from("3"),
      short_desc: String::from("Scale factor for custom_scale_add"),
    }]
  }
}

fn fn_custom_scale_add(
  args: &[OwnedDatum],
  ctx: &mut dyn PluginHost,
) -> anydb_plugin_spi::Result<OwnedDatum> {
  let a = match args[0] {
    OwnedDatum::Int4(v) => i64::from(v),
    OwnedDatum::Int8(v) => v,
    _ => 0,
  };
  let b = match args[1] {
    OwnedDatum::Int4(v) => i64::from(v),
    OwnedDatum::Int8(v) => v,
    _ => 0,
  };
  let scale = ctx
    .get_guc("custom_math.scale")
    .and_then(|s| s.parse::<i64>().ok())
    .unwrap_or(1);
  Ok(OwnedDatum::Int8((a + b) * scale))
}

#[derive(Clone, Default)]
struct DepBasePlugin;

impl PgPlugin for DepBasePlugin {
  fn manifest(&self) -> PluginManifest {
    PluginManifest::simple("dep_base", "1.0", "Dependency target for install checks")
  }
}

#[derive(Clone, Default)]
struct DepUserPlugin;

impl PgPlugin for DepUserPlugin {
  fn manifest(&self) -> PluginManifest {
    let mut manifest = PluginManifest::simple("dep_user", "1.0", "Depends on dep_base");
    manifest.require_li = vec![String::from("dep_base")];
    manifest
  }
}

#[test]
fn builtin_dependency_check_is_database_scoped() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut instance = AnyDbInstance::builder(AnyDbConfig::default())
      .with_plugin_factory(|| DepBasePlugin)
      .with_plugin_factory(|| DepUserPlugin)
      .build()
      .await?;
    let mut db1 = instance.session()?;
    sql(db1.execute("CREATE DATABASE dep_other").await)?;

    // Installing the dependency in the default database makes it globally
    // known to the registry, but must not satisfy another database's check.
    sql(db1.execute("CREATE EXTENSION dep_base").await)?;
    sql(db1.execute("CREATE EXTENSION dep_user").await)?;

    let mut db2 = sql(instance.session_as("anydb", "dep_other", "anydb").await)?;
    let diag = db2
      .execute("CREATE EXTENSION dep_user")
      .await
      .err()
      .ok_or("dependent extension installed without its local dependency")?;
    assert_eq!(diag.sqlstate, "42704");
    sql(
      db2
        .execute("SELECT count(*) FROM pg_extension WHERE extname = 'dep_user'")
        .await,
    )?;

    // Once the dependency is installed in this database, the dependent
    // extension installs normally.
    sql(db2.execute("CREATE EXTENSION dep_base").await)?;
    sql(db2.execute("CREATE EXTENSION dep_user").await)?;
    let ext = sql(
      db2
        .execute("SELECT extname FROM pg_extension WHERE extname = 'dep_user'")
        .await,
    )?;
    assert_eq!(ext.row_li.len(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn custom_rust_plugin_builder_e2e() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbInstance::builder(AnyDbConfig::default())
      .with_auto_plugin(CustomMathPlugin)
      .build()
      .await?;
    let mut session = instance.session()?;

    let res = sql(session.execute("SELECT custom_scale_add(2, 5)").await)?;
    assert_eq!(cell_text(&res, 0, 0), "21");

    let op_res = sql(session.execute("SELECT 4::int4 #+# 6::int4").await)?;
    assert_eq!(cell_text(&op_res, 0, 0), "30");

    let guc0 = sql(session.execute("SHOW custom_math.scale").await)?;
    assert_eq!(cell_text(&guc0, 0, 0), "3");

    sql(session.execute("SET custom_math.scale = '10'").await)?;
    let res2 = sql(session.execute("SELECT custom_scale_add(2, 5)").await)?;
    assert_eq!(cell_text(&res2, 0, 0), "70");

    let exts = sql(
      session
        .execute("SELECT extname, extversion FROM pg_extension WHERE extname = 'custom_math'")
        .await,
    )?;
    assert_eq!(exts.row_li.len(), 1);
    assert_eq!(cell_text(&exts, 0, 0), "custom_math");
    assert_eq!(cell_text(&exts, 0, 1), "1.0");
    Ok(())
  })
}

#[cfg(feature = "builtin_all")]
#[test]
fn builtin_extensions_sql_lifecycle_e2e() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    let avail = sql(
      session
        .execute("SELECT name FROM pg_available_extensions ORDER BY name")
        .await,
    )?;
    let avail_names: Vec<String> = (0..avail.row_li.len())
      .map(|i| cell_text(&avail, i, 0))
      .collect();
    for expected in [
      "citext",
      "fuzzystrmatch",
      "hstore",
      "pg_trgm",
      "pgcrypto",
      "unaccent",
      "uuid-ossp",
      "vector",
    ] {
      assert!(
        avail_names.iter().any(|n| n == expected),
        "missing built-in extension {expected} in {avail_names:?}"
      );
    }

    for ext in [
      "pg_trgm",
      "pgcrypto",
      "\"uuid-ossp\"",
      "citext",
      "unaccent",
      "fuzzystrmatch",
      "vector",
      "hstore",
    ] {
      sql(session.execute(&format!("CREATE EXTENSION {ext}")).await)?;
    }

    // pg_trgm
    let sim = sql(
      session
        .execute("SELECT similarity('word', 'two words')")
        .await,
    )?;
    let sim_val: f32 = cell_text(&sim, 0, 0).parse()?;
    assert!(sim_val > 0.3 && sim_val < 0.5, "similarity={sim_val}");

    let trgm = sql(session.execute("SELECT show_trgm('abc')").await)?;
    assert!(cell_text(&trgm, 0, 0).contains("abc"));

    let pct = sql(session.execute("SELECT 'hello' % 'hallo'").await)?;
    assert_eq!(cell_text(&pct, 0, 0), "t");

    let dist = sql(session.execute("SELECT 'cat'::text <-> 'car'::text").await)?;
    let dist_val: f32 = cell_text(&dist, 0, 0).parse()?;
    assert!(dist_val > 0.4 && dist_val < 0.9);

    sql(
      session
        .execute("SET pg_trgm.similarity_threshold = '0.85'")
        .await,
    )?;
    let guc = sql(session.execute("SHOW pg_trgm.similarity_threshold").await)?;
    assert_eq!(cell_text(&guc, 0, 0), "0.85");
    sql(session.execute("SELECT set_limit(0.45)").await)?;
    let guc2 = sql(session.execute("SHOW pg_trgm.similarity_threshold").await)?;
    assert_eq!(cell_text(&guc2, 0, 0), "0.45");

    // pgcrypto & uuid-ossp
    let uuid_len = sql(
      session
        .execute("SELECT char_length(gen_random_uuid()::text)")
        .await,
    )?;
    assert_eq!(cell_text(&uuid_len, 0, 0), "36");
    let dig = sql(
      session
        .execute("SELECT octet_length(digest('abc', 'sha256'))")
        .await,
    )?;
    assert_eq!(cell_text(&dig, 0, 0), "32");
    let mac = sql(
      session
        .execute("SELECT octet_length(hmac('msg', 'key', 'sha256'))")
        .await,
    )?;
    assert_eq!(cell_text(&mac, 0, 0), "32");
    let pgp = sql(
      session
        .execute("SELECT pgp_sym_decrypt(pgp_sym_encrypt('secret-msg', 'pass1'), 'pass1')")
        .await,
    )?;
    assert_eq!(cell_text(&pgp, 0, 0), "secret-msg");

    let v5 = sql(
      session
        .execute("SELECT uuid_generate_v5(uuid_ns_dns(), 'example.com')::text")
        .await,
    )?;
    assert_eq!(
      cell_text(&v5, 0, 0),
      "cfbff0d1-9375-5685-968c-48ce8b15ae17"
    );

    // citext, unaccent, fuzzystrmatch
    sql(
      session
        .execute("CREATE TABLE users_ci (id int4 PRIMARY KEY, email citext)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO users_ci VALUES (1, 'Alice@Example.com')")
        .await,
    )?;
    let ci = sql(
      session
        .execute("SELECT citext_eq(email, 'ALICE@EXAMPLE.COM') FROM users_ci")
        .await,
    )?;
    assert_eq!(cell_text(&ci, 0, 0), "t");

    let unacc = sql(session.execute("SELECT unaccent('Éléphant')").await)?;
    assert_eq!(cell_text(&unacc, 0, 0), "Elephant");

    let fuzzy = sql(
      session
        .execute(
          "SELECT levenshtein('kitten', 'sitting'), soundex('Robert'), metaphone('PostgreSQL', 6)",
        )
        .await,
    )?;
    assert_eq!(cell_text(&fuzzy, 0, 0), "3");
    assert_eq!(cell_text(&fuzzy, 0, 1), "R163");
    assert!(!cell_text(&fuzzy, 0, 2).is_empty());

    // vector + HNSW index creation & backfill
    sql(
      session
        .execute("CREATE TABLE docs_vec (id int4 PRIMARY KEY, emb vector(3))")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO docs_vec VALUES (1, '[1,0,0]'), (2, '[0,1,0]')")
        .await,
    )?;
    sql(
      session
        .execute("CREATE INDEX docs_vec_hnsw ON docs_vec USING hnsw (emb vector_l2_ops)")
        .await,
    )?;
    let vec_tbl_id = instance
      .engine()
      .dir
      .borrow()
      .table(
        session.auth().tenant_id,
        session.auth().db_id,
        "docs_vec",
      )
      .unwrap()
      .meta
      .table_id
      .get();
    assert!(instance.engine().tier2.has_hnsw(vec_tbl_id));

    let vdist = sql(
      session
        .execute("SELECT l2_distance('[0,0]'::vector, '[3,4]'::vector), vector_dims('[1,2,3]'::vector)")
        .await,
    )?;
    assert_eq!(cell_text(&vdist, 0, 0), "5.0");
    assert_eq!(cell_text(&vdist, 0, 1), "3");

    // hstore scalar, ops, and multi-column each(...) SRF
    let hs = sql(
      session
        .execute("SELECT hstore(ARRAY['a', '1', 'b', 'hello']) -> 'b'")
        .await,
    )?;
    assert_eq!(cell_text(&hs, 0, 0), "hello");

    let hs_ops = sql(
      session
        .execute(
          "SELECT ('\"a\"=>\"1\", \"b\"=>\"2\"'::hstore) ? 'a', ('\"a\"=>\"1\", \"b\"=>\"2\"'::hstore) @> ('\"a\"=>\"1\"'::hstore), hstore_to_json('\"a\"=>\"1\"'::hstore)",
        )
        .await,
    )?;
    assert_eq!(cell_text(&hs_ops, 0, 0), "t");
    assert_eq!(cell_text(&hs_ops, 0, 1), "t");
    assert_eq!(cell_text(&hs_ops, 0, 2), "{\"a\":\"1\"}");

    // The `?` operator keeps the JSONB meaning for JSONB operands and the
    // extension meaning for extension types.
    let json_exists = sql(
      session
        .execute("SELECT '{\"a\":1}'::jsonb ? 'a', '{\"a\":1}'::jsonb ? 'b'")
        .await,
    )?;
    assert_eq!(cell_text(&json_exists, 0, 0), "t");
    assert_eq!(cell_text(&json_exists, 0, 1), "f");

    let hs_each = sql(
      session
        .execute("SELECT key, value FROM each('\"b\"=>\"world\", \"a\"=>\"hi\"'::hstore) ORDER BY key")
        .await,
    )?;
    assert_eq!(hs_each.row_li.len(), 2);
    assert_eq!(cell_text(&hs_each, 0, 0), "a");
    assert_eq!(cell_text(&hs_each, 0, 1), "hi");
    assert_eq!(cell_text(&hs_each, 1, 0), "b");
    assert_eq!(cell_text(&hs_each, 1, 1), "world");

    // ALTER EXTENSION, DROP EXTENSION, and reload_catalog persistence
    sql(
      session
        .execute("ALTER EXTENSION pg_trgm SET SCHEMA public")
        .await,
    )?;
    sql(session.execute("DROP EXTENSION unaccent").await)?;
    let dropped = sql(
      session
        .execute("SELECT extname FROM pg_extension WHERE extname = 'unaccent'")
        .await,
    )?;
    assert!(dropped.row_li.is_empty());

    assert!(instance.engine().reload_catalog(TimeoutBudget::empty()).await?);
    let restored = sql(
      session
        .execute("SELECT extname FROM pg_extension WHERE extname = 'pg_trgm'")
        .await,
    )?;
    assert_eq!(restored.row_li.len(), 1);

    Ok(())
  })
}

#[cfg(feature = "pg_abi")]
struct TempExtDir {
  path: PathBuf,
}

#[cfg(feature = "pg_abi")]
impl TempExtDir {
  fn create() -> Self {
    let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| d.as_nanos());
    let path = temp_dir().join(format!("anydb_ext_fixture_{}_{}", process_id(), nanos));
    create_dir_all(&path).expect("create temp extension dir");
    Self { path }
  }
}

#[cfg(feature = "pg_abi")]
impl Drop for TempExtDir {
  fn drop(&mut self) {
    let _ = remove_dir_all(&self.path);
  }
}

#[cfg(feature = "pg_abi")]
#[test]
fn native_c_abi_extension_e2e() -> TestResult {
  let Some(so_path) = PgAbiHost::fixture_so_path() else {
    return Err("the C ABI fixture was not compiled by plugin/pg_abi/build.rs".into());
  };
  let so_path = so_path.to_str().ok_or("fixture path is not valid UTF-8")?;
  let ext_dir = TempExtDir::create();
  write(
    ext_dir.path.join("c_demo.control"),
    format!(
      "comment = 'Native C ABI fixture'\ndefault_version = '1.0'\nmodule_pathname = '{so_path}'\nrelocatable = true\n"
    ),
  )?;
  write(
    ext_dir.path.join("c_demo--1.0.sql"),
    "
CREATE FUNCTION add_mul(int4, int4) RETURNS int4 AS 'MODULE_PATHNAME', 'add_mul' LANGUAGE C STRICT;
CREATE FUNCTION fmt_greeting(text) RETURNS text AS 'MODULE_PATHNAME', 'fmt_greeting' LANGUAGE C STRICT;
CREATE FUNCTION sum_int4_array(int4[]) RETURNS int4 AS 'MODULE_PATHNAME', 'sum_int4_array' LANGUAGE C STRICT;
CREATE FUNCTION make_int4_array(int4) RETURNS int4[] AS 'MODULE_PATHNAME', 'make_int4_array' LANGUAGE C STRICT;
CREATE FUNCTION fail_with_code(text) RETURNS int4 AS 'MODULE_PATHNAME', 'fail_with_code' LANGUAGE C STRICT;
CREATE FUNCTION gen_squares(int4) RETURNS SETOF int4 AS 'MODULE_PATHNAME', 'gen_squares' LANGUAGE C STRICT;
CREATE FUNCTION spi_eval_int(text) RETURNS int4 AS 'MODULE_PATHNAME', 'spi_eval_int' LANGUAGE C STRICT;
",
  )?;

  let upstream = if UPSTREAM_EXT_BUILD {
    Some(
      PgAbiHost::upstream_ext_dir()
        .expect("upstream contrib build advertised but no artifact directory was found"),
    )
  } else {
    None
  };
  let fixture_dir = Path::new(so_path)
    .parent()
    .ok_or("fixture path has no parent directory")?;
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut builder = AnyDbInstance::builder(AnyDbConfig::default())
      .with_native_dir(&ext_dir.path)
      .with_native_dir(fixture_dir);
    if let Some(dir) = &upstream {
      builder = builder.with_native_dir(dir).with_native_dir(dir.join("share"));
    }
    let instance = builder.build().await?;
    let mut session = instance.session()?;

    // Direct CREATE FUNCTION ... LANGUAGE C
    sql(
      session
        .execute(&format!(
          "CREATE FUNCTION direct_add_mul(int4, int4) RETURNS int4 AS '{so_path}', 'add_mul' LANGUAGE C STRICT"
        ))
        .await,
    )?;
    let direct = sql(session.execute("SELECT direct_add_mul(3, 4)").await)?;
    assert_eq!(cell_text(&direct, 0, 0), "70");

    // Full .control + --1.0.sql extension install
    sql(session.execute("CREATE EXTENSION c_demo").await)?;
    let exts = sql(
      session
        .execute("SELECT extname, extversion FROM pg_extension WHERE extname = 'c_demo'")
        .await,
    )?;
    assert_eq!(exts.row_li.len(), 1);
    assert_eq!(cell_text(&exts, 0, 1), "1.0");

    assert_eq!(
      cell_text(&sql(session.execute("SELECT add_mul(5, 6)").await)?, 0, 0),
      "110"
    );

    sql(
      session
        .execute("SET c_ext_fixture.multiplier = '3'")
        .await,
    )?;
    assert_eq!(
      cell_text(
        &sql(session.execute("SHOW c_ext_fixture.multiplier").await)?,
        0,
        0
      ),
      "3"
    );
    assert_eq!(
      cell_text(&sql(session.execute("SELECT add_mul(5, 6)").await)?, 0, 0),
      "33"
    );

    assert_eq!(
      cell_text(
        &sql(session.execute("SELECT fmt_greeting('TiKV')").await)?,
        0,
        0
      ),
      "hello, TiKV (mult=3)!"
    );

    assert_eq!(
      cell_text(
        &sql(session.execute("SELECT sum_int4_array(ARRAY[1, 2, 3, 4])").await)?,
        0,
        0
      ),
      "10"
    );
    assert_eq!(
      cell_text(&sql(session.execute("SELECT make_int4_array(3)").await)?, 0, 0),
      "{10,20,30}"
    );

    let err = session
      .execute("SELECT fail_with_code('boom')")
      .await
      .expect_err("expected ereport error");
    assert_eq!(err.sqlstate, "22023");
    assert!(err.message.contains("bad fixture input: boom"));

    let srf = sql(session.execute("SELECT * FROM gen_squares(4)").await)?;
    let sq: Vec<String> = (0..srf.row_li.len())
      .map(|i| cell_text(&srf, i, 0))
      .collect();
    assert_eq!(sq, vec!["1", "4", "9", "16"]);

    sql(
      session
        .execute("CREATE TABLE items (id int4 PRIMARY KEY, name text)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO items VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        .await,
    )?;
    let spi = sql(
      session
        .execute("SELECT spi_eval_int('SELECT count(*) FROM items')")
        .await,
    )?;
    assert_eq!(cell_text(&spi, 0, 0), "3");

    // Real CREATE EXTENSION for the compiled upstream PostgreSQL 19 modules. The embedded
    // DDL executor does not model `ALTER TYPE ... SET (...)` yet, so ltree installs its
    // base 1.1 script; the C module, type registration and function loading are identical.
    if upstream.is_some() {
      for stmt in [
        "CREATE EXTENSION ltree VERSION '1.1'",
        "CREATE EXTENSION isn",
        "CREATE EXTENSION citext",
        "CREATE EXTENSION \"uuid-ossp\"",
      ] {
        sql(session.execute(stmt).await)?;
      }
      let exts = sql(
        session
          .execute(
            "SELECT extname, extversion FROM pg_extension WHERE extname IN ('ltree', 'isn', 'citext', 'uuid-ossp') ORDER BY extname",
          )
          .await,
      )?;
      assert_eq!(exts.row_li.len(), 4);
      assert_eq!(cell_text(&exts, 0, 0), "citext");
      assert_eq!(cell_text(&exts, 1, 0), "isn");
      assert_eq!(cell_text(&exts, 2, 0), "ltree");
      assert_eq!(cell_text(&exts, 2, 1), "1.1");
      assert_eq!(cell_text(&exts, 3, 0), "uuid-ossp");

      // `ddl.rs` registers script-declared extension types; verify both the varlena
      // (ltree) and int8-like (ean13) mappings survived the install.
      {
        let reg = instance.engine().plugin_reg.borrow();
        assert_eq!(
          reg.resolve_type("ltree").map(|ty| ty.base_ty),
          Some(SqlType::Text)
        );
        assert_eq!(
          reg.resolve_type("ean13").map(|ty| ty.base_ty),
          Some(SqlType::Int8)
        );
      }
    }

    Ok(())
  })
}

#[cfg(feature = "builtin_all")]
async fn ext_count(
  session: &mut anydb::SessionHandle,
  name: &str,
) -> Result<usize, Box<dyn error::Error>> {
  let out = sql(
    session
      .execute(&format!(
        "SELECT count(*) FROM pg_extension WHERE extname = '{name}'"
      ))
      .await,
  )?;
  Ok(cell_text(&out, 0, 0).parse()?)
}

#[cfg(feature = "builtin_all")]
fn assert_undefined(out: PgResult<QueryOutcome>) -> TestResult {
  let diag = out.err().ok_or("statement unexpectedly succeeded")?;
  assert!(
    matches!(diag.sqlstate, "42704" | "42883"),
    "unexpected sqlstate {}: {}",
    diag.sqlstate,
    diag.message
  );
  Ok(())
}

#[cfg(feature = "builtin_all")]
#[test]
fn extension_state_is_database_scoped() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut instance = AnyDbInstance::new(AnyDbConfig::default()).await?;
    let mut db1 = instance.session()?;
    sql(db1.execute("CREATE DATABASE iso_other").await)?;
    sql(db1.execute("CREATE EXTENSION hstore").await)?;
    let mut db2 = sql(instance.session_as("anydb", "iso_other", "anydb").await)?;

    assert_eq!(ext_count(&mut db1, "hstore").await?, 1);
    assert_eq!(
      ext_count(&mut db2, "hstore").await?,
      0,
      "database A leaked hstore"
    );
    assert_undefined(db2.execute("SELECT hstore(ARRAY['a', '1'])").await)?;
    sql(db1.execute("SELECT hstore(ARRAY['a', '1'])").await)?;

    sql(db2.execute("CREATE EXTENSION pg_trgm").await)?;
    assert_eq!(ext_count(&mut db2, "pg_trgm").await?, 1);
    assert_eq!(
      ext_count(&mut db1, "pg_trgm").await?,
      0,
      "database B leaked pg_trgm"
    );
    assert_undefined(db1.execute("SELECT similarity('a', 'ab')").await)?;
    sql(db2.execute("SELECT similarity('a', 'ab')").await)?;
    Ok(())
  })
}

#[cfg(feature = "builtin_all")]
#[test]
fn extension_install_rolls_back_with_the_transaction() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(session.execute("BEGIN").await)?;
    sql(session.execute("CREATE EXTENSION hstore").await)?;
    sql(session.execute("SELECT hstore(ARRAY['a', '1'])").await)?;
    sql(session.execute("ROLLBACK").await)?;
    assert_eq!(ext_count(&mut session, "hstore").await?, 0);
    assert_undefined(session.execute("SELECT hstore(ARRAY['a', '1'])").await)?;

    sql(session.execute("BEGIN").await)?;
    sql(session.execute("CREATE EXTENSION pg_trgm").await)?;
    sql(session.execute("SAVEPOINT sp").await)?;
    sql(session.execute("CREATE EXTENSION hstore").await)?;
    sql(session.execute("SELECT hstore(ARRAY['a', '1'])").await)?;
    sql(session.execute("ROLLBACK TO SAVEPOINT sp").await)?;
    assert_eq!(ext_count(&mut session, "hstore").await?, 0);
    assert_eq!(ext_count(&mut session, "pg_trgm").await?, 1);
    sql(session.execute("SELECT similarity('a', 'ab')").await)?;

    sql(session.execute("SAVEPOINT sp2").await)?;
    sql(session.execute("DROP EXTENSION pg_trgm").await)?;
    assert_eq!(ext_count(&mut session, "pg_trgm").await?, 0);
    sql(session.execute("ROLLBACK TO SAVEPOINT sp2").await)?;
    assert_eq!(ext_count(&mut session, "pg_trgm").await?, 1);
    sql(session.execute("SELECT similarity('a', 'ab')").await)?;
    sql(session.execute("ROLLBACK").await)?;
    assert_eq!(ext_count(&mut session, "pg_trgm").await?, 0);
    assert_undefined(session.execute("SELECT similarity('a', 'ab')").await)?;
    Ok(())
  })
}

#[cfg(feature = "builtin_all")]
#[test]
fn failed_extension_install_leaks_nothing() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbInstance::builder(AnyDbConfig::default())
      .with_plugin_factory(|| DepBasePlugin)
      .with_plugin_factory(|| DepUserPlugin)
      .build()
      .await?;
    let mut session = instance.session()?;

    // Missing dependency fails before any row or object is written.
    let diag = session
      .execute("CREATE EXTENSION dep_user")
      .await
      .expect_err("dependency check must fail");
    assert_eq!(diag.sqlstate, "42704");
    assert_eq!(ext_count(&mut session, "dep_user").await?, 0);
    assert_eq!(ext_count(&mut session, "dep_base").await?, 0);

    // Invalid version fails before the catalog row exists.
    let diag = session
      .execute("CREATE EXTENSION pg_trgm VERSION '9.9'")
      .await
      .expect_err("version check must fail");
    assert_eq!(diag.sqlstate, "22000");
    assert_eq!(ext_count(&mut session, "pg_trgm").await?, 0);
    assert_undefined(session.execute("SELECT similarity('a', 'ab')").await)?;

    // A valid install still succeeds afterwards.
    sql(session.execute("CREATE EXTENSION dep_user CASCADE").await)?;
    assert_eq!(ext_count(&mut session, "dep_user").await?, 1);
    assert_eq!(ext_count(&mut session, "dep_base").await?, 1);
    Ok(())
  })
}

/// A native install script that fails halfway must not leave the functions
/// registered by its earlier statements callable.
#[cfg(all(feature = "builtin_all", feature = "pg_abi"))]
#[test]
fn failed_native_script_leaves_no_callable_function() -> TestResult {
  let Some(so_path) = PgAbiHost::fixture_so_path() else {
    return Err("the C ABI fixture was not compiled by plugin/pg_abi/build.rs".into());
  };
  let so_path = so_path.to_str().ok_or("fixture path is not valid UTF-8")?;
  let fixture_dir = Path::new(so_path)
    .parent()
    .ok_or("fixture path has no parent directory")?;
  let ext_dir = TempExtDir::create();
  write(
    ext_dir.path.join("bad_demo.control"),
    format!(
      "comment = 'Failing native fixture'\ndefault_version = '1.0'\nmodule_pathname = '{so_path}'\nrelocatable = true\n"
    ),
  )?;
  write(
    ext_dir.path.join("bad_demo--1.0.sql"),
    "
CREATE FUNCTION bad_ok(int4, int4) RETURNS int4 AS 'MODULE_PATHNAME', 'add_mul' LANGUAGE C STRICT;
CREATE FUNCTION bad_missing(int4, int4) RETURNS int4 AS 'MODULE_PATHNAME', 'missing_symbol' LANGUAGE C STRICT;
",
  )?;
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbInstance::builder(AnyDbConfig::default())
      .with_native_dir(&ext_dir.path)
      .with_native_dir(fixture_dir)
      .build()
      .await?;
    let mut session = instance.session()?;
    session
      .execute("CREATE EXTENSION bad_demo")
      .await
      .expect_err("the missing symbol must fail the install script");
    assert_undefined(session.execute("SELECT bad_ok(2, 3)").await)?;
    assert_eq!(ext_count(&mut session, "bad_demo").await?, 0);
    Ok(())
  })
}
