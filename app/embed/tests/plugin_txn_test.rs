//! Transaction-scoped plugin state: per-scope database drops, nested savepoint
//! truncation and rollback of a dropped native C function.

#![cfg(any(feature = "builtin_all", feature = "pg_abi"))]

use std::error;
#[cfg(feature = "pg_abi")]
use std::path::Path;
#[cfg(feature = "builtin_all")]
use std::{rc::Rc, thread::Builder, time::Instant};

use anydb::{AnyDbConfig, AnyDbInstance, QueryOutcome};
#[cfg(feature = "builtin_all")]
use anydb::{EmbedSqlSession, EngineCtx, auth::auth_lookup, own_output};
#[cfg(feature = "builtin_all")]
use anydb_base::{TimeoutBudget, TimeoutCeiling};
#[cfg(feature = "pg_abi")]
use anydb_pg_abi::PgAbiHost;
#[cfg(feature = "builtin_all")]
use anydb_pg_err::PgDiag;
use anydb_pg_proto::PgResult;
#[cfg(feature = "builtin_all")]
use anydb_pg_proto::SqlSessionSpi;
#[cfg(feature = "builtin_all")]
use anydb_plugin_spi::PluginScope;
#[cfg(all(feature = "builtin_all", feature = "pg_abi"))]
use anydb_plugin_spi::PluginSet;
use hio::MockRuntime;
#[cfg(feature = "builtin_all")]
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Stack size for the embedded SQL execution chain in debug builds.
#[cfg(feature = "builtin_all")]
const TEST_STACK: usize = 16 * 1024 * 1024;

fn sql<T>(out: PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn cell_text(out: &QueryOutcome, row: usize, col: usize) -> String {
  out.row_li[row][col]
    .as_deref()
    .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
    .unwrap_or_default()
}

#[cfg(feature = "builtin_all")]
fn ext_count(out: &QueryOutcome) -> Result<usize, Box<dyn error::Error>> {
  Ok(cell_text(out, 0, 0).parse()?)
}

#[cfg(feature = "builtin_all")]
fn on_test_stack<F>(body: F) -> TestResult
where
  F: FnOnce() -> Result<(), String> + Send + 'static,
{
  Builder::new()
    .stack_size(TEST_STACK)
    .spawn(body)?
    .join()
    .map_err(|_| String::from("test thread panicked"))?
    .map_err(Into::into)
}

#[cfg(feature = "builtin_all")]
async fn try_exec(session: &mut EmbedSqlSession, query: &str) -> Result<QueryOutcome, Box<PgDiag>> {
  let abort = AbortSource::new();
  let token = abort.token();
  let budget = session.budget_at(Instant::now());
  let out_li = session.execute_simple(query, budget, &token).await?;
  Ok(
    out_li
      .into_iter()
      .next()
      .map_or_else(QueryOutcome::default, own_output),
  )
}

#[cfg(feature = "builtin_all")]
async fn exec(
  session: &mut EmbedSqlSession,
  query: &str,
) -> Result<QueryOutcome, Box<dyn error::Error>> {
  try_exec(session, query)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

/// Whether the session's scope currently reports `name` in `pg_extension`.
#[cfg(feature = "builtin_all")]
async fn ext_in_session(
  session: &mut EmbedSqlSession,
  name: &str,
) -> Result<bool, Box<dyn error::Error>> {
  let out = exec(
    session,
    &format!("SELECT count(*) FROM pg_extension WHERE extname = '{name}'"),
  )
  .await?;
  Ok(ext_count(&out)? == 1)
}

/// Dropping one database must release its own view even when another database
/// still has the same extension installed.
#[cfg(feature = "builtin_all")]
#[test]
fn drop_database_releases_only_its_extension_scope() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut instance = AnyDbInstance::new(AnyDbConfig::default()).await?;
    let mut db1 = instance.session()?;
    sql(db1.execute("CREATE DATABASE txn_iso").await)?;
    let db2_id = {
      let mut db2 = sql(instance.session_as("anydb", "txn_iso", "anydb").await)?;
      sql(db2.execute("CREATE EXTENSION hstore").await)?;
      db2.auth().db_id
    };
    sql(db1.execute("CREATE EXTENSION hstore").await)?;
    let tenant_id = db1.auth().tenant_id;
    let db1_id = db1.auth().db_id;

    sql(db1.execute("DROP DATABASE txn_iso").await)?;

    {
      let reg = instance.engine().plugin_reg.borrow();
      assert!(
        reg.is_installed_in(PluginScope::new(tenant_id, db1_id), "hstore"),
        "the surviving database must keep its extension"
      );
      assert!(
        !reg.is_installed_in(PluginScope::new(tenant_id, db2_id), "hstore"),
        "the dropped database view must release its extension"
      );
    }

    let live = sql(db1.execute("SELECT hstore(ARRAY['a', '1']) -> 'a'").await)?;
    assert_eq!(cell_text(&live, 0, 0), "1");
    Ok(())
  })
}

/// A reload must drop a removed database view while another database on the
/// same core still reports the extension as installed.
#[cfg(feature = "builtin_all")]
#[test]
fn reload_catalog_releases_removed_scope_while_peer_keeps_extension() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(EngineCtx::new_mock(&cfg)?);
      let (tenant, db1_meta, role) = node_a
        .seed("txn_t", "txn_a", "txn_u", TimeoutCeiling::default())
        .await?;
      let node_b = Rc::new(node_a.clone_mock(&cfg)?);
      assert!(node_b.reload_catalog(TimeoutBudget::empty()).await?);

      let tenant_id = tenant.tenant_id;
      let db1_id = db1_meta.db_id;
      let auth1 = auth_lookup(tenant.clone(), db1_meta.clone(), role.clone())
        .identity
        .clone();
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth1);
      exec(&mut sess_a, "CREATE DATABASE txn_b").await?;
      let db2_id = node_a
        .dir
        .borrow()
        .database(tenant.tenant_id, "txn_b")
        .ok_or("created database missing from the directory")?;
      let db2_meta = node_a
        .catalog
        .get_database(tenant.tenant_id, db2_id, TimeoutBudget::empty())
        .await?
        .ok_or("created database missing from the catalog")?;
      let auth2 = auth_lookup(tenant, db2_meta, role).identity.clone();
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_a), auth2);

      exec(&mut sess_b, "CREATE EXTENSION hstore").await?;
      exec(&mut sess_a, "CREATE EXTENSION hstore").await?;
      assert!(node_b.reload_catalog(TimeoutBudget::empty()).await?);

      let db1_scope = PluginScope::new(tenant_id, db1_id);
      let db2_scope = PluginScope::new(tenant_id, db2_id);
      {
        let reg = node_b.plugin_reg.borrow();
        assert!(reg.is_installed_in(db1_scope, "hstore"));
        assert!(reg.is_installed_in(db2_scope, "hstore"));
      }

      exec(&mut sess_a, "DROP DATABASE txn_b").await?;
      assert!(node_b.reload_catalog(TimeoutBudget::empty()).await?);

      let reg = node_b.plugin_reg.borrow();
      assert!(
        reg.is_installed_in(db1_scope, "hstore"),
        "the surviving database keeps the extension"
      );
      assert!(
        !reg.is_installed_in(db2_scope, "hstore"),
        "the removed database scope must be released"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

/// Interleaved activation, unload and rollback across two tenants must keep
/// every extension object inside its own `(TenantId, DatabaseId)` scope.
#[cfg(feature = "builtin_all")]
#[test]
fn interleaved_tenant_extension_lifecycle_leaks_nothing() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node = Rc::new(EngineCtx::new_mock(&cfg)?);
      let (tenant_a, db_a, role_a) = node
        .seed(
          "s6c_iso_a",
          "s6c_db_a",
          "s6c_role_a",
          TimeoutCeiling::default(),
        )
        .await?;
      let (tenant_b, db_b, role_b) = node
        .seed(
          "s6c_iso_b",
          "s6c_db_b",
          "s6c_role_b",
          TimeoutCeiling::default(),
        )
        .await?;
      let mut sess_a = EmbedSqlSession::new(
        Rc::clone(&node),
        auth_lookup(tenant_a.clone(), db_a.clone(), role_a).identity,
      );
      let mut sess_b = EmbedSqlSession::new(
        Rc::clone(&node),
        auth_lookup(tenant_b.clone(), db_b.clone(), role_b).identity,
      );
      let scope_a = PluginScope::new(tenant_a.tenant_id, db_a.db_id);
      let scope_b = PluginScope::new(tenant_b.tenant_id, db_b.db_id);

      // Tenant A activates hstore; tenant B must see neither row nor function.
      exec(&mut sess_a, "CREATE EXTENSION hstore").await?;
      assert!(ext_in_session(&mut sess_a, "hstore").await?);
      assert!(!ext_in_session(&mut sess_b, "hstore").await?);
      assert!(
        try_exec(&mut sess_b, "SELECT hstore(ARRAY['a', '1'])")
          .await
          .is_err(),
        "tenant B resolved tenant A's hstore function"
      );

      // Tenant B installs pg_trgm in a transaction while tenant A installs it
      // outside one; B's rollback must not touch A's activation.
      exec(&mut sess_b, "BEGIN").await?;
      exec(&mut sess_b, "CREATE EXTENSION pg_trgm").await?;
      exec(&mut sess_a, "CREATE EXTENSION pg_trgm").await?;
      assert!(ext_in_session(&mut sess_b, "pg_trgm").await?);
      assert!(ext_in_session(&mut sess_a, "pg_trgm").await?);
      exec(&mut sess_b, "ROLLBACK").await?;
      assert!(!ext_in_session(&mut sess_b, "pg_trgm").await?);
      assert!(ext_in_session(&mut sess_a, "pg_trgm").await?);
      assert!(
        try_exec(&mut sess_b, "SELECT similarity('a', 'ab')")
          .await
          .is_err(),
        "tenant B kept tenant A's pg_trgm function"
      );
      exec(&mut sess_a, "SELECT similarity('a', 'ab')").await?;

      // Tenant A unloads hstore inside a transaction while tenant B activates
      // its own hstore; A's rollback restores only A's copy.
      exec(&mut sess_a, "BEGIN").await?;
      exec(&mut sess_a, "DROP EXTENSION hstore").await?;
      exec(&mut sess_b, "CREATE EXTENSION hstore").await?;
      assert!(!ext_in_session(&mut sess_a, "hstore").await?);
      assert!(ext_in_session(&mut sess_b, "hstore").await?);
      exec(&mut sess_a, "ROLLBACK").await?;
      assert!(ext_in_session(&mut sess_a, "hstore").await?);
      assert!(ext_in_session(&mut sess_b, "hstore").await?);

      {
        let reg = node.plugin_reg.borrow();
        assert!(reg.is_installed_in(scope_a, "hstore"));
        assert!(reg.is_installed_in(scope_a, "pg_trgm"));
        assert!(reg.is_installed_in(scope_b, "hstore"));
        assert!(!reg.is_installed_in(scope_b, "pg_trgm"));
      }
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

/// `ROLLBACK TO` must discard nested savepoint marks and keep outer saves.
#[cfg(feature = "builtin_all")]
#[test]
fn nested_savepoint_rollback_truncates_child_plugin_marks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(session.execute("BEGIN").await)?;
    sql(session.execute("SAVEPOINT sp1").await)?;
    sql(session.execute("CREATE EXTENSION hstore").await)?;
    sql(session.execute("SAVEPOINT sp2").await)?;
    sql(session.execute("CREATE EXTENSION pg_trgm").await)?;
    sql(session.execute("ROLLBACK TO SAVEPOINT sp1").await)?;
    assert_eq!(
      ext_count(&sql(
        session
          .execute("SELECT count(*) FROM pg_extension WHERE extname = 'hstore'")
          .await
      )?)?,
      0
    );
    assert_eq!(
      ext_count(&sql(
        session
          .execute("SELECT count(*) FROM pg_extension WHERE extname = 'pg_trgm'")
          .await
      )?)?,
      0
    );

    // The rolled-back child name may be reused at the surviving depth.
    sql(session.execute("SAVEPOINT sp2").await)?;
    sql(session.execute("CREATE EXTENSION pg_trgm").await)?;
    sql(session.execute("ROLLBACK TO SAVEPOINT sp2").await)?;
    assert_eq!(
      ext_count(&sql(
        session
          .execute("SELECT count(*) FROM pg_extension WHERE extname = 'pg_trgm'")
          .await
      )?)?,
      0
    );

    sql(session.execute("SAVEPOINT sp2").await)?;
    sql(session.execute("CREATE EXTENSION pg_trgm").await)?;
    sql(session.execute("ROLLBACK TO SAVEPOINT sp1").await)?;
    assert_eq!(
      ext_count(&sql(
        session
          .execute("SELECT count(*) FROM pg_extension WHERE extname = 'pg_trgm'")
          .await
      )?)?,
      0
    );

    // A nested `BEGIN` is a no-op and must not discard `sp1`.
    sql(session.execute("CREATE EXTENSION hstore").await)?;
    sql(session.execute("BEGIN").await)?;
    sql(session.execute("ROLLBACK TO SAVEPOINT sp1").await)?;
    assert_eq!(
      ext_count(&sql(
        session
          .execute("SELECT count(*) FROM pg_extension WHERE extname = 'hstore'")
          .await
      )?)?,
      0
    );
    sql(session.execute("ROLLBACK").await)?;
    Ok(())
  })
}

/// A rolled-back `DROP FUNCTION` must restore the persisted C-function row so
/// a later catalog reload still exposes the function.
#[cfg(feature = "pg_abi")]
#[test]
fn rollback_restores_dropped_c_func_catalog_row() -> TestResult {
  let Some(so_path) = PgAbiHost::fixture_so_path() else {
    return Err("the C ABI fixture was not compiled by plugin/pg_abi/build.rs".into());
  };
  let so_path = so_path.to_str().ok_or("fixture path is not valid UTF-8")?;
  let fixture_dir = Path::new(so_path)
    .parent()
    .ok_or("fixture path has no parent directory")?;
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbInstance::builder(AnyDbConfig::default())
      .with_native_dir(fixture_dir)
      .build()
      .await?;
    let mut session = instance.session()?;
    sql(
      session
        .execute(&format!(
          "CREATE FUNCTION txn_direct_add(int4, int4) RETURNS int4 AS '{so_path}', 'add_mul' LANGUAGE C STRICT"
        ))
        .await,
    )?;
    assert_eq!(
      cell_text(
        &sql(session.execute("SELECT txn_direct_add(2, 3)").await)?,
        0,
        0
      ),
      "50"
    );

    sql(session.execute("BEGIN").await)?;
    sql(
      session
        .execute("DROP FUNCTION txn_direct_add(int4, int4)")
        .await,
    )?;
    assert!(
      session.execute("SELECT txn_direct_add(2, 3)").await.is_err(),
      "the function must be gone inside the transaction"
    );
    sql(session.execute("ROLLBACK").await)?;
    assert_eq!(
      cell_text(
        &sql(session.execute("SELECT txn_direct_add(2, 3)").await)?,
        0,
        0
      ),
      "50"
    );

    assert!(
      instance
        .engine()
        .reload_catalog(TimeoutBudget::empty())
        .await?
    );
    assert_eq!(
      cell_text(
        &sql(session.execute("SELECT txn_direct_add(2, 3)").await)?,
        0,
        0
      ),
      "50",
      "the restored row must survive a catalog reload"
    );
    let proc = sql(
      session
        .execute("SELECT count(*) FROM pg_proc WHERE proname = 'txn_direct_add'")
        .await,
    )?;
    assert_eq!(cell_text(&proc, 0, 0), "1");
    Ok(())
  })
}

/// Rolling back `CREATE OR REPLACE FUNCTION ... LANGUAGE C` must restore the
/// previous handler instead of leaving the signature unregistered.
#[cfg(feature = "pg_abi")]
#[test]
fn rollback_restores_replaced_c_func_handler() -> TestResult {
  let Some(so_path) = PgAbiHost::fixture_so_path() else {
    return Err("the C ABI fixture was not compiled by plugin/pg_abi/build.rs".into());
  };
  let so_path = so_path.to_str().ok_or("fixture path is not valid UTF-8")?;
  let fixture_dir = Path::new(so_path)
    .parent()
    .ok_or("fixture path has no parent directory")?;
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbInstance::builder(AnyDbConfig::default())
      .with_native_dir(fixture_dir)
      .build()
      .await?;
    let mut session = instance.session()?;
    sql(
      session
        .execute(&format!(
          "CREATE FUNCTION txn_replace_add(int4, int4) RETURNS int4 AS '{so_path}', 'add_mul' LANGUAGE C STRICT"
        ))
        .await,
    )?;
    assert_eq!(
      cell_text(
        &sql(session.execute("SELECT txn_replace_add(2, 3)").await)?,
        0,
        0
      ),
      "50"
    );

    sql(session.execute("BEGIN").await)?;
    sql(
      session
        .execute(&format!(
          "CREATE OR REPLACE FUNCTION txn_replace_add(int4, int4) RETURNS int4 AS '{so_path}', 'add_mul' LANGUAGE C STRICT"
        ))
        .await,
    )?;
    sql(session.execute("ROLLBACK").await)?;
    assert_eq!(
      cell_text(
        &sql(session.execute("SELECT txn_replace_add(2, 3)").await)?,
        0,
        0
      ),
      "50",
      "rollback left the previous C handler unregistered"
    );
    Ok(())
  })
}

/// A remote `DROP FUNCTION` must remove the stale C handler from a peer core
/// after its next catalog reload.
#[cfg(all(feature = "builtin_all", feature = "pg_abi"))]
#[test]
fn reload_removes_a_remotely_dropped_c_func() -> TestResult {
  let Some(so_path) = PgAbiHost::fixture_so_path() else {
    return Err("the C ABI fixture was not compiled by plugin/pg_abi/build.rs".into());
  };
  let so_path = so_path
    .to_str()
    .ok_or("fixture path is not valid UTF-8")?
    .to_owned();
  let fixture_dir = Path::new(&so_path)
    .parent()
    .ok_or("fixture path has no parent directory")?
    .to_path_buf();
  on_test_stack(move || {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(EngineCtx::new_mock(&cfg)?);
      let node_b = Rc::new(node_a.clone_mock(&cfg)?);
      for node in [&node_a, &node_b] {
        node.apply_plugin_set(&PluginSet::new().with_native_dir(&fixture_dir))?;
      }
      let (tenant, db, role) = node_a
        .seed(
          "reload_t",
          "reload_db",
          "reload_u",
          TimeoutCeiling::default(),
        )
        .await?;
      let auth = auth_lookup(tenant.clone(), db.clone(), role).identity;
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);
      let create = format!(
        "CREATE FUNCTION reload_direct_add(int4, int4) RETURNS int4 AS '{so_path}', 'add_mul' LANGUAGE C STRICT"
      );
      exec(&mut sess_a, &create).await?;
      assert_eq!(
        cell_text(
          &exec(&mut sess_a, "SELECT reload_direct_add(2, 3)").await?,
          0,
          0
        ),
        "50"
      );

      assert!(node_b.reload_catalog(TimeoutBudget::empty()).await?);
      exec(&mut sess_b, "DROP FUNCTION reload_direct_add(int4, int4)").await?;
      assert!(
        try_exec(&mut sess_b, "SELECT reload_direct_add(2, 3)")
          .await
          .is_err(),
        "the dropping node still resolved the function"
      );

      assert!(node_a.reload_catalog(TimeoutBudget::empty()).await?);
      let scope = PluginScope::new(tenant.tenant_id, db.db_id);
      assert!(
        node_a
          .plugin_reg
          .borrow()
          .resolve_func_in(scope, "reload_direct_add", 2)
          .is_none(),
        "the peer core kept the remotely dropped C handler"
      );
      assert!(
        try_exec(&mut sess_a, "SELECT reload_direct_add(2, 3)")
          .await
          .is_err(),
        "the stale C function must not remain callable"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}
