//! Regression tests ensuring `build_spi_sys_host` and `build_sys_host_for_part`
//! fail closed when `cached_snapshot_source` rejects corrupt/missing routine metadata.

use core::fmt::Debug;
use std::{error, rc::Rc};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{AnyDbConfig, auth::try_auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use hio::MockRuntime;
use hio_sync::AbortSource;

#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn to_err<E: Debug>(err: E) -> Box<dyn error::Error> {
  format!("{err:?}").into()
}

#[test]
fn sys_host_builders_fail_closed_on_missing_routine_schema() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (org, db, role) = engine
      .seed(
        "syshost_org",
        "syshost_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = db.db_id;
    let auth = try_auth_lookup(org, db, role).map_err(to_err)?.identity;
    let mut sess = support::MockSession::new(Rc::clone(&engine), auth);
    let abort = AbortSource::new();

    sess
      .execute_simple(
        "CREATE TABLE chk_t (v int4 CHECK (pg_typeof(v)::text = 'integer'));
         INSERT INTO chk_t VALUES (1);
         CREATE FUNCTION pl_probe() RETURNS int8 LANGUAGE plpgsql AS $$
         DECLARE n int8;
         BEGIN
           SELECT count(*) INTO n FROM pg_proc;
           RETURN n;
         END $$;",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .map_err(to_err)?;

    // Baseline checks succeed before injecting a missing-schema routine.
    sess
      .execute_simple(
        "SELECT count(*) FROM pg_proc",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .map_err(to_err)?;
    sess
      .execute_simple("SELECT pl_probe()", TimeoutBudget::empty(), &abort.token())
      .await
      .map_err(to_err)?;

    // Register a PL/pgSQL routine pointing at a nonexistent schema.
    engine
      .tier2
      .register_function(
        org_id,
        db_id,
        "CREATE FUNCTION missing_s.ghost_fn(x int4) RETURNS int4 LANGUAGE plpgsql AS $$ BEGIN RETURN x + 1; END $$",
        false,
      )
      .map_err(to_err)?;

    // Top-level query path (`build_sys_host_with_pl` + `SqlUdfEval::new`) must
    // fail closed with SQLSTATE 3F000 instead of falling back to an empty snapshot.
    let err = sess
      .execute_simple(
        "SELECT count(*) FROM pg_proc",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .err()
      .ok_or("expected pg_proc query to fail closed on missing routine schema")?;
    assert_eq!(err.sqlstate, "3F000");

    // Row-expression `CHECK` path (`EmbedRowEval::eval` -> `build_sys_host_for_part`)
    // must also fail closed with SQLSTATE 3F000.
    let chk_err = sess
      .execute_simple(
        "INSERT INTO chk_t VALUES (2)",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .err()
      .ok_or("expected CHECK constraint evaluation to fail closed")?;
    assert_eq!(chk_err.sqlstate, "3F000");

    // PL/pgSQL SPI query path must also fail closed with SQLSTATE 3F000.
    let pl_err = sess
      .execute_simple("SELECT pl_probe()", TimeoutBudget::empty(), &abort.token())
      .await
      .err()
      .ok_or("expected PL/pgSQL pg_proc query to fail closed")?;
    assert_eq!(pl_err.sqlstate, "3F000");

    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn plpgsql_raise_format_errors_fail_closed() -> Result<(), Box<dyn error::Error>> {
  let rt = hio::MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let instance = support::new_instance(anydb_pg_engine::AnyDbConfig::default()).await?;
    let mut sess = instance.session()?;

    // Escaped `%%`, `%` placeholders, and `NULL` arguments format identically to PostgreSQL.
    let ok_raise = sess
      .execute(
        "DO $$ DECLARE fmt text := '100%% ready for % and %'; who text := 'alice'; n text := NULL; BEGIN RAISE EXCEPTION fmt, who, n; END $$;",
      )
      .await
      .err()
      .ok_or("expected RAISE EXCEPTION to return P0001")?;
    assert_eq!(ok_raise.sqlstate, "P0001");
    assert_eq!(ok_raise.message, "100% ready for alice and <NULL>");

    // Too few arguments for runtime `%` placeholders must fail with 42601.
    let few_err = sess
      .execute(
        "DO $$ DECLARE fmt text := 'need % and %'; v int := 1; BEGIN RAISE EXCEPTION fmt, v; END $$;",
      )
      .await
      .err()
      .ok_or("expected too few RAISE arguments to fail with 42601")?;
    assert_eq!(few_err.sqlstate, "42601");

    // Too many arguments for runtime `%` placeholders must fail with 42601.
    let many_err = sess
      .execute(
        "DO $$ DECLARE fmt text := 'need %'; a int := 1; b int := 2; BEGIN RAISE EXCEPTION fmt, a, b; END $$;",
      )
      .await
      .err()
      .ok_or("expected too many RAISE arguments to fail with 42601")?;
    assert_eq!(many_err.sqlstate, "42601");

    // Non-text templates (integer or NULL) must fail with 42804 instead of falling back.
    let int_err = sess
      .execute("DO $$ DECLARE fmt int := 42; BEGIN RAISE EXCEPTION fmt; END $$;")
      .await
      .err()
      .ok_or("expected integer RAISE format to fail with 42804")?;
    assert_eq!(int_err.sqlstate, "42804");

    let null_err = sess
      .execute("DO $$ DECLARE fmt text := NULL; BEGIN RAISE EXCEPTION fmt; END $$;")
      .await
      .err()
      .ok_or("expected NULL RAISE format to fail with 42804")?;
    assert_eq!(null_err.sqlstate, "42804");

    Ok::<(), Box<dyn error::Error>>(())
  }))
}
