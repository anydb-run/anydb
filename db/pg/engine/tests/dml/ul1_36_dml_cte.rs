//! Regression coverage for data-modifying CTE execution order, top-level
//! privilege gating and session `anydb.on_conflict_defer_autoid` propagation.

use std::rc::Rc;

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, PgOrgAuth};
use anydb_spi_tenant::{EngineAuthSpi, EngineLoginReq};
use anydb_spi_type::EngineId;
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::{
  outcome, simple, statement,
  support::{self, MockEngine, MockSession, TestPlane},
};

type TestResult = Result<(), String>;

/// Resolves one login through `PgOrgAuth` and opens its embedded session.
async fn open_role_session(
  engine: &Rc<MockEngine>,
  auth: &PgOrgAuth<ScopedMemKvStore, TestPlane>,
  org: &str,
  database: &str,
  role: &str,
) -> Result<MockSession, String> {
  let abort = AbortSource::new();
  let req = EngineLoginReq {
    engine_id: EngineId::PG,
    principal_name: role,
    database_name: database,
    tenant_hint: Some(org),
    sni_host: None,
    is_tls: false,
    default_tenant: Some(org),
  };
  let lookup = auth
    .resolve_auth(&req, None, &abort.token())
    .await
    .map_err(|error| format!("{error:?}"))?;
  Ok(MockSession::new(Rc::clone(engine), lookup.identity))
}

/// Runs one statement expected to fail and returns its `SQLSTATE`.
async fn fail_sqlstate(session: &mut MockSession, query: &str) -> Result<String, String> {
  match simple::try_exec(session, query).await {
    Ok(_) => Err(format!("expected a SQL error for: {query}")),
    Err(diag) => Ok(diag.sqlstate.to_owned()),
  }
}

#[test]
fn dml_cte_chained_outer_dml_returning_and_order() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(Box::pin(async {
    let instance = outcome::instance().await?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    outcome::sql(
      session
        .execute(
          "CREATE SEQUENCE order_seq; \
           CREATE TABLE cte_t1 (id bigint PRIMARY KEY, tag text); \
           CREATE TABLE cte_t2 (id bigint PRIMARY KEY, step bigint); \
           CREATE TABLE cte_out (id bigint PRIMARY KEY, tag text, step bigint); \
           INSERT INTO cte_t1 VALUES (2, 'z'); \
           INSERT INTO cte_t2 VALUES (1, 0), (2, 0)",
        )
        .await,
    )?;

    // c1 inserts, c2 reads c1 and updates, and the outer INSERT reads c2.
    // Each step takes the next sequence value, so the returned row proves the
    // exact c1 (1) -> c2 (2) -> outer (3) execution order.
    let chained = outcome::sql(
      session
        .execute(
          "WITH c1 AS ( \
             INSERT INTO cte_t1 (id, tag) VALUES (nextval('order_seq'), 'a') \
             RETURNING id, tag \
           ), c2 AS ( \
             UPDATE cte_t2 SET step = nextval('order_seq') \
             FROM c1 WHERE cte_t2.id = c1.id \
             RETURNING cte_t2.id, cte_t2.step \
           ) \
           INSERT INTO cte_out (id, tag, step) \
           SELECT nextval('order_seq'), c1.tag, c2.step \
           FROM c1 JOIN c2 ON c1.id = c2.id \
           RETURNING id, tag, step",
        )
        .await,
    )?;
    assert_eq!(
      outcome::row_li(&chained),
      vec![vec![
        String::from("3"),
        String::from("a"),
        String::from("2"),
      ]]
    );

    // An outer UPDATE reading a DML CTE keeps its own RETURNING projection.
    let updated = outcome::sql(
      session
        .execute(
          "WITH step_up AS ( \
             UPDATE cte_t2 SET step = nextval('order_seq') WHERE id = 2 \
             RETURNING id, step \
           ) \
           UPDATE cte_t1 SET tag = 'updated' \
           FROM step_up WHERE cte_t1.id = step_up.id \
           RETURNING cte_t1.id, cte_t1.tag, step_up.step",
        )
        .await,
    )?;
    assert_eq!(
      outcome::row_li(&updated),
      vec![vec![
        String::from("2"),
        String::from("updated"),
        String::from("4"),
      ]]
    );

    let next_val = outcome::sql(session.execute("SELECT nextval('order_seq')::text").await)?;
    assert_eq!(outcome::row_li(&next_val), vec![vec![String::from("5")]]);
    Ok::<(), String>(())
  }))?;
  Ok(())
}

#[test]
fn dml_cte_top_level_dml_checks_acl_before_cte_writes() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(Box::pin(async {
    let engine =
      Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|error| error.to_string())?);
    let org = "ul1_36_acl";
    let database = "ul1_36_acl_db";
    engine
      .seed(org, database, "acl_admin", TimeoutCeiling::default())
      .await
      .map_err(|error| error.to_string())?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), Some(org));
    let mut admin = open_role_session(&engine, &auth, org, database, "acl_admin").await?;
    statement::exec_all(
      &mut admin,
      "CREATE TABLE public.allowed_t (id bigint, v bigint); \
       CREATE TABLE public.denied_t (id bigint, v bigint); \
       CREATE SEQUENCE public.acl_seq; \
       CREATE ROLE worker LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE; \
       GRANT CONNECT ON DATABASE ul1_36_acl_db TO worker; \
       GRANT USAGE ON SCHEMA public TO worker; \
       GRANT INSERT, SELECT ON public.allowed_t TO worker; \
       GRANT USAGE, SELECT, UPDATE ON SEQUENCE public.acl_seq TO worker",
    )
    .await?;
    let mut worker = open_role_session(&engine, &auth, org, database, "worker").await?;

    // The outer INSERT targets denied_t: the whole statement must be rejected
    // before the allowed_t CTE consumes a sequence value.
    assert_eq!(
      fail_sqlstate(
        &mut worker,
        "WITH ins AS ( \
           INSERT INTO public.allowed_t (v) VALUES (nextval('public.acl_seq')) \
           RETURNING id \
         ) \
         INSERT INTO public.denied_t (id) SELECT id FROM ins RETURNING id",
      )
      .await?,
      "42501"
    );
    // The CTE itself writes denied_t: the top-level plan check must still see
    // that target and reject before any CTE body runs.
    assert_eq!(
      fail_sqlstate(
        &mut worker,
        "WITH ins AS ( \
           INSERT INTO public.denied_t (id) VALUES (nextval('public.acl_seq')) \
           RETURNING id \
         ) \
         INSERT INTO public.allowed_t (v) SELECT id FROM ins RETURNING id",
      )
      .await?,
      "42501"
    );

    assert_eq!(
      statement::cell_str(&mut admin, "SELECT nextval('public.acl_seq')")
        .await?
        .as_deref(),
      Some("1")
    );
    assert_eq!(
      statement::cell_str(&mut admin, "SELECT count(*) FROM public.allowed_t")
        .await?
        .as_deref(),
      Some("0")
    );
    assert_eq!(
      statement::cell_str(&mut admin, "SELECT count(*) FROM public.denied_t")
        .await?
        .as_deref(),
      Some("0")
    );

    // The worker does hold INSERT on allowed_t, so the rejections above come
    // from denied_t rather than from a missing grant.
    statement::exec_all(
      &mut worker,
      "INSERT INTO public.allowed_t (id, v) VALUES (1, 0)",
    )
    .await?;
    assert_eq!(
      statement::cell_str(&mut admin, "SELECT count(*) FROM public.allowed_t")
        .await?
        .as_deref(),
      Some("1")
    );
    Ok::<(), String>(())
  }))?;
  Ok(())
}

#[test]
fn dml_cte_defer_autoid_honors_session_guc() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(Box::pin(async {
    let instance = outcome::instance().await?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    outcome::sql(
      session
        .execute(
          "CREATE SEQUENCE cte_autoid_seq; \
           CREATE TABLE cte_ident (id bigint GENERATED ALWAYS AS IDENTITY, k int UNIQUE, v int); \
           CREATE TABLE cte_def (id bigint DEFAULT nextval('cte_autoid_seq'), k int UNIQUE, v int); \
           CREATE TABLE cte_log (id bigint); \
           INSERT INTO cte_ident (k, v) VALUES (100, 0); \
           INSERT INTO cte_def (k, v) VALUES (100, 0)",
        )
        .await,
    )?;
    let seeded_ident =
      outcome::sql(session.execute("SELECT id FROM cte_ident WHERE k = 100").await)?;
    assert_eq!(
      outcome::row_li(&seeded_ident),
      vec![vec![String::from("1")]]
    );
    let seeded_def = outcome::sql(session.execute("SELECT id FROM cte_def WHERE k = 100").await)?;
    assert_eq!(outcome::row_li(&seeded_def), vec![vec![String::from("1")]]);

    // The GUC text is padded so the data-modifying CTE path must trim the
    // session value exactly like `parse_bool_text` accepts it.
    outcome::sql(
      session
        .execute("SET anydb.on_conflict_defer_autoid = ' on '")
        .await,
    )?;
    // With the GUC on, a conflicting CTE insert defers both identity and
    // nextval defaults, so the next insert still gets the consecutive value.
    let conflict_ident = outcome::sql(
      session
        .execute(
          "WITH ins AS ( \
             INSERT INTO cte_ident (k, v) VALUES (100, 9) \
             ON CONFLICT (k) DO NOTHING RETURNING id \
           ) \
           INSERT INTO cte_log (id) SELECT id FROM ins RETURNING id",
        )
        .await,
    )?;
    assert!(
      conflict_ident.row_li.is_empty(),
      "a conflicting deferred identity CTE insert must return no rows"
    );
    let conflict_def = outcome::sql(
      session
        .execute(
          "WITH ins AS ( \
             INSERT INTO cte_def (k, v) VALUES (100, 9) \
             ON CONFLICT (k) DO NOTHING RETURNING id \
           ) \
           INSERT INTO cte_log (id) SELECT id FROM ins RETURNING id",
        )
        .await,
    )?;
    assert!(
      conflict_def.row_li.is_empty(),
      "a conflicting deferred default CTE insert must return no rows"
    );
    let next_ident = outcome::sql(
      session
        .execute(
          "WITH ins AS ( \
             INSERT INTO cte_ident (k, v) VALUES (101, 1) \
             ON CONFLICT (k) DO NOTHING RETURNING id \
           ) \
           INSERT INTO cte_log (id) SELECT id FROM ins RETURNING id",
        )
        .await,
    )?;
    assert_eq!(
      outcome::row_li(&next_ident),
      vec![vec![String::from("2")]]
    );
    let next_def = outcome::sql(
      session
        .execute(
          "WITH ins AS ( \
             INSERT INTO cte_def (k, v) VALUES (101, 1) \
             ON CONFLICT (k) DO NOTHING RETURNING id \
           ) \
           INSERT INTO cte_log (id) SELECT id FROM ins RETURNING id",
        )
        .await,
    )?;
    assert_eq!(outcome::row_li(&next_def), vec![vec![String::from("2")]]);

    // With the GUC off, the conflicting CTE insert evaluates the nextval
    // default before the conflict probe, leaving a gap in the sequence.
    outcome::sql(
      session
        .execute("SET anydb.on_conflict_defer_autoid = 'off'")
        .await,
    )?;
    let conflict_ident_off = outcome::sql(
      session
        .execute(
          "WITH ins AS ( \
             INSERT INTO cte_ident (k, v) VALUES (100, 9) \
             ON CONFLICT (k) DO NOTHING RETURNING id \
           ) \
           INSERT INTO cte_log (id) SELECT id FROM ins RETURNING id",
        )
        .await,
    )?;
    assert!(
      conflict_ident_off.row_li.is_empty(),
      "a conflicting identity CTE insert must still return no rows"
    );
    let conflict_def_off = outcome::sql(
      session
        .execute(
          "WITH ins AS ( \
             INSERT INTO cte_def (k, v) VALUES (100, 9) \
             ON CONFLICT (k) DO NOTHING RETURNING id \
           ) \
           INSERT INTO cte_log (id) SELECT id FROM ins RETURNING id",
        )
        .await,
    )?;
    assert!(
      conflict_def_off.row_li.is_empty(),
      "a conflicting default CTE insert must still return no rows"
    );
    let next_ident_off = outcome::sql(
      session
        .execute(
          "WITH ins AS ( \
             INSERT INTO cte_ident (k, v) VALUES (102, 1) \
             ON CONFLICT (k) DO NOTHING RETURNING id \
           ) \
           INSERT INTO cte_log (id) SELECT id FROM ins RETURNING id",
        )
        .await,
    )?;
    assert_eq!(
      outcome::row_li(&next_ident_off),
      vec![vec![String::from("3")]]
    );
    let next_def_off = outcome::sql(
      session
        .execute(
          "WITH ins AS ( \
             INSERT INTO cte_def (k, v) VALUES (102, 1) \
             ON CONFLICT (k) DO NOTHING RETURNING id \
           ) \
           INSERT INTO cte_log (id) SELECT id FROM ins RETURNING id",
        )
        .await,
    )?;
    assert_eq!(
      outcome::row_li(&next_def_off),
      vec![vec![String::from("4")]]
    );

    // After RESET the session returns to the runtime default, so a conflicting
    // CTE insert defers again and consumes neither identity nor sequence.
    outcome::sql(
      session
        .execute("RESET anydb.on_conflict_defer_autoid")
        .await,
    )?;
    let conflict_ident_reset = outcome::sql(
      session
        .execute(
          "WITH ins AS ( \
             INSERT INTO cte_ident (k, v) VALUES (100, 9) \
             ON CONFLICT (k) DO NOTHING RETURNING id \
           ) \
           INSERT INTO cte_log (id) SELECT id FROM ins RETURNING id",
        )
        .await,
    )?;
    assert!(
      conflict_ident_reset.row_li.is_empty(),
      "a reset conflicting identity CTE insert must return no rows"
    );
    let conflict_def_reset = outcome::sql(
      session
        .execute(
          "WITH ins AS ( \
             INSERT INTO cte_def (k, v) VALUES (100, 9) \
             ON CONFLICT (k) DO NOTHING RETURNING id \
           ) \
           INSERT INTO cte_log (id) SELECT id FROM ins RETURNING id",
        )
        .await,
    )?;
    assert!(
      conflict_def_reset.row_li.is_empty(),
      "a reset conflicting default CTE insert must return no rows"
    );
    let next_ident_reset = outcome::sql(
      session
        .execute(
          "WITH ins AS ( \
             INSERT INTO cte_ident (k, v) VALUES (103, 1) \
             ON CONFLICT (k) DO NOTHING RETURNING id \
           ) \
           INSERT INTO cte_log (id) SELECT id FROM ins RETURNING id",
        )
        .await,
    )?;
    assert_eq!(
      outcome::row_li(&next_ident_reset),
      vec![vec![String::from("4")]]
    );
    let next_def_reset = outcome::sql(
      session
        .execute(
          "WITH ins AS ( \
             INSERT INTO cte_def (k, v) VALUES (103, 1) \
             ON CONFLICT (k) DO NOTHING RETURNING id \
           ) \
           INSERT INTO cte_log (id) SELECT id FROM ins RETURNING id",
        )
        .await,
    )?;
    assert_eq!(
      outcome::row_li(&next_def_reset),
      vec![vec![String::from("5")]]
    );
    Ok::<(), String>(())
  }))?;
  Ok(())
}
