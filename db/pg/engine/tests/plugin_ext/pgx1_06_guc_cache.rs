//! PGX1_06 regression coverage: plugin GUC scope isolation, `SET LOCAL`
//! rollback and reset ABI sync, `guc_f32` cache invalidation, and 8-argument
//! scalar dispatch.

use std::{borrow::Cow, error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig, EmbedSqlSession, QueryOutcome, auth::try_auth_lookup, own_output,
};
use anydb_pg_proto::{PgResult, SqlSessionSpi};
use anydb_spi_plugin::{
  PgPlugin, PluginFuncDef as SpiPluginFuncDef, PluginGucDef, PluginHost, PluginManifest,
  PluginSetBuf, PluginVolatility,
};
use anydb_spi_type::{Datum, OwnedDatum, SqlType};
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::support::{BuildMock as _, MockSession};

type TestResult = Result<(), Box<dyn error::Error>>;

const PGX1_GUC: &str = "pgx1_06_probe.value";

async fn try_exec(session: &mut MockSession, query: &str) -> PgResult<QueryOutcome> {
  let abort = AbortSource::new();
  let out_li = session
    .execute_simple(query, TimeoutBudget::empty(), &abort.token())
    .await?;
  Ok(
    out_li
      .into_iter()
      .next()
      .map_or_else(QueryOutcome::default, own_output),
  )
}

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
struct Pgx1ProbePlugin;

impl PgPlugin for Pgx1ProbePlugin {
  fn manifest(&self) -> &PluginManifest {
    static MANIFEST: PluginManifest = PluginManifest::static_simple(
      "pgx1_06_probe",
      "1.0",
      "PGX1_06 GUC cache and scalar dispatch probe",
    );
    &MANIFEST
  }

  fn func_li(&self) -> &'static [SpiPluginFuncDef] {
    const FUNCS: &[SpiPluginFuncDef] = &[
      SpiPluginFuncDef::static_scalar("pgx1_06_read_f32", &[], SqlType::Float4)
        .with_volatility(PluginVolatility::Volatile),
      SpiPluginFuncDef::static_scalar("pgx1_06_write", &[SqlType::Text], SqlType::Float4)
        .with_volatility(PluginVolatility::Volatile),
      SpiPluginFuncDef::static_scalar("pgx1_06_spi_set", &[SqlType::Text], SqlType::Float4)
        .with_volatility(PluginVolatility::Volatile),
      SpiPluginFuncDef::static_scalar(
        "pgx1_06_sum8",
        &[
          SqlType::Int8,
          SqlType::Int8,
          SqlType::Int8,
          SqlType::Int8,
          SqlType::Int8,
          SqlType::Int8,
          SqlType::Int8,
          SqlType::Int8,
        ],
        SqlType::Int8,
      ),
      SpiPluginFuncDef::static_scalar(
        "pgx1_06_sum9",
        &[
          SqlType::Int8,
          SqlType::Int8,
          SqlType::Int8,
          SqlType::Int8,
          SqlType::Int8,
          SqlType::Int8,
          SqlType::Int8,
          SqlType::Int8,
          SqlType::Int8,
        ],
        SqlType::Int8,
      ),
    ];
    FUNCS
  }

  fn guc_li(&self) -> &'static [PluginGucDef] {
    const GUCS: &[PluginGucDef] = &[PluginGucDef {
      name: Cow::Borrowed(PGX1_GUC),
      default_val: Cow::Borrowed("1.5"),
      short_desc: Cow::Borrowed("PGX1_06 float threshold"),
      check: None,
    }];
    GUCS
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut H,
  ) -> anydb_spi_plugin::PluginResult<OwnedDatum> {
    match name {
      "pgx1_06_read_f32" => Ok(OwnedDatum::Float4(
        host.get_guc_f32(PGX1_GUC).unwrap_or(0.0),
      )),
      "pgx1_06_write" => {
        let value = match arg_li.first() {
          Some(Datum::Text(value)) => *value,
          _ => "",
        };
        host.set_guc(PGX1_GUC, value);
        Ok(OwnedDatum::Float4(
          host.get_guc_f32(PGX1_GUC).unwrap_or(0.0),
        ))
      }
      "pgx1_06_spi_set" => {
        let value = match arg_li.first() {
          Some(Datum::Text(value)) => *value,
          _ => "",
        };
        host.exec_sql(
          &format!("SELECT set_config('{PGX1_GUC}', '{value}', false)"),
          true,
          1,
        )?;
        Ok(OwnedDatum::Float4(
          host.get_guc_f32(PGX1_GUC).unwrap_or(0.0),
        ))
      }
      "pgx1_06_sum8" | "pgx1_06_sum9" => {
        let mut sum = 0_i64;
        for arg in arg_li {
          if let Datum::Int8(value) = arg {
            sum = sum.saturating_add(*value);
          }
        }
        Ok(OwnedDatum::Int8(sum))
      }
      _ => Ok(OwnedDatum::Null),
    }
  }

  fn invoke_set<H: PluginHost + ?Sized>(
    &self,
    _name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
    _out: &mut PluginSetBuf,
  ) -> anydb_spi_plugin::PluginResult<()> {
    Ok(())
  }
}

#[test]
fn pgx1_06_plugin_guc_scopes_and_local_rollback_are_isolated() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let instance = AnyDbBuilder::new(AnyDbConfig::default())
      .with_auto_plugin(Pgx1ProbePlugin)
      .build_mock()
      .await?;
    let engine = instance.engine_handle();
    let (org_a, db_a, role_a) = engine
      .seed(
        "pgx1_06_org_a",
        "pgx1_06_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let (org_b, db_b, role_b) = engine
      .seed(
        "pgx1_06_org_b",
        "pgx1_06_db",
        "bob",
        TimeoutCeiling::default(),
      )
      .await?;

    let mut sess_a = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_a, db_a, role_a)
        .map_err(|err| format!("auth lookup requires non-zero tenant and role ids: {err}"))?
        .identity,
    );
    let mut sess_b = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_b, db_b, role_b)
        .map_err(|err| format!("auth lookup requires non-zero tenant and role ids: {err}"))?
        .identity,
    );

    let read_a = sql(try_exec(&mut sess_a, "SELECT pgx1_06_read_f32()").await)?;
    let read_b = sql(try_exec(&mut sess_b, "SELECT pgx1_06_read_f32()").await)?;
    assert_eq!(cell_text(&read_a, 0, 0), "1.5");
    assert_eq!(cell_text(&read_b, 0, 0), "1.5");

    sql(try_exec(&mut sess_a, "SET pgx1_06_probe.value = '2.5'").await)?;
    sql(try_exec(&mut sess_b, "SET pgx1_06_probe.value = '7.5'").await)?;
    let scoped_a = sql(try_exec(&mut sess_a, "SELECT pgx1_06_read_f32()").await)?;
    let scoped_b = sql(try_exec(&mut sess_b, "SELECT pgx1_06_read_f32()").await)?;
    assert_eq!(cell_text(&scoped_a, 0, 0), "2.5");
    assert_eq!(cell_text(&scoped_b, 0, 0), "7.5");

    sql(try_exec(&mut sess_a, "BEGIN").await)?;
    sql(try_exec(&mut sess_a, "SET LOCAL pgx1_06_probe.value = '9.5'").await)?;
    let local_a = sql(try_exec(&mut sess_a, "SELECT pgx1_06_read_f32()").await)?;
    let peer_b = sql(try_exec(&mut sess_b, "SELECT pgx1_06_read_f32()").await)?;
    assert_eq!(cell_text(&local_a, 0, 0), "9.5");
    assert_eq!(cell_text(&peer_b, 0, 0), "7.5");

    sql(try_exec(&mut sess_a, "ROLLBACK").await)?;
    let rolled_a = sql(try_exec(&mut sess_a, "SELECT pgx1_06_read_f32()").await)?;
    let rolled_b = sql(try_exec(&mut sess_b, "SELECT pgx1_06_read_f32()").await)?;
    assert_eq!(cell_text(&rolled_a, 0, 0), "2.5");
    assert_eq!(cell_text(&rolled_b, 0, 0), "7.5");

    sql(try_exec(&mut sess_a, "RESET pgx1_06_probe.value").await)?;
    let reset_a = sql(try_exec(&mut sess_a, "SELECT pgx1_06_read_f32()").await)?;
    let reset_peer_b = sql(try_exec(&mut sess_b, "SELECT pgx1_06_read_f32()").await)?;
    assert_eq!(cell_text(&reset_a, 0, 0), "1.5");
    assert_eq!(cell_text(&reset_peer_b, 0, 0), "7.5");

    sql(try_exec(&mut sess_b, "BEGIN").await)?;
    sql(try_exec(&mut sess_b, "SET LOCAL pgx1_06_probe.value = '3.5'").await)?;
    sql(try_exec(&mut sess_b, "COMMIT").await)?;
    let committed_a = sql(try_exec(&mut sess_a, "SELECT pgx1_06_read_f32()").await)?;
    let committed_b = sql(try_exec(&mut sess_b, "SELECT pgx1_06_read_f32()").await)?;
    assert_eq!(cell_text(&committed_a, 0, 0), "1.5");
    assert_eq!(cell_text(&committed_b, 0, 0), "7.5");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn pgx1_06_guc_f32_cache_invalidates_on_same_length_overwrite_and_readonly_spi() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let instance = AnyDbBuilder::new(AnyDbConfig::default())
      .with_auto_plugin(Pgx1ProbePlugin)
      .build_mock()
      .await?;
    let engine = instance.engine_handle();
    let (org, db, role) = engine
      .seed(
        "pgx1_06_cache_org",
        "pgx1_06_cache_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let mut sess = EmbedSqlSession::new(
      engine,
      try_auth_lookup(org, db, role)
        .map_err(|err| format!("auth lookup requires non-zero tenant and role ids: {err}"))?
        .identity,
    );

    sql(try_exec(&mut sess, "SET pgx1_06_probe.value = '0.2'").await)?;
    let overwritten = sql(
      try_exec(
        &mut sess,
        "SELECT pgx1_06_read_f32(), pgx1_06_write('0.9'), pgx1_06_read_f32(), \
         set_config('pgx1_06_probe.value', '0.1', false), pgx1_06_read_f32()",
      )
      .await,
    )?;
    assert_eq!(cell_text(&overwritten, 0, 0), "0.2");
    assert_eq!(cell_text(&overwritten, 0, 2), "0.9");
    assert_eq!(cell_text(&overwritten, 0, 4), "0.1");

    let persisted = sql(try_exec(&mut sess, "SELECT pgx1_06_read_f32()").await)?;
    assert_eq!(cell_text(&persisted, 0, 0), "0.1");

    sql(try_exec(&mut sess, "SET pgx1_06_probe.value = '0.3'").await)?;
    let spi = sql(
      try_exec(
        &mut sess,
        "SELECT pgx1_06_read_f32(), pgx1_06_spi_set('0.4'), pgx1_06_read_f32()",
      )
      .await,
    )?;
    assert_eq!(cell_text(&spi, 0, 0), "0.3");
    assert_eq!(cell_text(&spi, 0, 1), "0.4");
    assert_eq!(cell_text(&spi, 0, 2), "0.4");

    let after_spi = sql(try_exec(&mut sess, "SELECT pgx1_06_read_f32()").await)?;
    assert_eq!(cell_text(&after_spi, 0, 0), "0.4");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn pgx1_06_eight_argument_scalar_query_has_no_regression() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let instance = AnyDbBuilder::new(AnyDbConfig::default())
      .with_auto_plugin(Pgx1ProbePlugin)
      .build_mock()
      .await?;
    let engine = instance.engine_handle();
    let (org, db, role) = engine
      .seed(
        "pgx1_06_scalar_org",
        "pgx1_06_scalar_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let mut sess = EmbedSqlSession::new(
      engine,
      try_auth_lookup(org, db, role)
        .map_err(|err| format!("auth lookup requires non-zero tenant and role ids: {err}"))?
        .identity,
    );

    sql(try_exec(&mut sess, "CREATE TABLE t8 (id int8 PRIMARY KEY)").await)?;
    sql(try_exec(&mut sess, "INSERT INTO t8 VALUES (1), (2), (3), (4)").await)?;

    let direct = sql(
      try_exec(
        &mut sess,
        "SELECT pgx1_06_sum8(1, 2, 3, 4, 5, 6, 7, 8), \
         pgx1_06_sum9(1, 2, 3, 4, 5, 6, 7, 8, 9)",
      )
      .await,
    )?;
    assert_eq!(cell_text(&direct, 0, 0), "36");
    assert_eq!(cell_text(&direct, 0, 1), "45");

    let rows = sql(
      try_exec(
        &mut sess,
        "SELECT id, \
         pgx1_06_sum8(id, id + 1, id + 2, id + 3, id + 4, id + 5, id + 6, id + 7), \
         pgx1_06_sum9(id, id, id, id, id, id, id, id, id) \
         FROM t8 ORDER BY id",
      )
      .await,
    )?;
    assert_eq!(rows.row_li.len(), 4);
    for (idx, _row) in rows.row_li.iter().enumerate() {
      let id = i64::try_from(idx + 1)?;
      assert_eq!(cell_text(&rows, idx, 0), id.to_string());
      assert_eq!(cell_text(&rows, idx, 1), (8 * id + 28).to_string());
      assert_eq!(cell_text(&rows, idx, 2), (9 * id).to_string());
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
