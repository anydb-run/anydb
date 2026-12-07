//! Tenant, database and role administration commands.

use std::io::Write;

use clap_args::clap::ArgMatches;

use super::{
  connect, execute_and_write, execute_many_and_write, flag, query_and_write, required_text,
  signed_number, subcommand, text_li, u32_number,
};
use crate::{
  cfg::{GlobalCfg, Target, parse_duration_ms},
  error::{Error, Result},
  sql::{self, MAX_CONN, REQUIRE_TLS, TimeoutSet},
  wire::PgClient,
};

/// One validated statement plan, built before the connection is opened.
enum Plan {
  /// One statement.
  One(String),
  /// Several statements executed in order.
  Many(Vec<String>),
  /// A fixed query.
  Query(&'static str),
}

impl Plan {
  async fn run<W: Write>(self, client: &mut PgClient, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
    match self {
      Self::One(sql) => execute_and_write(client, cfg, &sql, out).await,
      Self::Many(sql_li) => execute_many_and_write(client, cfg, &sql_li, out).await,
      Self::Query(sql) => query_and_write(client, cfg, sql, out).await,
    }
  }
}

/// Runs one tenant subcommand.
pub async fn run_tenant<W: Write>(
  sub: &ArgMatches,
  cfg: &GlobalCfg,
  target: &Target,
  out: &mut W,
) -> Result<()> {
  let (name, matches) = subcommand(sub)?;
  let plan = tenant_plan(name, matches, cfg)?;
  let mut client = connect(cfg, target).await?;
  let result = plan.run(&mut client, cfg, out).await;
  client.close().await;
  result
}

fn tenant_plan(name: &str, matches: &ArgMatches, cfg: &GlobalCfg) -> Result<Plan> {
  match name {
    "create" => {
      let mut timeout = timeout_set(matches)?;
      timeout.with_default(cfg.default_tenant_timeout);
      let extra_li = tenant_option_li(matches)?;
      Ok(Plan::One(sql::create_tenant(
        required_text(matches, "name")?,
        &timeout,
        &extra_li,
        flag(matches, "if-not-exists"),
      )))
    }
    "list" => Ok(Plan::Query(
      "SELECT DISTINCT tenant_id, tenant_name \
       FROM pg_stat_tenant_usage ORDER BY tenant_name",
    )),
    "drop" => Ok(Plan::One(sql::drop_tenant(
      required_text(matches, "name")?,
      flag(matches, "cascade"),
    ))),
    "set-timeout" => {
      let mut timeout = timeout_set(matches)?;
      timeout.with_default(cfg.default_tenant_timeout);
      let option_li = timeout.option_li();
      Ok(Plan::One(sql::alter_tenant_set(
        required_text(matches, "name")?,
        &option_li,
      )?))
    }
    "set-tls" => {
      let require = required_text(matches, "tls")? == "require";
      let option_li = [format!("{REQUIRE_TLS} = {require}")];
      Ok(Plan::One(sql::alter_tenant_set(
        required_text(matches, "name")?,
        &option_li,
      )?))
    }
    other => Err(Error::Invalid(format!(
      "unknown tenant subcommand `{other}`"
    ))),
  }
}

/// Runs one database subcommand.
pub async fn run_database<W: Write>(
  sub: &ArgMatches,
  cfg: &GlobalCfg,
  target: &Target,
  out: &mut W,
) -> Result<()> {
  let (name, matches) = subcommand(sub)?;
  let plan = database_plan(name, matches)?;
  let mut client = connect(cfg, target).await?;
  let result = plan.run(&mut client, cfg, out).await;
  client.close().await;
  result
}

fn database_plan(name: &str, matches: &ArgMatches) -> Result<Plan> {
  match name {
    "create" => {
      let timeout = timeout_set(matches)?;
      Ok(Plan::One(sql::create_database(
        required_text(matches, "name")?,
        &timeout,
        u32_number(matches, "max-conn")?,
      )))
    }
    "alter" => {
      let timeout = timeout_set(matches)?;
      let reset_li = sql::reset_option_li(&text_li(matches, "reset"))?;
      Ok(Plan::Many(sql::alter_database(
        required_text(matches, "name")?,
        &timeout,
        u32_number(matches, "max-conn")?,
        &reset_li,
      )?))
    }
    "list" => Ok(Plan::Query(
      "SELECT oid, datname, datallowconn, datconnlimit \
       FROM pg_database ORDER BY datname",
    )),
    other => Err(Error::Invalid(format!(
      "unknown database subcommand `{other}`"
    ))),
  }
}

/// Runs one role subcommand.
pub async fn run_role<W: Write>(
  sub: &ArgMatches,
  cfg: &GlobalCfg,
  target: &Target,
  out: &mut W,
) -> Result<()> {
  let (name, matches) = subcommand(sub)?;
  let plan = role_plan(name, matches)?;
  let mut client = connect(cfg, target).await?;
  let result = plan.run(&mut client, cfg, out).await;
  client.close().await;
  result
}

fn role_plan(name: &str, matches: &ArgMatches) -> Result<Plan> {
  match name {
    "create" => {
      let timeout = timeout_set(matches)?;
      let option = sql::RoleOption {
        login: flag(matches, "login"),
        superuser: flag(matches, "superuser"),
        replication: flag(matches, "replication"),
        password: matches
          .get_one::<String>("role-password")
          .map(String::as_str),
        conn_limit: conn_limit(matches, "conn-limit")?,
      };
      Ok(Plan::Many(sql::create_role(
        required_text(matches, "name")?,
        &option,
        &timeout,
      )))
    }
    "alter" => {
      let timeout = timeout_set(matches)?;
      let reset_li = sql::reset_option_li(&text_li(matches, "reset"))?;
      Ok(Plan::Many(sql::alter_role(
        required_text(matches, "name")?,
        &timeout,
        conn_limit(matches, "conn-limit")?,
        &reset_li,
      )?))
    }
    "list" => Ok(Plan::Query(
      "SELECT oid, rolname, rolsuper, rolcanlogin, rolreplication, rolconnlimit \
       FROM pg_roles ORDER BY rolname",
    )),
    "drop" => Ok(Plan::One(sql::drop_role(required_text(matches, "name")?))),
    other => Err(Error::Invalid(format!("unknown role subcommand `{other}`"))),
  }
}

fn tenant_option_li(matches: &ArgMatches) -> Result<Vec<String>> {
  let mut option_li = Vec::with_capacity(2);
  if let Some(value) = u32_number(matches, "max-conn")? {
    option_li.push(format!("{MAX_CONN} = {value}"));
  }
  if flag(matches, "require-tls") {
    option_li.push(format!("{REQUIRE_TLS} = true"));
  }
  Ok(option_li)
}

/// Reads a role connection limit, which the catalog stores as `i32`.
fn conn_limit(matches: &ArgMatches, id: &str) -> Result<Option<i64>> {
  let Some(value) = signed_number(matches, id)? else {
    return Ok(None);
  };
  if !(-1..=i64::from(i32::MAX)).contains(&value) {
    return Err(Error::Invalid(format!(
      "`{id}` value `{value}` must be between -1 and {}",
      i32::MAX
    )));
  }
  Ok(Some(value))
}

fn timeout_set(matches: &ArgMatches) -> Result<TimeoutSet> {
  Ok(TimeoutSet {
    statement_ms: duration(matches, "statement-timeout")?,
    lock_ms: duration(matches, "lock-timeout")?,
    transaction_ms: duration(matches, "transaction-timeout")?,
    idle_in_txn_ms: duration(matches, "idle-in-transaction-timeout")?,
    idle_session_ms: duration(matches, "idle-session-timeout")?,
    lock_ttl_cap_ms: duration(matches, "lock-ttl-cap")?,
  })
}

fn duration(matches: &ArgMatches, id: &str) -> Result<Option<u64>> {
  match matches.get_one::<String>(id) {
    Some(value) => Ok(Some(parse_duration_ms(value)?)),
    None => Ok(None),
  }
}
