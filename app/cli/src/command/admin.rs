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

/// Runs one tenant subcommand.
pub async fn run_tenant(
  sub: &ArgMatches,
  cfg: &GlobalCfg,
  target: &Target,
  out: &mut dyn Write,
) -> Result<()> {
  let (name, matches) = subcommand(sub)?;
  let mut client = connect(cfg, target).await?;
  let result = tenant_cmd(name, matches, cfg, &mut client, out).await;
  client.close().await;
  result
}

async fn tenant_cmd(
  name: &str,
  matches: &ArgMatches,
  cfg: &GlobalCfg,
  client: &mut PgClient,
  out: &mut dyn Write,
) -> Result<()> {
  match name {
    "create" => {
      let mut timeout = timeout_set(matches)?;
      timeout.with_default(cfg.default_tenant_timeout);
      let extra_li = tenant_option_li(matches)?;
      let sql = sql::create_tenant(
        required_text(matches, "name")?,
        &timeout,
        &extra_li,
        flag(matches, "if-not-exists"),
      );
      execute_and_write(client, cfg, &sql, out).await
    }
    "list" => {
      query_and_write(
        client,
        cfg,
        "SELECT DISTINCT tenant_id, tenant_name \
         FROM pg_stat_tenant_usage ORDER BY tenant_name",
        out,
      )
      .await
    }
    "drop" => {
      let sql = sql::drop_tenant(required_text(matches, "name")?, flag(matches, "cascade"));
      execute_and_write(client, cfg, &sql, out).await
    }
    "use" => {
      let sql = sql::use_tenant(required_text(matches, "name")?);
      execute_and_write(client, cfg, &sql, out).await
    }
    "set-timeout" => {
      let mut timeout = timeout_set(matches)?;
      timeout.with_default(cfg.default_tenant_timeout);
      let option_li = timeout.option_li();
      let sql = sql::alter_tenant_set(required_text(matches, "name")?, &option_li)?;
      execute_and_write(client, cfg, &sql, out).await
    }
    "set-tls" => {
      let require = required_text(matches, "tls")? == "require";
      let option_li = [format!("{REQUIRE_TLS} = {require}")];
      let sql = sql::alter_tenant_set(required_text(matches, "name")?, &option_li)?;
      execute_and_write(client, cfg, &sql, out).await
    }
    other => Err(Error::Invalid(format!(
      "unknown tenant subcommand `{other}`"
    ))),
  }
}

/// Runs one database subcommand.
pub async fn run_database(
  sub: &ArgMatches,
  cfg: &GlobalCfg,
  target: &Target,
  out: &mut dyn Write,
) -> Result<()> {
  let (name, matches) = subcommand(sub)?;
  let mut client = connect(cfg, target).await?;
  let result = database_cmd(name, matches, cfg, &mut client, out).await;
  client.close().await;
  result
}

async fn database_cmd(
  name: &str,
  matches: &ArgMatches,
  cfg: &GlobalCfg,
  client: &mut PgClient,
  out: &mut dyn Write,
) -> Result<()> {
  match name {
    "create" => {
      let timeout = timeout_set(matches)?;
      let sql = sql::create_database(
        required_text(matches, "name")?,
        &timeout,
        u32_number(matches, "max-conn")?,
      );
      execute_and_write(client, cfg, &sql, out).await
    }
    "alter" => {
      let timeout = timeout_set(matches)?;
      let reset_li = sql::reset_option_li(&text_li(matches, "reset"))?;
      let sql_li = sql::alter_database(
        required_text(matches, "name")?,
        &timeout,
        u32_number(matches, "max-conn")?,
        &reset_li,
      )?;
      execute_many_and_write(client, cfg, &sql_li, out).await
    }
    "list" => {
      query_and_write(
        client,
        cfg,
        "SELECT oid, datname, datallowconn, datconnlimit \
         FROM pg_database ORDER BY datname",
        out,
      )
      .await
    }
    other => Err(Error::Invalid(format!(
      "unknown database subcommand `{other}`"
    ))),
  }
}

/// Runs one role subcommand.
pub async fn run_role(
  sub: &ArgMatches,
  cfg: &GlobalCfg,
  target: &Target,
  out: &mut dyn Write,
) -> Result<()> {
  let (name, matches) = subcommand(sub)?;
  let mut client = connect(cfg, target).await?;
  let result = role_cmd(name, matches, cfg, &mut client, out).await;
  client.close().await;
  result
}

async fn role_cmd(
  name: &str,
  matches: &ArgMatches,
  cfg: &GlobalCfg,
  client: &mut PgClient,
  out: &mut dyn Write,
) -> Result<()> {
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
        conn_limit: signed_number(matches, "conn-limit")?,
      };
      let sql_li = sql::create_role(required_text(matches, "name")?, &option, &timeout);
      execute_many_and_write(client, cfg, &sql_li, out).await
    }
    "alter" => {
      let timeout = timeout_set(matches)?;
      let reset_li = sql::reset_option_li(&text_li(matches, "reset"))?;
      let sql_li = sql::alter_role(
        required_text(matches, "name")?,
        &timeout,
        signed_number(matches, "conn-limit")?,
        &reset_li,
      )?;
      execute_many_and_write(client, cfg, &sql_li, out).await
    }
    "list" => {
      query_and_write(
        client,
        cfg,
        "SELECT oid, rolname, rolsuper, rolcanlogin, rolreplication, rolconnlimit \
         FROM pg_roles ORDER BY rolname",
        out,
      )
      .await
    }
    "drop" => {
      let sql = sql::drop_role(required_text(matches, "name")?);
      execute_and_write(client, cfg, &sql, out).await
    }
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
