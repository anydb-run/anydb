//! API token lifecycle commands backed by direct PostgreSQL SQL functions.

use std::io::Write;

use clap_args::clap::{Arg, ArgMatches, Command};
use serde::{Deserialize, de::DeserializeOwned};

use super::{connect, number, subcommand, write_set};
use crate::{
  cfg::{GlobalCfg, Target},
  error::{Error, Result},
  format::ResultSet,
  sql::{self, TokenCreateOption},
  wire::PgClient,
};

/// Builds the `token` subcommand tree.
#[must_use]
pub fn token_cmd() -> Command {
  Command::new("token")
    .about("Issue, list, and revoke adb1 API tokens through anydb SQL functions")
    .subcommand_required(true)
    .subcommand(
      Command::new("new")
        .about("Issue one adb1 API token")
        .arg(
          Arg::new("label")
            .long("label")
            .value_name("TEXT")
            .help("Human-readable token label"),
        )
        .arg(
          Arg::new("principal-id")
            .long("principal-id")
            .value_name("ID")
            .help("Bound principal identifier"),
        )
        .arg(
          Arg::new("engine-mask")
            .long("engine-mask")
            .value_name("MASK")
            .help("Engine scope bitmask"),
        )
        .arg(
          Arg::new("cap-mask")
            .long("cap-mask")
            .value_name("MASK")
            .help("Capability scope bitmask"),
        )
        .arg(
          Arg::new("resource-id")
            .long("resource-id")
            .value_name("ID")
            .help("Optional resource scope identifier"),
        )
        .arg(
          Arg::new("expires-ms")
            .long("expires-ms")
            .value_name("MS")
            .help("Optional expiry timestamp in Unix milliseconds"),
        ),
    )
    .subcommand(
      Command::new("ls")
        .about("List secret-free metadata of visible adb1 API tokens")
        .arg(
          Arg::new("principal-id")
            .long("principal-id")
            .value_name("ID")
            .help("Filter by principal identifier"),
        ),
    )
    .subcommand(
      Command::new("revoke")
        .about("Revoke one adb1 API token by credential identifier")
        .arg(
          Arg::new("credential-id")
            .long("credential-id")
            .value_name("ID")
            .required(true)
            .help("Credential identifier to revoke"),
        ),
    )
}

/// Runs one `anydb token` subcommand.
pub async fn run<W: Write>(sub: &ArgMatches, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let (name, matches) = subcommand(sub)?;
  match name {
    "new" => new(matches, cfg, out).await,
    "ls" => ls(matches, cfg, out).await,
    "revoke" => revoke(matches, cfg, out).await,
    other => Err(Error::Invalid(format!(
      "unknown token subcommand `{other}`"
    ))),
  }
}

#[derive(Deserialize)]
struct TokenIssuedResp {
  ok: bool,
  credential_id: u64,
  tenant_id: u64,
  principal_id: u64,
  label: String,
  engine_mask: u64,
  cap_mask: u64,
  resource_id: Option<u64>,
  created_ms: u64,
  expires_ms: Option<u64>,
  token: String,
}

#[derive(Deserialize)]
struct TokenInfoResp {
  credential_id: u64,
  tenant_id: u64,
  principal_id: u64,
  label: String,
  engine_mask: u64,
  cap_mask: u64,
  resource_id: Option<u64>,
  created_ms: u64,
  expires_ms: Option<u64>,
  last_used_ms: Option<u64>,
  enabled: bool,
}

#[derive(Deserialize)]
struct TokenListResp {
  #[serde(default)]
  ok: Option<bool>,
  tokens: Vec<TokenInfoResp>,
}

#[derive(Deserialize)]
struct TokenRevokeResp {
  ok: bool,
  revoked: bool,
}

async fn new<W: Write>(matches: &ArgMatches, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let option = TokenCreateOption {
    label: matches.get_one::<String>("label").map(String::as_str),
    principal_id: number(matches, "principal-id")?,
    engine_mask: number(matches, "engine-mask")?,
    cap_mask: number(matches, "cap-mask")?,
    resource_id: number(matches, "resource-id")?,
    expires_ms: number(matches, "expires-ms")?,
  };
  let statement = sql::token_new(&option);
  let mut client = connect_token(cfg).await?;
  let result = query_json::<TokenIssuedResp>(&mut client, &statement).await;
  client.close().await;
  let issued = result?;
  let status = if issued.ok { "ok" } else { "error" };
  let set = ResultSet::from_text(
    &[
      "operation",
      "status",
      "credential_id",
      "tenant_id",
      "principal_id",
      "label",
      "engine_mask",
      "cap_mask",
      "resource_id",
      "created_ms",
      "expires_ms",
      "token",
    ],
    vec![vec![
      Some(String::from("token new")),
      Some(String::from(status)),
      Some(issued.credential_id.to_string()),
      Some(issued.tenant_id.to_string()),
      Some(issued.principal_id.to_string()),
      Some(issued.label),
      Some(issued.engine_mask.to_string()),
      Some(issued.cap_mask.to_string()),
      issued.resource_id.map(|value| value.to_string()),
      Some(issued.created_ms.to_string()),
      issued.expires_ms.map(|value| value.to_string()),
      Some(issued.token),
    ]],
  );
  write_set(out, cfg.format, &set)?;
  if !issued.ok {
    return Err(Error::Invalid(String::from("token new failed")));
  }
  Ok(())
}

async fn ls<W: Write>(matches: &ArgMatches, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let statement = sql::token_ls(number(matches, "principal-id")?);
  let mut client = connect_token(cfg).await?;
  let result = query_json::<TokenListResp>(&mut client, &statement).await;
  client.close().await;
  let listed = result?;
  let list_ok = listed.ok;
  let row_li = listed
    .tokens
    .into_iter()
    .map(|info| {
      vec![
        Some(info.credential_id.to_string()),
        Some(info.tenant_id.to_string()),
        Some(info.principal_id.to_string()),
        Some(info.label),
        Some(info.engine_mask.to_string()),
        Some(info.cap_mask.to_string()),
        info.resource_id.map(|value| value.to_string()),
        Some(info.created_ms.to_string()),
        info.expires_ms.map(|value| value.to_string()),
        info.last_used_ms.map(|value| value.to_string()),
        Some(info.enabled.to_string()),
      ]
    })
    .collect();
  let set = ResultSet::from_text(
    &[
      "credential_id",
      "tenant_id",
      "principal_id",
      "label",
      "engine_mask",
      "cap_mask",
      "resource_id",
      "created_ms",
      "expires_ms",
      "last_used_ms",
      "enabled",
    ],
    row_li,
  );
  write_set(out, cfg.format, &set)?;
  if list_ok == Some(false) {
    return Err(Error::Invalid(String::from("token ls failed")));
  }
  Ok(())
}

async fn revoke<W: Write>(matches: &ArgMatches, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let credential_id = number(matches, "credential-id")?
    .ok_or_else(|| Error::Invalid(String::from("missing `--credential-id`")))?;
  let statement = sql::token_revoke(credential_id);
  let mut client = connect_token(cfg).await?;
  let result = query_json::<TokenRevokeResp>(&mut client, &statement).await;
  client.close().await;
  let reply = result?;
  let status = if reply.ok { "ok" } else { "error" };
  let set = ResultSet::from_text(
    &["operation", "status", "credential_id", "revoked"],
    vec![vec![
      Some(String::from("token revoke")),
      Some(String::from(status)),
      Some(credential_id.to_string()),
      Some(reply.revoked.to_string()),
    ]],
  );
  write_set(out, cfg.format, &set)?;
  if !reply.ok {
    return Err(Error::Invalid(String::from("token revoke failed")));
  }
  Ok(())
}

async fn connect_token(cfg: &GlobalCfg) -> Result<PgClient> {
  let target = Target::from_cfg(cfg);
  connect(cfg, &target).await
}

async fn query_json<T: DeserializeOwned>(client: &mut PgClient, statement: &str) -> Result<T> {
  let set = client.query(statement).await?;
  let raw = set
    .row_li
    .first()
    .and_then(|row| row.first())
    .and_then(|cell| cell.as_deref())
    .ok_or_else(|| Error::Invalid(String::from("token function returned no result")))?;
  sonic_rs::from_slice(raw)
    .map_err(|_| Error::Invalid(String::from("invalid token function response")))
}
