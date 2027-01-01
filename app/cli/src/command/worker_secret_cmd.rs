//! Worker secret management commands backed by `/api/v1/worker/secret`.

use std::{io::Write, path::Path};

use clap_args::clap::{Arg, ArgAction, ArgMatches, Command};
use serde::{Deserialize, Serialize};

use super::{
  admin_http::{self, AdminClient},
  required_text, subcommand, write_set,
};
use crate::{
  cfg::GlobalCfg,
  error::{Error, Result},
  format::ResultSet,
};

/// Uppercase hexadecimal alphabet used by query parameter encoding.
const HEX_DIGIT: &[u8; 16] = b"0123456789ABCDEF";

/// Builds the `secret` subcommand tree under `anydb worker`.
#[must_use]
pub fn worker_secret_cmd() -> Command {
  Command::new("secret")
    .about("Manage encrypted worker environment secrets through the management HTTP API")
    .subcommand_required(true)
    .subcommand(
      Command::new("set")
        .about("Create or rotate one worker secret without exposing it on the command line")
        .arg(worker_arg())
        .arg(key_arg())
        .arg(
          Arg::new("value-stdin")
            .long("value-stdin")
            .action(ArgAction::SetTrue)
            .help("Read the secret value from standard input"),
        )
        .arg(
          Arg::new("value-file")
            .long("value-file")
            .value_name("PATH")
            .help("Read the secret value from a regular 0600 file"),
        )
        .args(admin_http::arg_li()),
    )
    .subcommand(
      Command::new("ls")
        .about("List secret key names and update timestamps without secret values")
        .arg(worker_arg())
        .args(admin_http::arg_li()),
    )
    .subcommand(
      Command::new("rm")
        .about("Delete one worker secret by key name")
        .arg(worker_arg())
        .arg(key_arg())
        .args(admin_http::arg_li()),
    )
}

/// Runs one `anydb worker secret` subcommand.
pub async fn run<W: Write>(sub: &ArgMatches, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let (name, matches) = subcommand(sub)?;
  match name {
    "set" => set(matches, cfg, out).await,
    "ls" => ls(matches, cfg, out).await,
    "rm" => rm(matches, cfg, out).await,
    other => Err(Error::Invalid(format!(
      "unknown worker secret subcommand `{other}`"
    ))),
  }
}

fn worker_arg() -> Arg {
  Arg::new("worker")
    .long("worker")
    .value_name("NAME")
    .required(true)
    .help("Target worker bundle name")
}

fn key_arg() -> Arg {
  Arg::new("key")
    .long("key")
    .value_name("KEY")
    .required(true)
    .help("Secret key name")
}

#[derive(Serialize)]
struct SecretUpsertReq<'a> {
  tenant_id: u64,
  worker_name: &'a str,
  secret_key: &'a str,
  secret_value: &'a str,
}

#[derive(Deserialize)]
struct SecretUpsertResp {
  ok: bool,
  tenant_id: u64,
  worker_name: String,
  secret_key: String,
  key_ver: u32,
  updated_ms: u64,
}

#[derive(Serialize)]
struct SecretDeleteReq<'a> {
  tenant_id: u64,
  worker_name: &'a str,
  secret_key: &'a str,
}

#[derive(Deserialize)]
struct SecretDeleteResp {
  ok: bool,
  tenant_id: u64,
  worker_name: String,
  secret_key: String,
  deleted: bool,
}

#[derive(Deserialize)]
struct SecretEntryResp {
  secret_key: String,
  updated_ms: u64,
}

#[derive(Deserialize)]
struct SecretListResp {
  #[serde(default)]
  ok: Option<bool>,
  secret_li: Vec<SecretEntryResp>,
}

async fn set<W: Write>(matches: &ArgMatches, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let client = AdminClient::from_matches(matches)?;
  let tenant_id = client.tenant_id()?;
  let worker_name = required_text(matches, "worker")?;
  let secret_key = required_text(matches, "key")?;
  let secret_value = resolve_secret_value(matches)?;
  let body = sonic_rs::to_string(&SecretUpsertReq {
    tenant_id,
    worker_name,
    secret_key,
    secret_value: &secret_value,
  })
  .map_err(|_| Error::Invalid(String::from("secret request encoding failed")))?;
  let resp = match client
    .request("POST", "/api/v1/worker/secret", Some(&body))
    .await
  {
    Ok(resp) => resp,
    Err(error) => return Err(redact_secret_error(error, &secret_value)),
  };
  let reply: SecretUpsertResp = admin_http::parse_json(&resp)?;
  let status = if reply.ok { "ok" } else { "error" };
  let set = ResultSet::from_text(
    &[
      "operation",
      "status",
      "tenant_id",
      "worker_name",
      "secret_key",
      "key_ver",
      "updated_ms",
    ],
    vec![vec![
      Some(String::from("worker secret set")),
      Some(String::from(status)),
      Some(reply.tenant_id.to_string()),
      Some(reply.worker_name),
      Some(reply.secret_key),
      Some(reply.key_ver.to_string()),
      Some(reply.updated_ms.to_string()),
    ]],
  );
  write_set(out, cfg.format, &set)?;
  if !reply.ok {
    return Err(redact_secret_error(
      client.failed_reply(&resp, "worker secret set"),
      &secret_value,
    ));
  }
  Ok(())
}

async fn ls<W: Write>(matches: &ArgMatches, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let client = AdminClient::from_matches(matches)?;
  let tenant_id = client.tenant_id()?;
  let worker_name = required_text(matches, "worker")?;
  let path = format!(
    "/api/v1/worker/secret?tenant_id={tenant_id}&worker_name={}",
    percent_encode(worker_name)
  );
  let resp = client.request("GET", &path, None).await?;
  let listed: SecretListResp = admin_http::parse_json(&resp)?;
  let list_ok = listed.ok;
  let row_li = listed
    .secret_li
    .into_iter()
    .map(|entry| vec![Some(entry.secret_key), Some(entry.updated_ms.to_string())])
    .collect();
  let set = ResultSet::from_text(&["secret_key", "updated_ms"], row_li);
  write_set(out, cfg.format, &set)?;
  if list_ok == Some(false) {
    return Err(client.failed_reply(&resp, "worker secret ls"));
  }
  Ok(())
}

async fn rm<W: Write>(matches: &ArgMatches, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let client = AdminClient::from_matches(matches)?;
  let tenant_id = client.tenant_id()?;
  let worker_name = required_text(matches, "worker")?;
  let secret_key = required_text(matches, "key")?;
  let body = sonic_rs::to_string(&SecretDeleteReq {
    tenant_id,
    worker_name,
    secret_key,
  })?;
  let resp = client
    .request("DELETE", "/api/v1/worker/secret", Some(&body))
    .await?;
  let reply: SecretDeleteResp = admin_http::parse_json(&resp)?;
  let status = if reply.ok { "ok" } else { "error" };
  let set = ResultSet::from_text(
    &[
      "operation",
      "status",
      "tenant_id",
      "worker_name",
      "secret_key",
      "deleted",
    ],
    vec![vec![
      Some(String::from("worker secret rm")),
      Some(String::from(status)),
      Some(reply.tenant_id.to_string()),
      Some(reply.worker_name),
      Some(reply.secret_key),
      Some(reply.deleted.to_string()),
    ]],
  );
  write_set(out, cfg.format, &set)?;
  if !reply.ok {
    return Err(client.failed_reply(&resp, "worker secret rm"));
  }
  Ok(())
}

fn resolve_secret_value(matches: &ArgMatches) -> Result<String> {
  let use_stdin = matches.get_flag("value-stdin");
  let file_path = matches.get_one::<String>("value-file").map(String::as_str);
  if use_stdin && file_path.is_some() {
    return Err(Error::Invalid(String::from(
      "use only one of --value-stdin and --value-file",
    )));
  }
  if use_stdin && matches.get_flag("token-stdin") {
    return Err(Error::Invalid(String::from(
      "use only one of --value-stdin and --token-stdin",
    )));
  }
  let raw = if use_stdin {
    admin_http::read_private_stdin("a secret value")?
  } else if let Some(path) = file_path {
    admin_http::read_private_file(Path::new(path), "secret value file")?
  } else {
    return Err(Error::Invalid(String::from(
      "missing secret value: pass --value-stdin or --value-file with a 0600 regular file",
    )));
  };
  let value = raw.trim();
  if value.is_empty() {
    return Err(Error::Invalid(String::from("secret value is empty")));
  }
  if value.as_bytes().contains(&0) {
    return Err(Error::Invalid(String::from(
      "secret value contains a NUL byte",
    )));
  }
  Ok(value.to_owned())
}

fn redact_secret_error(error: Error, secret: &str) -> Error {
  match error {
    Error::Admin(message) => Error::Admin(message.replace(secret, "[redacted]")),
    other => other,
  }
}

fn percent_encode(raw: &str) -> String {
  let mut out = String::with_capacity(raw.len());
  for byte in raw.bytes() {
    if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
      out.push(char::from(byte));
    } else {
      out.push('%');
      out.push(char::from(HEX_DIGIT[usize::from(byte >> 4)]));
      out.push(char::from(HEX_DIGIT[usize::from(byte & 0x0f)]));
    }
  }
  out
}
