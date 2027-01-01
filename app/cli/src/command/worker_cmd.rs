//! Worker deployment command backed by the management HTTP API.

use std::io::Write;

use clap_args::clap::{Arg, ArgMatches, Command};
use serde::Deserialize;

use super::{
  admin_http::{self, AdminClient},
  required_text, subcommand, worker_secret_cmd, write_set,
};
use crate::{
  cfg::GlobalCfg,
  error::{Error, Result},
  format::ResultSet,
};

/// Builds the `worker` subcommand tree.
#[must_use]
pub fn worker_cmd() -> Command {
  Command::new("worker")
    .about("Deploy worker bundles through the management HTTP API")
    .subcommand_required(true)
    .subcommand(
      Command::new("deploy")
        .about("Upload a worker bundle manifest and its chunk payloads")
        .arg(
          Arg::new("request")
            .long("request")
            .value_name("PATH")
            .required(true)
            .help("JSON deploy request file containing the manifest and chunk_li payloads"),
        )
        .args(admin_http::arg_li()),
    )
    .subcommand(worker_secret_cmd::worker_secret_cmd())
}

/// Runs one `anydb worker` subcommand.
pub async fn run<W: Write>(sub: &ArgMatches, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let (name, matches) = subcommand(sub)?;
  match name {
    "deploy" => deploy(matches, cfg, out).await,
    "secret" => worker_secret_cmd::run(matches, cfg, out).await,
    other => Err(Error::Invalid(format!(
      "unknown worker subcommand `{other}`"
    ))),
  }
}

#[derive(Deserialize)]
struct DeployReply {
  ok: bool,
  etag: String,
}

async fn deploy<W: Write>(matches: &ArgMatches, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let request_path = required_text(matches, "request")?;
  let body = admin_http::read_json_file(request_path, "worker deploy request")?;
  let client = AdminClient::from_matches(matches)?;
  let resp = client
    .request("POST", "/api/v1/worker/deploy", Some(&body))
    .await?;
  let reply: DeployReply = admin_http::parse_json(&resp)?;
  let status = if reply.ok { "ok" } else { "error" };
  let set = ResultSet::from_text(
    &["operation", "status", "etag"],
    vec![vec![
      Some(String::from("worker deploy")),
      Some(String::from(status)),
      Some(reply.etag),
    ]],
  );
  write_set(out, cfg.format, &set)?;
  if !reply.ok {
    return Err(client.failed_reply(&resp, "worker deploy"));
  }
  Ok(())
}
