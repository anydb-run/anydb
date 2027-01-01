//! Object storage pool administration commands backed by the management HTTP API.

use std::io::Write;

use clap_args::clap::{Arg, ArgAction, ArgMatches, Command};
use serde::{Deserialize, Serialize};

use super::{
  admin_http::{self, AdminClient},
  flag, required_text, subcommand, write_set,
};
use crate::{
  cfg::GlobalCfg,
  error::{Error, Result},
  format::ResultSet,
};

/// Builds the `pool` subcommand tree.
#[must_use]
pub fn pool_cmd() -> Command {
  Command::new("pool")
    .about("Manage object storage pools through the management HTTP API")
    .subcommand_required(true)
    .subcommand(
      Command::new("status")
        .about("Show object-pool telemetry from the management endpoint")
        .args(admin_http::arg_li()),
    )
    .subcommand(
      Command::new("weight")
        .about("Update the write weight of one pool")
        .arg(pool_id_arg())
        .arg(
          Arg::new("weight")
            .long("weight")
            .value_name("N")
            .required(true)
            .help("New pool write weight"),
        )
        .args(admin_http::arg_li()),
    )
    .subcommand(
      Command::new("drain")
        .about("Persist an Active to Draining transition for one pool")
        .arg(pool_id_arg())
        .args(admin_http::arg_li()),
    )
    .subcommand(
      Command::new("drive")
        .about("Toggle the online state of one drive endpoint")
        .arg(
          Arg::new("endpoint")
            .long("endpoint")
            .value_name("ENDPOINT")
            .required(true)
            .help("Drive endpoint string"),
        )
        .arg(
          Arg::new("online")
            .long("online")
            .value_name("BOOL")
            .required(true)
            .value_parser(["true", "false"])
            .help("Whether the drive endpoint is online"),
        )
        .args(admin_http::arg_li()),
    )
    .subcommand(
      Command::new("rebalance")
        .about("Show background cross-pool rebalance progress")
        .args(admin_http::arg_li()),
    )
    .subcommand(
      Command::new("expand")
        .about("Preflight or commit a new object pool expansion")
        .arg(
          Arg::new("spec")
            .long("spec")
            .value_name("PATH")
            .required(true)
            .help(
              "JSON ClusterPoolSpec or LocalPoolSpec file with pool_id, shard layout, and drive paths",
            ),
        )
        .arg(
          Arg::new("preflight")
            .long("preflight")
            .action(ArgAction::SetTrue)
            .help("Validate the candidate pool without opening drives or writing state"),
        )
        .args(admin_http::arg_li()),
    )
}

/// Runs one `anydb pool` subcommand.
pub async fn run<W: Write>(sub: &ArgMatches, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let (name, matches) = subcommand(sub)?;
  match name {
    "status" => status(matches, cfg, out).await,
    "weight" => weight(matches, cfg, out).await,
    "drain" => drain(matches, cfg, out).await,
    "drive" => drive(matches, cfg, out).await,
    "rebalance" => rebalance(matches, cfg, out).await,
    "expand" => expand(matches, cfg, out).await,
    other => Err(Error::Invalid(format!("unknown pool subcommand `{other}`"))),
  }
}

fn pool_id_arg() -> Arg {
  Arg::new("pool-id")
    .long("pool-id")
    .value_name("ID")
    .required(true)
    .help("Pool identifier")
}

#[derive(Serialize)]
struct PoolWeightReq {
  pool_id: u32,
  weight: u32,
}

#[derive(Serialize)]
struct PoolDrainReq {
  pool_id: u32,
}

#[derive(Serialize)]
struct PoolDriveReq {
  endpoint: String,
  online: bool,
}

#[derive(Deserialize)]
struct PoolGenerationReply {
  ok: bool,
  generation: u64,
}

#[derive(Deserialize)]
struct PoolDriveReply {
  ok: bool,
  toggled: bool,
  generation: u64,
}

#[derive(Deserialize)]
struct PoolPreflightReply {
  ok: bool,
}

#[derive(Deserialize)]
struct PoolRebalanceReply {
  ok: bool,
  active: bool,
  draining_pool_li: Vec<u32>,
  current_pool_id: Option<u32>,
  migrated_objs: u64,
  migrated_bytes: u64,
  skipped_objs: u64,
  conflicts: u64,
  version_conflicts: u64,
  cleaned_up: u64,
  decommissioned_pools: u64,
  errors: u64,
  last_error: Option<String>,
  batch_cnt: u64,
  completed: bool,
  stopped: bool,
}

async fn status<W: Write>(matches: &ArgMatches, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let client = AdminClient::from_matches(matches)?;
  let resp = client.request("GET", "/metrics", None).await?;
  let mut row_li = Vec::new();
  for line in resp.body.lines() {
    let line = line.trim();
    if line.is_empty() || line.starts_with('#') {
      continue;
    }
    if !line.starts_with("anydb_obj_pool_") {
      continue;
    }
    let mut parts = line.split_whitespace();
    let Some(metric) = parts.next() else {
      continue;
    };
    let Some(value) = parts.next() else {
      continue;
    };
    row_li.push(vec![Some(metric.to_owned()), Some(value.to_owned())]);
  }
  let set = ResultSet::from_text(&["metric", "value"], row_li);
  write_set(out, cfg.format, &set)
}

async fn weight<W: Write>(matches: &ArgMatches, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let pool_id = admin_http::required_u32(matches, "pool-id")?;
  let weight = admin_http::required_u32(matches, "weight")?;
  let body = sonic_rs::to_string(&PoolWeightReq { pool_id, weight })?;
  let client = AdminClient::from_matches(matches)?;
  let resp = client
    .request("POST", "/api/v1/obj/pool/weight", Some(&body))
    .await?;
  let reply: PoolGenerationReply = admin_http::parse_json(&resp)?;
  let set = generation_set("pool weight", reply.ok, reply.generation);
  write_set(out, cfg.format, &set)?;
  if !reply.ok {
    return Err(client.failed_reply(&resp, "pool weight"));
  }
  Ok(())
}

async fn drain<W: Write>(matches: &ArgMatches, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let pool_id = admin_http::required_u32(matches, "pool-id")?;
  let body = sonic_rs::to_string(&PoolDrainReq { pool_id })?;
  let client = AdminClient::from_matches(matches)?;
  let resp = client
    .request("POST", "/api/v1/obj/pool/drain", Some(&body))
    .await?;
  let reply: PoolGenerationReply = admin_http::parse_json(&resp)?;
  let set = generation_set("pool drain", reply.ok, reply.generation);
  write_set(out, cfg.format, &set)?;
  if !reply.ok {
    return Err(client.failed_reply(&resp, "pool drain"));
  }
  Ok(())
}

async fn drive<W: Write>(matches: &ArgMatches, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let endpoint = required_text(matches, "endpoint")?.to_owned();
  let online = required_text(matches, "online")? == "true";
  let body = sonic_rs::to_string(&PoolDriveReq { endpoint, online })?;
  let client = AdminClient::from_matches(matches)?;
  let resp = client
    .request("POST", "/api/v1/obj/pool/drive", Some(&body))
    .await?;
  let reply: PoolDriveReply = admin_http::parse_json(&resp)?;
  let status = if reply.ok { "ok" } else { "error" };
  let set = ResultSet::from_text(
    &["operation", "status", "toggled", "generation"],
    vec![vec![
      Some(String::from("pool drive")),
      Some(String::from(status)),
      Some(reply.toggled.to_string()),
      Some(reply.generation.to_string()),
    ]],
  );
  write_set(out, cfg.format, &set)?;
  if !reply.ok {
    return Err(client.failed_reply(&resp, "pool drive"));
  }
  Ok(())
}

async fn rebalance<W: Write>(matches: &ArgMatches, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let client = AdminClient::from_matches(matches)?;
  let resp = client
    .request("GET", "/api/v1/obj/pool/rebalance", None)
    .await?;
  let reply: PoolRebalanceReply = admin_http::parse_json(&resp)?;
  let status = if reply.ok { "ok" } else { "error" };
  let set = ResultSet::from_text(
    &[
      "status",
      "active",
      "draining_pool_li",
      "current_pool_id",
      "migrated_objs",
      "migrated_bytes",
      "skipped_objs",
      "conflicts",
      "version_conflicts",
      "cleaned_up",
      "decommissioned_pools",
      "errors",
      "last_error",
      "batch_cnt",
      "completed",
      "stopped",
    ],
    vec![vec![
      Some(String::from(status)),
      Some(reply.active.to_string()),
      Some(join_u32(&reply.draining_pool_li)),
      reply.current_pool_id.map(|id| id.to_string()),
      Some(reply.migrated_objs.to_string()),
      Some(reply.migrated_bytes.to_string()),
      Some(reply.skipped_objs.to_string()),
      Some(reply.conflicts.to_string()),
      Some(reply.version_conflicts.to_string()),
      Some(reply.cleaned_up.to_string()),
      Some(reply.decommissioned_pools.to_string()),
      Some(reply.errors.to_string()),
      reply.last_error.clone(),
      Some(reply.batch_cnt.to_string()),
      Some(reply.completed.to_string()),
      Some(reply.stopped.to_string()),
    ]],
  );
  write_set(out, cfg.format, &set)?;
  if !reply.ok {
    return Err(match reply.last_error.as_deref() {
      Some(err) if !err.trim().is_empty() => Error::Admin(format!("pool rebalance failed: {err}")),
      _ => client.failed_reply(&resp, "pool rebalance"),
    });
  }
  Ok(())
}

fn join_u32(value_li: &[u32]) -> String {
  let text_li: Vec<String> = value_li.iter().map(u32::to_string).collect();
  text_li.join(",")
}

async fn expand<W: Write>(matches: &ArgMatches, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let spec_path = required_text(matches, "spec")?;
  let body = admin_http::read_json_file(spec_path, "pool expand spec")?;
  let preflight = flag(matches, "preflight");
  let (path, operation) = if preflight {
    ("/api/v1/obj/pool/expand/preflight", "pool expand preflight")
  } else {
    ("/api/v1/obj/pool/expand", "pool expand")
  };
  let client = AdminClient::from_matches(matches)?;
  let resp = client.request("POST", path, Some(&body)).await?;
  let (set, ok) = if preflight {
    let reply: PoolPreflightReply = admin_http::parse_json(&resp)?;
    let status = if reply.ok { "ok" } else { "error" };
    (
      ResultSet::from_text(
        &["operation", "status"],
        vec![vec![
          Some(String::from(operation)),
          Some(String::from(status)),
        ]],
      ),
      reply.ok,
    )
  } else {
    let reply: PoolGenerationReply = admin_http::parse_json(&resp)?;
    (
      generation_set(operation, reply.ok, reply.generation),
      reply.ok,
    )
  };
  write_set(out, cfg.format, &set)?;
  if !ok {
    return Err(client.failed_reply(&resp, operation));
  }
  Ok(())
}

fn generation_set(operation: &str, ok: bool, generation: u64) -> ResultSet {
  let status = if ok { "ok" } else { "error" };
  ResultSet::from_text(
    &["operation", "status", "generation"],
    vec![vec![
      Some(String::from(operation)),
      Some(String::from(status)),
      Some(generation.to_string()),
    ]],
  )
}
