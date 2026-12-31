//! Witness consensus administration commands backed by HTTP or the local `0600` admin UDS socket.

use std::{io::Write, path::Path};

use clap_args::clap::{Arg, ArgAction, ArgMatches, Command};
use serde::{Deserialize, Serialize};

use super::{
  admin_http::{self, AdminClient},
  admin_uds_proto::AdminUdsRequest,
  bootstrap::exchange_uds,
  required_text, subcommand, text, text_li, write_set,
};
use crate::{
  cfg::GlobalCfg,
  error::{Error, Result},
  format::ResultSet,
};

/// Builds the `witness` subcommand tree.
#[must_use]
pub fn witness_cmd() -> Command {
  Command::new("witness")
    .about("Inspect and reconfigure the witness consensus group through the management HTTP API")
    .subcommand_required(true)
    .subcommand(
      Command::new("status")
        .about("Show live witness voters, peers, and committed slot")
        .arg(socket_arg())
        .args(admin_http::arg_li()),
    )
    .subcommand(
      Command::new("add-candidate")
        .about("Add one catch-up candidate learner")
        .arg(
          Arg::new("node-id")
            .long("node-id")
            .value_name("ID")
            .required(true)
            .help("Candidate node identifier"),
        )
        .arg(
          Arg::new("addr")
            .long("addr")
            .value_name("ADDR")
            .required(true)
            .help("Reachable UDP address of the candidate"),
        )
        .arg(socket_arg())
        .args(admin_http::arg_li()),
    )
    .subcommand(
      Command::new("begin-reconfig")
        .about("Begin catch-up-gated reconfiguration to a target voter set")
        .arg(
          Arg::new("voter")
            .long("voter")
            .value_name("ID")
            .action(ArgAction::Append)
            .help("Target voter node identifier; repeatable or comma separated"),
        )
        .arg(
          Arg::new("candidate")
            .long("candidate")
            .value_name("NODE_ID:ADDR")
            .action(ArgAction::Append)
            .help("Candidate node and UDP address; repeatable"),
        )
        .arg(socket_arg())
        .args(admin_http::arg_li()),
    )
}

/// Runs one `anydb witness` subcommand.
pub async fn run<W: Write>(sub: &ArgMatches, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let (name, matches) = subcommand(sub)?;
  match name {
    "status" => status(matches, cfg, out).await,
    "add-candidate" => add_candidate(matches, cfg, out).await,
    "begin-reconfig" => begin_reconfig(matches, cfg, out).await,
    other => Err(Error::Invalid(format!(
      "unknown witness subcommand `{other}`"
    ))),
  }
}

#[derive(Serialize)]
struct CandidateBody {
  node_id: u32,
  addr: String,
}

#[derive(Serialize)]
struct ReconfigBody {
  voters: Vec<u32>,
  candidates: Vec<CandidateBody>,
}

#[derive(Deserialize)]
struct WitnessStatus {
  self_id: u64,
  local_addr: String,
  member_li: Vec<u64>,
  comm_peer_li: Vec<u64>,
  fenced: bool,
  committed_slot: Option<u64>,
}

#[derive(Deserialize)]
struct OkReply {
  ok: bool,
}

fn socket_arg() -> Arg {
  Arg::new("socket")
    .long("socket")
    .value_name("PATH")
    .help("Local 0600 admin Unix domain socket path for pure-consensus nodes")
}

async fn status<W: Write>(matches: &ArgMatches, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let status: WitnessStatus = if let Some(socket_path) = text(matches, "socket") {
    let resp = exchange_uds(Path::new(&socket_path), |_| {
      Ok(AdminUdsRequest::WitnessStatus)
    })?;
    if !resp.ok {
      return Err(Error::Invalid(resp.message));
    }
    sonic_rs::from_slice(resp.message.as_bytes())
      .map_err(|_| Error::Invalid(String::from("invalid witness status JSON response")))?
  } else {
    let client = AdminClient::from_matches(matches)?;
    let resp = client
      .request("GET", "/api/v1/witness/status", None)
      .await?;
    admin_http::parse_json(&resp)?
  };
  let set = ResultSet::from_text(
    &[
      "self_id",
      "local_addr",
      "member_li",
      "comm_peer_li",
      "fenced",
      "committed_slot",
    ],
    vec![vec![
      Some(status.self_id.to_string()),
      Some(status.local_addr),
      Some(join_u64(&status.member_li)),
      Some(join_u64(&status.comm_peer_li)),
      Some(status.fenced.to_string()),
      status.committed_slot.map(|slot| slot.to_string()),
    ]],
  );
  write_set(out, cfg.format, &set)
}

async fn add_candidate<W: Write>(matches: &ArgMatches, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let node_id = admin_http::required_u32(matches, "node-id")?;
  let addr = required_text(matches, "addr")?.to_owned();
  if let Some(socket_path) = text(matches, "socket") {
    let resp = exchange_uds(Path::new(&socket_path), |_| {
      Ok(AdminUdsRequest::WitnessAddCandidate { node_id, addr })
    })?;
    if !resp.ok {
      return Err(Error::Invalid(resp.message));
    }
    return write_ok(out, cfg, "witness add-candidate", resp.ok);
  }
  let body = sonic_rs::to_string(&CandidateBody { node_id, addr })?;
  let client = AdminClient::from_matches(matches)?;
  let resp = client
    .request("POST", "/api/v1/witness/add-candidate", Some(&body))
    .await?;
  let reply: OkReply = admin_http::parse_json(&resp)?;
  write_ok(out, cfg, "witness add-candidate", reply.ok)
}

async fn begin_reconfig<W: Write>(
  matches: &ArgMatches,
  cfg: &GlobalCfg,
  out: &mut W,
) -> Result<()> {
  let voters = parse_voters(&text_li(matches, "voter"))?;
  let candidates = parse_candidates(&text_li(matches, "candidate"))?;
  if let Some(socket_path) = text(matches, "socket") {
    let candidate_pairs = candidates
      .into_iter()
      .map(|entry| (entry.node_id, entry.addr))
      .collect();
    let resp = exchange_uds(Path::new(&socket_path), |_| {
      Ok(AdminUdsRequest::WitnessBeginReconfig {
        voters,
        candidates: candidate_pairs,
      })
    })?;
    if !resp.ok {
      return Err(Error::Invalid(resp.message));
    }
    return write_ok(out, cfg, "witness begin-reconfig", resp.ok);
  }
  let body = sonic_rs::to_string(&ReconfigBody { voters, candidates })?;
  let client = AdminClient::from_matches(matches)?;
  let resp = client
    .request("POST", "/api/v1/witness/begin-reconfig", Some(&body))
    .await?;
  let reply: OkReply = admin_http::parse_json(&resp)?;
  write_ok(out, cfg, "witness begin-reconfig", reply.ok)
}

fn write_ok<W: Write>(out: &mut W, cfg: &GlobalCfg, operation: &str, ok: bool) -> Result<()> {
  let status = if ok { "ok" } else { "error" };
  let set = ResultSet::from_text(
    &["operation", "status"],
    vec![vec![Some(operation.to_owned()), Some(String::from(status))]],
  );
  write_set(out, cfg.format, &set)
}

fn join_u64(value_li: &[u64]) -> String {
  let text_li: Vec<String> = value_li.iter().map(u64::to_string).collect();
  text_li.join(",")
}

fn parse_voters(raw_li: &[String]) -> Result<Vec<u32>> {
  let mut voter_li = Vec::new();
  for raw in raw_li {
    for part in raw.split(',') {
      let part = part.trim();
      if part.is_empty() {
        continue;
      }
      let id = part
        .parse::<u32>()
        .map_err(|_| Error::Invalid(format!("invalid voter id `{part}`")))?;
      voter_li.push(id);
    }
  }
  Ok(voter_li)
}

fn parse_candidates(raw_li: &[String]) -> Result<Vec<CandidateBody>> {
  let mut candidate_li = Vec::new();
  for raw in raw_li {
    for part in raw.split(',') {
      let part = part.trim();
      if part.is_empty() {
        continue;
      }
      let Some((node_text, addr)) = part.split_once(':') else {
        return Err(Error::Invalid(format!(
          "invalid candidate `{part}`: expected NODE_ID:ADDR"
        )));
      };
      let node_id = node_text
        .parse::<u32>()
        .map_err(|_| Error::Invalid(format!("invalid candidate node id `{node_text}`")))?;
      if addr.is_empty() {
        return Err(Error::Invalid(format!(
          "invalid candidate `{part}`: empty address"
        )));
      }
      candidate_li.push(CandidateBody {
        node_id,
        addr: addr.to_owned(),
      });
    }
  }
  Ok(candidate_li)
}
