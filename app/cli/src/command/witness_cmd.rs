//! Witness consensus administration commands backed by HTTP or the local `0600` admin UDS socket.

use std::{io::Write, path::Path};

use clap_args::clap::{Arg, ArgAction, ArgMatches, Command};
use serde::{Deserialize, Serialize};

use super::{
  admin_http::{self, AdminClient},
  admin_uds_proto::AdminUdsRequest,
  bootstrap::exchange_uds,
  subcommand, text, text_li, write_set,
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
            .required_unless_present("request")
            .help("Candidate node identifier"),
        )
        .arg(
          Arg::new("addr")
            .long("addr")
            .value_name("ADDR")
            .action(ArgAction::Append)
            .required_unless_present_any(["addr-li", "request"])
            .help("Reachable UDP address of the candidate; repeatable or comma separated"),
        )
        .arg(
          Arg::new("addr-li")
            .long("addr-li")
            .value_name("ADDR")
            .action(ArgAction::Append)
            .help(
              "Ordered UDP endpoint addresses for the candidate; repeatable or comma separated",
            ),
        )
        .arg(
          Arg::new("request")
            .long("request")
            .value_name("PATH")
            .help("JSON WitnessCandidateBody file containing node_id and addr or addr_li"),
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
            .help(
              "Candidate node and UDP address; repeatable or `;` separated for multiple endpoints",
            ),
        )
        .arg(
          Arg::new("request")
            .long("request")
            .value_name("PATH")
            .help("JSON WitnessReconfigBody file containing voters and candidates"),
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

#[derive(Clone, Serialize, Deserialize)]
struct CandidateBody {
  node_id: u32,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  addr: Option<String>,
  #[serde(default, skip_serializing_if = "Vec::is_empty")]
  addr_li: Vec<String>,
}

#[derive(Serialize, Deserialize)]
struct ReconfigBody {
  voters: Vec<u32>,
  #[serde(default)]
  candidates: Vec<CandidateBody>,
}

struct ParsedCandidate {
  node_id: u32,
  addr_li: Vec<String>,
  single_legacy: bool,
}

#[derive(Deserialize)]
struct WitnessStatus {
  self_id: u64,
  local_addr: String,
  member_li: Vec<u64>,
  comm_peer_li: Vec<u64>,
  fenced: bool,
  committed_slot: Option<u64>,
  #[serde(default)]
  term: u64,
  #[serde(default)]
  member_epoch: u64,
  #[serde(default)]
  local_addr_li: Vec<String>,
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
  let local_addr_li = if status.local_addr_li.is_empty() {
    String::new()
  } else {
    status.local_addr_li.join(",")
  };
  let set = ResultSet::from_text(
    &[
      "self_id",
      "local_addr",
      "local_addr_li",
      "member_li",
      "comm_peer_li",
      "fenced",
      "committed_slot",
      "term",
      "member_epoch",
    ],
    vec![vec![
      Some(status.self_id.to_string()),
      Some(status.local_addr),
      Some(local_addr_li),
      Some(join_u64(&status.member_li)),
      Some(join_u64(&status.comm_peer_li)),
      Some(status.fenced.to_string()),
      status.committed_slot.map(|slot| slot.to_string()),
      Some(status.term.to_string()),
      Some(status.member_epoch.to_string()),
    ]],
  );
  write_set(out, cfg.format, &set)
}

async fn add_candidate<W: Write>(matches: &ArgMatches, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let candidate = parse_add_candidate(matches)?;
  if let Some(socket_path) = text(matches, "socket") {
    let resp = exchange_uds(Path::new(&socket_path), |_| {
      Ok(build_uds_add_candidate(candidate))
    })?;
    if !resp.ok {
      return Err(Error::Invalid(resp.message));
    }
    return write_ok(out, cfg, "witness add-candidate", resp.ok);
  }
  let body = sonic_rs::to_string(&candidate_to_body(candidate))?;
  let client = AdminClient::from_matches(matches)?;
  let resp = client
    .request("POST", "/api/v1/witness/add-candidate", Some(&body))
    .await?;
  let reply: OkReply = admin_http::parse_json(&resp)?;
  write_ok(out, cfg, "witness add-candidate", reply.ok)?;
  if !reply.ok {
    return Err(client.failed_reply(&resp, "witness add-candidate"));
  }
  Ok(())
}

async fn begin_reconfig<W: Write>(
  matches: &ArgMatches,
  cfg: &GlobalCfg,
  out: &mut W,
) -> Result<()> {
  let (voters, candidates, all_single_legacy) = parse_begin_reconfig(matches)?;
  if let Some(socket_path) = text(matches, "socket") {
    let resp = exchange_uds(Path::new(&socket_path), |_| {
      Ok(build_uds_begin_reconfig(
        voters,
        candidates,
        all_single_legacy,
      ))
    })?;
    if !resp.ok {
      return Err(Error::Invalid(resp.message));
    }
    return write_ok(out, cfg, "witness begin-reconfig", resp.ok);
  }
  let candidate_bodies = candidates.into_iter().map(candidate_to_body).collect();
  let body = sonic_rs::to_string(&ReconfigBody {
    voters,
    candidates: candidate_bodies,
  })?;
  let client = AdminClient::from_matches(matches)?;
  let resp = client
    .request("POST", "/api/v1/witness/begin-reconfig", Some(&body))
    .await?;
  let reply: OkReply = admin_http::parse_json(&resp)?;
  write_ok(out, cfg, "witness begin-reconfig", reply.ok)?;
  if !reply.ok {
    return Err(client.failed_reply(&resp, "witness begin-reconfig"));
  }
  Ok(())
}

fn build_uds_add_candidate(candidate: ParsedCandidate) -> AdminUdsRequest {
  if candidate.single_legacy
    && let Some(addr) = candidate.addr_li.first().cloned()
  {
    return AdminUdsRequest::WitnessAddCandidate {
      node_id: candidate.node_id,
      addr,
    };
  }
  AdminUdsRequest::WitnessAddCandidateEndpoints {
    node_id: candidate.node_id,
    addr_li: candidate.addr_li,
  }
}

fn build_uds_begin_reconfig(
  voters: Vec<u32>,
  candidates: Vec<ParsedCandidate>,
  all_single_legacy: bool,
) -> AdminUdsRequest {
  if all_single_legacy {
    let candidate_pairs = candidates
      .into_iter()
      .filter_map(|entry| {
        entry
          .addr_li
          .into_iter()
          .next()
          .map(|addr| (entry.node_id, addr))
      })
      .collect();
    return AdminUdsRequest::WitnessBeginReconfig {
      voters,
      candidates: candidate_pairs,
    };
  }
  let candidate_li = candidates
    .into_iter()
    .map(|entry| (entry.node_id, entry.addr_li))
    .collect();
  AdminUdsRequest::WitnessBeginReconfigEndpoints {
    voter_li: voters,
    candidate_li,
  }
}

fn candidate_to_body(candidate: ParsedCandidate) -> CandidateBody {
  if candidate.single_legacy
    && let Some(addr) = candidate.addr_li.first().cloned()
  {
    return CandidateBody {
      node_id: candidate.node_id,
      addr: Some(addr),
      addr_li: Vec::new(),
    };
  }
  CandidateBody {
    node_id: candidate.node_id,
    addr: None,
    addr_li: candidate.addr_li,
  }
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

fn push_unique_endpoint(out: &mut Vec<String>, raw: &str) -> Result<()> {
  let trimmed = raw.trim();
  if trimmed.is_empty() {
    return Err(Error::Invalid(String::from(
      "candidate addr must not be empty",
    )));
  }
  if !out.iter().any(|existing| existing == trimmed) {
    out.push(trimmed.to_owned());
  }
  Ok(())
}

fn push_comma_endpoints(out: &mut Vec<String>, raw: &str) -> Result<()> {
  if raw.trim().is_empty() {
    return Err(Error::Invalid(String::from(
      "candidate addr must not be empty",
    )));
  }
  for part in raw.split(',') {
    push_unique_endpoint(out, part)?;
  }
  Ok(())
}

fn normalize_candidate_body(body: CandidateBody) -> Result<ParsedCandidate> {
  let single_legacy = body.addr.is_some() && body.addr_li.is_empty();
  let mut addr_li = Vec::with_capacity(usize::from(body.addr.is_some()) + body.addr_li.len());
  if let Some(raw) = body.addr.as_deref() {
    push_unique_endpoint(&mut addr_li, raw)?;
  }
  for raw in &body.addr_li {
    push_unique_endpoint(&mut addr_li, raw)?;
  }
  if addr_li.is_empty() {
    return Err(Error::Invalid(String::from(
      "candidate endpoint list must not be empty",
    )));
  }
  Ok(ParsedCandidate {
    node_id: body.node_id,
    addr_li,
    single_legacy,
  })
}

fn parse_add_candidate(matches: &ArgMatches) -> Result<ParsedCandidate> {
  if let Some(path) = text(matches, "request") {
    if text(matches, "node-id").is_some()
      || !text_li(matches, "addr").is_empty()
      || !text_li(matches, "addr-li").is_empty()
    {
      return Err(Error::Invalid(String::from(
        "use either --request or --node-id/--addr/--addr-li, not both",
      )));
    }
    let raw = admin_http::read_json_file(&path, "witness add-candidate request")?;
    let body: CandidateBody = sonic_rs::from_slice(raw.as_bytes())
      .map_err(|err| Error::Invalid(format!("invalid witness add-candidate JSON: {err}")))?;
    return normalize_candidate_body(body);
  }
  let node_id = admin_http::required_u32(matches, "node-id")?;
  let addr_raw_li = text_li(matches, "addr");
  let addr_li_raw_li = text_li(matches, "addr-li");
  let mut out = Vec::new();
  for raw in &addr_raw_li {
    push_comma_endpoints(&mut out, raw)?;
  }
  for raw in &addr_li_raw_li {
    push_comma_endpoints(&mut out, raw)?;
  }
  if out.is_empty() {
    return Err(Error::Invalid(String::from(
      "candidate endpoint list must not be empty",
    )));
  }
  let single_legacy = addr_li_raw_li.is_empty() && out.len() == 1;
  Ok(ParsedCandidate {
    node_id,
    addr_li: out,
    single_legacy,
  })
}

fn parse_begin_reconfig(matches: &ArgMatches) -> Result<(Vec<u32>, Vec<ParsedCandidate>, bool)> {
  if let Some(path) = text(matches, "request") {
    if !text_li(matches, "voter").is_empty() || !text_li(matches, "candidate").is_empty() {
      return Err(Error::Invalid(String::from(
        "use either --request or --voter/--candidate, not both",
      )));
    }
    let raw = admin_http::read_json_file(&path, "witness begin-reconfig request")?;
    let body: ReconfigBody = sonic_rs::from_slice(raw.as_bytes())
      .map_err(|err| Error::Invalid(format!("invalid witness begin-reconfig JSON: {err}")))?;
    let mut parsed_li = Vec::with_capacity(body.candidates.len());
    for candidate in body.candidates {
      parsed_li.push(normalize_candidate_body(candidate)?);
    }
    let (merged, all_single_legacy) = merge_candidates(parsed_li);
    return Ok((body.voters, merged, all_single_legacy));
  }
  let voters = parse_voters(&text_li(matches, "voter"))?;
  let candidates = parse_candidates(&text_li(matches, "candidate"))?;
  let (merged, all_single_legacy) = merge_candidates(candidates);
  Ok((voters, merged, all_single_legacy))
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

fn parse_candidates(raw_li: &[String]) -> Result<Vec<ParsedCandidate>> {
  let mut candidate_li = Vec::new();
  for raw in raw_li {
    for part in raw.split(',') {
      let part = part.trim();
      if part.is_empty() {
        continue;
      }
      let Some((node_text, addr_spec)) = part.split_once(':') else {
        return Err(Error::Invalid(format!(
          "invalid candidate `{part}`: expected NODE_ID:ADDR"
        )));
      };
      let node_id = node_text
        .trim()
        .parse::<u32>()
        .map_err(|_| Error::Invalid(format!("invalid candidate node id `{node_text}`")))?;
      let addr_parts: Vec<&str> = addr_spec.split(';').collect();
      let has_multi_sep = addr_parts.len() > 1;
      let mut addr_li = Vec::with_capacity(addr_parts.len());
      for addr_part in addr_parts {
        push_unique_endpoint(&mut addr_li, addr_part)?;
      }
      candidate_li.push(ParsedCandidate {
        node_id,
        single_legacy: !has_multi_sep && addr_li.len() == 1,
        addr_li,
      });
    }
  }
  Ok(candidate_li)
}

fn merge_candidates(entries: Vec<ParsedCandidate>) -> (Vec<ParsedCandidate>, bool) {
  let mut merged: Vec<ParsedCandidate> = Vec::with_capacity(entries.len());
  let mut all_single_legacy = true;
  for entry in entries {
    if !entry.single_legacy {
      all_single_legacy = false;
    }
    if let Some(existing) = merged.iter_mut().find(|item| item.node_id == entry.node_id) {
      all_single_legacy = false;
      existing.single_legacy = false;
      for addr in entry.addr_li {
        if !existing.addr_li.contains(&addr) {
          existing.addr_li.push(addr);
        }
      }
    } else {
      merged.push(entry);
    }
  }
  (merged, all_single_legacy)
}
