//! Local hybrid cache administration commands backed by the `0600` admin UDS endpoint.

use std::{io::Write, path::Path};

use clap_args::clap::{Arg, ArgMatches, Command};
use serde::Deserialize;

use super::{
  admin_http,
  admin_uds_proto::{AdminUdsRequest, DEFAULT_ADMIN_SOCKET},
  bootstrap::exchange_uds,
  subcommand, write_set,
};
use crate::{
  cfg::GlobalCfg,
  error::{Error, Result},
  format::ResultSet,
};

/// Builds the `cache` subcommand tree.
#[must_use]
pub fn cache_cmd() -> Command {
  Command::new("cache")
    .about("Inspect and resize the node hybrid cache through the local 0600 admin UDS socket")
    .subcommand_required(true)
    .subcommand(
      Command::new("stats")
        .about("Show aggregated hybrid cache counters from the local node")
        .arg(socket_arg()),
    )
    .subcommand(
      Command::new("resize")
        .about("Dynamically resize the per-core S3Fifo memory limit in bytes")
        .arg(socket_arg())
        .arg(
          Arg::new("mem-max-byte")
            .long("mem-max-byte")
            .value_name("BYTES")
            .required(true)
            .help("Target per-core S3Fifo memory limit in bytes"),
        ),
    )
}

/// Runs one `anydb cache` subcommand.
pub async fn run<W: Write>(sub: &ArgMatches, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let (name, matches) = subcommand(sub)?;
  match name {
    "stats" => stats(matches, cfg, out),
    "resize" => resize(matches, cfg, out),
    other => Err(Error::Invalid(format!(
      "unknown cache subcommand `{other}`"
    ))),
  }
}

fn socket_arg() -> Arg {
  Arg::new("socket")
    .long("socket")
    .value_name("PATH")
    .help("Local 0600 admin Unix domain socket path")
}

fn resolve_socket(matches: &ArgMatches) -> &str {
  matches
    .get_one::<String>("socket")
    .map_or(DEFAULT_ADMIN_SOCKET, String::as_str)
}

#[derive(Deserialize)]
struct CacheStatsReply {
  core_cnt: usize,
  req_cnt: u64,
  req_bytes: u64,
  hit_bytes: u64,
  hits: u64,
  misses: u64,
  mem_hit: u64,
  queue_hit: u64,
  disk_hit: u64,
  coalesced_hit: u64,
  obj_fetch: u64,
  admit_reject_cnt: u64,
  bypass_cnt: u64,
  write_queued: u64,
  write_flushed: u64,
  disk_write_bytes: u64,
  write_dropped: u64,
  write_throttled: u64,
  write_rejected: u64,
  write_failed: u64,
  mem_evicted: u64,
  corrupt_cnt: u64,
  mem_byte: u64,
  disk_live_bytes: u64,
  hit_rate: f64,
  byte_hit_rate: f64,
  write_amplification: f64,
}

fn stats<W: Write>(matches: &ArgMatches, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let socket_path = resolve_socket(matches);
  let resp = exchange_uds(Path::new(socket_path), |_| Ok(AdminUdsRequest::CacheStats))?;
  if !resp.ok {
    return Err(Error::Invalid(resp.message));
  }
  write_stats(&resp.message, cfg, out)
}

fn resize<W: Write>(matches: &ArgMatches, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let socket_path = resolve_socket(matches);
  let mem_max_byte = admin_http::required_u64(matches, "mem-max-byte")?;
  let resp = exchange_uds(Path::new(socket_path), |_| {
    Ok(AdminUdsRequest::CacheResize { mem_max_byte })
  })?;
  if !resp.ok {
    return Err(Error::Invalid(resp.message));
  }
  write_stats(&resp.message, cfg, out)
}

fn metric_row(name: &str, value: String) -> Vec<Option<String>> {
  vec![Some(String::from(name)), Some(value)]
}

fn write_stats<W: Write>(payload: &str, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let reply: CacheStatsReply = sonic_rs::from_slice(payload.as_bytes())
    .map_err(|_| Error::Invalid(String::from("invalid cache stats JSON response")))?;
  let row_li = vec![
    metric_row("core_cnt", reply.core_cnt.to_string()),
    metric_row("req_cnt", reply.req_cnt.to_string()),
    metric_row("req_bytes", reply.req_bytes.to_string()),
    metric_row("hit_bytes", reply.hit_bytes.to_string()),
    metric_row("hits", reply.hits.to_string()),
    metric_row("misses", reply.misses.to_string()),
    metric_row("mem_hit", reply.mem_hit.to_string()),
    metric_row("queue_hit", reply.queue_hit.to_string()),
    metric_row("disk_hit", reply.disk_hit.to_string()),
    metric_row("coalesced_hit", reply.coalesced_hit.to_string()),
    metric_row("obj_fetch", reply.obj_fetch.to_string()),
    metric_row("admit_reject_cnt", reply.admit_reject_cnt.to_string()),
    metric_row("bypass_cnt", reply.bypass_cnt.to_string()),
    metric_row("write_queued", reply.write_queued.to_string()),
    metric_row("write_flushed", reply.write_flushed.to_string()),
    metric_row("disk_write_bytes", reply.disk_write_bytes.to_string()),
    metric_row("write_dropped", reply.write_dropped.to_string()),
    metric_row("write_throttled", reply.write_throttled.to_string()),
    metric_row("write_rejected", reply.write_rejected.to_string()),
    metric_row("write_failed", reply.write_failed.to_string()),
    metric_row("mem_evicted", reply.mem_evicted.to_string()),
    metric_row("corrupt_cnt", reply.corrupt_cnt.to_string()),
    metric_row("mem_byte", reply.mem_byte.to_string()),
    metric_row("disk_live_bytes", reply.disk_live_bytes.to_string()),
    metric_row("hit_rate", reply.hit_rate.to_string()),
    metric_row("byte_hit_rate", reply.byte_hit_rate.to_string()),
    metric_row("write_amplification", reply.write_amplification.to_string()),
  ];
  let set = ResultSet::from_text(&["metric", "value"], row_li);
  write_set(out, cfg.format, &set)
}
