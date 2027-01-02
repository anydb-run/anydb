//! In-process Valkey metering overhead benchmark.
//!
//! The same workload runs in a metered build and in a control build compiled
//! with `--features no-metering`. Every scenario fixes the dataset, session
//! count and pipeline depth. Output is raw JSON with every repetition plus a
//! separate scheduling-noise summary.
//!
//! ```text
//! cargo run --release -p anydb_valkey_engine --features test-support \
//!   --example meter_bench -- --out meter-on.json
//! cargo run --release -p anydb_valkey_engine --features no-metering,test-support \
//!   --example meter_bench -- --out meter-off.json
//! ```

use core::cell::Cell;
use std::{env, error::Error, fs, rc::Rc, time::Instant};

use anydb_base::{DatabaseId, OrgId, RawUsageDelta, TimeoutBudget, UserId};
use anydb_mock_kv::MemKvStore;
use anydb_spi_type::EngineId;
use anydb_usage::{HOUR_MS, KvUsageStore, LocalUsageBatch, channel_pair};
use anydb_valkey_engine::{Access, METERING_ENABLED, Meter, Session};
use anydb_valkey_lua::ScriptStore;
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

#[path = "meter_bench/check.rs"]
mod check;

use check::{Expect, check_replies};

type BenchResult<T> = Result<T, Box<dyn Error>>;

/// Fixed benchmark parameters shared by every scenario and build.
#[derive(Clone, Copy)]
struct Cfg {
  ops: usize,
  warmup: usize,
  pipeline: usize,
  sessions: usize,
  keys: usize,
  repeats: usize,
}

impl Default for Cfg {
  fn default() -> Self {
    Self {
      ops: 2_000,
      warmup: 200,
      pipeline: 8,
      sessions: 8,
      keys: 1_000,
      repeats: 3,
    }
  }
}

#[derive(Clone, Copy)]
enum Workload {
  PointRead,
  OverwriteWrite,
  Batch,
  Script,
  MultiTenantWrite,
}

impl Workload {
  const ALL: [Self; 5] = [
    Self::PointRead,
    Self::OverwriteWrite,
    Self::Batch,
    Self::Script,
    Self::MultiTenantWrite,
  ];

  const fn name(self) -> &'static str {
    match self {
      Self::PointRead => "point_read",
      Self::OverwriteWrite => "overwrite_write",
      Self::Batch => "batch_command",
      Self::Script => "script",
      Self::MultiTenantWrite => "multi_tenant_write",
    }
  }

  const fn multi_tenant(self) -> bool {
    matches!(self, Self::MultiTenantWrite)
  }

  const fn needs_data(self) -> bool {
    matches!(self, Self::PointRead | Self::Batch | Self::Script)
  }
}

#[derive(Clone)]
struct RepRow {
  scenario: &'static str,
  rep: usize,
  request_cnt: u64,
  pipe_cnt: u64,
  elapsed_ns: u64,
  verify_ns: u64,
  p50_ns: u64,
  p99_ns: u64,
  peak_rss_byte: u64,
  kv_read_cnt: u64,
  kv_write_cnt: u64,
  kv_begin_cnt: u64,
  kv_scan_cnt: u64,
  bg_batch_cnt: u64,
  bg_bucket_cnt: u64,
  pending_cnt: u64,
  dropped_cnt: u64,
  deferred_cnt: u64,
}

impl RepRow {
  fn requests_per_s(&self) -> f64 {
    if self.elapsed_ns == 0 {
      0.0
    } else {
      self.request_cnt as f64 * 1_000_000_000.0 / self.elapsed_ns as f64
    }
  }
}

fn session(org: u64, resource: u64, user: u64) -> Session {
  Session {
    org: OrgId::new(org),
    resource: DatabaseId::new(resource),
    user: UserId::new(user),
    generation: resource,
    db: 0,
    access: Access {
      prefix: b"p:".to_vec(),
      read: true,
      write: true,
      script: true,
      replica: false,
    },
    scripts: ScriptStore::new(),
    version: Default::default(),
  }
}

fn percentile(sorted: &[u64], pct: usize) -> u64 {
  if sorted.is_empty() {
    return 0;
  }
  let index = (sorted.len() - 1) * pct / 100;
  sorted[index]
}

fn peak_rss_byte() -> u64 {
  let Ok(text) = fs::read_to_string("/proc/self/status") else {
    return 0;
  };
  for line in text.lines() {
    let Some(rest) = line.strip_prefix("VmHWM:") else {
      continue;
    };
    let kb = rest
      .split_whitespace()
      .next()
      .and_then(|value| value.parse::<u64>().ok())
      .unwrap_or(0);
    return kb.saturating_mul(1024);
  }
  0
}

fn build_request(
  workload: Workload,
  iter: usize,
  cfg: Cfg,
  shadow: &mut [Vec<u8>],
) -> (Vec<u8>, Vec<Expect>) {
  let mut raw = Vec::with_capacity(cfg.pipeline * 48);
  let mut expected = Vec::with_capacity(cfg.pipeline);
  for cmd in 0..cfg.pipeline {
    let slot = iter.saturating_mul(cfg.pipeline).saturating_add(cmd);
    let key = slot % cfg.keys.max(1);
    match workload {
      Workload::PointRead => {
        raw.extend_from_slice(format!("GET p:k{key}\r\n").as_bytes());
        expected.push(Expect::Bulk(format!("v{key}").into_bytes()));
      }
      Workload::OverwriteWrite | Workload::MultiTenantWrite => {
        raw.extend_from_slice(format!("SET p:k{key} v{iter}\r\n").as_bytes());
        expected.push(Expect::Ok);
      }
      Workload::Batch => {
        let base = slot % cfg.keys.max(1);
        if slot.is_multiple_of(2) {
          raw.extend_from_slice(b"MSET");
          for off in 0..4 {
            let k = (base + off) % cfg.keys.max(1);
            raw.extend_from_slice(format!(" p:k{k} v{iter}").as_bytes());
            if let Some(value) = shadow.get_mut(k) {
              *value = format!("v{iter}").into_bytes();
            }
          }
          raw.extend_from_slice(b"\r\n");
          expected.push(Expect::Ok);
        } else {
          raw.extend_from_slice(b"MGET");
          let mut values = Vec::with_capacity(4);
          for off in 0..4 {
            let k = (base + off) % cfg.keys.max(1);
            raw.extend_from_slice(format!(" p:k{k}").as_bytes());
            values.push(
              shadow
                .get(k)
                .cloned()
                .unwrap_or_else(|| format!("v{k}").into_bytes()),
            );
          }
          raw.extend_from_slice(b"\r\n");
          expected.push(Expect::BulkArray(values));
        }
      }
      Workload::Script => {
        raw.extend_from_slice(
          format!("EVAL \"return redis.call('GET', KEYS[1])\" 1 p:k{key}\r\n").as_bytes(),
        );
        expected.push(Expect::Bulk(format!("v{key}").into_bytes()));
      }
    }
  }
  (raw, expected)
}

async fn prefill(
  store: &MemKvStore,
  sessions: &mut [Session],
  cfg: Cfg,
  scenario: &'static str,
  rep: usize,
) -> BenchResult<()> {
  let (tx, _rx) = channel_pair(8);
  let meter = Meter::new(tx.sink());
  let abort = AbortSource::new();
  let mut out = LocalBufMut::new();
  let mut index = 0_usize;
  while index < cfg.keys {
    let batch_start = index;
    let mut raw = Vec::new();
    let mut expected = Vec::new();
    for _ in 0..cfg.pipeline {
      if index >= cfg.keys {
        break;
      }
      raw.extend_from_slice(format!("SET p:k{index} v{index}\r\n").as_bytes());
      expected.push(Expect::Ok);
      index += 1;
    }
    out.clear();
    let used = sessions[0]
      .pipeline(store, &meter, &raw, &mut out, &abort.token())
      .await
      .map_err(|err| {
        format!(
          "scenario={scenario} rep={rep} stage=prefill cmd={batch_start}: pipeline failed: {err}"
        )
      })?;
    if used != raw.len() {
      return Err(format!(
        "scenario={scenario} rep={rep} stage=prefill cmd={batch_start}: pipeline consumed {used} of {} bytes",
        raw.len()
      )
      .into());
    }
    check_replies(
      scenario,
      rep,
      "prefill",
      batch_start,
      &expected,
      out.as_slice(),
    )?;
  }
  Ok(())
}

async fn run_rep(workload: Workload, rep: usize, cfg: Cfg) -> BenchResult<RepRow> {
  let store = MemKvStore::new();
  let mut sessions: Vec<Session> = (0..cfg.sessions.max(1))
    .map(|index| {
      let user = u64::try_from(index + 1).unwrap_or(1);
      if workload.multi_tenant() {
        session(user, 100 + user, user)
      } else {
        session(1, 101, user)
      }
    })
    .collect();
  if workload.needs_data() {
    prefill(&store, &mut sessions, cfg, workload.name(), rep).await?;
  }
  let scenario = workload.name();
  let mut shadow: Vec<Vec<u8>> = (0..cfg.keys.max(1))
    .map(|key| format!("v{key}").into_bytes())
    .collect();
  let (tx, rx) = channel_pair(64);
  let meter = Meter::new(tx.sink());
  let mut collector = rx.into_collector_with_id(1, 2, EngineId::VALKEY);
  let abort = AbortSource::new();
  let mut out = LocalBufMut::new();
  let total = cfg.ops.max(1);
  let flush_every = (total / 3).max(1);
  let warmup = cfg.warmup.min(total);
  for iter in 0..warmup {
    let cmd_base = iter.saturating_mul(cfg.pipeline);
    let (raw, expected) = build_request(workload, iter, cfg, &mut shadow);
    if expected.len() != cfg.pipeline {
      return Err(format!(
        "scenario={scenario} rep={rep} stage=warmup cmd={cmd_base}: built {} replies for pipeline {}",
        expected.len(),
        cfg.pipeline
      )
      .into());
    }
    out.clear();
    let index = iter % sessions.len();
    let used = sessions[index]
      .pipeline(&store, &meter, &raw, &mut out, &abort.token())
      .await
      .map_err(|err| {
        format!("scenario={scenario} rep={rep} stage=warmup cmd={cmd_base}: pipeline failed: {err}")
      })?;
    if used != raw.len() {
      return Err(format!(
        "scenario={scenario} rep={rep} stage=warmup cmd={cmd_base}: pipeline consumed {used} of {} bytes",
        raw.len()
      )
      .into());
    }
    check_replies(scenario, rep, "warmup", cmd_base, &expected, out.as_slice())?;
  }
  let reads0 = store.lookup_cnt();
  let writes0 = store.mutation_cnt() as u64;
  let begin0 = store.begin_cnt();
  let scan0 = store.scan_call_cnt();
  let mut latencies = Vec::with_capacity(total);
  let mut request_cnt = 0_u64;
  let mut verify_ns = 0_u64;
  let mut bg_bucket_cnt = 0_u64;
  let start = Instant::now();
  for iter in 0..total {
    let cmd_base = (warmup + iter).saturating_mul(cfg.pipeline);
    let (raw, expected) = build_request(workload, warmup + iter, cfg, &mut shadow);
    if expected.len() != cfg.pipeline {
      return Err(format!(
        "scenario={scenario} rep={rep} stage=measured cmd={cmd_base}: built {} replies for pipeline {}",
        expected.len(),
        cfg.pipeline
      )
      .into());
    }
    out.clear();
    let index = iter % sessions.len();
    let call = Instant::now();
    let used = sessions[index]
      .pipeline(&store, &meter, &raw, &mut out, &abort.token())
      .await
      .map_err(|err| {
        format!(
          "scenario={scenario} rep={rep} stage=measured cmd={cmd_base}: pipeline failed: {err}"
        )
      })?;
    latencies.push(call.elapsed().as_nanos() as u64);
    if used != raw.len() {
      return Err(format!(
        "scenario={scenario} rep={rep} stage=measured cmd={cmd_base}: pipeline consumed {used} of {} bytes",
        raw.len()
      )
      .into());
    }
    let verify_start = Instant::now();
    let verified = check_replies(
      scenario,
      rep,
      "measured",
      cmd_base,
      &expected,
      out.as_slice(),
    );
    verify_ns = verify_ns.saturating_add(verify_start.elapsed().as_nanos() as u64);
    request_cnt = request_cnt.saturating_add(verified?);
    if (iter + 1) % flush_every == 0 {
      meter.flush();
      bg_bucket_cnt = bg_bucket_cnt.saturating_add(collector.drain() as u64);
    }
  }
  // Keep reply verification overhead out of the measured throughput.
  let elapsed_ns = (start.elapsed().as_nanos() as u64).saturating_sub(verify_ns);
  meter.flush();
  bg_bucket_cnt = bg_bucket_cnt.saturating_add(collector.drain() as u64);
  latencies.sort_unstable();
  let p50_ns = percentile(&latencies, 50);
  let p99_ns = percentile(&latencies, 99);
  Ok(RepRow {
    scenario: workload.name(),
    rep,
    request_cnt,
    pipe_cnt: total as u64,
    elapsed_ns,
    verify_ns,
    p50_ns,
    p99_ns,
    peak_rss_byte: peak_rss_byte(),
    kv_read_cnt: store.lookup_cnt().saturating_sub(reads0),
    kv_write_cnt: (store.mutation_cnt() as u64).saturating_sub(writes0),
    kv_begin_cnt: store.begin_cnt().saturating_sub(begin0),
    kv_scan_cnt: store.scan_call_cnt().saturating_sub(scan0),
    bg_batch_cnt: meter.flush_cnt(),
    bg_bucket_cnt,
    pending_cnt: meter.pending_cnt() as u64,
    dropped_cnt: meter.dropped_cnt(),
    deferred_cnt: meter.deferred_cnt(),
  })
}

struct EdgeOut {
  timer_batch_cnt: u64,
  timer_bucket_cnt: u64,
  queue_pending_cnt: u64,
  queue_dropped_cnt: u64,
  queue_deferred_cnt: u64,
  queue_flush_cnt: u64,
  cross_hour_bucket_cnt: u64,
  cross_hour_row_cnt: u64,
}

async fn run_edges() -> BenchResult<EdgeOut> {
  let store = MemKvStore::new();
  let abort = AbortSource::new();
  let mut out = LocalBufMut::new();
  let raw = b"SET p:x 1\r\nGET p:x\r\n";

  let (tx, rx) = channel_pair(8);
  let meter = Meter::new(tx.sink());
  let mut collector = rx.into_collector_with_id(1, 2, EngineId::VALKEY);
  let mut s = session(1, 101, 1);
  s.pipeline(&store, &meter, raw, &mut out, &abort.token())
    .await?;
  meter.flush();
  let timer_bucket_cnt = collector.drain() as u64;
  let timer_batch_cnt = meter.flush_cnt();

  let (tx, rx) = channel_pair(1);
  let sink = tx.sink();
  let mut queue_collector = rx.into_collector_with_id(1, 2, EngineId::VALKEY);
  let mut sentinel = LocalUsageBatch::default();
  sentinel.insert(
    (OrgId::new(1), DatabaseId::new(101), UserId::new(9), 0),
    RawUsageDelta::default().with_io_byte(1, 0),
  );
  if sink.try_send_batch(sentinel).is_err() {
    return Err("queue sentinel was rejected".into());
  }
  let queue_meter = Meter::with_limits(sink, 8, 2);
  for user in 1..=3 {
    let mut s = session(1, 101, user);
    out.clear();
    s.pipeline(&store, &queue_meter, raw, &mut out, &abort.token())
      .await?;
  }
  queue_meter.flush();
  let queue_pending_cnt = queue_meter.pending_cnt() as u64;
  let queue_dropped_cnt = queue_meter.dropped_cnt();
  let queue_deferred_cnt = queue_meter.deferred_cnt();
  let _ = queue_collector.drain();
  queue_meter.flush();
  let queue_flush_cnt = queue_meter.flush_cnt();

  let (tx, rx) = channel_pair(8);
  let clock = Rc::new(Cell::new(100 * HOUR_MS + 1));
  let hour_meter = Meter::with_clock(tx.sink(), Rc::clone(&clock));
  let mut hour_collector = rx.into_collector_with_id(1, 2, EngineId::VALKEY);
  let mut s = session(1, 101, 1);
  out.clear();
  s.pipeline(&store, &hour_meter, raw, &mut out, &abort.token())
    .await?;
  clock.set(101 * HOUR_MS + 1);
  out.clear();
  s.pipeline(&store, &hour_meter, raw, &mut out, &abort.token())
    .await?;
  hour_meter.flush();
  let cross_hour_bucket_cnt = hour_collector.drain() as u64;
  let usage_kv = MemKvStore::new();
  let usage_store =
    KvUsageStore::new(usage_kv.clone()).with_engine(EngineId::VALKEY, usage_kv.clone());
  let cross_hour_row_cnt = hour_collector
    .flush(&usage_store, TimeoutBudget::empty(), &abort.token())
    .await? as u64;

  Ok(EdgeOut {
    timer_batch_cnt,
    timer_bucket_cnt,
    queue_pending_cnt,
    queue_dropped_cnt,
    queue_deferred_cnt,
    queue_flush_cnt,
    cross_hour_bucket_cnt,
    cross_hour_row_cnt,
  })
}

fn parse_cfg() -> BenchResult<(Cfg, Option<String>)> {
  let mut cfg = Cfg::default();
  let mut out = None;
  let mut args = env::args().skip(1);
  while let Some(arg) = args.next() {
    let (name, value) = if let Some(pos) = arg.find('=') {
      (arg[..pos].to_owned(), arg[pos + 1..].to_owned())
    } else {
      (
        arg,
        args
          .next()
          .ok_or_else(|| "argument requires a value".to_owned())?,
      )
    };
    match name.as_str() {
      "--ops" => cfg.ops = value.parse()?,
      "--warmup" => cfg.warmup = value.parse()?,
      "--pipeline" => cfg.pipeline = value.parse()?,
      "--sessions" => cfg.sessions = value.parse()?,
      "--keys" => cfg.keys = value.parse()?,
      "--repeats" => cfg.repeats = value.parse()?,
      "--out" => out = Some(value),
      other => return Err(format!("unknown argument {other}").into()),
    }
  }
  cfg.ops = cfg.ops.max(1);
  cfg.pipeline = cfg.pipeline.max(1);
  cfg.sessions = cfg.sessions.max(1);
  cfg.keys = cfg.keys.max(1);
  cfg.repeats = cfg.repeats.max(1);
  Ok((cfg, out))
}

fn render_json(cfg: Cfg, rows: &[RepRow], edges: &EdgeOut) -> String {
  use std::fmt::Write;
  let mut out = String::new();
  let _ = writeln!(out, "{{");
  let _ = writeln!(out, "  \"title\": \"valkey metering overhead\",");
  let _ = writeln!(out, "  \"metering_enabled\": {METERING_ENABLED},");
  let _ = writeln!(
    out,
    "  \"build\": \"{}\",",
    if METERING_ENABLED {
      "metered"
    } else {
      "control"
    }
  );
  let _ = writeln!(
    out,
    "  \"params\": {{\"ops\": {}, \"warmup\": {}, \"pipeline\": {}, \"sessions\": {}, \"keys\": {}, \"repeats\": {}}},",
    cfg.ops, cfg.warmup, cfg.pipeline, cfg.sessions, cfg.keys, cfg.repeats
  );
  let _ = writeln!(out, "  \"raw_rep_li\": [");
  for (index, row) in rows.iter().enumerate() {
    let _ = write!(
      out,
      "    {{\"scenario\": \"{}\", \"rep\": {}, \"request_cnt\": {}, \"pipe_cnt\": {}, \"requests_per_s\": {:.2}, \"elapsed_ns\": {}, \"verify_ns\": {}, \"p50_us\": {:.2}, \"p99_us\": {:.2}, \"peak_rss_byte\": {}, \"kv_read_cnt\": {}, \"kv_write_cnt\": {}, \"kv_begin_cnt\": {}, \"kv_scan_cnt\": {}, \"bg_batch_cnt\": {}, \"bg_bucket_cnt\": {}, \"pending_cnt\": {}, \"dropped_cnt\": {}, \"deferred_cnt\": {}}}",
      row.scenario,
      row.rep,
      row.request_cnt,
      row.pipe_cnt,
      row.requests_per_s(),
      row.elapsed_ns,
      row.verify_ns,
      row.p50_ns as f64 / 1_000.0,
      row.p99_ns as f64 / 1_000.0,
      row.peak_rss_byte,
      row.kv_read_cnt,
      row.kv_write_cnt,
      row.kv_begin_cnt,
      row.kv_scan_cnt,
      row.bg_batch_cnt,
      row.bg_bucket_cnt,
      row.pending_cnt,
      row.dropped_cnt,
      row.deferred_cnt
    );
    let _ = writeln!(out, "{}", if index + 1 == rows.len() { "" } else { "," });
  }
  let _ = writeln!(out, "  ],");
  let _ = writeln!(out, "  \"scheduling_noise\": [");
  let scenarios: Vec<&'static str> = Workload::ALL.iter().map(|w| w.name()).collect();
  let scenario_cnt = scenarios.len();
  let mut groups = 0_usize;
  for scenario in scenarios {
    let group: Vec<&RepRow> = rows.iter().filter(|row| row.scenario == scenario).collect();
    if group.is_empty() {
      continue;
    }
    groups += 1;
    let rps_min = group
      .iter()
      .map(|row| row.requests_per_s())
      .fold(f64::INFINITY, f64::min);
    let rps_max = group
      .iter()
      .map(|row| row.requests_per_s())
      .fold(f64::NEG_INFINITY, f64::max);
    let rps_mean = group.iter().map(|row| row.requests_per_s()).sum::<f64>() / group.len() as f64;
    let p99_min = group.iter().map(|row| row.p99_ns).min().unwrap_or(0);
    let p99_max = group.iter().map(|row| row.p99_ns).max().unwrap_or(0);
    let spread_pct = if rps_mean > 0.0 {
      (rps_max - rps_min) / rps_mean * 100.0
    } else {
      0.0
    };
    let _ = write!(
      out,
      "    {{\"scenario\": \"{scenario}\", \"rep_cnt\": {}, \"requests_per_s_min\": {rps_min:.2}, \"requests_per_s_max\": {rps_max:.2}, \"requests_per_s_spread_pct\": {spread_pct:.2}, \"p99_us_min\": {:.2}, \"p99_us_max\": {:.2}}}",
      group.len(),
      p99_min as f64 / 1_000.0,
      p99_max as f64 / 1_000.0
    );
    let _ = writeln!(out, "{}", if groups == scenario_cnt { "" } else { "," });
  }
  let _ = writeln!(out, "  ],");
  let _ = writeln!(out, "  \"edge\": {{");
  let _ = writeln!(
    out,
    "    \"timer_handoff\": {{\"bg_batch_cnt\": {}, \"bg_bucket_cnt\": {}}},",
    edges.timer_batch_cnt, edges.timer_bucket_cnt
  );
  let _ = writeln!(
    out,
    "    \"queue_full\": {{\"pending_cnt\": {}, \"dropped_cnt\": {}, \"deferred_cnt\": {}, \"flush_cnt\": {}}},",
    edges.queue_pending_cnt,
    edges.queue_dropped_cnt,
    edges.queue_deferred_cnt,
    edges.queue_flush_cnt
  );
  let _ = writeln!(
    out,
    "    \"cross_hour\": {{\"bucket_cnt\": {}, \"settled_row_cnt\": {}}}",
    edges.cross_hour_bucket_cnt, edges.cross_hour_row_cnt
  );
  let _ = writeln!(out, "  }}");
  let _ = writeln!(out, "}}");
  out
}

fn main() -> BenchResult<()> {
  let (cfg, out_path) = parse_cfg()?;
  let runtime = MockRuntime::new()?;
  let mut rows = Vec::new();
  let edges = runtime.block_on(run_edges())?;
  runtime.block_on(async {
    for workload in Workload::ALL {
      for rep in 0..cfg.repeats.max(1) {
        rows.push(run_rep(workload, rep, cfg).await?);
      }
    }
    BenchResult::Ok(())
  })?;
  let json = render_json(cfg, &rows, &edges);
  match out_path {
    Some(path) => fs::write(&path, json)?,
    None => print!("{json}"),
  }
  Ok(())
}
