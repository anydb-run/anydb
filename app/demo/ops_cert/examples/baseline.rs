//! Measures ops_cert end-to-end cron and trigger dispatch latency and RSS.

use std::{
  fs,
  io::{self, Write as _},
  time::Instant,
};

use anydb_demo_ops_cert::{pipeline::OpsCertDemo, state::TargetKind};
use anydb_mock_obj::MemObjStore;

const ITERATION: usize = 40;

fn percentile(sorted: &[u64], pct: usize) -> u64 {
  if sorted.is_empty() {
    return 0;
  }
  let idx = sorted.len().saturating_sub(1) * pct / 100;
  sorted[idx]
}

fn rss_kib() -> u64 {
  let Ok(raw) = fs::read_to_string("/proc/self/statm") else {
    return 0;
  };
  let pages = raw
    .split_whitespace()
    .nth(1)
    .and_then(|field| field.parse::<u64>().ok())
    .unwrap_or(0);
  pages.saturating_mul(4)
}

fn main() {
  let start_sec = 1_700_000_000_i64;
  let init_start = Instant::now();
  let demo = OpsCertDemo::new(start_sec, MemObjStore::new()).expect("ops_cert demo");
  let startup_us = u64::try_from(init_start.elapsed().as_micros()).unwrap_or(u64::MAX);
  let mut cron_us = Vec::with_capacity(ITERATION);
  let mut dispatch_us = Vec::with_capacity(ITERATION);
  for idx in 0..ITERATION {
    let domain = format!("baseline-{idx}.example.com");
    let dom_id = demo.add_domain(&domain, "cloudflare", "env://CF_DNS_TOKEN");
    demo
      .add_target(
        dom_id,
        TargetKind::ServerTcp,
        "edge.example.com:8443",
        "env://EDGE_KEY",
      )
      .expect("add target");
    let fire_sec = start_sec + i64::try_from(idx + 1).unwrap_or(0) * 60;
    let tick_start = Instant::now();
    let tick = demo.cron_tick(fire_sec).expect("cron tick");
    cron_us.push(u64::try_from(tick_start.elapsed().as_micros()).unwrap_or(u64::MAX));
    assert_eq!(tick.succeeded, 1);
    let disp_start = Instant::now();
    let disp = demo
      .dispatch_triggers(u64::try_from(fire_sec).unwrap_or(0) * 1000)
      .expect("dispatch");
    dispatch_us.push(u64::try_from(disp_start.elapsed().as_micros()).unwrap_or(u64::MAX));
    assert_eq!(disp.delivered, 1);
  }
  cron_us.sort_unstable();
  dispatch_us.sort_unstable();
  let mode = if cfg!(feature = "worker_workerd") {
    "workerd"
  } else {
    "demo"
  };
  let line = format!(
    "{{\"mode\":\"{mode}\",\"iterations\":{ITERATION},\"startup_us\":{startup_us},\"cron_p50_us\":{},\"cron_p99_us\":{},\"dispatch_p50_us\":{},\"dispatch_p99_us\":{},\"rss_kib\":{}}}\n",
    percentile(&cron_us, 50),
    percentile(&cron_us, 99),
    percentile(&dispatch_us, 50),
    percentile(&dispatch_us, 99),
    rss_kib()
  );
  let _ = io::stdout().write_all(line.as_bytes());
}
