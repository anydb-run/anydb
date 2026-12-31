use core::{error::Error as StdError, hint::black_box};
use std::time::{Duration, Instant};

use cron_tick::CronExpr;

const SAMPLE_COUNT: usize = 15;
const WARMUP_DUR: Duration = Duration::from_millis(20);
const SAMPLE_TARGET_DUR: Duration = Duration::from_millis(12);

fn measure_ns_per_op<F>(mut op: F) -> (f64, f64, f64)
where
  F: FnMut(usize),
{
  let mut batch = 4096usize;
  let warm_start = Instant::now();
  while warm_start.elapsed() < WARMUP_DUR {
    let t0 = Instant::now();
    for i in 0..batch {
      op(i);
    }
    let dt = t0.elapsed();
    if dt < Duration::from_millis(2) && batch < (1 << 20) {
      batch *= 2;
    }
  }

  let probe_t0 = Instant::now();
  for i in 0..batch {
    op(i);
  }
  let probe_ns = probe_t0.elapsed().as_nanos() as f64;
  if probe_ns > 0.0 {
    let target_ns = SAMPLE_TARGET_DUR.as_nanos() as f64;
    let scaled = ((batch as f64) * (target_ns / probe_ns)) as usize;
    batch = scaled.clamp(512, 1 << 20);
  }

  let mut sample_li = Vec::with_capacity(SAMPLE_COUNT);
  for _ in 0..SAMPLE_COUNT {
    let t0 = Instant::now();
    for i in 0..batch {
      op(i);
    }
    let elapsed_ns = t0.elapsed().as_nanos() as f64;
    sample_li.push(elapsed_ns / (batch as f64));
  }
  sample_li.sort_by(f64::total_cmp);
  let median = sample_li[sample_li.len() / 2];
  let p99_idx = ((sample_li.len() * 99) / 100).min(sample_li.len() - 1);
  let p99 = sample_li[p99_idx];
  let mops = if median > 0.0 { 1000.0 / median } else { 0.0 };
  (median, p99, mops)
}

fn report(label: &str, stat: (f64, f64, f64)) {
  let (med, p99, mops) = stat;
  println!("{label:<38} : {med:8.2} ns | p99 {p99:8.2} ns | {mops:7.2} M/s");
}

fn main() -> Result<(), Box<dyn StdError>> {
  println!("cron_tick benchmark (median ns/op | p99 ns/op | M ops/s)");

  let expr_li = [
    ("parse_5field_wildcard", "* * * * *"),
    (
      "parse_6field_complex",
      "0,15,30,45 5-55/10 9-17 1,15,28 1-12/2 1-5",
    ),
    ("parse_macro_daily", "@daily"),
  ];
  for &(label, raw) in &expr_li {
    let stat = measure_ns_per_op(|_| {
      let _ = black_box(CronExpr::parse(black_box(raw)));
    });
    report(label, stat);
  }

  let wild_6 = CronExpr::parse("* * * * * *")?;
  let wild_5 = CronExpr::parse("* * * * *")?;
  let sparse_hms = CronExpr::parse("59 59 23 * * *")?;
  let sparse_mid = CronExpr::parse("30 45 22 * * *")?;
  let dom_dow = CronExpr::parse("0 30 9 15 * 1")?;
  let leap_feb29 = CronExpr::parse("0 0 29 2 *")?;

  // 2026-01-01 00:00:00 UTC.
  let base_ts = 1_767_225_600_i64;
  // 2024-02-29 00:00:00 UTC.
  let leap_ts = 1_709_164_800_i64;

  let stat = measure_ns_per_op(|i| {
    let ts = base_ts + (i as i64 & 0x3FFF);
    let _ = black_box(wild_6.next_fire_sec(black_box(ts), 0));
  });
  report("next_6field_wildcard", stat);

  let stat = measure_ns_per_op(|i| {
    let ts = base_ts + (i as i64 & 0x3FFF);
    let _ = black_box(wild_5.next_fire_sec(black_box(ts), 0));
  });
  report("next_5field_wildcard", stat);

  let stat = measure_ns_per_op(|i| {
    let ts = base_ts + (i as i64 & 0x3F);
    let _ = black_box(sparse_hms.next_fire_sec(black_box(ts), 0));
  });
  report("next_sparse_23_59_59", stat);

  let stat = measure_ns_per_op(|i| {
    let ts = base_ts + (i as i64 & 0x3F);
    let _ = black_box(sparse_mid.next_fire_sec(black_box(ts), 0));
  });
  report("next_sparse_22_45_30", stat);

  let stat = measure_ns_per_op(|i| {
    let ts = base_ts + ((i as i64 & 0xFF) * 86_400);
    let _ = black_box(dom_dow.next_fire_sec(black_box(ts), 28_800));
  });
  report("next_dom_dow_tz_utc8", stat);

  let stat = measure_ns_per_op(|i| {
    let ts = leap_ts + (i as i64 & 0xFF);
    let _ = black_box(leap_feb29.next_fire_sec(black_box(ts), 0));
  });
  report("next_leap_feb29_4yr_jump", stat);

  Ok(())
}
