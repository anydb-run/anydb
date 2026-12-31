//! Command line entry of the hio benchmark suite.
//!
//! Run without flags for a human readable table, or pass `--json` to print
//! the machine readable report on stdout for the multi-host collector.

#![expect(
  clippy::disallowed_macros,
  reason = "the benchmark example prints its report to stdout"
)]
use std::{env::args, fs::write};

use hio_bench::{Opt, Report, opt_parse, registry, run};
use serde::Serialize;

fn main() {
  let arg_li: Vec<String> = args().skip(1).collect();
  let opt = opt_parse(&arg_li);
  if opt.list {
    if opt.json {
      list_json(&opt);
    } else {
      list(&opt);
    }
    return;
  }
  let report = run(&opt);
  let json = opt
    .json
    .then(|| sonic_rs::to_string(&report).expect("serialize report"));
  if let Some(json) = &json {
    println!("{json}");
  }
  if !opt.out.is_empty() {
    let json = json.unwrap_or_else(|| sonic_rs::to_string(&report).expect("serialize report"));
    write(&opt.out, json).expect("write report");
  } else if !opt.json {
    table(&report);
  }
}

/// Prints one line per registered case.
fn list(opt: &Opt) {
  let reg = registry();
  for entry in reg.entry_li {
    if opt.keep(entry.scene, entry.imp) {
      println!("{}/{}", entry.scene, entry.imp);
    }
  }
}

/// One row of the `--list --json` case inventory.
#[derive(Serialize)]
struct ListEntry {
  /// Scenario identity shared by every implementation.
  scene: &'static str,
  /// Implementation name of the measured library or runtime.
  imp: &'static str,
  /// Whether this host can measure the row.
  available: bool,
  /// Why the row is unavailable; empty when it is measured.
  skip_reason: String,
}

/// Prints the filtered case inventory as JSON, without measuring anything.
///
/// `run` panics when the filter selects no measurable case, so the audit tools
/// cannot probe availability by running a row: this registry dump reports the
/// names with `available` and `skip_reason` instead.
fn list_json(opt: &Opt) {
  let row_li: Vec<ListEntry> = registry()
    .entry_li
    .into_iter()
    .filter(|entry| opt.keep(entry.scene, entry.imp))
    .map(|entry| ListEntry {
      scene: entry.scene,
      imp: entry.imp,
      available: entry.available,
      skip_reason: entry.meta.skip_reason.into_owned(),
    })
    .collect();
  println!(
    "{}",
    sonic_rs::to_string(&row_li).expect("serialize case list")
  );
}

/// Prints the human readable summary of a finished report.
fn table(report: &Report) {
  println!("parity {}", report.parity);
  println!(
    "host {} {} cpu {}",
    report.meta.os, report.meta.arch, report.meta.cpu
  );
  println!(
    "{:<28} {:<12} {:>12} {:>10} {:>10} {:>10} {:>14} {:>16}",
    "scene", "impl", "ns_med", "p50", "p99", "p999", "ops_s", "work/s"
  );
  for row in &report.row_li {
    // A message row reports messages per second, never a byte rate.
    let thr = match row.work {
      "byte" => format!(
        "{}/s",
        humansize::format_size(row.thr_s as u64, humansize::DECIMAL)
      ),
      "msg" => format!("{:.0}/s", row.thr_s),
      _ => "-".to_owned(),
    };
    println!(
      "{:<28} {:<12} {:>12.1} {:>10.1} {:>10.1} {:>10.1} {:>14.0} {:>16}",
      row.scene, row.imp, row.ns_med, row.ns_p50, row.ns_p99, row.ns_p999, row.ops_s, thr
    );
  }
}
