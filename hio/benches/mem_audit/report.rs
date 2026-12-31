//! CLI argument parsing, budget verdict evaluation, and JSON/text reporting.

use std::env;

use super::{BURST_DEFAULT, CONN_DEFAULT, KEEPALIVE_DEFAULT};

/// One audited budget row.
pub(super) struct Metric {
  /// Stable identifier used by the JSON output.
  pub(super) id: &'static str,
  /// Measured value in `unit`; zero on a row that never measured.
  pub(super) measured: u64,
  /// Budget in `unit`.
  pub(super) limit: u64,
  /// Unit of `measured` and `limit`.
  pub(super) unit: &'static str,
  /// `true` when the slice did not compile the scenario.
  pub(super) skipped: bool,
  /// `true` when the slice compiled the scenario but the host could not measure it.
  pub(super) failed: bool,
  /// `true` when a larger measurement is better.
  pub(super) higher_better: bool,
  /// Human readable detail.
  pub(super) note: String,
}

impl Metric {
  /// Reports a scenario this slice did not compile.
  ///
  /// Only a slice that leaves a scenario uncompiled has a caller, so a fully
  /// compiled slice does not carry this constructor.
  #[cfg(any(
    not(all(feature = "tcp", unix)),
    not(all(feature = "tls", feature = "tcp", unix)),
    not(feature = "mesh")
  ))]
  pub(super) fn skip(id: &'static str, note: &str) -> Self {
    Self {
      id,
      measured: 0,
      limit: 0,
      unit: "byte",
      skipped: true,
      failed: false,
      higher_better: false,
      note: String::from(note),
    }
  }

  /// Reports a scenario this slice compiled but the host could not measure.
  pub(super) fn fail(
    id: &'static str,
    limit: u64,
    unit: &'static str,
    higher_better: bool,
    note: String,
  ) -> Self {
    Self {
      id,
      measured: 0,
      limit,
      unit,
      skipped: false,
      failed: true,
      higher_better,
      note,
    }
  }

  /// Whether the row was measured and stays inside its budget.
  ///
  /// A skipped or failed row is never a pass: only a real reading can satisfy a
  /// budget.
  pub(super) fn pass(&self) -> bool {
    if self.failed || self.skipped {
      return false;
    }
    if self.higher_better {
      self.measured >= self.limit
    } else {
      self.measured <= self.limit
    }
  }
}

/// Whether every selected row was measured inside its budget.
///
/// An empty selection is not a pass: a run that measured nothing must fail.
pub(super) fn audit_pass(metric_li: &[Metric]) -> bool {
  !metric_li.is_empty() && metric_li.iter().all(Metric::pass)
}

/// Scenario identifiers `--scenario` accepts.
///
/// `all` selects the whole run, the same as an empty selection.
const SCENE_ID_LI: [&str; 6] = ["idle", "conn", "tls", "burst", "mesh", "all"];

/// Parsed command line of the harness.
pub(super) struct CliCfg {
  /// Suppress the per-metric human lines.
  pub(super) quiet: bool,
  /// Emit one JSON object instead of the human table.
  pub(super) json: bool,
  /// Selected scenario identifiers, only ever members of [`SCENE_ID_LI`].
  scenario: Vec<&'static str>,
  /// Idle TCP connection target.
  pub(super) conn: usize,
  /// Idle TLS connection count.
  pub(super) keepalive: usize,
  /// Burst allocation count.
  pub(super) burst: usize,
}

impl CliCfg {
  /// Parses the process arguments, accepting `--name value` and `--name=value`.
  pub(super) fn parse() -> Result<Self, String> {
    let mut cfg = Self {
      quiet: false,
      json: false,
      scenario: Vec::new(),
      conn: CONN_DEFAULT,
      keepalive: KEEPALIVE_DEFAULT,
      burst: BURST_DEFAULT,
    };
    let mut iter = env::args().skip(1);
    while let Some(arg) = iter.next() {
      let (name, inline) = match arg.split_once('=') {
        Some((name, value)) => (name, Some(String::from(value))),
        None => (arg.as_str(), None),
      };
      let mut take = |label: &str| -> Result<String, String> {
        inline
          .clone()
          .or_else(|| iter.next())
          .ok_or_else(|| format!("missing value for {label}"))
      };
      match name {
        "--quiet" => cfg.quiet = true,
        "--json" => cfg.json = true,
        // Cargo appends `--bench` when the binary is started through
        // `cargo bench`; it carries no meaning for this harness.
        "--bench" => {}
        "--help" | "-h" => return Err(String::from("help")),
        "--scenario" => {
          let value = take("--scenario")?;
          for part in value.split(',') {
            let part = part.trim();
            if part.is_empty() {
              continue;
            }
            // Reject a typo here: `wants` matches ids exactly, so an unknown id
            // would select nothing and audit zero metrics.
            let Some(&id) = SCENE_ID_LI.iter().find(|id| **id == part) else {
              return Err(format!(
                "unknown --scenario: {part} (expected one of {})",
                SCENE_ID_LI.join(", ")
              ));
            };
            cfg.scenario.push(id);
          }
        }
        "--conn" => cfg.conn = parse_count(&take("--conn")?, "--conn")?,
        "--keepalive" => cfg.keepalive = parse_count(&take("--keepalive")?, "--keepalive")?,
        "--burst" => cfg.burst = parse_count(&take("--burst")?, "--burst")?,
        other => return Err(format!("unexpected argument: {other}")),
      }
    }
    Ok(cfg)
  }

  /// Whether the scenario runs, treating an empty selection as `all`.
  pub(super) fn wants(&self, id: &str) -> bool {
    self.scenario.is_empty() || self.scenario.iter().any(|s| *s == "all" || *s == id)
  }
}

/// Parses one positive count.
fn parse_count(text: &str, label: &str) -> Result<usize, String> {
  text
    .parse::<usize>()
    .ok()
    .filter(|count| *count != 0)
    .ok_or_else(|| format!("{label} must be a positive integer"))
}

/// Prints the usage text.
pub(super) fn usage() {
  println!(
    "usage: mem_audit [--quiet] [--json] [--scenario <idle|conn|tls|burst|mesh|all>]\n\
     \x20                [--conn <n>] [--keepalive <n>] [--burst <n>]"
  );
}

/// Renders one JSON object holding every metric.
pub(super) fn json_report(metric_li: &[Metric]) -> String {
  let mut out = String::from("{\"ok\":");
  out.push_str(if audit_pass(metric_li) {
    "true"
  } else {
    "false"
  });
  out.push_str(",\"metrics\":[");
  for (idx, metric) in metric_li.iter().enumerate() {
    if idx != 0 {
      out.push(',');
    }
    out.push_str(&format!(
      "{{\"id\":\"{}\",\"measured\":{},\"limit\":{},\"unit\":\"{}\",\"skipped\":{},\"failed\":{},\"pass\":{},\"note\":\"{}\"}}",
      metric.id,
      metric.measured,
      metric.limit,
      metric.unit,
      metric.skipped,
      metric.failed,
      metric.pass(),
      metric.note
    ));
  }
  out.push_str("]}");
  out
}
