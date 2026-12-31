//! Command line options and the benchmark run loop.

use super::{
  report::{PartialReport, skip_row},
  *,
};

/// Command line options of the example binary.
pub struct Opt {
  /// Prints the case list instead of measuring.
  pub list: bool,
  /// Emits the report as one JSON document on stdout.
  pub json: bool,
  /// Keeps only scenes containing this substring.
  pub filter: String,
  /// Keeps only implementations whose name contains this substring.
  pub imp: String,
  /// Matches `filter` / `imp` against the whole name instead of a substring.
  ///
  /// Substring matching is what a human types. A scene whose name is a prefix
  /// of a sibling (`chan/rt_spsc_b100` and `chan/rt_spsc_b100_sc`) cannot be
  /// selected alone that way, so a measurement that has to attribute a whole
  /// process to one row asks for the exact form.
  pub exact: bool,
  /// Seconds one timed sample aims for.
  pub sec: f64,
  /// Writes the JSON report to this path when non-empty.
  pub out: String,
}

impl Opt {
  /// `true` when the `scene` / `imp` row passes both filters.
  ///
  /// An empty filter keeps everything. A non-empty one matches a substring by
  /// default and the whole name under [`Self::exact`].
  pub fn keep(&self, scene: &str, imp: &str) -> bool {
    let hit = |name: &str, pat: &str| {
      if self.exact {
        name == pat
      } else {
        name.contains(pat)
      }
    };
    (self.filter.is_empty() || hit(scene, &self.filter))
      && (self.imp.is_empty() || hit(imp, &self.imp))
  }
}

/// Parses the example argument list; unknown flags and missing or invalid
/// values fail loudly.
///
/// # Panics
///
/// Panics on any malformed flag, which is a caller error on a developer tool.
pub fn opt_parse(arg_li: &[String]) -> Opt {
  let mut opt = Opt {
    list: false,
    json: false,
    filter: String::new(),
    imp: String::new(),
    exact: false,
    sec: SAMPLE_SEC,
    out: String::new(),
  };
  let mut it = arg_li.iter();
  while let Some(arg) = it.next() {
    match arg.as_str() {
      "--list" => opt.list = true,
      "--json" => opt.json = true,
      "--exact" => opt.exact = true,
      "--filter" | "--imp" => {
        let val = it.next().unwrap_or_else(|| panic!("{arg} needs a name"));
        if arg == "--filter" {
          opt.filter = val.clone();
        } else {
          opt.imp = val.clone();
        }
      }
      "--out" => {
        opt.out = it
          .next()
          .unwrap_or_else(|| panic!("--out needs a path"))
          .clone();
      }
      "--sec" => {
        let val = it
          .next()
          .unwrap_or_else(|| panic!("--sec needs a positive number"));
        let sec = val
          .parse::<f64>()
          .unwrap_or_else(|_| panic!("--sec is not a number: {val}"));
        // Clamping would silently time a different window than the caller
        // asked for, and every run would then look reproducible at the bound.
        if !(SEC_MIN..=SEC_MAX).contains(&sec) {
          panic!("--sec must be within {SEC_MIN}s and {SEC_MAX}s, got {val}");
        }
        opt.sec = sec;
      }
      other => panic!("unknown bench flag: {other}"),
    }
  }
  opt
}

/// Runs the filtered suite and returns the report.
///
/// Progress lines go to stderr, so stdout stays pure for the JSON collector.
///
/// # Panics
///
/// Panics when no selected case was measurable, so a mistyped `--filter` or
/// `--imp` fails the run instead of publishing an empty report with a success
/// status.
pub fn run(opt: &Opt) -> Report {
  // The shared data files outlive every single case, so the run owns their
  // removal: the guard deletes them on return and on unwinding, which keeps a
  // temp directory from collecting one 64 MiB file per run.
  let _clean = case::fs::DataGuard;
  let reg = registry();
  let parity = reg.parity();
  let meta = Meta {
    os: OS,
    arch: ARCH,
    cpu: available_parallelism().map_or(1, usize::from),
    light_barrier_free: barrier::light_barrier_free(),
  };
  let kept_li: Vec<CaseEntry> = reg
    .entry_li
    .into_iter()
    .filter(|e| opt.keep(e.scene, e.imp))
    .collect();
  let mut row_li = Vec::new();
  let total = kept_li.len();
  let mut measured = 0_usize;
  for (idx, entry) in kept_li.into_iter().enumerate() {
    if !entry.available {
      // The entry still counts for `parity`, so the case list stays comparable
      // across hosts. It is reported as a zero row carrying `skip_reason`, so a
      // chart shows "not applicable" instead of a fake zero measurement.
      eprintln!(
        "skip {}/{} {} {} ({})",
        idx + 1,
        total,
        entry.scene,
        entry.imp,
        entry.meta.skip_reason
      );
      row_li.push(skip_row(entry));
      checkpoint(&opt.out, &parity, &meta, &row_li);
      continue;
    }
    eprintln!("run {}/{} {} {}", idx + 1, total, entry.scene, entry.imp);
    let row = measure(entry, opt.sec);
    // A caught panic reports zero iterations, so it must not count as measured:
    // otherwise a host where every case failed would publish an all-zero report
    // with a success exit code.
    if row.iter > 0 {
      measured += 1;
    }
    row_li.push(row);
    // A single wedged case must not discard the rows finished before it. The
    // checkpoint is rewritten after every case; a killed run leaves a partial
    // report whose rows can be merged with a category rerun.
    checkpoint(&opt.out, &parity, &meta, &row_li);
  }
  eprintln!("measured {measured}/{total} case(s)");
  if measured == 0 {
    panic!(
      "no case ran: {total} case(s) matched `--filter`/`--imp`, none was measured; retry with a wider `--filter <substring>` or list the names with `--list`"
    );
  }
  Report {
    parity,
    meta,
    row_li,
  }
}

/// Writes the rows finished so far to `out`, when a path was given.
///
/// Progress lines already go to stderr; the partial report goes to the same
/// `--out` file the final report overwrites, so a hung or killed run keeps
/// every completed row instead of losing the whole suite.
fn checkpoint(out: &str, parity: &str, meta: &Meta, row_li: &[Row]) {
  if out.is_empty() {
    return;
  }
  let json = sonic_rs::to_string(&PartialReport {
    parity,
    meta,
    row_li,
  })
  .expect("serialize partial report");
  write(out, json).expect("write partial report");
}
