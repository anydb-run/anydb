//! Command line filter checks of the example binary.

use hio_bench::{Opt, opt_parse, registry};

/// Scene pair whose names differ only by a suffix, the case `--exact` exists for.
const TWIN: &str = "chan/rt_spsc_b100";
/// Sibling scene of [`TWIN`], registered by the forced-SC row.
const TWIN_SC: &str = "chan/rt_spsc_b100_sc";

fn opt(arg_li: &[&str]) -> Opt {
  opt_parse(
    &arg_li
      .iter()
      .map(|arg| (*arg).to_owned())
      .collect::<Vec<_>>(),
  )
}

#[test]
fn keep_matches_every_name_that_contains_the_filter() {
  let o = opt(&["--filter", "rt_spsc_b100", "--imp", "hio-chan"]);
  assert!(!o.exact, "substring matching stays the default");
  assert!(o.keep(TWIN, "hio-chan"));
  assert!(o.keep(TWIN_SC, "hio-chan-sc"));
  assert!(!o.keep("chan/rt_multiplex4", "hio-chan"));
}

#[test]
fn keep_matches_only_the_whole_name_when_exact() {
  let o = opt(&["--filter", TWIN, "--imp", "hio-chan", "--exact"]);
  assert!(o.exact);
  assert!(o.keep(TWIN, "hio-chan"));
  assert!(!o.keep(TWIN_SC, "hio-chan-sc"), "the twin must drop out");
  assert!(!o.keep(TWIN, "hio-chan-sc"), "the imp must match exactly");
}

#[test]
fn keep_without_a_filter_keeps_every_row() {
  let o = opt(&["--exact"]);
  assert!(o.keep(TWIN, "hio-chan"));
  assert!(o.keep(TWIN_SC, "hio-chan-sc"));
}

#[cfg(feature = "bench-hiochan")]
#[test]
fn registry_twin_pair_needs_exact_to_select_one_row() {
  let reg = registry();
  let has = |scene: &str| reg.entry_li.iter().any(|entry| entry.scene == scene);
  assert!(has(TWIN) && has(TWIN_SC), "the twin pair is registered");
  // The process wide counters of a measurement cannot be split across rows,
  // so this pair is exactly why a caller asks for the exact form.
  let count = |o: &Opt| {
    reg
      .entry_li
      .iter()
      .filter(|e| o.keep(e.scene, e.imp))
      .count()
  };
  let sub = opt(&["--filter", TWIN, "--imp", "hio-chan"]);
  let ex = opt(&["--filter", TWIN, "--imp", "hio-chan", "--exact"]);
  assert_eq!(count(&sub), 2, "a substring filter selects both twins");
  assert_eq!(
    count(&ex),
    1,
    "an exact filter selects the requested row only"
  );
}
