#![cfg(target_os = "linux")]

//! Parser and affinity tests of the shared Linux CPU layer.

use std::slice::from_ref;

use hio_linux_sys::topo::{
  confine_current, parse_cpu_list, pin_verify, probe_cpu_li, set_numa_policy,
};

/// Parses `text` into its ids, or `None` when an item is malformed.
fn id_li(text: &str) -> Option<Vec<u16>> {
  let mut out = Vec::new();
  parse_cpu_list(text, |id| out.push(id)).then_some(out)
}

#[test]
fn parse_cpu_list_range() {
  assert_eq!(id_li("0-3,5,7-8"), Some(vec![0, 1, 2, 3, 5, 7, 8]));
  assert_eq!(id_li("0-3\n"), Some(vec![0, 1, 2, 3]));
  assert_eq!(id_li(""), Some(Vec::new()));
}

#[test]
fn parse_cpu_list_reject_bad_input() {
  for text in ["0-", "3-1", "65536", "0-3-5", "0,x"] {
    assert_eq!(id_li(text), None, "accepted {text}");
  }
}

#[test]
fn an_out_of_range_node_skips_the_kernel() {
  let err = set_numa_policy(u16::MAX).expect_err("an id past the policy mask must fail");
  assert_eq!(
    err.raw_os_error(),
    None,
    "the id is rejected before the syscall"
  );
}

#[test]
#[cfg_attr(miri, ignore = "Miri models no topology syscalls")]
fn confine_current_keeps_the_listed_cpu() {
  // The test harness gives every test its own thread, so this mask dies with
  // the test instead of leaking into another one.
  let cpu_li = probe_cpu_li().expect("topology probe failed");
  let Some(cpu) = cpu_li.first().copied() else {
    return;
  };
  confine_current(from_ref(&cpu)).expect("confine to an allowed CPU");
  assert!(
    pin_verify(cpu.id),
    "the installed mask must keep exactly the listed CPU"
  );
}

#[test]
fn confine_current_rejects_an_empty_list() {
  assert!(
    confine_current(&[]).is_err(),
    "an empty mask must be rejected instead of installed"
  );
}
