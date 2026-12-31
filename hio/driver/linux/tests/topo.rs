#![cfg(target_os = "linux")]
#![cfg(not(miri))]

//! Linux topology integration test: probing, placement and hard pinning.

#![expect(
  clippy::disallowed_macros,
  reason = "the test binary reports skipped platform cases on stderr"
)]
#![expect(
  clippy::disallowed_methods,
  reason = "the test crosses a real thread boundary to exercise the cross-core wake and process path"
)]
use std::{
  ffi::c_void,
  ptr::{null, null_mut},
  thread,
};

use hio_linux_sys::topo::{LinuxClock, LinuxTopo, mono_now_ns};
use hio_trait::{Clock, CoreKind, Placement, Topology};
use libc::{MPOL_PREFERRED, SYS_get_mempolicy, SYS_set_mempolicy, c_int, c_ulong, syscall};

/// The default memory policy: no preferred node.
const MPOL_DEFAULT: c_int = 0;
/// Bits in one mask word.
const WORD_BIT: usize = c_ulong::BITS as usize;
/// Words of a node mask large enough for any node an allowed CPU reports.
const NODE_MASK_WORD_CNT: usize = 16;
/// `maxnode` of both policy syscalls: the kernel decrements it before rounding
/// up to whole words, so `+ 1` covers node `1023` while still touching only the
/// `NODE_MASK_WORD_CNT * WORD_BIT = 16 * 64` bits of `nodemask` and never past it.
const NODE_MASK_BIT_CNT: c_ulong = (NODE_MASK_WORD_CNT * WORD_BIT + 1) as c_ulong;

/// Sets bit `id` of `mask`, ignoring an id the mask cannot hold.
fn set_mask_bit(mask: &mut [c_ulong], id: u16) {
  let word_ix = usize::from(id) / WORD_BIT;
  if let Some(word) = mask.get_mut(word_ix) {
    *word |= 1 << (usize::from(id) % WORD_BIT);
  }
}

/// Installs an `MPOL_PREFERRED` policy for `node_id` on the calling thread.
fn set_mem_policy_preferred(node_id: u16) -> bool {
  let mut nodemask = [0 as c_ulong; NODE_MASK_WORD_CNT];
  set_mask_bit(&mut nodemask, node_id);
  // SAFETY: the kernel rounds `NODE_MASK_BIT_CNT` down to the
  // `NODE_MASK_WORD_CNT * WORD_BIT` readable bits of `nodemask`, and only
  // reads them.
  let res = unsafe {
    syscall(
      SYS_set_mempolicy,
      MPOL_PREFERRED,
      nodemask.as_ptr(),
      NODE_MASK_BIT_CNT,
    )
  };
  res == 0
}

/// Resets the memory policy of the calling thread to `MPOL_DEFAULT`.
fn reset_mem_policy() {
  // SAFETY: `MPOL_DEFAULT` ignores both the null mask and the zero `maxnode`.
  let res = unsafe {
    syscall(
      SYS_set_mempolicy,
      MPOL_DEFAULT,
      null::<c_ulong>(),
      0 as c_ulong,
    )
  };
  assert_eq!(res, 0, "reset to MPOL_DEFAULT failed");
}

/// Reads the mode and node mask of the calling thread's memory policy.
fn mem_policy() -> (c_int, [c_ulong; NODE_MASK_WORD_CNT]) {
  let mut mode: c_int = -1;
  let mut nodemask = [0 as c_ulong; NODE_MASK_WORD_CNT];
  // SAFETY: `mode` and `nodemask` are writable buffers the kernel fills, and
  // `NODE_MASK_BIT_CNT` never covers more bits than `nodemask` holds.
  let res = unsafe {
    syscall(
      SYS_get_mempolicy,
      &raw mut mode,
      nodemask.as_mut_ptr(),
      NODE_MASK_BIT_CNT,
      null_mut::<c_void>(),
      0 as c_ulong,
    )
  };
  assert_eq!(res, 0, "get_mempolicy failed");
  (mode, nodemask)
}

/// Reports whether the kernel really stores `MPOL_PREFERRED` for `node_id`.
///
/// The probe runs on a throwaway thread so it never mutates the policy of the
/// thread under test.
fn mem_policy_ok(node_id: u16) -> bool {
  thread::spawn(move || {
    if !set_mem_policy_preferred(node_id) {
      return false;
    }
    let (mode, nodemask) = mem_policy();
    mode == MPOL_PREFERRED && mask_has_node(&nodemask, node_id)
  })
  .join()
  .unwrap_or(false)
}

/// Reports whether `mask` contains `node_id`.
fn mask_has_node(mask: &[c_ulong], node_id: u16) -> bool {
  let word_ix = usize::from(node_id) / WORD_BIT;
  mask
    .get(word_ix)
    .is_some_and(|word| word & (1 << (usize::from(node_id) % WORD_BIT)) != 0)
}

/// Asserts that the calling thread carries `MPOL_PREFERRED` for `node_id`.
fn verify_mem_policy(node_id: u16) {
  let (mode, nodemask) = mem_policy();
  assert_eq!(
    mode, MPOL_PREFERRED,
    "numa policy not applied for node {node_id}"
  );
  assert!(
    mask_has_node(&nodemask, node_id),
    "numa node {node_id} missing from policy mask"
  );
}

#[test]
fn probe_reports_allowed_cpu_li() {
  let topo = LinuxTopo::probe().expect("topology probe failed");
  let allowed_li = topo.allowed_cpu_li();
  assert!(!allowed_li.is_empty(), "probe returned no allowed CPU");
  for cpu in allowed_li {
    eprintln!(
      "cpu={} kind={:?} numa={} smt_group={}",
      cpu.id, cpu.kind, cpu.numa.0, cpu.smt_group
    );
  }
}

#[test]
fn select_core_li_placement() {
  let topo = LinuxTopo::probe().expect("topology probe failed");
  let allowed_li = topo.allowed_cpu_li();
  let cnt = allowed_li.len();
  let mut want_li: Vec<u16> = allowed_li.iter().map(|cpu| cpu.id).collect();
  want_li.sort_unstable();

  for place in [Placement::PerfCoreFirst, Placement::Auto] {
    let mut got_li: Vec<u16> = topo
      .select_core_li(cnt, place)
      .iter()
      .map(|cpu| cpu.id)
      .collect();
    got_li.sort_unstable();
    assert_eq!(got_li, want_li);
  }

  let first_li = topo.select_core_li(1, Placement::PerfCoreFirst);
  assert_eq!(first_li.len(), 1);
  if allowed_li.iter().any(|cpu| cpu.kind == CoreKind::Perf) {
    assert_eq!(first_li[0].kind, CoreKind::Perf);
  }

  let rev_li: Vec<u16> = allowed_li.iter().rev().map(|cpu| cpu.id).collect();
  let pin_li: Vec<u16> = topo
    .select_core_li(cnt, Placement::PinList(rev_li.clone()))
    .iter()
    .map(|cpu| cpu.id)
    .collect();
  assert_eq!(pin_li, rev_li);

  if let Some(stray) = want_li.last().and_then(|id| id.checked_add(1)) {
    let kept_li = topo.select_core_li(
      4,
      Placement::PinList(vec![stray, allowed_li[0].id, allowed_li[0].id]),
    );
    assert_eq!(kept_li.len(), 1);
    assert_eq!(kept_li[0].id, allowed_li[0].id);
  }
}

#[test]
fn pin_current_single_cpu() {
  thread::spawn(|| {
    let topo = LinuxTopo::probe().expect("topology probe failed");
    let allowed_li = topo.allowed_cpu_li();
    for cpu in allowed_li.iter().take(2) {
      // Probing on a separate thread leaves this thread's policy untouched.
      // Only reset when the probe proved the policy syscalls work: under
      // seccomp (`EPERM`) or `!CONFIG_NUMA` (`ENOSYS`) the reset would panic,
      // and the policy assertion below is skipped for the same reason.
      let policy_ok = mem_policy_ok(cpu.numa.0);
      if policy_ok {
        reset_mem_policy();
      }
      LinuxTopo::pin_current(cpu).expect("pin failed");
      assert!(
        LinuxTopo::pin_verify(cpu.id),
        "affinity did not collapse to cpu {}",
        cpu.id
      );
      if policy_ok {
        verify_mem_policy(cpu.numa.0);
      }
      if allowed_li.len() > 1 {
        let other = if cpu.id == allowed_li[0].id {
          allowed_li[1].id
        } else {
          allowed_li[0].id
        };
        assert!(
          !LinuxTopo::pin_verify(other),
          "affinity contains cpu {other}"
        );
      }
    }
  })
  .join()
  .expect("pin thread panicked");
}

#[test]
fn monotonic_clock_advances() {
  let clock = LinuxClock;
  let mut prev = mono_now_ns();
  let mut prev_clock = clock.now_ns();
  assert!(prev > 0, "monotonic clock read zero");
  assert!(prev_clock > 0, "clock trait read zero");
  for _ in 0..64 {
    let now = mono_now_ns();
    let now_clock = clock.now_ns();
    assert!(now >= prev, "monotonic clock went backwards");
    assert!(now_clock >= prev_clock, "clock trait went backwards");
    prev = now;
    prev_clock = now_clock;
  }
}
