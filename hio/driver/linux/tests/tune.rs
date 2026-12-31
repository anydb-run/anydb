#![cfg(target_os = "linux")]
#![cfg(not(miri))]

//! Hardware and environment probes behind the adaptive tuning profile.
//!
//! The probes must agree with the shared topology snapshot, classify an
//! ordinary machine without hybrid information as all-performance, and report
//! the cgroup quota the kernel actually stores for this process.

#![expect(
  clippy::disallowed_methods,
  reason = "the NUMA probe runs on a throwaway thread so it leaves this thread's policy alone"
)]

use std::{fs, path::Path, ptr::null_mut, slice::from_ref, thread};

use hio_linux::tune::{
  bind_local_numa, cgroup_cpu_quota, confine_eff_cpu, eff_cpu_li, probe_eff_cpu_li,
};
use hio_linux_sys::topo::{LinuxTopo, probe_cpu_li};
use hio_trait::{CoreKind, Topology};
use libc::{MPOL_PREFERRED, SYS_get_mempolicy, c_int, c_ulong, syscall};

/// Words of a NUMA node mask.
const NODE_WORD_CNT: usize = 16;

/// `maxnode` large enough for every node an allowed CPU can report.
const NODE_MASK_BIT_CNT: c_ulong = (NODE_WORD_CNT * c_ulong::BITS as usize + 1) as c_ulong;

/// Reports whether `mask` contains `node`.
fn mask_has_node(mask: &[c_ulong], node: u16) -> bool {
  let word_ix = usize::from(node) / c_ulong::BITS as usize;
  mask
    .get(word_ix)
    .is_some_and(|word| word & (1 << (usize::from(node) % c_ulong::BITS as usize)) != 0)
}

#[test]
fn an_empty_efficiency_class_installs_no_mask() {
  assert!(
    !confine_eff_cpu(&[]),
    "an empty class must not install an empty mask"
  );
}

#[test]
fn a_confined_thread_keeps_only_the_listed_core() {
  let topo = LinuxTopo::probe().expect("topology probe failed");
  let Some(cpu) = topo.allowed_cpu_li().first().copied() else {
    return;
  };
  // A kernel or policy refusal is a best-effort miss, and the harness gives
  // every test its own thread, so this mask never leaks into another test.
  if !confine_eff_cpu(from_ref(&cpu)) {
    return;
  }
  let after = LinuxTopo::probe().expect("topology probe failed");
  assert_eq!(
    after.allowed_cpu_li().len(),
    1,
    "the installed mask must keep one core"
  );
  assert_eq!(
    after.allowed_cpu_li()[0].id,
    cpu.id,
    "and it must be the listed one"
  );
}

#[test]
fn the_cgroup_quota_matches_the_self_cgroup_chain() {
  let actual = cgroup_cpu_quota();
  let mut want = false;
  if let Some(rel) = self_cgroup_rel("") {
    want = any_ancestor_quota(Path::new("/sys/fs/cgroup"), &rel, "cpu.max", |text| {
      text
        .split_whitespace()
        .next()
        .is_some_and(|max| max != "max")
    });
  }
  if !want && let Some(rel) = self_cgroup_rel("cpu") {
    for mount in ["cpu,cpuacct", "cpu"] {
      want |= any_ancestor_quota(
        &Path::new("/sys/fs/cgroup").join(mount),
        &rel,
        "cpu.cfs_quota_us",
        |text| text.parse::<i64>().is_ok_and(|quota| quota > 0),
      );
    }
  }
  assert_eq!(actual, want, "the probe must follow the cgroup quota chain");
}

/// Relative cgroup path of this process under `controller`.
fn self_cgroup_rel(controller: &str) -> Option<String> {
  let text = fs::read_to_string("/proc/self/cgroup").ok()?;
  text.lines().find_map(|line| {
    let mut field_li = line.splitn(3, ':');
    let _id = field_li.next()?;
    let ctrl = field_li.next()?;
    let rel = field_li.next()?;
    let matched = if controller.is_empty() {
      ctrl.is_empty()
    } else {
      ctrl.split(',').any(|name| name == controller)
    };
    matched.then(|| rel.trim_start_matches('/').to_owned())
  })
}

/// Checks `rel` and every ancestor for a finite quota value.
fn any_ancestor_quota(root: &Path, rel: &str, file: &str, finite: fn(&str) -> bool) -> bool {
  let mut cur = Some(rel);
  while let Some(path) = cur {
    if fs::read_to_string(root.join(path).join(file))
      .ok()
      .is_some_and(|text| finite(text.trim_end()))
    {
      return true;
    }
    cur = if path.is_empty() {
      None
    } else {
      Some(path.rsplit_once('/').map_or("", |(parent, _)| parent))
    };
  }
  false
}

#[test]
fn the_numa_binding_only_reports_success_when_the_policy_sticks() {
  thread::spawn(|| {
    let topo = LinuxTopo::probe().expect("topology probe failed");
    let Some(first) = topo.allowed_cpu_li().first() else {
      return;
    };
    if !bind_local_numa() {
      return;
    }
    let mut mode: c_int = -1;
    let mut nodemask = [0 as c_ulong; NODE_WORD_CNT];
    // SAFETY: both output buffers are writable and the mask bound never
    // exceeds their size; the address and flag arguments are unused.
    let res = unsafe {
      syscall(
        SYS_get_mempolicy,
        &raw mut mode,
        nodemask.as_mut_ptr(),
        NODE_MASK_BIT_CNT,
        null_mut::<libc::c_void>(),
        0 as c_ulong,
      )
    };
    assert_eq!(res, 0, "the policy read failed after a successful set");
    assert_eq!(mode, MPOL_PREFERRED, "the preferred mode was not installed");
    assert!(
      mask_has_node(&nodemask, first.numa.0),
      "the node of the first allowed CPU is missing from the policy"
    );
  })
  .join()
  .expect("the NUMA probe thread panicked");
}

#[test]
fn the_core_list_matches_the_allowed_snapshot() {
  let topo = LinuxTopo::probe().expect("topology probe failed");
  let allowed_li = topo.allowed_cpu_li();
  let Ok(cpu_li) = probe_cpu_li() else {
    return;
  };
  assert_eq!(
    cpu_li.len(),
    allowed_li.len(),
    "the classification covers exactly the allowed CPUs"
  );
  let id_li: Vec<u16> = cpu_li.iter().map(|cpu| cpu.id).collect();
  let want_li: Vec<u16> = allowed_li.iter().map(|cpu| cpu.id).collect();
  assert_eq!(id_li, want_li, "the classification keeps CPU id order");

  let cap_li: Vec<Option<u32>> = allowed_li
    .iter()
    .map(|cpu| {
      fs::read_to_string(format!(
        "/sys/devices/system/cpu/cpu{}/cpu_capacity",
        cpu.id
      ))
      .ok()
      .and_then(|txt| txt.trim().parse().ok())
    })
    .collect();
  let max_cap = cap_li.iter().flatten().copied().max();
  let uniform = cap_li.iter().all(|cap| *cap == max_cap || cap.is_none());
  let hybrid = Path::new("/sys/devices/cpu_atom/cpus").exists()
    || Path::new("/sys/devices/cpu_core/cpus").exists();
  if uniform && !hybrid {
    assert!(
      cpu_li.iter().all(|cpu| cpu.kind == CoreKind::Perf),
      "a non-hybrid machine must report every core as performance"
    );
  }
}

#[test]
fn a_probe_and_a_snapshot_select_the_same_eff_cores() {
  let topo = LinuxTopo::probe().expect("topology probe failed");
  let snapshot_li: Vec<u16> = eff_cpu_li(topo.allowed_cpu_li())
    .iter()
    .map(|cpu| cpu.id)
    .collect();
  let probed_li: Vec<u16> = probe_eff_cpu_li().iter().map(|cpu| cpu.id).collect();
  assert_eq!(
    snapshot_li, probed_li,
    "a snapshot and a fresh probe must select the same efficiency cores"
  );
}
