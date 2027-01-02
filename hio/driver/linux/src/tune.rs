//! Linux hardware and environment probes used to derive a tuning profile.
//!
//! The shared [`hio_linux_sys::topo::LinuxTopo`] probe already reports the allowed CPUs with their
//! Perf/Eff classification and NUMA node. This module adds the facts a
//! [`hio_trait::ProfileEnv`] still needs, such as the cgroup CPU quota. It also
//! selects the efficiency cores from a topology snapshot, confines a blocking
//! worker to that class, and exposes the first-allocation NUMA policy, all as
//! best-effort calls so a runtime never treats an unsupported kernel as an
//! error.
//!
//! Every probe is read-only and falls back silently: a missing sysfs file, an
//! unknown value or a rejected syscall leaves the conservative answer (all
//! performance cores, no quota, no NUMA binding).

use std::{fs, path::Path};

pub use hio_linux_sys::topo::pin_current_with_mem;
use hio_linux_sys::topo::{self, confine_current, probe_cpu_li, read_trim};
use hio_trait::{CoreKind, CpuInfo};

/// Root of the cgroup v2 hierarchy.
const CGROUP_ROOT: &str = "/sys/fs/cgroup";

/// Process cgroup membership, one `$ID:$CONTROLLERS:$PATH` row per hierarchy.
const PROC_SELF_CGROUP: &str = "/proc/self/cgroup";

/// Collects the efficiency cores of `cpu_li` with their node and SMT sibling.
///
/// `cpu_li` is an allowed-CPU snapshot such as [`probe_cpu_li`] returns, so a
/// caller that already holds the topology classifies it here without touching
/// sysfs again: the snapshot's `kind` is already the shared topology answer. The
/// result keeps the input order and is empty on a machine whose cores are all
/// performance cores.
pub fn eff_cpu_li(cpu_li: &[CpuInfo]) -> Vec<CpuInfo> {
  cpu_li
    .iter()
    .copied()
    .filter(|cpu| cpu.kind == CoreKind::Eff)
    .collect()
}

/// Collects the allowed efficiency cores of this process.
///
/// A caller that already probed the topology passes its snapshot to
/// [`eff_cpu_li`] instead; both apply the same single rule.
pub fn probe_eff_cpu_li() -> Vec<CpuInfo> {
  let Ok(cpu_li) = probe_cpu_li() else {
    return Vec::new();
  };
  eff_cpu_li(&cpu_li)
}

/// Reports whether this process is capped by a cgroup CPU quota.
///
/// Cgroup v2 stores the answer in `cpu.max` as `$MAX $PERIOD`, where `max`
/// means unlimited; the walk covers every ancestor cgroup because a parent may
/// carry the only finite quota. A cgroup v1 hierarchy is read from the
/// `cpu.cfs_quota_us` file of the `cpu` controller, where a negative value is
/// unlimited. A host without either file reports no quota.
pub fn cgroup_cpu_quota() -> bool {
  // One snapshot decides both hierarchies, so the relative paths cannot drift
  // between the v2 and v1 probes.
  let Ok(text) = fs::read_to_string(PROC_SELF_CGROUP) else {
    return false;
  };
  let rel = cgroup_rel(&text);
  let root = Path::new(CGROUP_ROOT);
  if rel
    .v2
    .is_some_and(|rel| walk_quota(root, rel, "cpu.max", v2_quota_finite))
  {
    return true;
  }
  let Some(rel) = rel.v1 else {
    return false;
  };
  // A v1 hierarchy mounts the controller at one combined or plain directory.
  ["cpu,cpuacct", "cpu"].into_iter().any(|mount| {
    let mount_root = root.join(mount);
    walk_quota(&mount_root, rel, "cpu.cfs_quota_us", v1_quota_finite)
  })
}

/// Whether a cgroup v2 `cpu.max` value limits the process.
fn v2_quota_finite(text: &str) -> bool {
  text
    .split_whitespace()
    .next()
    .is_some_and(|max| max != "max")
}

/// Whether a cgroup v1 `cpu.cfs_quota_us` value limits the process.
fn v1_quota_finite(text: &str) -> bool {
  text.trim().parse::<i64>().is_ok_and(|quota| quota > 0)
}

/// Checks the quota file of `rel` and of every ancestor cgroup.
fn walk_quota(root: &Path, rel: &str, file: &str, finite: impl Fn(&str) -> bool) -> bool {
  let mut cur = Some(rel);
  while let Some(path) = cur {
    if read_trim(root.join(path).join(file))
      .ok()
      .is_some_and(|text| finite(&text))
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

/// Relative cgroup paths of this process in one `/proc/self/cgroup` snapshot.
///
/// Both fields borrow from the snapshot and are the first matching line, which
/// is the same rule a hierarchy applies to mount the cgroup. `v2` is the line
/// with an empty controller list, `v1` the first line whose list names `cpu`.
struct CgroupRel<'a> {
  v2: Option<&'a str>,
  v1: Option<&'a str>,
}

/// Splits a cgroup snapshot into the v2 and v1 paths in a single pass.
fn cgroup_rel(text: &str) -> CgroupRel<'_> {
  let mut rel = CgroupRel { v2: None, v1: None };
  for line in text.lines() {
    // `/proc/self/cgroup` rows are `$ID:$CONTROLLERS:$PATH`; the path may hold
    // colons, so only the first two separators count.
    let mut field_li = line.splitn(3, ':');
    let (Some(_id), Some(ctrl), Some(path)) = (field_li.next(), field_li.next(), field_li.next())
    else {
      continue;
    };
    let path = path.trim_start_matches('/');
    if ctrl.is_empty() {
      rel.v2.get_or_insert(path);
    } else if ctrl.split(',').any(|name| name == "cpu") {
      rel.v1.get_or_insert(path);
    }
    if rel.v2.is_some() && rel.v1.is_some() {
      break;
    }
  }
  rel
}

/// Reports whether the machine currently runs on battery or low-power mode.
///
/// The check follows the platform profile first, then every battery the kernel
/// exposes; a desktop without either file is never low power.
pub fn low_power() -> bool {
  if let Some(profile) = read_trim("/sys/firmware/acpi/platform_profile").ok()
    && matches!(profile.as_str(), "low-power" | "quiet")
  {
    return true;
  }
  let Ok(dir) = fs::read_dir("/sys/class/power_supply") else {
    return false;
  };
  dir.flatten().any(|entry| {
    let path = entry.path();
    read_trim(path.join("type"))
      .ok()
      .is_some_and(|ty| ty == "Battery")
      && read_trim(path.join("status"))
        .ok()
        .is_some_and(|status| status == "Discharging")
  })
}

/// Confines a blocking worker to `eff_li`, the machine's efficiency cores.
///
/// The whole class stays in the affinity mask, so a burst of blocking work
/// spreads over every efficiency core instead of serialising on the first one,
/// and the explicit mask still reaches cores outside the affinity a pinned
/// runtime passed down to the worker. Returns `false` when the list is empty or
/// the kernel rejects the mask, leaving the worker on its inherited affinity.
pub fn confine_eff_cpu(eff_li: &[CpuInfo]) -> bool {
  confine_current(eff_li).is_ok()
}

/// Prefers the NUMA node of the first allowed CPU for later allocations.
///
/// A caller that already holds the topology passes the node to
/// [`bind_local_numa_node`] instead of re-probing sysfs here.
pub fn bind_local_numa() -> bool {
  let Ok(cpu_li) = probe_cpu_li() else {
    return false;
  };
  cpu_li
    .first()
    .is_some_and(|cpu| bind_local_numa_node(cpu.numa.0))
}

/// Prefers `node` for the allocations this thread makes next.
///
/// The policy is an optimisation: a kernel without NUMA, a seccomp filter or a
/// mask that cannot hold the node id reports `false` instead of failing the
/// caller, and the caller keeps its default allocation policy.
pub fn bind_local_numa_node(node: u16) -> bool {
  topo::set_numa_policy(node).is_ok()
}
