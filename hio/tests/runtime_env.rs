//! Close switches of the hardware profile read from the process environment.
//!
//! This file holds exactly one test on purpose: it mutates process variables, so
//! no other test in the same binary may read them concurrently.

#![cfg(not(miri))]

use std::env;

use hio::{HardwareProfile, RuntimeBuilder, r#trait::PollMode};

/// Restores a process environment variable when a test ends.
struct EnvGuard {
  /// Variable the guard removes on drop.
  name: &'static str,
}

impl EnvGuard {
  /// Sets `name` to `value` for the rest of the test.
  fn set(name: &'static str, value: &str) -> Self {
    // SAFETY: this binary contains one test, so no other test thread reads the
    // environment while the variable is set.
    unsafe { env::set_var(name, value) };
    Self { name }
  }
}

impl Drop for EnvGuard {
  fn drop(&mut self) {
    // SAFETY: this binary contains one test, so no other test thread reads the
    // environment while the variable is removed.
    unsafe { env::remove_var(self.name) };
  }
}

// The runtime combines each switch with the platform's own probe, so a battery
// or cgroup-throttled host reports the same gate even when the variable is unset;
// every assertion below holds on either kind of host.
#[test]
fn close_switches_and_power_gates_are_honoured() {
  let busy = HardwareProfile::default().with_poll_mode(PollMode::BusyPoll { us: 20 });
  {
    let _poll = EnvGuard::set("HIO_NO_AUTO_POLL", "1");
    let _numa = EnvGuard::set("HIO_NO_NUMA_LOCAL", "1");
    let rt = RuntimeBuilder::new()
      .profile(busy)
      .numa_local(true)
      .build()
      .expect("runtime");
    let profile = rt.profile();
    assert_eq!(profile.poll_mode, PollMode::Interrupt);
    assert!(!profile.numa_local);
  }

  // A low-power machine never busy-polls, even when a profile asked for it.
  let sq = HardwareProfile::default().with_poll_mode(PollMode::SqPoll { idle_us: 1_000 });
  {
    let _low = EnvGuard::set("HIO_LOW_POWER", "1");
    let rt = RuntimeBuilder::new().profile(sq).build().expect("runtime");
    assert_eq!(rt.profile().poll_mode, PollMode::Interrupt);
  }

  // A cgroup CPU quota forbids a kernel polling thread.
  {
    let _quota = EnvGuard::set("HIO_CGROUP_CPU_QUOTA", "1");
    let rt = RuntimeBuilder::new().profile(sq).build().expect("runtime");
    assert_eq!(rt.profile().poll_mode, PollMode::Interrupt);
  }
}
