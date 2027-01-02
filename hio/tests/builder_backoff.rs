//! Verifies that `RuntimeBuilder::build` installs the resolved profile backoff policy.

#![cfg(all(feature = "shm", not(miri)))]

use hio::RuntimeBuilder;
use hio_queue::backoff::{self, BackoffCfg};

#[test]
fn build_installs_profile_backoff() {
  // Poison the word so the install below is observable.
  backoff::set_cfg(BackoffCfg::new(1, 1));
  let rt = RuntimeBuilder::new().build().expect("runtime");
  let profile = rt.profile();
  assert_eq!(
    backoff::active_cfg(),
    BackoffCfg::with_profile(profile.spin_limit, profile.yield_limit)
  );
}
