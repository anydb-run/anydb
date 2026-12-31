use hio_queue::backoff::{self, BackoffCfg};
use hio_trait::Platform;

use super::*;

#[test]
fn resolve_installs_profile_backoff() {
  let topo = PlatPlatform::probe_topo().expect("topology");
  // Poison the word so the install below is observable.
  backoff::set_cfg(BackoffCfg::new(1, 1));
  let (profile, ..) = RuntimeBuilder::new().resolve(&topo, true).expect("resolve");
  assert_eq!(
    backoff::active_cfg(),
    BackoffCfg::with_profile(profile.spin_limit, profile.yield_limit)
  );
}
