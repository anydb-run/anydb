#![recursion_limit = "256"]
//! OS subprocess `SIGKILL` (`kill -9`) crash, takeover, and same-node rejoin E2E test (`IF37`).

#[cfg(all(
  unix,
  feature = "role-kv",
  feature = "role-obj",
  feature = "role-consensus"
))]
#[path = "support/socket_dir.rs"]
mod socket_dir;

#[cfg(all(
  unix,
  feature = "role-kv",
  feature = "role-obj",
  feature = "role-consensus"
))]
mod if37_sigkill_process;
