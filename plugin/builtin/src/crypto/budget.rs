//! Node-level compute budget for `pgcrypto` slow hashes and PGP key derivation.
//!
//! The cost parameters of `crypt`, `gen_salt` and the OpenPGP S2K come from
//! caller-supplied data, while every session of one worker core shares a single
//! event loop. Derivation work above the operator-configured node budget is
//! therefore rejected before it can occupy the core, and a tenant session
//! cannot change that budget.

use core::sync::atomic::{AtomicU64, Ordering};

use anydb_plugin_core::{SQLSTATE_INVALID_PARAMETER_VALUE, plugin_err};
use anydb_spi_plugin::{PluginErr, PluginHost};
use anydb_spi_type::{
  MAX_PGCRYPTO_MAX_BF_ROUND, MAX_PGCRYPTO_MAX_S2K_ITER, MAX_PGCRYPTO_MAX_SHA_ROUND,
  MIN_PGCRYPTO_MAX_BF_ROUND, MIN_PGCRYPTO_MAX_S2K_ITER, MIN_PGCRYPTO_MAX_SHA_ROUND,
};

/// Lowest bcrypt cost PostgreSQL accepts.
pub(crate) const MIN_BF_ROUND: i32 = MIN_PGCRYPTO_MAX_BF_ROUND as i32;
/// Lowest SHA-crypt rounds PostgreSQL accepts.
pub(crate) const MIN_SHA_ROUND: i32 = MIN_PGCRYPTO_MAX_SHA_ROUND as i32;

/// Compute budgets resolved from the node configuration of one call.
#[derive(Clone, Copy)]
pub(crate) struct Budget {
  /// Highest bcrypt cost accepted.
  pub(crate) max_bf_round: u32,
  /// Highest rounds accepted by the SHA and DES crypt families.
  pub(crate) max_sha_round: u32,
  /// Highest PGP S2K iteration byte count accepted.
  pub(crate) max_s2k_iter: u32,
}

impl Budget {
  /// Resolves the node-level budgets observable through `host`.
  pub(crate) fn from_host(host: &dyn PluginHost) -> Self {
    let cfg = host.node_plugin_cfg().pgcrypto;
    Self {
      max_bf_round: cfg
        .max_bf_round
        .clamp(MIN_PGCRYPTO_MAX_BF_ROUND, MAX_PGCRYPTO_MAX_BF_ROUND),
      max_sha_round: cfg
        .max_sha_round
        .clamp(MIN_PGCRYPTO_MAX_SHA_ROUND, MAX_PGCRYPTO_MAX_SHA_ROUND),
      max_s2k_iter: cfg
        .max_s2k_iter
        .clamp(MIN_PGCRYPTO_MAX_S2K_ITER, MAX_PGCRYPTO_MAX_S2K_ITER),
    }
  }
}

/// Monotonic counters of derivations that entered execution or were rejected by budget checks.
static CRYPT_DERIVATIONS: AtomicU64 = AtomicU64::new(0);
static S2K_DERIVATIONS: AtomicU64 = AtomicU64::new(0);
static CRYPT_REJECTS: AtomicU64 = AtomicU64::new(0);
static S2K_REJECTS: AtomicU64 = AtomicU64::new(0);

#[inline]
pub(crate) fn record_crypt_derivation() {
  CRYPT_DERIVATIONS.fetch_add(1, Ordering::Relaxed);
}

#[inline]
pub(crate) fn record_s2k_derivation() {
  S2K_DERIVATIONS.fetch_add(1, Ordering::Relaxed);
}

/// Returns cumulative `(crypt_derivations, s2k_derivations)` executed on this process.
#[doc(hidden)]
#[must_use]
pub fn pgcrypto_derivation_counts() -> (u64, u64) {
  (
    CRYPT_DERIVATIONS.load(Ordering::Relaxed),
    S2K_DERIVATIONS.load(Ordering::Relaxed),
  )
}

/// Returns cumulative `(crypt_rejects, s2k_rejects)` rejected by per-core compute budgets.
#[doc(hidden)]
#[must_use]
pub fn pgcrypto_budget_reject_counts() -> (u64, u64) {
  (
    CRYPT_REJECTS.load(Ordering::Relaxed),
    S2K_REJECTS.load(Ordering::Relaxed),
  )
}

/// Reports a cost parameter above the configured per-core compute budget.
pub(crate) fn over_budget(feature: &str, cost: u32, max: u32) -> PluginErr {
  if feature.starts_with("PGP") {
    S2K_REJECTS.fetch_add(1, Ordering::Relaxed);
  } else {
    CRYPT_REJECTS.fetch_add(1, Ordering::Relaxed);
  }
  plugin_err(
    SQLSTATE_INVALID_PARAMETER_VALUE,
    format!("{feature} cost {cost} exceeds the per-core compute budget {max}"),
  )
}
