use core::result;

use thiserror::Error;

/// Errors returned by `v6pool` operations.
#[derive(Error, Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
  /// Supplied IPv6 /64 prefix is invalid.
  #[error("invalid IPv6 /64 prefix")]
  InvalidPrefix,
  /// Supplied interface identifier falls into a reserved range.
  #[error("reserved IPv6 interface identifier: {0:#018x}")]
  InvalidIid(u64),
  /// Supplied `ip6.arpa.` reverse domain name is malformed.
  #[error("invalid ip6.arpa reverse domain")]
  InvalidArpa,
  /// Supplied FCrDNS host label, root domain, or hostname is invalid.
  #[error("invalid FCrDNS label or hostname")]
  InvalidFcrdns,
}

/// Crate-wide result alias.
pub type Result<T> = result::Result<T, Error>;
