//! IPv6 source-pool policy mapping layered on [`smtp_bounce`] classifications.

pub use smtp_bounce::{
  BounceAction, BounceClass, BounceVerdict, classify_bounce, parse_enhanced_code,
};

/// Returns `true` when the sending IPv6 lease should enter temporary cooldown.
#[inline]
#[must_use]
pub const fn should_cooldown_v6(verdict: &BounceVerdict) -> bool {
  match verdict.class {
    BounceClass::RateLimited => true,
    BounceClass::RdnsRejected | BounceClass::IpReputation | BounceClass::SpamBlock => {
      !verdict.permanent
    }
    _ => false,
  }
}

/// Returns `true` when the sending IPv6 lease should be retired in favor of peer or IPv4.
#[inline]
#[must_use]
pub const fn should_retire_v6(verdict: &BounceVerdict) -> bool {
  match verdict.class {
    BounceClass::RdnsRejected => true,
    BounceClass::IpReputation => verdict.permanent,
    _ => false,
  }
}
