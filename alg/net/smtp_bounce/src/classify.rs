//! Zero-regex, zero-allocation SMTP bounce semantic classifier.

use crate::{
  code::{EnhancedCode, is_permanent_status, is_success_status, parse_enhanced_code, prefix_bound},
  pattern::{
    HIT_DNS, HIT_INVALID_RCPT, HIT_IP_REP, HIT_MAILBOX_FULL, HIT_MAILBOX_UNAVAILABLE, HIT_QUOTA,
    HIT_RATE_LIMIT, HIT_RDNS, HIT_SPAM, HIT_TLS, HIT_TOO_MANY_RCPT, scan_keywords,
  },
};

/// Semantic bounce classification guiding retry, batch splitting, and source switching.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BounceClass {
  /// Recipient mailbox does not exist or address syntax/routing permanently failed.
  InvalidRecipient,
  /// Recipient mailbox is over storage quota.
  MailboxFull,
  /// Message exceeds receiver size or sending/policy quota limits.
  QuotaExceeded,
  /// Rejected due to spam content or authentication policy (SPF/DKIM/DMARC).
  SpamBlock,
  /// Rejected due to sender IP address reputation or blocklist listing.
  IpReputation,
  /// Rejected due to missing/invalid PTR (rDNS) or FCrDNS/HELO alignment.
  RdnsRejected,
  /// STARTTLS or TLS certificate verification failed.
  TlsError,
  /// Per-session recipient count exceeded (`4.5.3` / `5.5.3`).
  TooManyRecipients,
  /// Sender exceeded connection/message rate limits or greylisting.
  RateLimited,
  /// DNS lookup (`NXDOMAIN`, missing MX, SERVFAIL) failed.
  DnsFailure,
  /// Other transient `4xx` failure.
  TransientOther,
  /// Other permanent `5xx` failure.
  PermanentOther,
}

impl BounceClass {
  /// All 12 semantic bounce classes in canonical order.
  pub const ALL: [Self; 12] = [
    Self::InvalidRecipient,
    Self::MailboxFull,
    Self::QuotaExceeded,
    Self::SpamBlock,
    Self::IpReputation,
    Self::RdnsRejected,
    Self::TlsError,
    Self::TooManyRecipients,
    Self::RateLimited,
    Self::DnsFailure,
    Self::TransientOther,
    Self::PermanentOther,
  ];

  /// Returns a stable lowercase identifier for metrics and structured logs.
  #[inline]
  #[must_use]
  pub const fn as_str(self) -> &'static str {
    match self {
      Self::InvalidRecipient => "invalid_recipient",
      Self::MailboxFull => "mailbox_full",
      Self::QuotaExceeded => "quota_exceeded",
      Self::SpamBlock => "spam_block",
      Self::IpReputation => "ip_reputation",
      Self::RdnsRejected => "rdns_rejected",
      Self::TlsError => "tls_error",
      Self::TooManyRecipients => "too_many_recipients",
      Self::RateLimited => "rate_limited",
      Self::DnsFailure => "dns_failure",
      Self::TransientOther => "transient_other",
      Self::PermanentOther => "permanent_other",
    }
  }
}

/// Recommended delivery & source action derived from [`BounceClass`] and status class.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BounceAction {
  /// Transient failure suitable for scheduled retry with jittered backoff.
  Retryable,
  /// Batch-size rejection requiring recipient batch splitting.
  SplitRecipients,
  /// Source IP/host health failure warranting cooldown, retirement, or source switching.
  SwitchSource,
  /// Permanent non-recoverable bounce requiring failure marking and DSN emission.
  PermanentBounce,
}

impl BounceAction {
  /// Returns a stable lowercase identifier for metrics and structured logs.
  #[inline]
  #[must_use]
  pub const fn as_str(self) -> &'static str {
    match self {
      Self::Retryable => "retryable",
      Self::SplitRecipients => "split_recipients",
      Self::SwitchSource => "switch_source",
      Self::PermanentBounce => "permanent_bounce",
    }
  }
}

/// Structured classification output produced by [`classify_bounce`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BounceVerdict {
  /// Parsed bounce category.
  pub class: BounceClass,
  /// Recommended queue/source action.
  pub action: BounceAction,
  /// Parsed RFC 3463 `(class, subject, detail)` tuple when present.
  pub enhanced: Option<(u8, u16, u16)>,
  /// Whether the SMTP/enhanced status class is permanent (`5xx` / `5.y.z`) for the chosen action.
  ///
  /// For [`BounceAction::SwitchSource`] (`RdnsRejected`, `IpReputation`), this is orthogonal to
  /// message retryability and indicates whether the source IP rejection itself is permanent (`5xx`)
  /// versus transient (`4xx`). For [`BounceAction::SplitRecipients`] (`TooManyRecipients`), batch
  /// splitting is recoverable, so `permanent` is `false` even on `553`/`5.5.3`.
  pub permanent: bool,
  /// Whether receiver rate throttling / shaper tightening is warranted.
  pub throttle: bool,
}

impl BounceVerdict {
  /// Returns [`EnhancedCode`] when a valid RFC 3463 status tuple was parsed.
  #[inline]
  #[must_use]
  pub const fn enhanced_code(self) -> Option<EnhancedCode> {
    match self.enhanced {
      Some((class, subject, detail)) => EnhancedCode::new(class, subject, detail),
      None => None,
    }
  }
}

#[inline]
const fn verdict(
  class: BounceClass,
  action: BounceAction,
  enhanced: Option<(u8, u16, u16)>,
  permanent: bool,
  throttle: bool,
) -> BounceVerdict {
  BounceVerdict {
    class,
    action,
    enhanced,
    permanent,
    throttle,
  }
}

/// Classifies an SMTP reply using RFC 3463 codes and bounded single-pass diagnostic matching.
#[must_use]
pub fn classify_bounce(
  smtp_code: Option<u16>,
  enhanced_code: Option<&str>,
  diagnostic: &str,
) -> BounceVerdict {
  let enhanced = enhanced_code
    .and_then(parse_enhanced_code)
    .or_else(|| parse_enhanced_code(diagnostic));
  if is_success_status(smtp_code, enhanced) {
    return verdict(
      BounceClass::TransientOther,
      BounceAction::Retryable,
      enhanced,
      false,
      false,
    );
  }

  let diag = prefix_bound(diagnostic).as_bytes();
  let perm = is_permanent_status(smtp_code, enhanced);
  let hits = scan_keywords(diag);

  if (hits & HIT_RDNS) != 0 || matches!(enhanced, Some((_, 7, 25))) {
    return verdict(
      BounceClass::RdnsRejected,
      BounceAction::SwitchSource,
      enhanced,
      perm,
      false,
    );
  }

  if (hits & HIT_TOO_MANY_RCPT) != 0 || matches!(enhanced, Some((_, 5, 3))) {
    return verdict(
      BounceClass::TooManyRecipients,
      BounceAction::SplitRecipients,
      enhanced,
      false,
      false,
    );
  }

  if (hits & HIT_IP_REP) != 0 {
    return verdict(
      BounceClass::IpReputation,
      if perm {
        BounceAction::SwitchSource
      } else {
        BounceAction::Retryable
      },
      enhanced,
      perm,
      !perm,
    );
  }

  if (hits & HIT_RATE_LIMIT) != 0 || matches!(enhanced, Some((4, 7, 0 | 1 | 28)) | Some((4, 2, 1)))
  {
    return verdict(
      BounceClass::RateLimited,
      BounceAction::Retryable,
      enhanced,
      false,
      true,
    );
  }

  if matches!(enhanced, Some((5, 1, 1..=10)))
    || (hits & HIT_INVALID_RCPT) != 0
    || (perm && (hits & HIT_MAILBOX_UNAVAILABLE) != 0)
  {
    return verdict(
      BounceClass::InvalidRecipient,
      if perm {
        BounceAction::PermanentBounce
      } else {
        BounceAction::Retryable
      },
      enhanced,
      perm,
      false,
    );
  }

  if (hits & HIT_MAILBOX_FULL) != 0 || matches!(enhanced, Some((_, 2, 2))) {
    return verdict(
      BounceClass::MailboxFull,
      if perm {
        BounceAction::PermanentBounce
      } else {
        BounceAction::Retryable
      },
      enhanced,
      perm,
      false,
    );
  }

  if (hits & HIT_QUOTA) != 0 || matches!(enhanced, Some((_, 2, 3)) | Some((_, 3, 4))) {
    return verdict(
      BounceClass::QuotaExceeded,
      if perm {
        BounceAction::PermanentBounce
      } else {
        BounceAction::Retryable
      },
      enhanced,
      perm,
      false,
    );
  }

  if (hits & HIT_TLS) != 0 || matches!(enhanced, Some((_, 7, 5))) {
    return verdict(
      BounceClass::TlsError,
      if perm {
        BounceAction::PermanentBounce
      } else {
        BounceAction::Retryable
      },
      enhanced,
      perm,
      false,
    );
  }

  if (hits & HIT_DNS) != 0 || matches!(enhanced, Some((_, 4, 3 | 4))) {
    return verdict(
      BounceClass::DnsFailure,
      if perm {
        BounceAction::PermanentBounce
      } else {
        BounceAction::Retryable
      },
      enhanced,
      perm,
      false,
    );
  }

  if (hits & HIT_SPAM) != 0 || matches!(enhanced, Some((_, 7, 1 | 26))) {
    return verdict(
      BounceClass::SpamBlock,
      if perm {
        BounceAction::PermanentBounce
      } else {
        BounceAction::Retryable
      },
      enhanced,
      perm,
      !perm,
    );
  }

  if perm {
    verdict(
      BounceClass::PermanentOther,
      BounceAction::PermanentBounce,
      enhanced,
      true,
      false,
    )
  } else {
    verdict(
      BounceClass::TransientOther,
      BounceAction::Retryable,
      enhanced,
      false,
      smtp_code == Some(421),
    )
  }
}
