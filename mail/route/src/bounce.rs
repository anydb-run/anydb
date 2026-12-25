//! Zero-regex RFC 3463 enhanced status code parser and SMTP bounce classifier.

/// Semantic bounce classification guiding retry, batch splitting, and source cooldown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BounceClass {
  /// Recipient mailbox does not exist or address syntax/routing permanently failed.
  InvalidRecipient,
  /// Recipient mailbox is over storage quota.
  MailboxFull,
  /// Message exceeds receiver size or policy quota limits.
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

/// Recommended delivery & source action derived from [`BounceClass`] and status class.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BounceAction {
  /// Transient failure suitable for scheduled retry with jittered backoff.
  Retryable,
  /// Transient batch-size rejection requiring recipient batch splitting.
  SplitRecipients,
  /// Source IP/host health failure warranting cooldown or retirement + fallback.
  SwitchSource,
  /// Permanent non-recoverable bounce requiring `OUTBOX_FAILED` and DSN emission.
  PermanentBounce,
}

/// Structured classification output produced by [`classify_bounce`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BounceVerdict {
  /// Parsed bounce category.
  pub class: BounceClass,
  /// Recommended queue/source action.
  pub action: BounceAction,
  /// Parsed RFC 3463 `(class, subject, detail)` tuple when present.
  pub enhanced: Option<(u8, u16, u16)>,
  /// Whether the sending IPv6 lease should enter temporary cooldown.
  pub should_cooldown_v6: bool,
  /// Whether the sending IPv6 lease should be retired in favor of peer/IPv4.
  pub should_retire_v6: bool,
  /// Whether provider shaper rate throttling should tighten immediately.
  pub is_throttle: bool,
}

/// Parses an RFC 3463 enhanced status code (`X.Y.Z` where `X` is `2`, `4`, or `5`).
#[must_use]
pub fn parse_enhanced_code(text: &str) -> Option<(u8, u16, u16)> {
  for token in text.split(|ch: char| {
    ch.is_ascii_whitespace() || matches!(ch, '[' | ']' | '(' | ')' | ',' | ';' | '<' | '>')
  }) {
    let trimmed = token.trim_matches(|ch: char| !ch.is_ascii_digit() && ch != '.');
    let mut parts = trimmed.split('.');
    let (Some(a), Some(b), Some(c), None) =
      (parts.next(), parts.next(), parts.next(), parts.next())
    else {
      continue;
    };
    if a.len() != 1 || b.is_empty() || b.len() > 3 || c.is_empty() || c.len() > 3 {
      continue;
    }
    let Ok(class) = a.parse::<u8>() else {
      continue;
    };
    if !matches!(class, 2 | 4 | 5) {
      continue;
    }
    let (Ok(subj), Ok(detail)) = (b.parse::<u16>(), c.parse::<u16>()) else {
      continue;
    };
    return Some((class, subj, detail));
  }
  None
}

fn contains_any(haystack_lower: &str, needle_li: &[&str]) -> bool {
  needle_li
    .iter()
    .any(|needle| haystack_lower.contains(needle))
}

fn is_permanent(smtp_code: Option<u16>, enhanced: Option<(u8, u16, u16)>) -> bool {
  match (smtp_code, enhanced) {
    (Some(code), _) if code >= 500 => true,
    (Some(code), _) if (400..500).contains(&code) => false,
    (None, Some((5, ..))) => true,
    (None, Some((4, ..))) => false,
    _ => false,
  }
}

/// Classifies an SMTP reply using RFC 3463 codes and provider diagnostic keywords.
#[must_use]
pub fn classify_bounce(
  smtp_code: Option<u16>,
  enhanced_code: Option<&str>,
  diagnostic: &str,
) -> BounceVerdict {
  let enhanced = enhanced_code
    .and_then(parse_enhanced_code)
    .or_else(|| parse_enhanced_code(diagnostic));
  let lower = diagnostic.to_ascii_lowercase();
  let perm = is_permanent(smtp_code, enhanced);

  if contains_any(
    &lower,
    &[
      "reverse dns",
      "rdns",
      "ptr record",
      "cannot find your hostname",
      "client host rejected: cannot find",
      "4.7.25",
      "5.7.25",
      "helo command rejected",
    ],
  ) || matches!(enhanced, Some((_, 7, 25)))
  {
    return BounceVerdict {
      class: BounceClass::RdnsRejected,
      action: BounceAction::SwitchSource,
      enhanced,
      should_cooldown_v6: !perm,
      should_retire_v6: true,
      is_throttle: false,
    };
  }

  if matches!(enhanced, Some((_, 5, 3))) || contains_any(&lower, &["too many recipients"]) {
    return BounceVerdict {
      class: BounceClass::TooManyRecipients,
      action: BounceAction::SplitRecipients,
      enhanced,
      should_cooldown_v6: false,
      should_retire_v6: false,
      is_throttle: false,
    };
  }

  if contains_any(
    &lower,
    &[
      "spamhaus",
      "barracuda",
      "dnsbl",
      "rbl",
      "ip reputation",
      "poor reputation",
      "blocked using",
      "client host rejected",
      "ip rejected",
      "blacklist",
      "blocklist",
      "network is blocked",
    ],
  ) {
    return BounceVerdict {
      class: BounceClass::IpReputation,
      action: if perm {
        BounceAction::SwitchSource
      } else {
        BounceAction::Retryable
      },
      enhanced,
      should_cooldown_v6: !perm,
      should_retire_v6: perm,
      is_throttle: !perm,
    };
  }

  if contains_any(
    &lower,
    &[
      "rate limit",
      "too many connections",
      "too many messages",
      "throttl",
      "try again later",
      "greylist",
      "unsolicited rate",
      "4.7.28",
    ],
  ) || matches!(enhanced, Some((4, 7, 0 | 1 | 28)) | Some((4, 2, 1)))
  {
    return BounceVerdict {
      class: BounceClass::RateLimited,
      action: BounceAction::Retryable,
      enhanced,
      should_cooldown_v6: true,
      should_retire_v6: false,
      is_throttle: true,
    };
  }

  if matches!(enhanced, Some((5, 1, 1..=10)))
    || contains_any(
      &lower,
      &[
        "user unknown",
        "no such user",
        "does not exist",
        "unknown user",
        "mailbox unavailable",
        "recipient address rejected",
        "account has been disabled",
        "bad destination mailbox",
      ],
    )
  {
    return BounceVerdict {
      class: BounceClass::InvalidRecipient,
      action: BounceAction::PermanentBounce,
      enhanced,
      should_cooldown_v6: false,
      should_retire_v6: false,
      is_throttle: false,
    };
  }

  if matches!(enhanced, Some((_, 2, 2)))
    || contains_any(&lower, &["mailbox full", "over quota", "quota exceeded"])
  {
    return BounceVerdict {
      class: BounceClass::MailboxFull,
      action: if perm {
        BounceAction::PermanentBounce
      } else {
        BounceAction::Retryable
      },
      enhanced,
      should_cooldown_v6: false,
      should_retire_v6: false,
      is_throttle: false,
    };
  }

  if matches!(enhanced, Some((_, 2, 3)) | Some((_, 3, 4)))
    || contains_any(
      &lower,
      &["message too large", "size limit", "exceeds fixed maximum"],
    )
  {
    return BounceVerdict {
      class: BounceClass::QuotaExceeded,
      action: BounceAction::PermanentBounce,
      enhanced,
      should_cooldown_v6: false,
      should_retire_v6: false,
      is_throttle: false,
    };
  }

  if matches!(enhanced, Some((_, 7, 5)))
    || contains_any(&lower, &["starttls", "tls required", "certificate"])
  {
    return BounceVerdict {
      class: BounceClass::TlsError,
      action: if perm {
        BounceAction::PermanentBounce
      } else {
        BounceAction::Retryable
      },
      enhanced,
      should_cooldown_v6: false,
      should_retire_v6: false,
      is_throttle: false,
    };
  }

  if matches!(enhanced, Some((_, 4, 3 | 4)))
    || contains_any(
      &lower,
      &[
        "nxdomain",
        "no mx",
        "mx record",
        "host not found",
        "name service error",
      ],
    )
  {
    return BounceVerdict {
      class: BounceClass::DnsFailure,
      action: if perm {
        BounceAction::PermanentBounce
      } else {
        BounceAction::Retryable
      },
      enhanced,
      should_cooldown_v6: false,
      should_retire_v6: false,
      is_throttle: false,
    };
  }

  if matches!(enhanced, Some((_, 7, 1 | 26)))
    || contains_any(
      &lower,
      &[
        "spam",
        "dmarc",
        "dkim",
        "spf",
        "unauthenticated",
        "policy rejection",
      ],
    )
  {
    return BounceVerdict {
      class: BounceClass::SpamBlock,
      action: if perm {
        BounceAction::PermanentBounce
      } else {
        BounceAction::Retryable
      },
      enhanced,
      should_cooldown_v6: !perm,
      should_retire_v6: false,
      is_throttle: !perm,
    };
  }

  if perm {
    BounceVerdict {
      class: BounceClass::PermanentOther,
      action: BounceAction::PermanentBounce,
      enhanced,
      should_cooldown_v6: false,
      should_retire_v6: false,
      is_throttle: false,
    }
  } else {
    BounceVerdict {
      class: BounceClass::TransientOther,
      action: BounceAction::Retryable,
      enhanced,
      should_cooldown_v6: false,
      should_retire_v6: false,
      is_throttle: smtp_code == Some(421),
    }
  }
}
