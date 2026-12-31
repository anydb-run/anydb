[![crates.io](https://img.shields.io/crates/v/smtp_bounce.svg)](https://crates.io/crates/smtp_bounce) [![docs.rs](https://img.shields.io/docsrs/smtp_bounce)](https://docs.rs/smtp_bounce) [![license](https://img.shields.io/badge/license-MulanPSL--2.0-blue.svg)](https://license.coscl.org.cn/MulanPSL2)

# smtp_bounce

Pure no-IO, zero-dependency `#![no_std]` RFC 3463 enhanced status code parser and SMTP bounce classifier.

- [Features](#features)
- [Usage Demo](#usage-demo)
- [Bounce Classes](#bounce-classes)

## Features

- Zero external dependencies, zero I/O, zero regex, zero heap allocation, `#![no_std]`, and `#![forbid(unsafe_code)]`
- Parses RFC 3463 enhanced mail system status codes (`X.Y.Z` for classes `2`, `4`, `5`) within a bounded prefix while rejecting IPv4 addresses and malformed tokens (`EnhancedCode`, `parse_enhanced_code`)
- Classifies SMTP replies into 12 semantic `BounceClass` categories using status-code-first permanence (`4xx` vs `5xx`), RFC 3463 tuples, and single-pass ASCII word-boundary diagnostic matching (`classify_bounce`)
- Emits pure protocol verdicts (`BounceVerdict`) with recommended `BounceAction`, parsed enhanced code, permanence indicator, and throttle signal, decoupled from application lease or queue policies

## Usage Demo

```rust
use smtp_bounce::{BounceAction, BounceClass, EnhancedCode, classify_bounce, parse_enhanced_code};

fn main() {
  assert_eq!(
    parse_enhanced_code("550 5.7.25 Client host rejected"),
    Some((5, 7, 25))
  );
  let code = EnhancedCode::parse("452-4.5.3 Too many recipients");
  assert_eq!(code.map(|item| item.to_string()).as_deref(), Some("4.5.3"));

  let invalid = classify_bounce(Some(550), None, "5.1.1 The email account does not exist");
  assert_eq!(invalid.class, BounceClass::InvalidRecipient);
  assert_eq!(invalid.action, BounceAction::PermanentBounce);
  assert!(invalid.permanent);
  assert!(!invalid.throttle);

  let split = classify_bounce(Some(452), None, "4.5.3 Too many recipients");
  assert_eq!(split.class, BounceClass::TooManyRecipients);
  assert_eq!(split.action, BounceAction::SplitRecipients);

  let rate = classify_bounce(Some(421), None, "4.7.0 Our system detected unusual rate");
  assert_eq!(rate.class, BounceClass::RateLimited);
  assert_eq!(rate.action, BounceAction::Retryable);
  assert!(rate.throttle);

  let rbl = classify_bounce(Some(554), None, "5.7.1 blocked by DNSBL policy");
  assert_eq!(rbl.class, BounceClass::IpReputation);
  assert_eq!(rbl.action, BounceAction::SwitchSource);
}
```

## Bounce Classes

- `InvalidRecipient`: non-existent mailbox, disabled account, or invalid recipient address (`5.1.1`..=`5.1.10`)
- `MailboxFull`: recipient storage quota exceeded (`4.2.2` / `5.2.2`)
- `QuotaExceeded`: message exceeds size or policy limits (`X.2.3` / `X.3.4`)
- `SpamBlock`: spam content or SPF/DKIM/DMARC authentication policy rejection (`X.7.1` / `X.7.26`)
- `IpReputation`: sender IP reputation or DNSBL/RBL blocklist rejection
- `RdnsRejected`: missing or invalid reverse DNS (PTR) or FCrDNS/HELO mismatch (`X.7.25`)
- `TlsError`: STARTTLS requirement or TLS certificate/handshake failure (`X.7.5`)
- `TooManyRecipients`: per-session recipient count limit exceeded (`4.5.3` / `5.5.3`)
- `RateLimited`: connection/message rate limiting or greylisting (`4.7.0` / `4.7.1` / `4.7.28` / `4.2.1`)
- `DnsFailure`: `NXDOMAIN`, missing MX record, or DNS lookup failure (`X.4.3` / `X.4.4`)
- `TransientOther`: other temporary `4xx` failure
- `PermanentOther`: other permanent `5xx` failure
