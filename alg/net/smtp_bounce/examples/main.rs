use smtp_bounce::{BounceAction, BounceClass, EnhancedCode, classify_bounce, parse_enhanced_code};

fn main() {
  // Parse an RFC 3463 enhanced status code directly or from an SMTP reply.
  assert_eq!(
    parse_enhanced_code("550 5.7.25 Client host rejected"),
    Some((5, 7, 25))
  );
  let code = EnhancedCode::parse("452-4.5.3 Too many recipients");
  assert_eq!(code.map(|item| item.to_string()).as_deref(), Some("4.5.3"));

  // Classify a permanent recipient failure.
  let invalid = classify_bounce(Some(550), None, "5.1.1 The email account does not exist");
  assert_eq!(invalid.class, BounceClass::InvalidRecipient);
  assert_eq!(invalid.action, BounceAction::PermanentBounce);
  assert!(invalid.permanent);
  assert!(!invalid.throttle);

  // Classify a transient recipient-batch rejection requiring recipient splitting.
  let split = classify_bounce(Some(452), None, "4.5.3 Too many recipients");
  assert_eq!(split.class, BounceClass::TooManyRecipients);
  assert_eq!(split.action, BounceAction::SplitRecipients);
  assert!(!split.permanent);

  // Classify a transient rate-limiting reply warranting shaper throttling.
  let rate = classify_bounce(Some(421), None, "4.7.0 Our system detected unusual rate");
  assert_eq!(rate.class, BounceClass::RateLimited);
  assert_eq!(rate.action, BounceAction::Retryable);
  assert!(rate.throttle);

  // Classify an IP reputation blocklist rejection.
  let rbl = classify_bounce(Some(554), None, "5.7.1 blocked by DNSBL policy");
  assert_eq!(rbl.class, BounceClass::IpReputation);
  assert_eq!(rbl.action, BounceAction::SwitchSource);
  assert!(rbl.permanent);

  println!(
    "smtp_bounce demo ok: invalid={} split={} rate={} rbl={}",
    invalid.class.as_str(),
    split.class.as_str(),
    rate.class.as_str(),
    rbl.class.as_str(),
  );
}
