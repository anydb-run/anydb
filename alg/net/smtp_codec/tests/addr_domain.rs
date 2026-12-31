use smtp_codec::{
  MAX_ADDR_BYTE, MAX_DOMAIN_BYTE, MAX_LOCAL_BYTE, is_valid_domain_or_literal, is_valid_mailbox,
  normalize_domain, split_email_domain, split_mailbox_norm,
};

#[test]
fn normalize_domain_and_literals() {
  assert_eq!(
    normalize_domain("Worker.EXAMPLE."),
    Some(String::from("worker.example"))
  );
  // Reject double trailing dots (only a single root dot is allowed per RFC 1035).
  assert_eq!(normalize_domain("sub-1.mail.example.."), None);
  assert_eq!(normalize_domain(""), None);
  assert_eq!(normalize_domain("."), None);
  assert_eq!(normalize_domain(".."), None);
  assert_eq!(normalize_domain("-bad.example"), None);
  assert_eq!(normalize_domain("bad-.example"), None);
  assert_eq!(normalize_domain("a..b.example"), None);
  assert_eq!(normalize_domain("bad_host.example"), None);
  assert_eq!(normalize_domain("bad host.example"), None);
  assert_eq!(normalize_domain("[192.0.2.1]"), None);
  assert_eq!(normalize_domain(&format!("{}.com", "a".repeat(64))), None);
  assert!(normalize_domain(&format!("{}.com", "a".repeat(63))).is_some());

  let max_host = format!(
    "{}.{}.{}.{}",
    "a".repeat(63),
    "b".repeat(63),
    "c".repeat(63),
    "d".repeat(61)
  );
  assert_eq!(max_host.len(), 253);
  assert!(normalize_domain(&max_host).is_some());
  assert_eq!(normalize_domain(&format!("{max_host}e")), None);

  assert!(is_valid_domain_or_literal("example.test"));
  assert!(is_valid_domain_or_literal("[192.0.2.1]"));
  assert!(is_valid_domain_or_literal("[IPv6:2001:db8::1]"));
  assert!(is_valid_domain_or_literal("[ipv6:::1]"));
  assert!(!is_valid_domain_or_literal("[999.0.0.1]"));
  assert!(!is_valid_domain_or_literal("[IPv6:bad]"));
  assert!(!is_valid_domain_or_literal("example.test."));
  assert!(!is_valid_domain_or_literal(""));
  assert!(!is_valid_domain_or_literal(
    &"a".repeat(MAX_DOMAIN_BYTE + 1)
  ));
}

#[test]
fn mailbox_validation_and_normalization() {
  assert_eq!(
    split_mailbox_norm(" <Bot@Worker.EXAMPLE.> "),
    Some((String::from("bot"), String::from("worker.example")))
  );
  assert_eq!(
    split_mailbox_norm("Alice+Tag@Example.COM"),
    Some((String::from("alice+tag"), String::from("example.com")))
  );
  // Quoted local-parts preserve case; IPv4/IPv6 domain literals are canonicalized.
  assert_eq!(
    split_mailbox_norm("<\"Alice>B\"@Example.Test.>"),
    Some((String::from("\"Alice>B\""), String::from("example.test")))
  );
  assert_eq!(
    split_mailbox_norm("<User@[192.0.2.1]>"),
    Some((String::from("user"), String::from("[192.0.2.1]")))
  );
  assert_eq!(
    split_mailbox_norm("User@[ipv6:2001:0db8::1]"),
    Some((String::from("user"), String::from("[IPv6:2001:db8::1]")))
  );

  // Reject empty quoted local-part and malformed/overlong mailboxes.
  assert!(!is_valid_mailbox("\"\"@example.com"));
  assert_eq!(split_mailbox_norm("\"\"@example.com"), None);
  assert_eq!(split_mailbox_norm("bot@example.com.."), None);
  assert_eq!(split_mailbox_norm(""), None);
  assert_eq!(split_mailbox_norm("no-at-sign"), None);
  assert_eq!(split_mailbox_norm("a@b@c.test"), None);
  assert_eq!(split_mailbox_norm("alice\r\n@example.test"), None);
  assert_eq!(split_mailbox_norm("alice\x00@example.test"), None);
  assert_eq!(split_mailbox_norm("alice bob@example.test"), None);
  assert_eq!(split_mailbox_norm(".alice@example.test"), None);
  assert_eq!(split_mailbox_norm("alice.@example.test"), None);
  assert_eq!(split_mailbox_norm("al..ice@example.test"), None);
  assert_eq!(
    split_mailbox_norm(&format!("{}@example.test", "a".repeat(MAX_LOCAL_BYTE + 1))),
    None
  );

  assert!(is_valid_mailbox("alice+1_2@example.test"));
  assert!(is_valid_mailbox("\"a b\"@example.test"));
  assert!(is_valid_mailbox("u@[192.0.2.1]"));
  assert!(is_valid_mailbox("u@[IPv6:2001:db8::1]"));
  assert!(!is_valid_mailbox("a@b@c.test"));
  assert!(!is_valid_mailbox("u@[999.0.0.1]"));
  assert!(!is_valid_mailbox(&format!(
    "{}@{}.{}.{}.{}",
    "a".repeat(64),
    "b".repeat(63),
    "c".repeat(63),
    "d".repeat(63),
    "e".repeat(10)
  )));
  assert_eq!(MAX_ADDR_BYTE, 254);

  assert_eq!(
    split_email_domain("alice@example.test"),
    Some("example.test")
  );
  assert_eq!(split_email_domain("alice@"), None);
  assert_eq!(split_email_domain("alice"), None);
}
