use smtp_codec::{
  MAX_ROUTE_CYCLE_DEPTH, ROUTE_CATCH_ALL, ROUTE_EXACT, ROUTE_PLUS_PREFIX, collect_csv_mailbox_norm,
  route_matches, should_suppress_auto_reply, should_suppress_auto_reply_raw,
  split_csv_respecting_quotes,
};

#[test]
fn csv_split_respects_quotes_and_escapes() {
  assert_eq!(
    split_csv_respecting_quotes(r#""Doe, John" <a@b.test>, "x\"y" <c@d.test>, , e@f.test"#),
    vec![
      r#""Doe, John" <a@b.test>"#,
      r#" "x\"y" <c@d.test>"#,
      " ",
      " e@f.test",
    ]
  );
}

#[test]
fn collect_csv_mailbox_norm_dedups_and_validates() {
  assert_eq!(
    collect_csv_mailbox_norm([
      " \"Alice, A\" <ALICE@Example.TEST>, bob@example.test,",
      "<alice@example.test>, carol@example.test",
    ]),
    Some(vec![
      "alice@example.test".to_owned(),
      "bob@example.test".to_owned(),
      "carol@example.test".to_owned(),
    ])
  );
  assert_eq!(
    collect_csv_mailbox_norm(["ok@example.test, not-a-mailbox"]),
    None
  );
  assert_eq!(
    collect_csv_mailbox_norm(["ok@example.test\r\n, two@example.test"]),
    None
  );
}

#[test]
fn rfc3834_auto_reply_suppression_handles_pairs_and_raw_messages() {
  assert!(should_suppress_auto_reply("", &[("Subject", "hi")]));
  assert!(should_suppress_auto_reply(
    "a@b.test",
    &[("Auto-Submitted", "auto-replied")]
  ));
  assert!(should_suppress_auto_reply(
    "a@b.test",
    &[("X-Auto-Response-Suppress", "OOF; All")]
  ));
  assert!(should_suppress_auto_reply(
    "a@b.test",
    &[("Precedence", "bulk")]
  ));
  assert!(!should_suppress_auto_reply(
    "a@b.test",
    &[("Auto-Submitted", "no")]
  ));
  assert!(should_suppress_auto_reply_raw(
    "a@b.test",
    b"Auto-Submitted: auto-replied\r\n\r\nhi"
  ));
  assert!(!should_suppress_auto_reply_raw(
    "a@b.test",
    b"Auto-Submitted: no\r\nFrom: <a@b.test>\r\n\r\nhi"
  ));
}

#[test]
fn rfc3834_auto_reply_suppression_covers_boundary_headers() {
  assert!(should_suppress_auto_reply(
    "a@b.test",
    &[("Auto-Submitted", "auto-notified")]
  ));
  assert!(should_suppress_auto_reply(
    "a@b.test",
    &[("Auto-Submitted", "auto-generated; owner-email=a@b.test")]
  ));
  assert!(!should_suppress_auto_reply(
    "a@b.test",
    &[("auto-submitted", "no; comment")]
  ));
  assert!(!should_suppress_auto_reply(
    "a@b.test",
    &[("Auto-Submitted", " NO ; some=param")]
  ));
  assert!(!should_suppress_auto_reply(
    "a@b.test",
    &[("Auto-Submitted", "; comment")]
  ));
  assert!(should_suppress_auto_reply_raw(
    "a@b.test",
    b"Auto-Submitted: auto-notified\r\n\r\nhi"
  ));
  assert!(!should_suppress_auto_reply_raw(
    "a@b.test",
    b"auto-submitted: no; comment\r\nFrom: <a@b.test>\r\n\r\nhi"
  ));
  assert!(should_suppress_auto_reply(
    "a@b.test",
    &[("Precedence", "list")]
  ));
  assert!(should_suppress_auto_reply(
    "a@b.test",
    &[("Precedence", "junk")]
  ));
  assert!(!should_suppress_auto_reply(
    "a@b.test",
    &[("Precedence", "normal")]
  ));
  assert!(should_suppress_auto_reply(
    "a@b.test",
    &[("List-Id", "<dev.example.test>")]
  ));
  assert!(!should_suppress_auto_reply(
    "a@b.test",
    &[("list-id", "   ")]
  ));
  assert!(should_suppress_auto_reply_raw(
    "a@b.test",
    b"List-Id: AnyDB Dev <dev.example.test>\r\n\r\nhi"
  ));
  assert!(should_suppress_auto_reply(
    "a@b.test",
    &[("Return-Path", "<>")]
  ));
  assert!(should_suppress_auto_reply(
    "a@b.test",
    &[("return-path", " < > ")]
  ));
  assert!(!should_suppress_auto_reply(
    "a@b.test",
    &[("Return-Path", "<bounce@example.test>")]
  ));
  assert!(!should_suppress_auto_reply(
    "a@b.test",
    &[("Return-Path", "")]
  ));
  assert!(should_suppress_auto_reply_raw(
    "a@b.test",
    b"Return-Path: <>\r\nFrom: <a@b.test>\r\n\r\nhi"
  ));
  assert!(!should_suppress_auto_reply_raw(
    "a@b.test",
    b"Return-Path: <a@b.test>\r\nFrom: <a@b.test>\r\n\r\nhi"
  ));
}

#[test]
fn route_matches_handles_exact_plus_prefix_and_catch_all() {
  assert_eq!(MAX_ROUTE_CYCLE_DEPTH, 8);
  assert!(route_matches(ROUTE_EXACT, " Alice ", "alice"));
  assert!(!route_matches(ROUTE_EXACT, "alice", "alice+tag"));
  assert!(route_matches(ROUTE_PLUS_PREFIX, "alice", "alice+tag"));
  assert!(route_matches(ROUTE_PLUS_PREFIX, "alice", "alice"));
  assert!(!route_matches(ROUTE_PLUS_PREFIX, "alice", "alice2"));
  assert!(route_matches(ROUTE_CATCH_ALL, "*", "anyone"));
  assert!(route_matches(ROUTE_CATCH_ALL, "@", "anyone"));
  assert!(route_matches(ROUTE_CATCH_ALL, "", "anyone"));
  assert!(!route_matches(ROUTE_CATCH_ALL, "someone", "anyone"));
  assert!(!route_matches(99, "alice", "alice"));
}
