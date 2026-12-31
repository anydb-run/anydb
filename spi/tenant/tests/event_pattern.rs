//! Contract tests for the shared trigger event pattern matcher.

use anydb_spi_tenant::match_event_pattern;

type PatternCase<'a> = (&'a str, &'a str, &'a str, bool);

/// Cross-card boundary inputs that every consumer must agree on.
const BOUNDARY_CASES: [PatternCase<'_>; 8] = [
  ("obj/certs/*", "obj/certs/prod", "put", true),
  ("*", "pg/ops/cert/cert", "insert", true),
  ("obj/certs/*#put", "obj/certs/prod", "PUT", true),
  ("", "a", "b", false),
  ("", "mail/inbox", "create", false),
  ("mail/", "mail/inbox", "create", false),
  ("mail#create", "mail/inbox", "create", false),
  ("mail/*#create", "mail/inbox", "create", true),
];

#[test]
fn boundary_inputs_follow_the_single_contract() {
  for (pattern, source_path, event_kind, expected) in BOUNDARY_CASES {
    assert_eq!(
      match_event_pattern(pattern, source_path, event_kind),
      expected,
      "pattern `{pattern}` path `{source_path}` kind `{event_kind}`"
    );
  }
}

#[test]
fn exact_and_trailing_star_matching() {
  assert!(match_event_pattern(
    "pg/ops/cert/cert#insert",
    "pg/ops/cert/cert",
    "insert"
  ));
  assert!(!match_event_pattern(
    "pg/ops/cert/cert#insert",
    "pg/ops/cert/cert",
    "update"
  ));
  assert!(!match_event_pattern(
    "pg/ops/cert/cert#insert",
    "pg/ops/cert/cert/extra",
    "insert"
  ));
  assert!(match_event_pattern(
    "pg/ops/cert/cert#*",
    "pg/ops/cert/cert",
    "any"
  ));
  assert!(match_event_pattern("sys/*", "sys/tenant", "create"));
  assert!(match_event_pattern("sys/*#create", "sys/tenant", "create"));
  assert!(!match_event_pattern("sys/*#create", "sys/tenant", "delete"));
  assert!(match_event_pattern("sys/loop", "sys/loop", "tick"));
  assert!(!match_event_pattern("sys/loop", "sys/looping", "tick"));
}

#[test]
fn event_kind_comparison_is_ascii_case_insensitive() {
  assert!(match_event_pattern("pg/db#write", "pg/db", "WRITE"));
  assert!(match_event_pattern("pg/db#WRITE", "pg/db", "write"));
  assert!(!match_event_pattern("pg/db#write", "pg/db", "writer"));
}

#[test]
fn intermediate_star_is_a_literal_character() {
  assert!(!match_event_pattern("obj/*/certs", "obj/x/certs", "put"));
  assert!(match_event_pattern("obj/*/certs", "obj/*/certs", "put"));
  assert!(match_event_pattern("obj/*/certs#put", "obj/*/certs", "put"));
}

#[test]
fn malformed_patterns_are_rejected() {
  for pattern in [
    "",
    "#put",
    "mail#",
    "mail/",
    "/mail",
    "mail//inbox",
    "/",
    "mail/*#",
    "mail/#put",
  ] {
    assert!(
      !match_event_pattern(pattern, "mail/inbox", "create"),
      "pattern `{pattern}` must be rejected"
    );
  }
}
