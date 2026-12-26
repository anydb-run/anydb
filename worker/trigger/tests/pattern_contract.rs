//! Boundary agreement tests between the trigger rule router and the shared pattern contract.

use anydb_spi_tenant::{EventScope, match_event_pattern};
use anydb_spi_type::TenantId;
use anydb_spi_worker::FnPath;
use anydb_worker_trigger::{RuleRouter, TriggerErr, TriggerRule};

/// Cross-card boundary inputs that the router must resolve exactly like the contract.
const BOUNDARY_CASES: [(&str, &str, &str); 8] = [
  ("obj/certs/*", "obj/certs/prod", "put"),
  ("*", "pg/ops/cert/cert", "insert"),
  ("obj/certs/*#put", "obj/certs/prod", "PUT"),
  ("", "a", "b"),
  ("", "mail/inbox", "create"),
  ("mail/", "mail/inbox", "create"),
  ("mail#create", "mail/inbox", "create"),
  ("mail/*#create", "mail/inbox", "create"),
];

fn rule(tenant: TenantId, pattern: &str) -> TriggerRule {
  TriggerRule {
    rule_id: 1,
    tenant_id: tenant.get(),
    scope: EventScope::SelfOnly,
    source_pattern: Box::from(pattern),
    target_path: FnPath::parse_single(tenant, "/ops/pattern", None).expect("valid target path"),
    is_alert_rule: false,
    max_attempts: 1,
    base_backoff_ms: 0,
  }
}

#[test]
fn router_agrees_with_shared_matcher_on_boundary_inputs() {
  let tenant = TenantId::new(7).expect("non-zero tenant");
  for (pattern, source_path, event_kind) in BOUNDARY_CASES {
    let expected = match_event_pattern(pattern, source_path, event_kind);
    let mut router = RuleRouter::new();
    let added = router.add_rule(rule(tenant, pattern));
    if pattern.is_empty() || pattern.split('/').any(str::is_empty) {
      assert!(
        matches!(added, Err(TriggerErr::InvalidRule(_))),
        "invalid pattern `{pattern}` must be rejected by rule validation"
      );
      assert!(!expected);
      continue;
    }
    added.expect("pattern accepted by the shared contract must validate");
    let matched = !router
      .match_event(tenant.get(), source_path, event_kind)
      .is_empty();
    assert_eq!(
      matched, expected,
      "pattern `{pattern}` path `{source_path}` kind `{event_kind}`"
    );
  }
}

#[test]
fn rule_without_event_suffix_now_matches_every_kind() {
  let tenant = TenantId::new(8).expect("non-zero tenant");
  let mut router = RuleRouter::new();
  router
    .add_rule(rule(tenant, "obj/certs/*"))
    .expect("suffix-free pattern");
  assert_eq!(
    router
      .match_event(tenant.get(), "obj/certs/prod", "put")
      .len(),
    1
  );
  assert_eq!(
    router
      .match_event(tenant.get(), "obj/certs/prod", "delete")
      .len(),
    1
  );
  assert!(
    router
      .match_event(tenant.get(), "obj/certsx/prod", "put")
      .is_empty()
  );
}

#[test]
fn rule_syntax_rejects_empty_pattern_empty_segment_and_empty_event() {
  let tenant = TenantId::new(9).expect("non-zero tenant");
  for pattern in [
    "",
    "mail/",
    "/mail",
    "mail//inbox",
    "mail#",
    "#put",
    "mail/#put",
  ] {
    let mut router = RuleRouter::new();
    assert!(
      matches!(
        router.add_rule(rule(tenant, pattern)),
        Err(TriggerErr::InvalidRule(_))
      ),
      "pattern `{pattern}` must be rejected"
    );
  }
}
