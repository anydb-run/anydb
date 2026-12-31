//! Unit tests for SO1_06 non-root `trigger_rule` namespace isolation in `validate_trigger_rule_row`.

use anydb_rel_sys::{TRIGGER_HARD_MAX_DEPTH, TriggerRuleRecord, validate_trigger_rule_row};
use anydb_spi_type::TenantId;

fn base_rule(tenant_id: u64, source_prefix: &str, target_path: &str) -> TriggerRuleRecord {
  TriggerRuleRecord {
    rule_id: 10,
    tenant_id,
    scope: 0,
    engine_mask: 1,
    source_prefix: source_prefix.to_owned(),
    event_mask: 0,
    target_path: target_path.to_owned(),
    max_depth: TRIGGER_HARD_MAX_DEPTH,
    timeout_ms: 5_000,
    max_attempts: 3,
    base_backoff_ms: 100,
    enabled: true,
    created_ms: 1_000,
    is_alert_rule: false,
  }
}

#[test]
fn non_root_accepts_tenant_scoped_cert_and_business_rules_and_root_remains_compatible() {
  for (source, target) in [
    ("sys/cert/example.com", "/my-cdn/deploy"),
    ("sys/cert/*.example.com#cert.renewed", "my-cdn/renew"),
    ("sys/cert/mail.example.org#*", "ops/cert/dispatch"),
    ("pg/orders#insert", "worker/clean"),
    ("s3/bucket/*#put", "ops/thumb"),
    ("mail/*#receive", "worker/inbox"),
    ("*", "worker/all"),
  ] {
    let rec = base_rule(7, source, target);
    assert!(
      validate_trigger_rule_row(&rec).is_ok(),
      "valid non-root rule `{source}` -> `{target}` must pass"
    );
  }

  // Root tenant rules remain unrestricted for system workers and wildcards.
  for (source, target) in [
    ("sys/cert/*", "/cert/scan"),
    ("sys/cert/#cert.failed", "/cert/alert"),
    ("sys/*", "/sys/audit"),
  ] {
    let rec = base_rule(TenantId::ROOT.get(), source, target);
    assert!(
      validate_trigger_rule_row(&rec).is_ok(),
      "root rule `{source}` -> `{target}` must stay compatible"
    );
  }
}

#[test]
fn non_root_rejects_cross_tenant_traversal_and_wildcard_escalation() {
  for bad_target in [
    "#8/worker/fn",
    "@other-tenant/worker/fn",
    "tenant/8/worker/fn",
    "tenants/8/worker/fn",
    "org/@other/fn",
    "sys/admin/reconcile",
    "cert/scan",
    "cert/push",
    "cert/alert",
    "my-cdn/*",
    "my-cdn/../other",
  ] {
    let rec = base_rule(7, "sys/cert/example.com", bad_target);
    assert!(
      validate_trigger_rule_row(&rec).is_err(),
      "non-root target `{bad_target}` must be rejected"
    );
  }

  for bad_source in [
    "sys/cert",
    "sys/cert/",
    "sys/cert/*",
    "sys/cert/*.org",
    "sys/cert/*.*.example.com",
    "sys/cert/Example.COM",
    "sys/cert/other/example.com",
    "sys/cert/../example.com",
    "sys/cert/example.com#unknown.kind",
    "tenant/8/pg/orders",
    "tenants/8/s3/*",
    "#8/pg/orders#insert",
    "@other/mail/*",
    "pg/../secret",
    "pg/*/orders",
    "pg/orders#part*",
  ] {
    let rec = base_rule(7, bad_source, "my-cdn/deploy");
    assert!(
      validate_trigger_rule_row(&rec).is_err(),
      "non-root source `{bad_source}` must be rejected"
    );
  }
}
