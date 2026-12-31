//! Boundary agreement tests between the mock event emitter and the shared pattern contract.

use anydb_mock_proto::{MockEventEmit, MockEventTxnSink, MockTriggerRule};
use anydb_spi_proto::{EventEmitSpi, EventStageReq};
use anydb_spi_tenant::{EventInput, TriggerCtx, match_event_pattern};
use anydb_spi_type::{EngineId, TenantId};

/// Cross-card boundary inputs that the mock must resolve exactly like the contract.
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

fn stage_one(
  tenant: TenantId,
  pattern: &'static str,
  source_path: &str,
  event_kind: &str,
) -> usize {
  let mut emitter = MockEventEmit::new();
  emitter.add_rule(
    tenant,
    EngineId::PG,
    false,
    MockTriggerRule::new(tenant, 0).with_source_prefix(pattern),
  );
  let input = EventInput {
    engine_id: EngineId::PG,
    source_path: source_path.to_owned(),
    event_kind: event_kind.to_owned(),
    payload: Vec::new(),
  };
  let mut sink = MockEventTxnSink::new();
  emitter
    .stage_in_txn(
      &mut sink,
      &TriggerCtx::new(7),
      &EventStageReq {
        origin_tenant_id: tenant,
        occurred_ms: 1,
        occurrence_id: 1,
        input: input.as_ref(),
      },
    )
    .expect("mock stage must not fail for a valid payload")
}

#[test]
fn mock_emitter_agrees_with_shared_matcher_on_boundary_inputs() {
  let tenant = TenantId::new(21).expect("non-zero tenant");
  for (pattern, source_path, event_kind) in BOUNDARY_CASES {
    let staged = stage_one(tenant, pattern, source_path, event_kind);
    let matched = match_event_pattern(pattern, source_path, event_kind);
    assert!(staged <= 1, "single rule must stage at most one outbox row");
    assert_eq!(
      staged == 1,
      matched,
      "pattern `{pattern}` path `{source_path}` kind `{event_kind}`"
    );
  }
}

#[test]
fn default_mock_rule_matches_every_path_and_kind() {
  let tenant = TenantId::new(22).expect("non-zero tenant");
  assert_eq!(stage_one(tenant, "*", "s3/bucket/obj", "put_object"), 1);
  let default_rule = MockTriggerRule::new(tenant, 0);
  assert_eq!(default_rule.source_prefix, "*");
  assert!(match_event_pattern(
    default_rule.source_prefix,
    "s3/bucket/obj",
    "put_object"
  ));
}

#[test]
fn mail_prefix_rule_accepts_only_trailing_star_patterns() {
  let tenant = TenantId::new(23).expect("non-zero tenant");
  assert_eq!(
    stage_one(
      tenant,
      "mail/example.com/*",
      "mail/example.com/inbox",
      "receive"
    ),
    1
  );
  assert_eq!(
    stage_one(
      tenant,
      "mail/example.com/",
      "mail/example.com/inbox",
      "receive"
    ),
    0
  );
  assert_eq!(
    stage_one(
      tenant,
      "mail/example.com",
      "mail/example.com/inbox",
      "receive"
    ),
    0
  );
}
