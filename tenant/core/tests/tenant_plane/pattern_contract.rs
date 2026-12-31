//! Boundary agreement tests between tenant staging and the shared pattern contract.

use anydb_mock_kv::MemKvStore;
use anydb_spi_proto::{EventEmitSpi, EventStageReq};
use anydb_spi_tenant::{CapMask, EventInput, EventScope, TriggerCtx, match_event_pattern};
use anydb_spi_type::{EngineId, EngineMask, TenantId};
use anydb_tenant::{RuleArgs, TenantPlane};

use super::common::{TestSink, block_on, outbox_entries, session};

/// Distinct rule patterns registered on one dedicated tenant each.
const PATTERNS: [&str; 7] = [
  "obj/certs/*",
  "*",
  "obj/certs/*#put",
  "",
  "mail/",
  "mail#create",
  "mail/*#create",
];

/// Cross-card boundary inputs paired with the pattern that owns each case.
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

#[test]
fn tenant_staging_agrees_with_shared_matcher_on_boundary_inputs() {
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let plane = TenantPlane::new(store).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let mut owners = Vec::with_capacity(PATTERNS.len());
    for (idx, pattern) in PATTERNS.iter().copied().enumerate() {
      let name = format!("pat{idx}");
      let meta = plane
        .create_tenant(TenantId::ROOT, TenantId::ROOT, &name, None)
        .await
        .expect("create tenant");
      let owner = TenantId::new(meta.tenant_id).expect("non-zero tenant id");
      let caller = session(owner, 1, EngineId::PG, CapMask::ALL);
      plane
        .register_rule(&RuleArgs {
          caller: &caller,
          scope: EventScope::SelfOnly,
          engine_id: EngineId::PG,
          source_pattern: pattern,
          target_fn_path: "worker/pattern",
          max_attempts: 1,
          base_backoff_ms: 0,
          max_depth: 0,
          is_alert_rule: false,
        })
        .await
        .expect("register rule");
      plane.prepare_tenant(owner).await.expect("prepare tenant");
      owners.push((pattern, owner));
    }

    for (pattern, source_path, event_kind) in BOUNDARY_CASES {
      let owner = owners
        .iter()
        .find_map(|(candidate, tenant)| (*candidate == pattern).then_some(*tenant))
        .expect("pattern has an owning tenant");
      let input = EventInput {
        engine_id: EngineId::PG,
        source_path: source_path.to_owned(),
        event_kind: event_kind.to_owned(),
        payload: Vec::new(),
      };
      let mut sink = TestSink::default();
      let staged = plane
        .stage_in_txn(
          &mut sink,
          &TriggerCtx::new(11),
          &EventStageReq {
            origin_tenant_id: owner,
            occurred_ms: 5,
            occurrence_id: 1,
            input: input.as_ref(),
          },
        )
        .expect("stage must not fail");
      let matched = match_event_pattern(pattern, source_path, event_kind);
      assert!(staged <= 1, "single rule must stage at most one outbox row");
      assert_eq!(
        staged == 1,
        matched,
        "pattern `{pattern}` path `{source_path}` kind `{event_kind}`"
      );
      assert_eq!(outbox_entries(&sink).len() == 1, matched);
    }
  }));
}
