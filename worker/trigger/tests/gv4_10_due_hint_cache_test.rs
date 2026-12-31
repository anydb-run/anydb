//! GV4_10 regression tests for handle-owned bounded due hint caches.

use anydb_mock_kv::spi::MemKvStore;
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_type::{EngineId, TenantId};
use anydb_spi_worker::{FnPath, TriggerEvent};
use anydb_worker_trigger::{KvTriggerOutbox, OutboxItem, TriggerOutbox};
use hlc_clock::HlcTs;

fn item(tenant_id: TenantId, event_id: u64, next_attempt_ms: u64) -> OutboxItem {
  OutboxItem {
    event: TriggerEvent {
      event_id,
      source: EngineId::PG,
      origin_tenant_id: tenant_id,
      runner_tenant_id: tenant_id,
      trace_id: event_id,
      hop_depth: 0,
      truncated: false,
      locator: None,
      source_path: Box::from("pg/ops/cert/cert"),
      event_kind: Box::from("insert"),
      ts: HlcTs::new(next_attempt_ms, 0),
      attempt: 1,
      payload: b"{}".to_vec(),
    },
    tenant_id,
    target_path: FnPath::parse_single(tenant_id, "ops/cert", None).expect("path"),
    is_alert_rule: false,
    next_attempt_ms,
    max_attempts: 3,
    base_backoff_ms: 100,
  }
}

#[hio::test]
async fn gv4_10_committed_event_is_visible_after_pre_commit_empty_probe() {
  let kv = MemKvStore::new();
  let tenant = TenantId::new(41).expect("tenant");
  let reader = KvTriggerOutbox::with_tenants(kv.clone(), vec![tenant]);
  assert_eq!(reader.next_due_ms().await.expect("prime"), None);
  let writer = KvTriggerOutbox::with_tenants(kv.clone(), vec![tenant]).with_hub(reader.hub());

  let mut txn = kv.begin(None).await.expect("begin");
  writer
    .enqueue_in_txn(&mut txn, &item(tenant, 1, 1_000))
    .expect("enqueue");
  // An uncommitted enqueue must not invalidate hints; the probe caches an empty result.
  assert_eq!(reader.next_due_ms().await.expect("pre-commit"), None);
  assert!(
    reader
      .poll_ready(1_000, 8)
      .await
      .expect("pre-commit poll")
      .is_empty()
  );

  txn
    .commit(&[kv.shard_fence(b"outbox").expect("fence")], None)
    .await
    .expect("commit");
  writer.notify_tenant_committed(tenant);
  assert_eq!(
    reader.next_due_ms().await.expect("after commit"),
    Some(1_000)
  );
  let ready = reader
    .poll_ready(1_000, 8)
    .await
    .expect("after commit poll");
  assert_eq!(ready.len(), 1);
  assert_eq!(ready[0].event.event_id, 1);
}
