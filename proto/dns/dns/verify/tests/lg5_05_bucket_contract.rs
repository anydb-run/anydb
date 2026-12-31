//! LG5_05 shared verification record and queue bucket contract tests.
//!
//! Covers first/last bucket mapping, cross-bucket queue pagination, and the
//! idempotent read/claim path between mail-side enqueue rows and the DNS
//! verification frontend.

#[path = "common/schema.rs"]
mod common_schema;

use std::collections::BTreeSet;

use anydb_dns_verify::{
  DkimKeyring, MailVerifyCols, QueueClaimReq, VERIFY_PENDING, VerifyConfig, VerifyDomainCheck,
  claim_due_verify_queue, verify_queue_bucket,
};
use anydb_mock_kv::spi::MemKvStore;
use anydb_rel_sys::{DomainCheckRecord, DomainCheckRecordKey, VERIFY_QUEUE_BUCKET_CNT};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};
use anydb_store::KvRelEngine;
use common_schema::{TestMailDomainRow, TestVerifyQueueRow, block_on, register_test_mail_schemas};

struct Fixture {
  rel: KvRelEngine<MemKvStore>,
  cols: MailVerifyCols,
  keyring: DkimKeyring,
  tenant_id: TenantId,
}

fn fixture() -> Fixture {
  let kv = MemKvStore::new();
  let rel = KvRelEngine::new(kv);
  register_test_mail_schemas(&rel);
  let cols = MailVerifyCols::from_catalog(&rel).expect("cols");
  let tenant_id = TenantId::new(2).expect("tenant");
  let keyring = DkimKeyring::with_key(1, [0x66_u8; 32]);
  Fixture {
    rel,
    cols,
    keyring,
    tenant_id,
  }
}

async fn seed_due_domain(fx: &Fixture, domain_id: u64, due_ms: u64) {
  let mut txn = fx
    .rel
    .begin(
      fx.tenant_id,
      DatabaseId::new(1),
      SchemaId::new(1),
      TestMailDomainRow::TABLE,
    )
    .await
    .expect("begin seed");
  TestMailDomainRow::put(
    &mut txn,
    &TestMailDomainRow {
      domain_id,
      tenant_id: fx.tenant_id.get(),
      domain_norm: format!("bucket-{domain_id}.example"),
      cname_base_id: 0,
      verify_token: vec![0xABu8; 16],
      ipv4_pool_id: 1,
      preferred_host_id: None,
      user_send_enabled: true,
      user_recv_enabled: true,
      bind_mode: 3,
      dns_manage_mode: 1,
      default_forward_base_id: 0,
      daily_send_quota: 1000,
      created_ms: 1,
      updated_ms: 1,
    },
  )
  .await
  .expect("put domain");
  DomainCheckRecord::put(
    &mut txn,
    &DomainCheckRecord {
      domain_id,
      tenant_id: fx.tenant_id.get(),
      recv_verify_state: VERIFY_PENDING,
      send_verify_state: VERIFY_PENDING,
      next_check_ms: due_ms,
      pending_since_ms: 1,
      ..DomainCheckRecord::default()
    },
  )
  .await
  .expect("put check");
  TestVerifyQueueRow::put(
    &mut txn,
    &TestVerifyQueueRow {
      bucket_id: verify_queue_bucket(domain_id),
      due_ms,
      tenant_id: fx.tenant_id.get(),
      domain_id,
    },
  )
  .await
  .expect("put queue");
  txn.commit().await.expect("commit seed");
}

async fn read_check(fx: &Fixture, domain_id: u64) -> DomainCheckRecord {
  let txn = fx
    .rel
    .begin(
      fx.tenant_id,
      DatabaseId::new(1),
      SchemaId::new(1),
      DomainCheckRecord::TABLE,
    )
    .await
    .expect("begin check read");
  let row = DomainCheckRecord::get(
    &txn,
    &DomainCheckRecordKey {
      tenant_id: fx.tenant_id.get(),
      domain_id,
    },
  )
  .await
  .expect("get check")
  .expect("check exists");
  let _ = txn.rollback().await;
  row
}

fn bucket_ids(bucket: u8, count: usize) -> Vec<u64> {
  (1_000_u64..)
    .filter(|&id| verify_queue_bucket(id) == bucket)
    .take(count)
    .collect()
}

#[test]
fn bucket_contract_covers_first_and_last_buckets() {
  let shared: VerifyDomainCheck = DomainCheckRecord {
    domain_id: 7,
    ..DomainCheckRecord::default()
  };
  assert_eq!(shared.domain_id, 7);
  assert_eq!(VERIFY_QUEUE_BUCKET_CNT, 16);
  assert_eq!(verify_queue_bucket(6), 0);
  assert_eq!(verify_queue_bucket(13), 15);
  let mut seen = [false; VERIFY_QUEUE_BUCKET_CNT as usize];
  for id in 0_u64..1024 {
    let bucket = verify_queue_bucket(id);
    assert!(bucket < VERIFY_QUEUE_BUCKET_CNT);
    seen[usize::from(bucket)] = true;
  }
  assert!(seen.iter().all(|&hit| hit));
}

#[test]
fn cross_bucket_pagination_and_idempotent_claim_leave_no_extra_state() {
  block_on(Box::pin(async {
    let fx = fixture();
    let cfg = VerifyConfig {
      dkim_keyring: fx.keyring.clone(),
      lease_ttl_ms: 60_000,
      ..VerifyConfig::default()
    };
    let due = 10_000u64;
    let first_ids = bucket_ids(0, 65);
    let last_ids = bucket_ids(15, 65);
    for &id in first_ids.iter().chain(last_ids.iter()) {
      seed_due_domain(&fx, id, due).await;
    }

    let first_page = claim_due_verify_queue(
      &fx.rel,
      &fx.cols,
      &cfg,
      QueueClaimReq {
        bucket_id: 0,
        owner_id: 1,
        now_ms: due,
        limit: 64,
      },
    )
    .await
    .expect("claim first bucket page");
    assert_eq!(first_page.len(), 64);
    let first_rest = claim_due_verify_queue(
      &fx.rel,
      &fx.cols,
      &cfg,
      QueueClaimReq {
        bucket_id: 0,
        owner_id: 2,
        now_ms: due,
        limit: 64,
      },
    )
    .await
    .expect("claim first bucket tail");
    assert_eq!(first_rest.len(), 1);

    let last_page = claim_due_verify_queue(
      &fx.rel,
      &fx.cols,
      &cfg,
      QueueClaimReq {
        bucket_id: 15,
        owner_id: 3,
        now_ms: due,
        limit: 64,
      },
    )
    .await
    .expect("claim last bucket page");
    assert_eq!(last_page.len(), 64);
    let last_rest = claim_due_verify_queue(
      &fx.rel,
      &fx.cols,
      &cfg,
      QueueClaimReq {
        bucket_id: 15,
        owner_id: 4,
        now_ms: due,
        limit: 64,
      },
    )
    .await
    .expect("claim last bucket tail");
    assert_eq!(last_rest.len(), 1);

    let first_claimed: BTreeSet<u64> = first_page
      .iter()
      .chain(first_rest.iter())
      .map(|&(_, id)| id)
      .collect();
    let last_claimed: BTreeSet<u64> = last_page
      .iter()
      .chain(last_rest.iter())
      .map(|&(_, id)| id)
      .collect();
    assert_eq!(
      first_claimed,
      first_ids.iter().copied().collect::<BTreeSet<_>>()
    );
    assert_eq!(
      last_claimed,
      last_ids.iter().copied().collect::<BTreeSet<_>>()
    );
    assert!(first_claimed.iter().all(|&id| verify_queue_bucket(id) == 0));
    assert!(last_claimed.iter().all(|&id| verify_queue_bucket(id) == 15));
    assert!(first_claimed.is_disjoint(&last_claimed));

    let sample = first_ids[0];
    let before = read_check(&fx, sample).await;
    assert_eq!(before.lease_owner, 1);
    assert_eq!(before.lease_until_ms, due + cfg.lease_ttl_ms.max(1));
    let repeated_first = claim_due_verify_queue(
      &fx.rel,
      &fx.cols,
      &cfg,
      QueueClaimReq {
        bucket_id: 0,
        owner_id: 5,
        now_ms: due + 1,
        limit: 64,
      },
    )
    .await
    .expect("repeat first bucket claim");
    assert!(repeated_first.is_empty());
    let repeated_last = claim_due_verify_queue(
      &fx.rel,
      &fx.cols,
      &cfg,
      QueueClaimReq {
        bucket_id: 15,
        owner_id: 6,
        now_ms: due + 1,
        limit: 64,
      },
    )
    .await
    .expect("repeat last bucket claim");
    assert!(repeated_last.is_empty());
    let after = read_check(&fx, sample).await;
    assert_eq!(after, before);
  }));
}
