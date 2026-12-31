//! EM1_08 verification queue, manual refresh rate limiting, 5-minute follow-up chain,
//! soft vs hard failure distinction, jitter, and 7-day pending expiration revival tests.

use anydb_dns_verify::{
  Error, QueueClaimReq, TRIGGER_KIND_BINDING, TRIGGER_KIND_FOLLOWUP, TRIGGER_KIND_MANUAL,
  VERIFY_DEGRADED, VERIFY_EXPIRED, VERIFY_SUSPENDED, VERIFY_VERIFIED, VerifyConfig, VerifyReq,
  apply_jitter, claim_due_verify_queue, manual_refresh_domain, parse_verify_config, verify_domain,
  verify_domain_binding, verify_domain_cold, verify_queue_bucket,
};
use anydb_spi_rel::{RelScan, RelStaticTable, RelTxn, RowBatch, RowRange, ShardKey};

use super::*;
use crate::common::{FakeLookup, Fixture, TestMailDomainRow, TestVerifyQueueRow};

async fn count_queue_entries(fx: &Fixture, bucket_id: u8) -> usize {
  let txn = fx
    .rel
    .begin(
      TenantId::ROOT,
      DatabaseId::new(1),
      SchemaId::new(1),
      TestVerifyQueueRow::TABLE,
    )
    .await
    .expect("begin q");
  let shard = ShardKey::new(vec![bucket_id]);
  let mut scan = txn
    .scan(
      TestVerifyQueueRow::TABLE,
      &RowRange::all_in_shard(shard, 64),
    )
    .await
    .expect("scan q");
  let mut batch = RowBatch::new();
  let mut cnt = 0usize;
  while scan.next_batch(&mut batch, 64).await.expect("next") > 0 {
    cnt += batch.len();
  }
  let _ = txn.rollback().await;
  cnt
}

async fn seed_second_domain(fx: &Fixture, domain_id: u64, domain_norm: &str) {
  let mut txn = fx
    .rel
    .begin(
      fx.tenant_id,
      DatabaseId::new(1),
      SchemaId::new(1),
      TestMailDomainRow::TABLE,
    )
    .await
    .expect("begin dom2");
  TestMailDomainRow::put(
    &mut txn,
    &TestMailDomainRow {
      domain_id,
      tenant_id: fx.tenant_id.get(),
      domain_norm: domain_norm.to_owned(),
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
  .expect("put dom2");
  txn.commit().await.expect("commit dom2");
}

#[test]
fn em1_08_queue_atomic_move_concurrent_lease_claim_and_zero_scan_for_expired() {
  block_on(Box::pin(async {
    let fx = fixture().await;
    let cfg = VerifyConfig {
      dkim_keyring: fx.keyring.clone(),
      lease_ttl_ms: 60_000,
      ..VerifyConfig::default()
    };
    let bucket = verify_queue_bucket(fx.domain_id);

    // 1. Failing initial binding puts exactly 1 due entry in bucket.
    let missing_lookup = FakeLookup::new();
    let r1 = verify_domain_binding(
      &fx.rel,
      &fx.cols,
      &missing_lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 1_000,
      },
    )
    .await
    .expect("init fail");
    assert_eq!(r1.check.last_trigger_kind, TRIGGER_KIND_BINDING);
    assert_eq!(r1.check.next_check_ms, 61_000);
    assert_eq!(count_queue_entries(&fx, bucket).await, 1);

    // 2. Two instances race to claim at due time: instance 10 wins, instance 20 gets empty.
    let c1 = claim_due_verify_queue(
      &fx.rel,
      &fx.cols,
      &cfg,
      QueueClaimReq {
        bucket_id: bucket,
        owner_id: 10,
        now_ms: 61_000,
        limit: 64,
      },
    )
    .await
    .expect("claim 10");
    assert_eq!(c1, vec![(fx.tenant_id, fx.domain_id)]);

    let c2 = claim_due_verify_queue(
      &fx.rel,
      &fx.cols,
      &cfg,
      QueueClaimReq {
        bucket_id: bucket,
        owner_id: 20,
        now_ms: 61_500,
        limit: 64,
      },
    )
    .await
    .expect("claim 20 blocked by lease");
    assert!(c2.is_empty());

    // After lease expires, another instance can reclaim.
    let c3 = claim_due_verify_queue(
      &fx.rel,
      &fx.cols,
      &cfg,
      QueueClaimReq {
        bucket_id: bucket,
        owner_id: 20,
        now_ms: 125_000,
        limit: 64,
      },
    )
    .await
    .expect("claim 20 after expiry");
    assert_eq!(c3, vec![(fx.tenant_id, fx.domain_id)]);

    // 3. Advancing next_check_ms moves queue head atomically (still exactly 1 entry).
    let r2 = verify_domain(
      &fx.rel,
      &fx.cols,
      &missing_lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 125_000,
      },
    )
    .await
    .expect("recheck moves queue");
    assert_eq!(r2.check.next_check_ms, 125_000 + 300_000);
    assert_eq!(count_queue_entries(&fx, bucket).await, 1);

    // 4. After 7 days pending -> VERIFY_EXPIRED, next_check_ms == 0, queue count == 0!
    let expired = verify_domain(
      &fx.rel,
      &fx.cols,
      &missing_lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 1_000 + cfg.pending_expire_ms,
      },
    )
    .await
    .expect("expire");
    assert_eq!(expired.check.recv_verify_state, VERIFY_EXPIRED);
    assert_eq!(expired.check.send_verify_state, VERIFY_EXPIRED);
    assert_eq!(expired.check.next_check_ms, 0);
    assert_eq!(count_queue_entries(&fx, bucket).await, 0);
    let after_exp = claim_due_verify_queue(
      &fx.rel,
      &fx.cols,
      &cfg,
      QueueClaimReq {
        bucket_id: bucket,
        owner_id: 10,
        now_ms: 10_000 + cfg.pending_expire_ms,
        limit: 64,
      },
    )
    .await
    .expect("zero scan");
    assert!(after_exp.is_empty());
  }));
}

#[test]
fn em1_08_manual_refresh_cooldown_hourly_quotas_and_followup_chain() {
  block_on(Box::pin(async {
    let fx = fixture().await;
    seed_second_domain(&fx, 102, "second.example").await;
    let cfg = VerifyConfig {
      dkim_keyring: fx.keyring.clone(),
      manual_cooldown_ms: 60_000,
      manual_hourly_quota: 3,
      tenant_manual_hourly_quota: 4,
      ..VerifyConfig::default()
    };
    let bad_lookup = FakeLookup::new();

    // 1. Incomplete manual refresh sets followup_remaining=3, next_check_ms=+5m, last_err_detail populated.
    let m1 = manual_refresh_domain(
      &fx.rel,
      &fx.cols,
      &bad_lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 10_000,
      },
    )
    .await
    .expect("m1");
    assert_eq!(m1.check.last_trigger_kind, TRIGGER_KIND_MANUAL);
    assert_eq!(m1.check.followup_remaining, 3);
    assert_eq!(m1.check.next_check_ms, 10_000 + 300_000);
    assert!(!m1.check.last_err_detail.is_empty());

    // 2. Cooldown within 60s returns Err(Error::Cooldown(remaining_ms)).
    let err_cool = manual_refresh_domain(
      &fx.rel,
      &fx.cols,
      &bad_lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 35_000,
      },
    )
    .await
    .expect_err("cooldown");
    assert!(matches!(err_cool, Error::Cooldown(35_000)));

    // 3. Auto follow-up walks +15m then +30m when still incomplete.
    let f1 = verify_domain(
      &fx.rel,
      &fx.cols,
      &bad_lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 310_000,
      },
    )
    .await
    .expect("followup 1");
    assert_eq!(f1.check.last_trigger_kind, TRIGGER_KIND_FOLLOWUP);
    assert_eq!(f1.check.followup_remaining, 2);
    assert_eq!(f1.check.next_check_ms, 310_000 + 900_000);

    let f2 = verify_domain(
      &fx.rel,
      &fx.cols,
      &bad_lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 1_210_000,
      },
    )
    .await
    .expect("followup 2");
    assert_eq!(f2.check.followup_remaining, 1);
    assert_eq!(f2.check.next_check_ms, 1_210_000 + 1_800_000);

    // 4. Exhaust per-domain hourly quota=3 -> 4th manual refresh rejected with RateLimited(wait_ms).
    let _ = manual_refresh_domain(
      &fx.rel,
      &fx.cols,
      &bad_lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 1_300_000,
      },
    )
    .await
    .expect("m2");
    let _ = manual_refresh_domain(
      &fx.rel,
      &fx.cols,
      &bad_lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 1_400_000,
      },
    )
    .await
    .expect("m3");
    let err_dom_quota = manual_refresh_domain(
      &fx.rel,
      &fx.cols,
      &bad_lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 1_500_000,
      },
    )
    .await
    .expect_err("per-domain quota");
    assert!(matches!(err_dom_quota, Error::RateLimited(2_110_000)));

    // 5. Tightened tenant_manual_hourly_quota=4 allows 1 on domain 102, then blocks 2nd on tenant.
    let _ = manual_refresh_domain(
      &fx.rel,
      &fx.cols,
      &bad_lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: 102,
        now_ms: 1_510_000,
      },
    )
    .await
    .expect("domain 102 1st");
    let err_tenant_quota = manual_refresh_domain(
      &fx.rel,
      &fx.cols,
      &bad_lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: 102,
        now_ms: 1_600_000,
      },
    )
    .await
    .expect_err("tenant hourly cap");
    assert!(matches!(err_tenant_quota, Error::RateLimited(_)));

    // 6. When follow-up finally sees valid DNS, followup_remaining clears to 0 and schedules 6h +/-10% jitter.
    let ok = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 4_000_000,
      },
    )
    .await
    .expect("followup passes");
    assert_eq!(ok.check.send_verify_state, VERIFY_VERIFIED);
    assert_eq!(ok.check.followup_remaining, 0);
    assert!(ok.check.last_err_detail.is_empty());
    let delta = ok.check.next_check_ms - 4_000_000;
    assert!((19_440_000..=23_760_000).contains(&delta));

    // Cold recheck schedules 24h +/-10% jitter.
    let cold_ok = verify_domain_cold(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 4_500_000,
      },
    )
    .await
    .expect("cold verify");
    let cold_delta = cold_ok.check.next_check_ms - 4_500_000;
    assert!((77_760_000..=95_040_000).contains(&cold_delta));
  }));
}

#[test]
fn em1_08_soft_vs_hard_failure_isolation_and_expired_manual_revival() {
  block_on(Box::pin(async {
    let fx = fixture().await;
    let cfg = VerifyConfig {
      dkim_keyring: fx.keyring.clone(),
      ..VerifyConfig::default()
    };

    // 1. Verify domain first.
    let init = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 1_000,
      },
    )
    .await
    .expect("verified");
    assert_eq!(init.check.send_verify_state, VERIFY_VERIFIED);

    // 2. Inject transient SERVFAIL/timeout -> does NOT degrade or increment fail_cnt; schedules +5m.
    let transient_lookup = FakeLookup::new();
    transient_lookup.transient_err.set(true);
    let soft = verify_domain(
      &fx.rel,
      &fx.cols,
      &transient_lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 2_000,
      },
    )
    .await
    .expect("soft fail");
    assert_eq!(soft.check.send_verify_state, VERIFY_VERIFIED);
    assert_eq!(soft.check.recv_verify_state, VERIFY_VERIFIED);
    assert_eq!(soft.check.send_fail_cnt, 0);
    assert!(soft.event_kind.is_none());
    assert_eq!(soft.check.next_check_ms, 2_000 + 300_000);

    // 3. Hard failure (NXDOMAIN / missing records) enters VERIFY_DEGRADED -> 24h grace + 3 fails -> SUSPENDED.
    let hard_lookup = FakeLookup::new();
    let deg = verify_domain(
      &fx.rel,
      &fx.cols,
      &hard_lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 10_000,
      },
    )
    .await
    .expect("degrade");
    assert_eq!(deg.check.send_verify_state, VERIFY_DEGRADED);
    assert_eq!(deg.event_kind, Some("dns_degraded"));
    let g2 = verify_domain(
      &fx.rel,
      &fx.cols,
      &hard_lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 10_000 + 1_800_000,
      },
    )
    .await
    .expect("still grace");
    assert_eq!(g2.check.send_verify_state, VERIFY_DEGRADED);
    let susp = verify_domain(
      &fx.rel,
      &fx.cols,
      &hard_lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 10_000 + cfg.grace_ms,
      },
    )
    .await
    .expect("suspend");
    assert_eq!(susp.check.send_verify_state, VERIFY_SUSPENDED);
    assert!(!susp.check.send_gate_ok);

    // 4. Separate pending domain expires at 7d, then manual_refresh_domain immediately revives it!
    let fx2 = fixture().await;
    let empty_lookup = FakeLookup::new();
    let _ = verify_domain_binding(
      &fx2.rel,
      &fx2.cols,
      &empty_lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx2.tenant_id,
        domain_id: fx2.domain_id,
        now_ms: 100,
      },
    )
    .await
    .expect("bind");
    let exp = verify_domain(
      &fx2.rel,
      &fx2.cols,
      &empty_lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx2.tenant_id,
        domain_id: fx2.domain_id,
        now_ms: 100 + cfg.pending_expire_ms,
      },
    )
    .await
    .expect("expire");
    assert_eq!(exp.check.send_verify_state, VERIFY_EXPIRED);
    assert_eq!(exp.check.next_check_ms, 0);

    // Manual refresh with valid DNS revives VERIFY_EXPIRED directly to VERIFY_VERIFIED!
    let revived = manual_refresh_domain(
      &fx2.rel,
      &fx2.cols,
      &fx2.lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx2.tenant_id,
        domain_id: fx2.domain_id,
        now_ms: 200 + cfg.pending_expire_ms,
      },
    )
    .await
    .expect("revive");
    assert_eq!(revived.check.send_verify_state, VERIFY_VERIFIED);
    assert_eq!(revived.check.recv_verify_state, VERIFY_VERIFIED);
    assert!(revived.check.next_check_ms > 200 + cfg.pending_expire_ms);
    assert_eq!(
      count_queue_entries(&fx2, verify_queue_bucket(fx2.domain_id)).await,
      1
    );
  }));
}

#[test]
fn em1_08_config_parse_limits_and_jitter_bounds() {
  let cfg = parse_verify_config(
    "manual_cooldown_ms: 45000\nmanual_hourly_quota: 1\ntenant_manual_hourly_quota: 7\nfollowup_delays_ms:\n  - 1000\n  - 2000\n  - 3000\npending_expire_ms: 5000\nlease_ttl_ms: 4000\njitter_pct: 25\nprobe_timeout_ms: 50\ninit_backoff_ms:\n  - 10\n  - 20\n  - 30\n  - 40\n  - 50\nsoft_retry_ms: 111\n",
  )
  .expect("parse EM1_08 config");
  assert_eq!(cfg.manual_cooldown_ms, 45_000);
  assert_eq!(cfg.manual_hourly_quota, 1);
  assert_eq!(cfg.tenant_manual_hourly_quota, 7);
  assert_eq!(cfg.followup_delays_ms, [1_000, 2_000, 3_000]);
  assert_eq!(cfg.pending_expire_ms, 5_000);
  assert_eq!(cfg.lease_ttl_ms, 4_000);
  assert_eq!(cfg.jitter_pct, 25);
  assert_eq!(cfg.probe_timeout_ms, 100);
  assert_eq!(cfg.init_backoff_ms, [10, 20, 30, 40, 50]);
  assert_eq!(cfg.soft_retry_ms, 111);

  for bad in [
    "manual_hourly_quota: 0\n",
    "tenant_manual_hourly_quota: 0\n",
    "lease_ttl_ms: 0\n",
    "max_fail_cnt: 0\n",
  ] {
    assert!(matches!(parse_verify_config(bad), Err(Error::Config(_))));
  }

  let base = 6 * 3_600 * 1_000;
  let lo = base - base / 10;
  let hi = base + base / 10;
  for seed in 0_u64..128 {
    let delay = apply_jitter(base, 10, seed);
    assert!(delay >= lo && delay <= hi, "jitter out of range: {delay}");
    assert_eq!(delay, apply_jitter(base, 10, seed));
  }
  assert_eq!(apply_jitter(59_999, 10, 7), 59_999);
  for id in 0_u64..256 {
    assert!(verify_queue_bucket(id) < 16);
  }
}

#[test]
fn em1_08_manual_transient_failure_preserves_followup_without_degrade() {
  block_on(Box::pin(async {
    let fx = fixture().await;
    let cfg = VerifyConfig {
      dkim_keyring: fx.keyring.clone(),
      ..VerifyConfig::default()
    };
    let init = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 1_000,
      },
    )
    .await
    .expect("initial verify");
    assert_eq!(init.check.send_verify_state, VERIFY_VERIFIED);

    let transient_lookup = FakeLookup::new();
    transient_lookup.transient_err.set(true);
    let manual = manual_refresh_domain(
      &fx.rel,
      &fx.cols,
      &transient_lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 2_000,
      },
    )
    .await
    .expect("manual transient");
    assert_eq!(manual.check.send_verify_state, VERIFY_VERIFIED);
    assert_eq!(manual.check.recv_verify_state, VERIFY_VERIFIED);
    assert_eq!(manual.check.send_fail_cnt, 0);
    assert_eq!(manual.check.recv_fail_cnt, 0);
    assert!(manual.event_kind.is_none());
    assert_eq!(manual.check.last_trigger_kind, TRIGGER_KIND_MANUAL);
    assert_eq!(manual.check.followup_remaining, 3);
    assert_eq!(manual.check.next_check_ms, 2_000 + 300_000);
    assert!(!manual.check.last_err_detail.is_empty());
    assert_eq!(
      count_queue_entries(&fx, verify_queue_bucket(fx.domain_id)).await,
      1
    );
  }));
}
