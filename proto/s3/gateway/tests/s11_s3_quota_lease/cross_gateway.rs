//! Cross-gateway quota lease regressions and retired usage sink checks.

use core::cell::RefCell;

use anydb_base::now_ms;
use anydb_s3_gateway::{QuotaLeaseGrant, S3Result, meta::quota_lease_bucket_range};

use super::*;

#[hio::test]
async fn sync_cfg_version_evicts_and_releases_stale_lease_on_version_change() {
  struct RecordingLeaseSpi {
    clock: Rc<Cell<u64>>,
    grant: RefCell<Option<QuotaLeaseGrant>>,
    released: RefCell<Vec<(u64, u64, u64)>>,
  }

  impl S3QuotaLeaseSpi for RecordingLeaseSpi {
    async fn acquire_lease(
      &self,
      _key: QuotaScopeKey,
      _need_bytes: u64,
      _need_objs: u64,
      _now_ms: u64,
    ) -> S3Result<Option<QuotaLeaseGrant>> {
      Ok(self.grant.borrow_mut().take())
    }

    fn release_lease(&self, _key: QuotaScopeKey, unused_bytes: u64, unused_objs: u64, epoch: u64) {
      self
        .released
        .borrow_mut()
        .push((unused_bytes, unused_objs, epoch));
    }

    fn now_ms(&self) -> u64 {
      self.clock.get()
    }
  }

  let scope = QuotaScopeKey {
    tenant_id: TenantId::new(1).expect("tid"),
    bucket_id: 77,
    incarnation: 1,
  };
  let cfg = S3BucketQuotaCfg {
    max_logical_bytes: 500,
    max_object_count: 50,
    incarnation: 1,
  };
  let clock = Rc::new(Cell::new(1_000u64));
  let spi = RecordingLeaseSpi {
    clock: Rc::clone(&clock),
    grant: RefCell::new(Some(QuotaLeaseGrant {
      granted_bytes: 100,
      granted_objs: 10,
      lease_epoch: 1,
      expires_at_ms: 5_000,
    })),
    released: RefCell::new(Vec::new()),
  };
  let ledger = Rc::new(S3QuotaLedger::new(spi));

  ledger.complete_seed(
    ledger.begin_seed(scope),
    Some(cfg),
    KeyVersion::default(),
    0,
    0,
  );
  let held = ledger
    .reserve_write(scope, cfg, 10, 1, 1_000)
    .await
    .expect("held reservation");
  let v1 = KeyVersion::new(HlcTs::new(1, 0));
  let v2 = KeyVersion::new(HlcTs::new(2, 0));

  // The first observation stamps `None` in-place without evicting the entry,
  // keeping the live reservation and its cached lease headroom intact.
  assert!(!ledger.sync_cfg_version(scope, v1));
  assert!(ledger.is_seeded(scope));
  assert_eq!(ledger.committed_usage(scope), Some((0, 0)));
  assert_eq!(ledger.leased_headroom(scope), Some((90, 9, 1)));
  assert!(ledger.lease_spi().released.borrow().is_empty());

  // Reserving under v1 leaves unspent lease headroom cached locally.
  let held_v1 = ledger
    .reserve_write(scope, cfg, 20, 2, 1_000)
    .await
    .expect("v1 reservation");
  assert_eq!(ledger.leased_headroom(scope), Some((70, 7, 1)));

  // The recorded version is never overwritten silently; a different version
  // evicts the entry and returns the unspent headroom to the lease pool.
  assert!(!ledger.sync_cfg_version(scope, v1));
  assert!(ledger.sync_cfg_version(scope, v2));
  assert!(!ledger.is_seeded(scope));
  assert_eq!(
    ledger.lease_spi().released.borrow().as_slice(),
    &[(70, 7, 1)]
  );
  // An unseeded key has no entry left to evict.
  assert!(!ledger.sync_cfg_version(scope, v2));
  drop((held, held_v1));
}

#[derive(Clone)]
struct RecordingSink(Rc<RefCell<Vec<SinkEvent>>>);

enum SinkEvent {
  Flush(usize),
  Retire(TenantId, u64, u64, u64),
}

impl S3UsageSink for RecordingSink {
  fn flush_batch(&self, entries: &[S3UsageFlushEntry]) {
    self.0.borrow_mut().push(SinkEvent::Flush(entries.len()));
  }

  fn on_bucket_retired(&self, t: TenantId, b: u64, i: u64, h: u64) {
    self.0.borrow_mut().push(SinkEvent::Retire(t, b, i, h));
  }
}

#[hio::test]
async fn delete_bucket_retires_usage_after_flush_only_when_empty() {
  let (inner, obj, plane, tid, ak, sk) = setup_env("s11ret").await;
  let log = Rc::new(RefCell::new(Vec::new()));
  let usage = Rc::new(S3UsageAccumulator::new(RecordingSink(Rc::clone(&log))));
  let quota = Rc::new(S3QuotaLedger::new(NoopQuotaLease));
  let (addr, host, stop, srv) = spawn_hooks(inner, obj, Rc::clone(&usage), quota);
  let c = Client::new(addr, host, ak, sk);
  c.put("/retire-bkt", b"").await;
  c.put("/retire-bkt/obj.bin", &[0x11u8; 120]).await;
  let bid = bucket_id(&plane, tid, "retire-bkt").await;
  let inc = c.incarnation("retire-bkt").await;
  assert!(usage.pending_len() > 0);
  assert_eq!(c.code("DELETE", "/retire-bkt", b"").await, 409);
  assert!(log.borrow().is_empty());
  assert!(usage.pending_len() > 0);
  c.ok("DELETE", "/retire-bkt/obj.bin", b"").await;
  let h0 = now_ms() / 3_600_000;
  c.ok("DELETE", "/retire-bkt", b"").await;
  let h1 = now_ms() / 3_600_000;
  assert_eq!(usage.pending_len(), 0);
  let (n, t, b, i, h) = match &log.borrow()[..] {
    [SinkEvent::Flush(n), SinkEvent::Retire(t, b, i, h)] => (*n, *t, *b, *i, *h),
    events => panic!("unexpected sink events {}", events.len()),
  };
  assert!(n > 0);
  assert_eq!((t, b, i), (tid, bid, inc));
  assert!(h == h0 || h == h1);
  stop_srv(stop, srv).await;
}

#[hio::test]
async fn cross_gateway_delete_clears_stale_committed_false_quota_exceeded() {
  let (inner, obj, _plane, _tid, ak, sk) = setup_env("s11staledel").await;
  let clock = Rc::new(Cell::new(400_000u64));
  let (ca, stop_a, srv_a) = lease_client(&inner, &obj, &clock, &ak, &sk).await;
  let (cb, stop_b, srv_b) = lease_client(&inner, &obj, &clock, &ak, &sk).await;

  ca.put("/stale-del", b"").await;
  ca.put("/stale-del/fill.bin", &[0x11u8; 80_000]).await;
  ca.put_quota("stale-del", 100_000, 100).await;
  // Seed gateway A's ledger at 80_000 bytes without spending lease credit.
  ca.put("/stale-del/fill.bin", &[0x11u8; 80_000]).await;
  // Gateway B deletes the object while gateway A still holds 80_000 committed locally.
  cb.ok("DELETE", "/stale-del/fill.bin", b"").await;
  ca.put("/stale-del/new.bin", &[0x22u8; 60_000]).await;
  assert_eq!(ca.usage_pair("stale-del").await, (60_000, 1));

  stop_srv(stop_a, srv_a).await;
  stop_b.trigger();
  let _ = srv_b.await;
  sleep(Duration::from_millis(10)).await;
}

#[hio::test]
async fn cross_gateway_quota_lowering_immediately_prevents_oversell() {
  let (inner, obj, _plane, _tid, ak, sk) = setup_env("s11lower").await;
  let base = 500_000u64;
  let clock = Rc::new(Cell::new(base));
  let (ca, stop_a, srv_a) = lease_client(&inner, &obj, &clock, &ak, &sk).await;
  let (cb, stop_b, srv_b) = lease_client(&inner, &obj, &clock, &ak, &sk).await;

  ca.put("/lower-bkt", b"").await;
  ca.put_quota("lower-bkt", 100_000, 100).await;
  ca.put("/lower-bkt/a.bin", &[0x11u8; 10_000]).await;
  cb.put("/lower-bkt/b1.bin", &[0x12u8; 10_000]).await;
  cb.put_quota("lower-bkt", 25_000, 100).await;

  // The stale unexpired lease slice must not let gateway A oversell the lowered quota.
  assert_eq!(
    ca.put_code("/lower-bkt/b.bin", &[0x22u8; 10_000]).await,
    507
  );
  // Let the stale slice expire and its local release settle, then allow a fitting write.
  clock.set(base + QUOTA_LEASE_TTL_MS + 1);
  sleep(Duration::from_millis(10)).await;
  ca.put("/lower-bkt/c.bin", &[0x33u8; 4_000]).await;
  assert_eq!(ca.usage_pair("lower-bkt").await, (24_000, 3));

  stop_srv(stop_a, srv_a).await;
  stop_b.trigger();
  let _ = srv_b.await;
  sleep(Duration::from_millis(10)).await;
}

#[hio::test]
async fn delete_bucket_cleans_obj_quota_lease_records() {
  let (inner, obj, plane, tid, ak, sk) = setup_env("s11leasegc").await;
  let clock = Rc::new(Cell::new(600_000u64));
  let (c, stop, srv) = lease_client(&inner, &obj, &clock, &ak, &sk).await;

  c.put("/lease-gc", b"").await;
  let bid = bucket_id(&plane, tid, "lease-gc").await;
  c.put_quota("lease-gc", 100_000, 100).await;
  c.put("/lease-gc/obj.bin", &[0x11u8; 4_096]).await;
  let (lo, hi) = quota_lease_bucket_range(bid);
  let rows = inner
    .scan(&KeyRange::forward(lo.clone(), hi.clone(), 8), None, None)
    .await
    .expect("lease scan");
  assert!(!rows.is_empty());

  c.ok("DELETE", "/lease-gc/obj.bin", b"").await;
  c.ok("DELETE", "/lease-gc", b"").await;
  let rows = inner
    .scan(&KeyRange::forward(lo, hi, 8), None, None)
    .await
    .expect("lease scan after delete");
  assert!(
    rows.is_empty(),
    "quota lease records remain after bucket deletion: {}",
    rows.len()
  );
  stop_srv(stop, srv).await;
}

#[hio::test]
async fn gv11_19_abort_multipart_releases_active_lease_credit_for_cross_gateway() {
  struct RecordingMpLeaseSpi {
    clock: Rc<Cell<u64>>,
    grant: RefCell<Option<QuotaLeaseGrant>>,
    released: RefCell<Vec<(u64, u64, u64)>>,
  }

  impl S3QuotaLeaseSpi for RecordingMpLeaseSpi {
    async fn acquire_lease(
      &self,
      _key: QuotaScopeKey,
      _need_bytes: u64,
      _need_objs: u64,
      _now_ms: u64,
    ) -> S3Result<Option<QuotaLeaseGrant>> {
      Ok(self.grant.borrow_mut().take())
    }

    fn release_lease(&self, _key: QuotaScopeKey, unused_bytes: u64, unused_objs: u64, epoch: u64) {
      self
        .released
        .borrow_mut()
        .push((unused_bytes, unused_objs, epoch));
    }

    fn now_ms(&self) -> u64 {
      self.clock.get()
    }
  }

  let (inner, obj, _plane, tid, ak, sk) = setup_env("gv11_19_mp").await;
  let clock = Rc::new(Cell::new(700_000u64));
  let scope = QuotaScopeKey {
    tenant_id: tid,
    bucket_id: 91,
    incarnation: 1,
  };
  let cfg = S3BucketQuotaCfg {
    max_logical_bytes: 200,
    max_object_count: 10,
    incarnation: 1,
  };
  let spi = RecordingMpLeaseSpi {
    clock: Rc::clone(&clock),
    grant: RefCell::new(Some(QuotaLeaseGrant {
      granted_bytes: 120,
      granted_objs: 5,
      lease_epoch: 3,
      expires_at_ms: 730_000,
    })),
    released: RefCell::new(Vec::new()),
  };
  let ledger = Rc::new(S3QuotaLedger::new(spi));
  ledger.complete_seed(
    ledger.begin_seed(scope),
    Some(cfg),
    KeyVersion::default(),
    0,
    0,
  );
  let part = ledger
    .reserve_part(scope, cfg, 80, 0, 700_000)
    .await
    .expect("reserve part");
  part.commit_part(80, KeyVersion::default(), 700_000);
  ledger.lease_spi().released.borrow_mut().clear();

  // Negative pending_mp_bytes commit during active lease releases freed byte credit.
  ledger.apply_mp_pending_commit(scope, None, -80, 705_000, true);
  assert_eq!(
    ledger.lease_spi().released.borrow().as_slice(),
    &[(80, 0, 3)]
  );
  ledger.lease_spi().released.borrow_mut().clear();

  // CompleteMultipartUpload handoff (`release_lease = false`) must not double-release.
  ledger.apply_mp_pending_commit(scope, None, 40, 705_000, false);
  ledger.apply_mp_pending_commit(scope, None, -40, 705_000, false);
  assert!(ledger.lease_spi().released.borrow().is_empty());

  // Expired lease must not emit release_committed_free.
  clock.set(730_000);
  ledger.apply_mp_pending_commit(scope, None, 40, 730_000, true);
  ledger.apply_mp_pending_commit(scope, None, -40, 730_000, true);
  assert!(ledger.lease_spi().released.borrow().is_empty());

  // End-to-end HTTP AbortMultipartUpload frees pending_mp_bytes so new writes succeed.
  let (ca, stop_a, srv_a) = lease_client(&inner, &obj, &clock, &ak, &sk).await;
  ca.put("/gv11-19-bkt", b"").await;
  ca.put_quota("gv11-19-bkt", 100_000, 10).await;
  let init = ca.ok("POST", "/gv11-19-bkt/big.bin?uploads", b"").await;
  let uid = xml_tag(init.body_str(), "UploadId").expect("upload id");
  ca.ok(
    "PUT",
    &format!("/gv11-19-bkt/big.bin?partNumber=1&uploadId={uid}"),
    &vec![0x55_u8; 80_000],
  )
  .await;
  assert_eq!(
    ca.put_code("/gv11-19-bkt/peer.bin", &vec![0x66_u8; 60_000])
      .await,
    507
  );
  ca.ok(
    "DELETE",
    &format!("/gv11-19-bkt/big.bin?uploadId={uid}"),
    b"",
  )
  .await;
  ca.put("/gv11-19-bkt/peer.bin", &vec![0x66_u8; 60_000])
    .await;
  assert_eq!(ca.usage_pair("gv11-19-bkt").await, (60_000, 1));
  stop_srv(stop_a, srv_a).await;
}

#[hio::test]
async fn gv11_34_complete_multipart_finish_object_releases_net_pending_mp_drop_to_lease() {
  struct RecordingCompleteLeaseSpi {
    clock: Rc<Cell<u64>>,
    grant: RefCell<Option<QuotaLeaseGrant>>,
    released: RefCell<Vec<(u64, u64, u64)>>,
  }

  impl S3QuotaLeaseSpi for RecordingCompleteLeaseSpi {
    async fn acquire_lease(
      &self,
      _key: QuotaScopeKey,
      _need_bytes: u64,
      _need_objs: u64,
      _now_ms: u64,
    ) -> S3Result<Option<QuotaLeaseGrant>> {
      Ok(self.grant.borrow_mut().take())
    }

    fn release_lease(&self, _key: QuotaScopeKey, unused_bytes: u64, unused_objs: u64, epoch: u64) {
      self
        .released
        .borrow_mut()
        .push((unused_bytes, unused_objs, epoch));
    }

    fn now_ms(&self) -> u64 {
      self.clock.get()
    }
  }

  let scope = QuotaScopeKey {
    tenant_id: TenantId::new(1).expect("tid"),
    bucket_id: 92,
    incarnation: 1,
  };
  let cfg = S3BucketQuotaCfg {
    max_logical_bytes: 200,
    max_object_count: 10,
    incarnation: 1,
  };
  let clock = Rc::new(Cell::new(800_000u64));
  let spi = RecordingCompleteLeaseSpi {
    clock: Rc::clone(&clock),
    grant: RefCell::new(Some(QuotaLeaseGrant {
      granted_bytes: 150,
      granted_objs: 5,
      lease_epoch: 7,
      expires_at_ms: 830_000,
    })),
    released: RefCell::new(Vec::new()),
  };
  let ledger = Rc::new(S3QuotaLedger::new(spi));
  ledger.complete_seed(
    ledger.begin_seed(scope),
    Some(cfg),
    KeyVersion::default(),
    50,
    1,
  );
  let part = ledger
    .reserve_part(scope, cfg, 60, 0, 800_000)
    .await
    .expect("part");
  part.commit_part(60, KeyVersion::default(), 800_000);
  ledger.lease_spi().released.borrow_mut().clear();

  // Case 1: New object uses only 30 of 60 pending_mp_bytes -> net delta -30 releases 30 bytes.
  let res1 = ledger
    .reserve_complete_multipart(scope, cfg, 30, 1, 60, 801_000)
    .await
    .expect("reserve1");
  res1.commit(30, 1, 801_000);
  assert_eq!(
    ledger.lease_spi().released.borrow().as_slice(),
    &[(30, 0, 7)]
  );
  ledger.lease_spi().released.borrow_mut().clear();

  // Case 2: Unversioned overwrite (old=50, final=30, delta=-20) with pending_mp_drop=60 -> net -80 releases 80 bytes.
  let part2 = ledger
    .reserve_part(scope, cfg, 60, 0, 802_000)
    .await
    .expect("part2");
  part2.commit_part(60, KeyVersion::default(), 802_000);
  ledger.lease_spi().released.borrow_mut().clear();

  let res2 = ledger
    .reserve_complete_multipart(scope, cfg, 30, 0, 60, 803_000)
    .await
    .expect("reserve2");
  res2.commit(-20, 0, 803_000);
  assert_eq!(
    ledger.lease_spi().released.borrow().as_slice(),
    &[(80, 0, 7)]
  );
}
