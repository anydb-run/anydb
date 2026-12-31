//! Regression tests for R3L10_02 (index-miss scan fallback removal and read txn rollback)
//! and R3L10_05 (bounded per-table cascade purge in `mail_core`).

use core::{
  cell::Cell,
  future::Future,
  hint::spin_loop,
  pin::{Pin, pin},
  ptr::null,
  task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
};
use std::rc::Rc;

use anydb_mail_core::{
  ACTION_MAILBOX, AccountRecord, CreateAccountReq, DkimKeyring, DomainCheckRecord, Error,
  HEALTH_ONLINE, HostHealthRecord, HostIpRecord, IpPoolMemberRecord, MailPlane, ObjBlobRef,
  OutboxReq, QUOTA_SCOPE_ACCOUNT, ROUTE_EXACT, RouteRuleReq, SCOPE_TENANT_GLOBAL, V6_ACTIVE,
  V6LeaseRecord,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch, HlcTs, TenantId};

fn noop_waker() -> Waker {
  unsafe fn clone(_: *const ()) -> RawWaker {
    RawWaker::new(null(), &VTABLE)
  }
  unsafe fn noop(_: *const ()) {}
  static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, noop, noop, noop);
  // SAFETY: vtable functions are stateless no-ops with static lifetime.
  unsafe { Waker::from_raw(RawWaker::new(null(), &VTABLE)) }
}

fn block_on<F: Future>(fut: F) -> F::Output {
  let waker = noop_waker();
  let mut cx = Context::from_waker(&waker);
  let mut fut = pin!(fut);
  loop {
    match Pin::as_mut(&mut fut).poll(&mut cx) {
      Poll::Ready(val) => return val,
      Poll::Pending => spin_loop(),
    }
  }
}

#[derive(Default)]
struct KvStats {
  begin_cnt: Cell<usize>,
  commit_cnt: Cell<usize>,
  rollback_cnt: Cell<usize>,
  active_txns: Cell<usize>,
  unclosed_drops: Cell<usize>,
  scan_cnt: Cell<usize>,
  scanned_items: Cell<usize>,
  max_scan_limit: Cell<usize>,
}

impl KvStats {
  fn reset(&self) {
    self.begin_cnt.set(0);
    self.commit_cnt.set(0);
    self.rollback_cnt.set(0);
    self.scan_cnt.set(0);
    self.scanned_items.set(0);
    self.max_scan_limit.set(0);
  }

  fn record_scan(&self, range: &KeyRange, items: usize) {
    self.scan_cnt.set(self.scan_cnt.get() + 1);
    self.scanned_items.set(self.scanned_items.get() + items);
    if range.limit > self.max_scan_limit.get() {
      self.max_scan_limit.set(range.limit);
    }
  }
}

#[derive(Clone)]
struct CountingKvStore {
  inner: MemKvStore,
  stats: Rc<KvStats>,
}

impl CountingKvStore {
  fn new() -> Self {
    Self {
      inner: MemKvStore::new(),
      stats: Rc::new(KvStats::default()),
    }
  }
}

struct CountingKvTxn<T: KvTxn> {
  inner: Option<T>,
  stats: Rc<KvStats>,
}

impl<T: KvTxn> Drop for CountingKvTxn<T> {
  fn drop(&mut self) {
    if self.inner.is_some() {
      self
        .stats
        .active_txns
        .set(self.stats.active_txns.get().saturating_sub(1));
      self
        .stats
        .unclosed_drops
        .set(self.stats.unclosed_drops.get() + 1);
    }
  }
}

impl<T: KvTxn> CountingKvTxn<T> {
  fn inner_ref(&self) -> KvResult<&T> {
    self
      .inner
      .as_ref()
      .ok_or_else(|| KvErr::Internal(Box::from("transaction already finished")))
  }

  fn inner_mut(&mut self) -> KvResult<&mut T> {
    self
      .inner
      .as_mut()
      .ok_or_else(|| KvErr::Internal(Box::from("transaction already finished")))
  }
}

impl<T: KvTxn> KvTxn for CountingKvTxn<T> {
  fn start_ts(&self) -> HlcTs {
    self.inner.as_ref().map_or(HlcTs::ZERO, KvTxn::start_ts)
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner_ref()?.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner_ref()?.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    let pairs = self.inner_ref()?.scan(range, deadline).await?;
    self.stats.record_scan(range, pairs.len());
    Ok(pairs)
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    let status = self.inner_ref()?.scan_into(range, out, deadline).await?;
    self.stats.record_scan(range, out.len());
    Ok(status)
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner_mut()?.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner_mut()?.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner_mut()?.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner_mut()?.delete_cond(key, cond)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    if let Some(inner) = self.inner.as_mut() {
      inner.set_txn_source(txn_source);
    }
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self
      .inner_mut()?
      .lock_keys(key_li, mode, wait, deadline)
      .await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner_mut()?.unlock_keys(key_li).await
  }

  async fn commit(
    mut self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    let Some(inner) = self.inner.take() else {
      return Err(KvErr::Internal(Box::from("transaction already finished")));
    };
    self
      .stats
      .active_txns
      .set(self.stats.active_txns.get().saturating_sub(1));
    self.stats.commit_cnt.set(self.stats.commit_cnt.get() + 1);
    inner.commit(fence_li, deadline).await
  }

  async fn rollback(mut self) -> KvResult<()> {
    let Some(inner) = self.inner.take() else {
      return Err(KvErr::Internal(Box::from("transaction already finished")));
    };
    self
      .stats
      .active_txns
      .set(self.stats.active_txns.get().saturating_sub(1));
    self
      .stats
      .rollback_cnt
      .set(self.stats.rollback_cnt.get() + 1);
    inner.rollback().await
  }
}

impl KvStore for CountingKvStore {
  type Txn = CountingKvTxn<<MemKvStore as KvStore>::Txn>;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    let pairs = self.inner.scan(range, read_ts, deadline).await?;
    self.stats.record_scan(range, pairs.len());
    Ok(pairs)
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    let status = self.inner.scan_into(range, read_ts, out, deadline).await?;
    self.stats.record_scan(range, out.len());
    Ok(status)
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    let inner = self.inner.begin(deadline).await?;
    self.stats.begin_cnt.set(self.stats.begin_cnt.get() + 1);
    self.stats.active_txns.set(self.stats.active_txns.get() + 1);
    Ok(CountingKvTxn {
      inner: Some(inner),
      stats: Rc::clone(&self.stats),
    })
  }
}

fn tenant(raw: u64) -> TenantId {
  TenantId::new(raw).expect("non-zero tenant")
}

#[test]
fn five_unique_index_misses_never_fallback_to_scan_and_reads_always_rollback() {
  block_on(Box::pin(async {
    let store = CountingKvStore::new();
    let stats = Rc::clone(&store.stats);
    let plane = MailPlane::new(store, MemObjStore::new())
      .expect("mail plane")
      .with_dkim_keyring(DkimKeyring::with_key(1, [0x3c_u8; 32]));
    let tid = tenant(7);
    let other_tid = tenant(8);

    // Seed real rows into all five indexed tables plus aux tables so full-table fallbacks
    // would scan real data if still present.
    let base = plane
      .create_cname_base(tid, "ns.existing.example", SCOPE_TENANT_GLOBAL, false, 10)
      .await
      .expect("cname base");
    let pool = plane
      .create_ip_pool(tid, "pool-primary", true, true, 10)
      .await
      .expect("ip pool");
    let (domain, _) = plane
      .create_domain(tid, "existing.example", base.base_id, pool.pool_id, 10)
      .await
      .expect("domain");
    let _verified = plane
      .verify_domain(tid, domain.domain_id, 11)
      .await
      .expect("verify domain");
    let _dkim = plane
      .dkim_begin_rotation(tid, domain.domain_id, 12)
      .await
      .expect("dkim");
    let host = HostIpRecord {
      host_id: 1,
      tenant_id: tid.get(),
      host_name: String::from("mx-existing"),
      role_mask: 1,
      ipv4_raw: HostIpRecord::encode_ipv4_li(&[[192, 0, 2, 10]]),
      v6_prefix: None,
      v6_ptr_delegated: false,
      weight: 100,
      warmup_started_ms: None,
      reported_ms: 10,
    };
    plane
      .report_host_ip(tid, &host)
      .await
      .expect("report host ip");
    plane
      .put_host_health(
        tid,
        &HostHealthRecord {
          host_id: 1,
          tenant_id: tid.get(),
          health_state: HEALTH_ONLINE,
          v6_egress_ok: true,
          v6_ptr_ready: true,
          last_heartbeat_ms: 10,
          last_self_check_ms: 10,
          last_ptr_check_ms: 10,
        },
      )
      .await
      .expect("put host health");
    plane
      .add_pool_member(
        tid,
        &IpPoolMemberRecord {
          pool_id: pool.pool_id,
          host_id: 1,
          family_u8: 4,
          addr_key: vec![192, 0, 2, 10],
          tenant_id: tid.get(),
          addr_v4_raw: Some(vec![192, 0, 2, 10]),
          v6_prefix: None,
          weight: 100,
          ..IpPoolMemberRecord::default()
        },
      )
      .await
      .expect("pool member");
    plane
      .put_v6_lease(
        tid,
        &V6LeaseRecord {
          domain_id: domain.domain_id,
          host_id: 1,
          tenant_id: tid.get(),
          ipv6_addr: vec![0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1],
          iid: 1,
          state: V6_ACTIVE,
          cooldown_until_ms: 0,
          soft_bounce_cnt: 0,
          hard_bounce_cnt: 0,
          updated_ms: 10,
        },
      )
      .await
      .expect("v6 lease");
    let account = plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: domain.domain_id,
        local_part: "alice",
        password: b"pass-word-123",
        principal_id: None,
        storage_quota_byte: 0,
        now_ms: 10,
      })
      .await
      .expect("account");
    let _rule = plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: tid,
        domain_id: domain.domain_id,
        priority: 1,
        match_kind: ROUTE_EXACT,
        match_pattern: "alice",
        action: ACTION_MAILBOX,
        action_target: "alice",
        stop_on_match: true,
      })
      .await
      .expect("route rule");
    let rcpt = vec![String::from("u@remote.example")];
    let outbox = plane
      .create_outbox_with_id(
        500,
        &OutboxReq {
          tenant_id: tid,
          domain_id: domain.domain_id,
          account_id: Some(account.account_id),
          message_id: 500,
          envelope_from: "alice@existing.example",
          rcpt_domain: "remote.example",
          rcpt_to_li: &rcpt,
          raw_blob_ref: ObjBlobRef::default(),
          trace_id: 1,
          hop_depth: 0,
          now_ms: 10,
        },
        |_, _| Ok::<(), Error>(()),
      )
      .await
      .expect("outbox");
    let (other_dom, _) = plane
      .create_domain(other_tid, "existing.example", 1, 1, 10)
      .await
      .expect("other domain");

    assert_eq!(stats.active_txns.get(), 0);
    assert_eq!(stats.unclosed_drops.get(), 0);
    stats.reset();

    // 1. All 5 unique-index miss paths must perform 0 scans and cleanly roll back txns.
    let miss_dom = plane
      .domain_by_name(tid, "missing.example")
      .await
      .expect("domain miss");
    assert_eq!(miss_dom.map(|d| d.domain_id), None);
    let miss_base = plane
      .cname_base_by_name(tid, "missing-ns.example")
      .await
      .expect("cname miss");
    assert_eq!(miss_base.map(|b| b.base_id), None);
    let miss_host = plane
      .host_ip_by_name(tid, "mx-missing")
      .await
      .expect("host ip miss");
    assert_eq!(miss_host.map(|h| h.host_id), None);
    let miss_pool = plane
      .ip_pool_by_name(tid, "pool-missing")
      .await
      .expect("ip pool miss");
    assert_eq!(miss_pool.map(|p| p.pool_id), None);
    let miss_acct: Option<AccountRecord> = plane
      .account_by_local(tid, domain.domain_id, "nobody")
      .await
      .expect("account miss");
    assert_eq!(miss_acct.map(|a| a.account_id), None);
    assert_eq!(stats.scan_cnt.get(), 0);
    assert_eq!(stats.scanned_items.get(), 0);
    assert_eq!(stats.begin_cnt.get(), 5);
    assert_eq!(stats.rollback_cnt.get(), 5);
    assert_eq!(stats.commit_cnt.get(), 0);
    assert_eq!(stats.active_txns.get(), 0);
    assert_eq!(stats.unclosed_drops.get(), 0);

    // 2. Every read-only method and early-exit write method across the 6 modules must rollback.
    stats.reset();
    let dom = plane
      .get_domain(tid, domain.domain_id)
      .await
      .expect("get_domain");
    assert_eq!(dom.map(|d| d.domain_id), Some(domain.domain_id));
    assert_eq!(
      plane
        .find_domain_global("existing.example")
        .await
        .expect("global hit"),
      Some((tid, domain.domain_id))
    );
    assert_eq!(
      plane
        .find_domain_global("missing.example")
        .await
        .expect("global miss"),
      None
    );
    let chk: Option<DomainCheckRecord> = plane
      .get_domain_check(tid, domain.domain_id)
      .await
      .expect("get_domain_check");
    assert_eq!(chk.map(|c| c.domain_id), Some(domain.domain_id));
    assert!(matches!(
      plane
        .verify_domain(other_tid, other_dom.domain_id, 20)
        .await,
      Err(Error::Conflict)
    ));
    assert!(
      !plane
        .release_domain_global(other_tid, &domain)
        .await
        .expect("release mismatch")
    );
    let dkim = plane
      .get_dkim_key(tid, domain.domain_id, 0)
      .await
      .expect("get_dkim_key");
    assert_eq!(dkim.map(|k| k.domain_id), Some(domain.domain_id));
    let cb = plane
      .get_cname_base(tid, base.base_id)
      .await
      .expect("get_cname_base");
    assert_eq!(cb.map(|b| b.base_id), Some(base.base_id));
    assert!(matches!(
      plane.set_cname_base_verified(tid, 9999, true, 20).await,
      Err(Error::NotFound)
    ));
    assert!(
      !plane
        .delete_cname_base(tid, 9999)
        .await
        .expect("delete_cname_base missing")
    );
    let hip = plane.get_host_ip(tid, 1).await.expect("get_host_ip");
    assert_eq!(hip.map(|h| h.host_id), Some(1));
    assert_eq!(
      plane.list_host_ips(tid).await.expect("list_host_ips").len(),
      1
    );
    let hh = plane
      .get_host_health(tid, 1)
      .await
      .expect("get_host_health");
    assert_eq!(hh.map(|h| h.health_state), Some(HEALTH_ONLINE));
    assert_eq!(
      plane
        .list_host_health(tid)
        .await
        .expect("list_host_health")
        .len(),
      1
    );
    let ip = plane
      .get_ip_pool(tid, pool.pool_id)
      .await
      .expect("get_ip_pool");
    assert_eq!(ip.map(|p| p.pool_id), Some(pool.pool_id));
    let pm = plane
      .get_pool_member(tid, pool.pool_id, 1, 4, &[192, 0, 2, 10])
      .await
      .expect("get_pool_member");
    assert_eq!(pm.map(|m| m.weight), Some(100));
    assert_eq!(
      plane
        .list_pool_members(tid, Some(pool.pool_id))
        .await
        .expect("list_pool_members")
        .len(),
      1
    );
    assert_eq!(
      plane
        .get_v6_lease(tid, domain.domain_id, 1)
        .await
        .expect("get_v6_lease")
        .map(|l| l.state),
      Some(V6_ACTIVE)
    );
    assert_eq!(
      plane
        .get_account(tid, account.account_id)
        .await
        .expect("get_account")
        .map(|a| a.account_id),
      Some(account.account_id)
    );
    assert_eq!(
      plane
        .route_rules_of(tid, domain.domain_id)
        .await
        .expect("route_rules_of")
        .len(),
      1
    );
    assert_eq!(
      plane
        .get_outbox(tid, outbox.outbox_id)
        .await
        .expect("get_outbox")
        .map(|o| o.outbox_id),
      Some(outbox.outbox_id)
    );
    assert_eq!(plane.list_outbox(tid).await.expect("list_outbox").len(), 1);
    assert_eq!(
      plane
        .daily_quota_usage(tid, QUOTA_SCOPE_ACCOUNT, account.account_id, 10)
        .await
        .expect("daily_quota_usage"),
      1
    );
    assert_eq!(
      plane
        .get_message_meta(tid, account.account_id, 500)
        .await
        .expect("get_message_meta")
        .map(|m| m.message_id),
      None
    );
    assert_eq!(
      plane
        .list_thread_anchors(tid, account.account_id, 1)
        .await
        .expect("list_thread_anchors")
        .len(),
      0
    );

    assert_eq!(stats.commit_cnt.get(), 0);
    assert_eq!(stats.rollback_cnt.get(), stats.begin_cnt.get());
    assert_eq!(stats.active_txns.get(), 0);
    assert_eq!(stats.unclosed_drops.get(), 0);
  }));
}

#[test]
fn cascade_purge_tenant_cleans_large_tables_in_bounded_batches() {
  block_on(Box::pin(async {
    let store = CountingKvStore::new();
    let stats = Rc::clone(&store.stats);
    let plane = MailPlane::new(store, MemObjStore::new()).expect("mail plane");
    let retiring = tenant(11);
    let bystander = tenant(12);

    let (domain, _) = plane
      .create_domain(retiring, "retire-batched.example", 1, 1, 1)
      .await
      .expect("retiring domain");
    let _ = plane
      .verify_domain(retiring, domain.domain_id, 2)
      .await
      .expect("verify retiring domain");
    for idx in 0..600_u32 {
      let pat = format!("rule-{idx:04}");
      let req = RouteRuleReq {
        tenant_id: retiring,
        domain_id: domain.domain_id,
        priority: idx + 1,
        match_kind: ROUTE_EXACT,
        match_pattern: &pat,
        action: ACTION_MAILBOX,
        action_target: "owner",
        stop_on_match: true,
      };
      let _rule = plane.create_route_rule(&req).await.expect("seed rule");
    }
    let rcpt = vec![String::from("u@remote.example")];
    for idx in 0..300_u64 {
      let req = OutboxReq {
        tenant_id: retiring,
        domain_id: domain.domain_id,
        account_id: None,
        message_id: idx + 1,
        envelope_from: "owner@retire-batched.example",
        rcpt_domain: "remote.example",
        rcpt_to_li: &rcpt,
        raw_blob_ref: ObjBlobRef::default(),
        trace_id: idx + 1,
        hop_depth: 0,
        now_ms: 5,
      };
      let _task = plane.create_outbox(&req).await.expect("seed outbox");
    }

    let (keep_dom, _) = plane
      .create_domain(bystander, "keep.example", 1, 1, 1)
      .await
      .expect("bystander domain");
    let keep_acct = plane
      .create_account(&CreateAccountReq {
        tenant_id: bystander,
        domain_id: keep_dom.domain_id,
        local_part: "keeper",
        password: b"p@ssw0rd",
        principal_id: None,
        storage_quota_byte: 0,
        now_ms: 5,
      })
      .await
      .expect("bystander account");

    stats.reset();
    let removed = plane
      .cascade_purge_tenant(retiring)
      .await
      .expect("cascade purge");
    assert!(
      removed >= 903,
      "expected >= 903 removed rows, got {removed}"
    );
    assert!(
      stats.max_scan_limit.get() <= 256,
      "cascade purge must bound scans to 256 rows, observed {}",
      stats.max_scan_limit.get()
    );
    assert!(
      stats.commit_cnt.get() >= 7,
      "expected >= 7 batch commits across domains, 600 rules and 300 outbox rows, got {}",
      stats.commit_cnt.get()
    );
    assert_eq!(stats.active_txns.get(), 0);
    assert_eq!(stats.unclosed_drops.get(), 0);

    // Idempotent second pass deletes nothing.
    let second_pass = plane
      .cascade_purge_tenant(retiring)
      .await
      .expect("idempotent second pass");
    assert_eq!(second_pass, 0);
    assert_eq!(
      plane
        .find_domain_global("retire-batched.example")
        .await
        .expect("global released"),
      None
    );
    assert_eq!(
      plane
        .get_account(bystander, keep_acct.account_id)
        .await
        .expect("bystander intact")
        .map(|a| a.account_id),
      Some(keep_acct.account_id)
    );
  }));
}
