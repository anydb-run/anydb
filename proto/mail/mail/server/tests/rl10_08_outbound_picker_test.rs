//! Regression tests for `RL10_08`: `MailSourcePicker` cancellation/concurrency
//! safety, exact `(domain_norm, ip)` cache keys, and outcome error tracking.

use core::{
  cell::Cell,
  future::Future,
  hint::spin_loop,
  net::IpAddr,
  pin::{Pin, pin},
  task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
};
use std::{net::SocketAddr, rc::Rc};

use anydb_mail_core::{
  DkimKeyring, MailPlane, SCOPE_PLATFORM_DEFAULT, V6_ACTIVE, V6_RETIRED, V6LeaseRecord,
};
use anydb_mail_route::{Ipv6PrefixCfg, MailIpConfig, apply_ip_config, complete_recovery};
use anydb_mail_server::{MailSourcePicker, SrcIpBounceReq};
use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_rel::{RelKey, RelRow, RelTxn, ShardKey};
use anydb_spi_type::{DatabaseId, DeadlineMs, Epoch, HlcTs, SchemaId, TenantId};
use hio_conn::{DialContext, DialOutcome, SourceIpPickerSpi};

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

async fn setup_hosts<S: KvStore + Clone>(
  plane: &MailPlane<S, MemObjStore>,
  tid: TenantId,
) -> (u64, u64, u64) {
  let base = plane
    .create_cname_base(
      TenantId::ROOT,
      "mail.base.test",
      SCOPE_PLATFORM_DEFAULT,
      true,
      1,
    )
    .await
    .expect("base");
  let pool = plane
    .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
    .await
    .expect("pool");
  let (domain, _) = plane
    .create_domain(tid, "alpha.example", base.base_id, pool.pool_id, 2)
    .await
    .expect("alpha domain");
  plane
    .verify_domain(tid, domain.domain_id, 3)
    .await
    .expect("verify alpha");

  let cfg_h1 = MailIpConfig {
    host_name: "mx1".to_owned(),
    weight: 100,
    warmup_started_ms: None,
    pool_li: vec!["default".to_owned()],
    ipv4_li: vec![[198, 51, 100, 1]],
    ipv6_prefix_li: vec![Ipv6PrefixCfg {
      prefix: [0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 1],
      prefix_len: 64,
      iface: "eth0".to_owned(),
      ip6_arpa_delegated: true,
      enable_ndppd: false,
    }],
  };
  let cfg_h2 = MailIpConfig {
    host_name: "mx2".to_owned(),
    weight: 1,
    warmup_started_ms: None,
    pool_li: vec!["default".to_owned()],
    ipv4_li: vec![[198, 51, 100, 2]],
    ipv6_prefix_li: vec![Ipv6PrefixCfg {
      prefix: [0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 2],
      prefix_len: 64,
      iface: "eth0".to_owned(),
      ip6_arpa_delegated: true,
      enable_ndppd: false,
    }],
  };
  apply_ip_config(plane, TenantId::ROOT, 1, &cfg_h1, 10)
    .await
    .expect("apply h1");
  complete_recovery(plane, TenantId::ROOT, 1, true, true, 11)
    .await
    .expect("online h1");
  apply_ip_config(plane, TenantId::ROOT, 2, &cfg_h2, 10)
    .await
    .expect("apply h2");
  complete_recovery(plane, TenantId::ROOT, 2, true, true, 11)
    .await
    .expect("online h2");
  (base.base_id, pool.pool_id, domain.domain_id)
}

fn prefix_tag(ip: IpAddr) -> u16 {
  match ip {
    IpAddr::V6(v6) => v6.segments()[3],
    IpAddr::V4(_) => 0,
  }
}

#[test]
fn rl10_08_cancel_and_concurrent_picks_preserve_warmup_and_error_reporting() {
  block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let plane = Rc::new(
      MailPlane::new(kv.clone(), MemObjStore::new())
        .expect("plane")
        .with_dkim_keyring(DkimKeyring::with_key(1, [0x21_u8; 32])),
    );
    let tid_a = TenantId::new(10).expect("tid a");
    let tid_b = TenantId::new(11).expect("tid b");
    let (base_id, pool_id, alpha_id) = setup_hosts(&plane, tid_a).await;

    let (beta_dom, _) = plane
      .create_domain(tid_b, "beta.example", base_id, pool_id, 2)
      .await
      .expect("beta domain");
    plane
      .verify_domain(tid_b, beta_dom.domain_id, 3)
      .await
      .expect("verify beta");

    let picker = MailSourcePicker::new(Rc::clone(&plane));
    let now_ms = anydb_mail_core::current_ms();
    picker.register_warmup(1, now_ms);

    let target = SocketAddr::from(([0x20, 0x01, 0x0d, 0xb8, 0, 0, 9, 9], 25));
    let ctx_alpha = DialContext {
      target_host: "mx.remote.test",
      target_addr: target,
      sender_domain: "alpha.example",
      attempt: 0,
    };

    // Exhaust day-0 warmup cap (100 sends) on host 1 across one full WRR cycle (100:1);
    // once host 1 hits 100 sends, every subsequent pick must switch to host 2.
    let mut host1_picks = 0_u32;
    for _ in 0..101 {
      let picked = picker
        .pick_source(&ctx_alpha)
        .await
        .expect("warmup pick")
        .expect("some ip");
      if prefix_tag(picked) == 1 {
        host1_picks += 1;
      }
    }
    assert_eq!(host1_picks, 100);
    let switched = picker
      .pick_source(&ctx_alpha)
      .await
      .expect("post-cap pick")
      .expect("host 2");
    assert_eq!(prefix_tag(switched), 2);

    // Concurrent pick_source futures serialize via LocalRouterMutex without losing warmup caps.
    let (res_a, res_b) = {
      let mut f1 = pin!(picker.pick_source(&ctx_alpha));
      let mut f2 = pin!(picker.pick_source(&ctx_alpha));
      let mut cx = Context::from_waker(Waker::noop());
      let mut out_a = None;
      let mut out_b = None;
      while out_a.is_none() || out_b.is_none() {
        if out_a.is_none()
          && let Poll::Ready(res) = f1.as_mut().poll(&mut cx)
        {
          out_a = Some(res);
        }
        if out_b.is_none()
          && let Poll::Ready(res) = f2.as_mut().poll(&mut cx)
        {
          out_b = Some(res);
        }
      }
      (out_a.expect("a"), out_b.expect("b"))
    };
    let ip_a = res_a.expect("concurrent a").expect("ip a");
    let ip_b = res_b.expect("concurrent b").expect("ip b");
    assert_eq!(prefix_tag(ip_a), 2);
    assert_eq!(prefix_tag(ip_b), 2);

    // Exact (domain_norm, ip) lookup isolates per-tenant leases and surfaces outcome commit errors.
    let beta_ctx = DialContext {
      sender_domain: "beta.example",
      ..ctx_alpha
    };
    let ip_beta = picker
      .pick_source(&beta_ctx)
      .await
      .expect("beta pick")
      .expect("beta ip");
    assert_ne!(ip_beta, ip_a);
    let _ = picker
      .report_bounce_for_src_ip(&SrcIpBounceReq {
        sender_domain: "alpha.example",
        src_ip: ip_a,
        smtp_code: Some(550),
        enhanced_code: Some("5.7.25"),
        diagnostic: "reverse DNS verification failed",
        now_ms: now_ms + 50,
      })
      .await
      .expect("bounce report");
    let lease_alpha = plane
      .get_v6_lease(tid_a, alpha_id, 2)
      .await
      .expect("lease a")
      .expect("alpha host 2 lease");
    assert_eq!(lease_alpha.state, V6_RETIRED);
    let lease_beta = plane
      .get_v6_lease(tid_b, beta_dom.domain_id, 2)
      .await
      .expect("lease b")
      .expect("beta host 2 lease");
    assert_eq!(lease_beta.state, V6_ACTIVE);

    // Remove beta's V6LeaseRecord so report_outcome fails persistence and records error diagnostics.
    {
      let lease_key = lease_beta.key();
      let mut txn = plane
        .rel()
        .begin(
          tid_b,
          DatabaseId::new(1),
          SchemaId::new(1),
          V6LeaseRecord::TABLE,
        )
        .await
        .expect("begin lease remove");
      txn
        .delete(
          V6LeaseRecord::TABLE,
          &ShardKey::from_u64(tid_b.get()),
          &lease_key.to_handle(),
        )
        .await
        .expect("delete lease");
      txn.commit().await.expect("commit lease remove");
    }
    picker
      .report_outcome(&beta_ctx, Some(ip_beta), DialOutcome::Timeout)
      .await;
    assert_eq!(picker.outcome_err_cnt(), 1);
    let diag = picker.last_outcome_err().expect("outcome error recorded");
    assert!(diag.contains("beta.example"));
  }));
}

fn counting_waker(wake_cnt: &Rc<Cell<usize>>) -> Waker {
  unsafe fn clone_waker(ptr: *const ()) -> RawWaker {
    // SAFETY: `ptr` was produced by `Rc::into_raw` and remains valid until `drop_waker`.
    unsafe { Rc::increment_strong_count(ptr.cast::<Cell<usize>>()) };
    RawWaker::new(ptr, &VTABLE)
  }

  unsafe fn wake_waker(ptr: *const ()) {
    // SAFETY: `ptr` holds one strong reference owned by this `RawWaker`.
    let rc = unsafe { Rc::from_raw(ptr.cast::<Cell<usize>>()) };
    rc.set(rc.get().saturating_add(1));
  }

  unsafe fn wake_by_ref_waker(ptr: *const ()) {
    // SAFETY: `ptr` points to a live `Cell<usize>` whose refcount stays >= 1 during this call.
    let cnt = unsafe { &*ptr.cast::<Cell<usize>>() };
    cnt.set(cnt.get().saturating_add(1));
  }

  unsafe fn drop_waker(ptr: *const ()) {
    // SAFETY: `ptr` was produced by `Rc::into_raw` (or `increment_strong_count`).
    unsafe { drop(Rc::from_raw(ptr.cast::<Cell<usize>>())) };
  }

  static VTABLE: RawWakerVTable =
    RawWakerVTable::new(clone_waker, wake_waker, wake_by_ref_waker, drop_waker);
  let ptr = Rc::into_raw(Rc::clone(wake_cnt)).cast::<()>();
  // SAFETY: `VTABLE` upholds every `RawWakerVTable` invariant for single-core `Rc<Cell<usize>>`.
  unsafe { Waker::from_raw(RawWaker::new(ptr, &VTABLE)) }
}

struct YieldOnce {
  yielded: bool,
}

impl Future for YieldOnce {
  type Output = ();

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    if self.yielded {
      Poll::Ready(())
    } else {
      self.yielded = true;
      cx.waker().wake_by_ref();
      Poll::Pending
    }
  }
}

#[derive(Clone)]
struct YieldKvStore {
  inner: MemKvStore,
  armed: Rc<Cell<bool>>,
}

struct YieldKvTxn {
  inner: MemKvTxn,
  armed: Rc<Cell<bool>>,
}

impl KvTxn for YieldKvTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    if self.armed.replace(false) {
      YieldOnce { yielded: false }.await;
    }
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    if self.armed.replace(false) {
      YieldOnce { yielded: false }.await;
    }
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for YieldKvStore {
  type Txn = YieldKvTxn;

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
    if self.armed.replace(false) {
      YieldOnce { yielded: false }.await;
    }
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    if self.armed.replace(false) {
      YieldOnce { yielded: false }.await;
    }
    self.inner.scan_into(range, read_ts, out, deadline).await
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
    Ok(YieldKvTxn {
      inner: self.inner.begin(deadline).await?,
      armed: Rc::clone(&self.armed),
    })
  }
}

#[test]
fn rl10_08_drop_pending_pick_preserves_router_and_wakes_waiter() {
  block_on(Box::pin(async {
    let armed = Rc::new(Cell::new(false));
    let kv = YieldKvStore {
      inner: MemKvStore::new(),
      armed: Rc::clone(&armed),
    };
    let plane = Rc::new(
      MailPlane::new(kv, MemObjStore::new())
        .expect("plane")
        .with_dkim_keyring(DkimKeyring::with_key(1, [0x33_u8; 32])),
    );
    let tid = TenantId::new(20).expect("tid");
    setup_hosts(&plane, tid).await;

    let picker = MailSourcePicker::new(Rc::clone(&plane));
    let now_ms = anydb_mail_core::current_ms();
    picker.register_warmup(1, now_ms);

    let ctx = DialContext {
      target_host: "mx.remote.test",
      target_addr: SocketAddr::from(([0x20, 0x01, 0x0d, 0xb8, 0, 0, 9, 9], 25)),
      sender_domain: "alpha.example",
      attempt: 0,
    };

    // Consume 90 of the 100 day-0 warmup sends on host 1 before probing locked yield;
    // under 100:1 smooth WRR, host 2 takes 1 slot mid-cycle while host 1 takes the remaining 10.
    let mut host1_picks = 0_u32;
    let mut host2_picks = 0_u32;
    while host1_picks < 90 {
      let picked = picker
        .pick_source(&ctx)
        .await
        .expect("warmup pick")
        .expect("some ip");
      match prefix_tag(picked) {
        1 => host1_picks += 1,
        2 => host2_picks += 1,
        other => panic!("unexpected host tag {other}"),
      }
    }
    assert_eq!(host2_picks, 1);

    // Arm one deterministic yield on the first scan inside LocalRouterGuard and verify f2 blocks.
    let f2_wake_cnt = Rc::new(Cell::new(0));
    let f2_waker = counting_waker(&f2_wake_cnt);
    armed.set(true);
    let mut f1 = Box::pin(picker.pick_source(&ctx));
    let mut cx1 = Context::from_waker(Waker::noop());
    assert!(matches!(f1.as_mut().poll(&mut cx1), Poll::Pending));

    let mut f2 = Box::pin(picker.pick_source(&ctx));
    let mut cx2 = Context::from_waker(&f2_waker);
    assert!(matches!(f2.as_mut().poll(&mut cx2), Poll::Pending));

    // Cancel pending f1 mid-.await while LocalRouterGuard is held; f2 must wake immediately.
    drop(f1);
    assert!(f2_wake_cnt.get() >= 1);

    let f2_ip = f2
      .await
      .expect("woken waiter pick")
      .expect("some ip after drop");
    assert_eq!(prefix_tag(f2_ip), 1);
    host1_picks += 1;

    while host1_picks < 100 {
      let next_ip = picker
        .pick_source(&ctx)
        .await
        .expect("remaining warmup pick")
        .expect("host 1 ip");
      assert_eq!(prefix_tag(next_ip), 1);
      host1_picks += 1;
    }
    let post_cap = picker
      .pick_source(&ctx)
      .await
      .expect("post-cap pick")
      .expect("host 2 ip");
    assert_eq!(prefix_tag(post_cap), 2);
  }));
}
