//! GV4_64 per-instance `MailPlane` ownership tests for route gate and burst windows.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  hint::spin_loop,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::rc::Rc;

use anydb_mail_core::{
  ACTION_FORWARD, DkimKeyring, Error, MS_PER_UTC_DAY, MailPlane, ObjBlobRef, OutboxReq,
  QUOTA_MEMBER_DOMAIN, ROUTE_EXACT, RouteRuleReq, UpsertQuotaGroupReq,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{
  KeyRange, KvBatch, KvPair, KvResult, KvStore, ScanStatus, ShardFence, VersionedVal, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch, HlcTs, TenantId};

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

fn tid(raw: u64) -> TenantId {
  TenantId::new(raw).expect("non-zero tenant")
}

struct PauseGate {
  arm_cnt: Cell<u32>,
  released: Cell<bool>,
  waker: RefCell<Option<Waker>>,
}

impl PauseGate {
  fn new() -> Self {
    Self {
      arm_cnt: Cell::new(0),
      released: Cell::new(false),
      waker: RefCell::new(None),
    }
  }

  fn arm_after(&self, begins: u32) {
    self.arm_cnt.set(begins);
    self.released.set(false);
  }

  fn release(&self) {
    self.released.set(true);
    if let Some(waker) = self.waker.borrow_mut().take() {
      waker.wake();
    }
  }
}

struct WaitGate(Rc<PauseGate>);

impl Future for WaitGate {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    if self.0.released.get() {
      Poll::Ready(())
    } else {
      *self.0.waker.borrow_mut() = Some(cx.waker().clone());
      Poll::Pending
    }
  }
}

async fn pause_if_armed(gate: Rc<PauseGate>) {
  let remaining = gate.arm_cnt.get();
  if remaining == 0 {
    return;
  }
  let next = remaining - 1;
  gate.arm_cnt.set(next);
  if next > 0 {
    return;
  }
  WaitGate(gate).await;
}

/// `MemKvStore` wrapper that can pause the n-th transaction begin to hold async invariants.
#[derive(Clone)]
struct PauseKv {
  inner: MemKvStore,
  gate: Rc<PauseGate>,
}

impl PauseKv {
  fn new() -> (Rc<PauseGate>, Self) {
    let gate = Rc::new(PauseGate::new());
    let store = Self {
      inner: MemKvStore::new(),
      gate: Rc::clone(&gate),
    };
    (gate, store)
  }
}

impl KvStore for PauseKv {
  type Txn = <MemKvStore as KvStore>::Txn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Option<Vec<u8>>>> {
    self.inner.get(key, read_ts, deadline)
  }

  fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Option<VersionedVal>>> {
    self.inner.get_versioned(key, read_ts, deadline)
  }

  fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Vec<Option<Vec<u8>>>>> {
    self.inner.batch_get(key_li, read_ts, deadline)
  }

  fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Vec<KvPair>>> {
    self.inner.scan(range, read_ts, deadline)
  }

  fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<ScanStatus>> {
    self.inner.scan_into(range, read_ts, out, deadline)
  }

  fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<HlcTs>> {
    self.inner.write_batch(fence_li, item_li, deadline)
  }

  fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<u64>> {
    self.inner.delete_range(fence_li, start, end, deadline)
  }

  fn begin(&self, deadline: Option<DeadlineMs>) -> impl Future<Output = KvResult<Self::Txn>> {
    let gate = Rc::clone(&self.gate);
    let inner = self.inner.clone();
    async move {
      pause_if_armed(gate).await;
      inner.begin(deadline).await
    }
  }
}

fn new_plane() -> MailPlane<MemKvStore, MemObjStore> {
  MailPlane::new(MemKvStore::new(), MemObjStore::new())
    .expect("plane")
    .with_dkim_keyring(DkimKeyring::with_key(1, [0x64_u8; 32]))
}

fn new_pause_plane() -> (Rc<PauseGate>, MailPlane<PauseKv, MemObjStore>) {
  let (gate, store) = PauseKv::new();
  let plane = MailPlane::new(store, MemObjStore::new())
    .expect("pause plane")
    .with_dkim_keyring(DkimKeyring::with_key(1, [0x64_u8; 32]));
  (gate, plane)
}

fn forward_req<'a>(tenant_id: TenantId, domain_id: u64, pattern: &'a str) -> RouteRuleReq<'a> {
  RouteRuleReq {
    tenant_id,
    domain_id,
    priority: 1,
    match_kind: ROUTE_EXACT,
    match_pattern: pattern,
    action: ACTION_FORWARD,
    action_target: "dest@ext.example",
    stop_on_match: true,
  }
}

async fn create_group(
  plane: &MailPlane<MemKvStore, MemObjStore>,
  tenant_id: TenantId,
  name: &str,
  burst_per_min: u32,
  now_ms: u64,
) -> u64 {
  plane
    .upsert_quota_group(&UpsertQuotaGroupReq {
      tenant_id,
      group_id: None,
      group_name: name,
      daily_send_limit: 1_000_000,
      daily_send_byte_limit: 0,
      daily_forward_limit: 1_000_000,
      burst_per_min,
      reset_tz_offset_min: 0,
      enabled: true,
      now_ms,
    })
    .await
    .expect("quota group")
    .group_id
}

fn forward_outbox_req<'a>(
  tenant_id: TenantId,
  domain_id: u64,
  rcpt_domain: &'a str,
  rcpt_to_li: &'a [String],
  now_ms: u64,
) -> OutboxReq<'a> {
  OutboxReq {
    tenant_id,
    domain_id,
    account_id: None,
    message_id: 0,
    envelope_from: "sender@local.example",
    rcpt_domain,
    rcpt_to_li,
    raw_blob_ref: ObjBlobRef::default(),
    trace_id: 64,
    hop_depth: 1,
    now_ms,
  }
}

#[test]
fn gv4_64_route_cycle_gate_is_per_plane_and_shared_by_clones() {
  block_on(Box::pin(async {
    let (gate_a, plane_a) = new_pause_plane();
    let (_, plane_b) = new_pause_plane();
    let tenant_a = tid(640);
    let tenant_b = tid(641);

    let (dom_a, _) = plane_a
      .create_domain(tenant_a, "gate-a64.example", 0, 1, 1)
      .await
      .expect("domain a");
    plane_a
      .allow_forward_dest_by_operator(TenantId::ROOT, true, tenant_a, "dest@ext.example", 2)
      .await
      .expect("allow forward dest a");
    let (dom_b, _) = plane_b
      .create_domain(tenant_b, "gate-b64.example", 0, 1, 1)
      .await
      .expect("domain b");
    plane_b
      .allow_forward_dest_by_operator(TenantId::ROOT, true, tenant_b, "dest@ext.example", 2)
      .await
      .expect("allow forward dest b");

    let req_a = forward_req(tenant_a, dom_a.domain_id, "x");
    let req_b = forward_req(tenant_b, dom_b.domain_id, "y");
    let mut cx = Context::from_waker(Waker::noop());

    gate_a.arm_after(2);
    let mut holder = pin!(plane_a.create_route_rule(&req_a));
    assert!(
      matches!(holder.as_mut().poll(&mut cx), Poll::Pending),
      "holder must pause while owning the route-cycle gate"
    );

    let mut other = pin!(plane_b.create_route_rule(&req_b));
    let mut other_out = None;
    for _ in 0..64 {
      if let Poll::Ready(out) = other.as_mut().poll(&mut cx) {
        other_out = Some(out);
        break;
      }
    }
    assert!(
      other_out.expect("independent plane must finish").is_ok(),
      "independent MailPlane instances must not share the route-cycle gate"
    );

    let plane_a_clone = plane_a.clone();
    let req_clone = forward_req(tenant_a, dom_a.domain_id, "z");
    {
      let mut waiter = pin!(plane_a_clone.create_route_rule(&req_clone));
      assert!(
        matches!(waiter.as_mut().poll(&mut cx), Poll::Pending),
        "clones of one MailPlane must share its route-cycle gate"
      );
    }
    for _ in 0..64 {
      let mut waiter = pin!(plane_a_clone.create_route_rule(&req_clone));
      assert!(matches!(waiter.as_mut().poll(&mut cx), Poll::Pending));
    }

    gate_a.release();
    let mut holder_out = None;
    for _ in 0..64 {
      if let Poll::Ready(out) = holder.as_mut().poll(&mut cx) {
        holder_out = Some(out);
        break;
      }
    }
    assert!(
      holder_out.expect("holder must finish").is_ok(),
      "holder route rule must commit after release"
    );

    let req_after = forward_req(tenant_a, dom_a.domain_id, "w");
    let mut after = pin!(plane_a_clone.create_route_rule(&req_after));
    let mut after_out = None;
    for _ in 0..64 {
      if let Poll::Ready(out) = after.as_mut().poll(&mut cx) {
        after_out = Some(out);
        break;
      }
    }
    assert!(
      after_out
        .expect("fresh request must finish after cancelled waiters")
        .is_ok(),
      "cancelled waiters must not leak route-cycle wake slots"
    );
  }));
}

#[test]
fn gv4_64_independent_planes_isolate_burst_windows() {
  block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let plane_a = MailPlane::new(kv.clone(), obj.clone())
      .expect("plane a")
      .with_dkim_keyring(DkimKeyring::with_key(1, [0x64_u8; 32]));
    let plane_b = MailPlane::new(kv, obj)
      .expect("plane b")
      .with_dkim_keyring(DkimKeyring::with_key(1, [0x65_u8; 32]));
    let tenant_id = tid(64);
    let (dom, _) = plane_a
      .create_domain(tenant_id, "gate64.example", 0, 1, 1)
      .await
      .expect("domain");
    let grp = plane_a
      .upsert_quota_group(&UpsertQuotaGroupReq {
        tenant_id,
        group_id: None,
        group_name: "gate-burst",
        daily_send_limit: 1_000,
        daily_send_byte_limit: 0,
        daily_forward_limit: 1_000,
        burst_per_min: 1,
        reset_tz_offset_min: 0,
        enabled: true,
        now_ms: 2,
      })
      .await
      .expect("group");
    plane_a
      .assign_quota_group(
        tenant_id,
        QUOTA_MEMBER_DOMAIN,
        dom.domain_id,
        grp.group_id,
        3,
      )
      .await
      .expect("assign");

    let now_ms = 20_000 * MS_PER_UTC_DAY + 5_000;
    plane_a
      .check_and_bump_forward_quota(tenant_id, dom.domain_id, 1, 64, now_ms)
      .await
      .expect("plane a first send");
    assert!(matches!(
      plane_a
        .check_and_bump_forward_quota(tenant_id, dom.domain_id, 1, 64, now_ms + 1)
        .await,
      Err(Error::QuotaExceeded)
    ));

    // Plane B shares the store but owns an independent burst window.
    plane_b
      .check_and_bump_forward_quota(tenant_id, dom.domain_id, 1, 64, now_ms + 2)
      .await
      .expect("plane b first send");
    assert!(matches!(
      plane_b
        .check_and_bump_forward_quota(tenant_id, dom.domain_id, 1, 64, now_ms + 3)
        .await,
      Err(Error::QuotaExceeded)
    ));

    // Clones of one plane keep sharing its burst window.
    let plane_a_clone = plane_a.clone();
    assert!(matches!(
      plane_a_clone
        .check_and_bump_forward_quota(tenant_id, dom.domain_id, 1, 64, now_ms + 4)
        .await,
      Err(Error::QuotaExceeded)
    ));
  }));
}

#[test]
fn gv4_64_rollback_preserves_existing_burst_timestamps() {
  block_on(Box::pin(async {
    let plane = new_plane();
    let tenant_id = tid(164);
    let t0 = 20_100 * MS_PER_UTC_DAY + 5_000;
    let (dom, _) = plane
      .create_domain(tenant_id, "rollback64.example", 0, 1, t0)
      .await
      .expect("domain");
    let group_id = create_group(&plane, tenant_id, "rollback-burst", 3, t0).await;
    plane
      .assign_quota_group(tenant_id, QUOTA_MEMBER_DOMAIN, dom.domain_id, group_id, t0)
      .await
      .expect("assign");

    plane
      .check_and_bump_forward_quota(tenant_id, dom.domain_id, 1, 64, t0)
      .await
      .expect("first existing burst event");
    plane
      .check_and_bump_forward_quota(tenant_id, dom.domain_id, 1, 64, t0)
      .await
      .expect("second existing burst event");

    let rcpt = [String::from("dest@ext.example")];
    let outbox_req =
      forward_outbox_req(tenant_id, dom.domain_id, "ext.example", &rcpt, t0 + 30_000);
    assert!(matches!(
      plane
        .create_forward_outbox_with_quota_and_id(9_001, 1, 64, &outbox_req, |_, _| {
          Err::<(), Error>(Error::Conflict)
        })
        .await,
      Err(Error::Conflict)
    ));

    // The two original events keep `t0` as their timestamp instead of being
    // replayed at `t0 + 30_000`, so they expire at `t0 + 60_000`.
    assert!(matches!(
      plane
        .check_and_bump_forward_quota(tenant_id, dom.domain_id, 3, 64, t0 + 59_999)
        .await,
      Err(Error::QuotaExceeded)
    ));
    plane
      .check_and_bump_forward_quota(tenant_id, dom.domain_id, 3, 64, t0 + 60_000)
      .await
      .expect("original burst window expires at t0 + 60_000 ms");
  }));
}

#[test]
fn gv4_64_rollback_preserves_heap_burst_stamps() {
  block_on(Box::pin(async {
    let plane = new_plane();
    let tenant_id = tid(165);
    let t0 = 20_200 * MS_PER_UTC_DAY + 5_000;
    let (dom, _) = plane
      .create_domain(tenant_id, "heap64.example", 0, 1, t0)
      .await
      .expect("domain");
    let group_id = create_group(&plane, tenant_id, "heap-burst", 32, t0).await;
    plane
      .assign_quota_group(tenant_id, QUOTA_MEMBER_DOMAIN, dom.domain_id, group_id, t0)
      .await
      .expect("assign");

    for _ in 0..20 {
      plane
        .check_and_bump_forward_quota(tenant_id, dom.domain_id, 1, 64, t0)
        .await
        .expect("heap seed burst");
    }

    let rcpt = [String::from("dest@ext.example")];
    let outbox_req =
      forward_outbox_req(tenant_id, dom.domain_id, "ext.example", &rcpt, t0 + 30_000);
    assert!(matches!(
      plane
        .create_forward_outbox_with_quota_and_id(9_002, 5, 64, &outbox_req, |_, _| {
          Err::<(), Error>(Error::Conflict)
        })
        .await,
      Err(Error::Conflict)
    ));

    assert!(matches!(
      plane
        .check_and_bump_forward_quota(tenant_id, dom.domain_id, 32, 64, t0 + 59_999)
        .await,
      Err(Error::QuotaExceeded)
    ));
    plane
      .check_and_bump_forward_quota(tenant_id, dom.domain_id, 32, 64, t0 + 60_000)
      .await
      .expect("heap stamps expire at t0 + 60_000 ms");
  }));
}

#[test]
fn gv4_64_rollback_releases_tenant_slot() {
  block_on(Box::pin(async {
    let plane = new_plane();
    let tenant_id = tid(166);
    let t0 = 20_300 * MS_PER_UTC_DAY + 5_000;
    let (dom, _) = plane
      .create_domain(tenant_id, "slot64.example", 0, 1, t0)
      .await
      .expect("domain");

    for idx in 0..63 {
      let name = format!("slot-{idx}");
      let group_id = create_group(&plane, tenant_id, &name, 2, t0).await;
      plane
        .assign_quota_group(tenant_id, QUOTA_MEMBER_DOMAIN, dom.domain_id, group_id, t0)
        .await
        .expect("assign slot group");
      plane
        .check_and_bump_forward_quota(tenant_id, dom.domain_id, 1, 64, t0)
        .await
        .expect("seed tenant slot");
    }

    let rollback_group = create_group(&plane, tenant_id, "slot-rollback", 3, t0).await;
    plane
      .assign_quota_group(
        tenant_id,
        QUOTA_MEMBER_DOMAIN,
        dom.domain_id,
        rollback_group,
        t0,
      )
      .await
      .expect("assign rollback group");
    let rcpt = [String::from("dest@ext.example")];
    let outbox_req =
      forward_outbox_req(tenant_id, dom.domain_id, "ext.example", &rcpt, t0 + 30_000);
    assert!(matches!(
      plane
        .create_forward_outbox_with_quota_and_id(9_003, 1, 64, &outbox_req, |_, _| {
          Err::<(), Error>(Error::Conflict)
        })
        .await,
      Err(Error::Conflict)
    ));

    let fresh_group = create_group(&plane, tenant_id, "slot-fresh", 3, t0).await;
    plane
      .assign_quota_group(
        tenant_id,
        QUOTA_MEMBER_DOMAIN,
        dom.domain_id,
        fresh_group,
        t0,
      )
      .await
      .expect("assign fresh group");
    plane
      .check_and_bump_forward_quota(tenant_id, dom.domain_id, 1, 64, t0 + 40_000)
      .await
      .expect("fresh group reserves the released tenant slot");
  }));
}
