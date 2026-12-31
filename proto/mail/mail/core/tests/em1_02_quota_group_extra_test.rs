//! Extra EM1_02 integration coverage: concurrent shared-group accounting, UTC lazy
//! day rollover, and atomic rollback across all four quota limit classes.

use core::{
  cell::Cell,
  future::{Future, poll_fn},
  hint::spin_loop,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::rc::Rc;

use anydb_mail_core::{
  CreateAccountReq, DkimKeyring, Error, MS_PER_UTC_DAY, MailPlane, OutboundMessageInput,
  QUOTA_MEMBER_DOMAIN, QUOTA_SCOPE_ACCOUNT, QUOTA_SCOPE_DOMAIN, QUOTA_SCOPE_GROUP,
  QUOTA_SCOPE_TENANT, UpsertQuotaGroupReq, group_day_bucket,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond,
  RangeSpec,
};
use anydb_spi_type::{Epoch, TenantId};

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

fn new_plane() -> MailPlane<MemKvStore, MemObjStore> {
  MailPlane::new(MemKvStore::new(), MemObjStore::new())
    .expect("plane")
    .with_dkim_keyring(DkimKeyring::with_key(1, [0x42_u8; 32]))
}

#[derive(Clone)]
struct SyncObjStore {
  inner: MemObjStore,
  barrier_cnt: Rc<Cell<usize>>,
}

impl ObjStore for SyncObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let meta = self.inner.put(key, data, cond).await?;
    let rem = self.barrier_cnt.get();
    if rem > 0 {
      self.barrier_cnt.set(rem - 1);
      let barrier = Rc::clone(&self.barrier_cnt);
      poll_fn(move |cx| {
        if barrier.get() == 0 {
          Poll::Ready(())
        } else {
          cx.waker().wake_by_ref();
          Poll::Pending
        }
      })
      .await;
    }
    Ok(meta)
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

async fn join2<A, B, F1: Future<Output = A>, F2: Future<Output = B>>(f1: F1, f2: F2) -> (A, B) {
  let mut f1 = Box::pin(f1);
  let mut f2 = Box::pin(f2);
  let mut r1: Option<A> = None;
  let mut r2: Option<B> = None;
  poll_fn(move |cx| {
    if r1.is_none()
      && let Poll::Ready(v) = f1.as_mut().poll(cx)
    {
      r1 = Some(v);
    }
    if r2.is_none()
      && let Poll::Ready(v) = f2.as_mut().poll(cx)
    {
      r2 = Some(v);
    }
    if r1.is_some() && r2.is_some() {
      Poll::Ready((r1.take().expect("r1"), r2.take().expect("r2")))
    } else {
      Poll::Pending
    }
  })
  .await
}

async fn setup_tenant_account<O: ObjStore>(
  plane: &MailPlane<MemKvStore, O>,
  tenant_raw: u64,
  domain_name: &str,
  local_part: &str,
) -> (TenantId, u64, u64) {
  let tenant_id = tid(tenant_raw);
  let (dom, _) = plane
    .create_domain(tenant_id, domain_name, 0, 1, 1)
    .await
    .expect("domain");
  let acct = plane
    .create_account(&CreateAccountReq {
      tenant_id,
      domain_id: dom.domain_id,
      local_part,
      password: b"pw",
      principal_id: None,
      storage_quota_byte: 10 * 1024 * 1024,
      now_ms: 2,
    })
    .await
    .expect("account");
  (tenant_id, dom.domain_id, acct.account_id)
}

struct GroupSpec<'a> {
  group_name: &'a str,
  daily_send_limit: u32,
  daily_send_byte_limit: u64,
  daily_forward_limit: u32,
  burst_per_min: u32,
  reset_tz_offset_min: i16,
}

async fn create_group<O: ObjStore>(
  plane: &MailPlane<MemKvStore, O>,
  tenant_id: TenantId,
  spec: GroupSpec<'_>,
  now_ms: u64,
) -> u64 {
  plane
    .upsert_quota_group(&UpsertQuotaGroupReq {
      tenant_id,
      group_id: None,
      group_name: spec.group_name,
      daily_send_limit: spec.daily_send_limit,
      daily_send_byte_limit: spec.daily_send_byte_limit,
      daily_forward_limit: spec.daily_forward_limit,
      burst_per_min: spec.burst_per_min,
      reset_tz_offset_min: spec.reset_tz_offset_min,
      enabled: true,
      now_ms,
    })
    .await
    .expect("quota group")
    .group_id
}

struct SendSpec<'a> {
  account_id: u64,
  envelope_from: &'a str,
  rcpt_to_li: &'a [String],
  raw_eml: &'a [u8],
  msg_id: &'a str,
  trace_id: u64,
}

async fn send_one<O: ObjStore>(
  plane: &MailPlane<MemKvStore, O>,
  tenant_id: TenantId,
  spec: SendSpec<'_>,
  now_ms: u64,
) -> Result<(), Error> {
  plane
    .store_outbound_message(
      tenant_id,
      spec.account_id,
      &OutboundMessageInput {
        envelope_from: spec.envelope_from,
        envelope_to_li: spec.rcpt_to_li,
        rcpt_domain: "ext.example",
        raw_eml: spec.raw_eml,
        rfc_message_id: Some(spec.msg_id),
        subject: Some("quota"),
        bucket_resource_id: 1,
        trace_id: spec.trace_id,
        hop_depth: 0,
        now_ms,
      },
    )
    .await
    .map(|_| ())
}

#[test]
fn em1_02_two_accounts_concurrently_sharing_group_never_oversend() {
  block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let barrier_cnt = Rc::new(Cell::new(0));
    let plane = MailPlane::new(
      kv,
      SyncObjStore {
        inner: MemObjStore::new(),
        barrier_cnt: Rc::clone(&barrier_cnt),
      },
    )
    .expect("plane")
    .with_dkim_keyring(DkimKeyring::with_key(1, [0x42_u8; 32]));

    let tenant_id = tid(401);
    let (dom, _) = plane
      .create_domain(tenant_id, "shared-group.example", 0, 1, 1)
      .await
      .expect("domain");
    let alice = plane
      .create_account(&CreateAccountReq {
        tenant_id,
        domain_id: dom.domain_id,
        local_part: "alice",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 10 * 1024 * 1024,
        now_ms: 2,
      })
      .await
      .expect("alice");
    let bob = plane
      .create_account(&CreateAccountReq {
        tenant_id,
        domain_id: dom.domain_id,
        local_part: "bob",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 10 * 1024 * 1024,
        now_ms: 3,
      })
      .await
      .expect("bob");
    let group_id = create_group(
      &plane,
      tenant_id,
      GroupSpec {
        group_name: "shared-group",
        daily_send_limit: 1,
        daily_send_byte_limit: 0,
        daily_forward_limit: 0,
        burst_per_min: 0,
        reset_tz_offset_min: 0,
      },
      4,
    )
    .await;
    plane
      .assign_quota_group(tenant_id, QUOTA_MEMBER_DOMAIN, dom.domain_id, group_id, 5)
      .await
      .expect("bind domain");

    let raw = b"Subject: race\r\n\r\nbody".to_vec();
    let one = vec!["r@ext.example".to_owned()];
    let now_ms = 20 * MS_PER_UTC_DAY + 1_000;
    barrier_cnt.set(2);
    let (res_a, res_b) = join2(
      send_one(
        &plane,
        tenant_id,
        SendSpec {
          account_id: alice.account_id,
          envelope_from: "alice@shared-group.example",
          rcpt_to_li: &one,
          raw_eml: &raw,
          msg_id: "<race-a@shared-group.example>",
          trace_id: 1,
        },
        now_ms,
      ),
      send_one(
        &plane,
        tenant_id,
        SendSpec {
          account_id: bob.account_id,
          envelope_from: "bob@shared-group.example",
          rcpt_to_li: &one,
          raw_eml: &raw,
          msg_id: "<race-b@shared-group.example>",
          trace_id: 2,
        },
        now_ms,
      ),
    )
    .await;
    match (res_a, res_b) {
      (Ok(()), Err(Error::QuotaExceeded)) | (Err(Error::QuotaExceeded), Ok(())) => {}
      _ => panic!("expected exactly one success and one QuotaExceeded"),
    }

    let usage = plane
      .quota_group_usage_today(tenant_id, group_id, now_ms)
      .await
      .expect("group usage");
    assert_eq!(usage.sent_cnt, 1);
    let alice_usage = plane
      .daily_quota_usage(tenant_id, QUOTA_SCOPE_ACCOUNT, alice.account_id, now_ms)
      .await
      .expect("alice usage");
    let bob_usage = plane
      .daily_quota_usage(tenant_id, QUOTA_SCOPE_ACCOUNT, bob.account_id, now_ms)
      .await
      .expect("bob usage");
    assert_eq!(alice_usage + bob_usage, 1);
    assert_eq!(
      plane
        .daily_quota_usage(tenant_id, QUOTA_SCOPE_DOMAIN, dom.domain_id, now_ms)
        .await
        .expect("domain usage"),
      1
    );
    assert_eq!(
      plane
        .daily_quota_usage(tenant_id, QUOTA_SCOPE_TENANT, tenant_id.get(), now_ms)
        .await
        .expect("tenant usage"),
      1
    );
  }));
}

#[test]
fn em1_02_four_limit_classes_rollback_atomically_and_utc_bucket_rolls_over() {
  block_on(Box::pin(async {
    let plane = new_plane();
    let raw = b"Subject: atomic\r\n\r\nbody".to_vec();
    let raw_len = raw.len() as u64;
    let one = vec!["r@ext.example".to_owned()];
    let base = 30 * MS_PER_UTC_DAY + 1_000;

    // 1) daily_send_limit=2: third send rejected, all scopes stay at 2.
    let (tenant_a, dom_a, acct_a) =
      setup_tenant_account(&plane, 501, "send-limit.example", "alice").await;
    let grp_a = create_group(
      &plane,
      tenant_a,
      GroupSpec {
        group_name: "send-limit",
        daily_send_limit: 2,
        daily_send_byte_limit: 0,
        daily_forward_limit: 0,
        burst_per_min: 0,
        reset_tz_offset_min: 0,
      },
      5,
    )
    .await;
    plane
      .assign_quota_group(tenant_a, QUOTA_MEMBER_DOMAIN, dom_a, grp_a, 6)
      .await
      .expect("bind a");
    for i in 0..2_u64 {
      send_one(
        &plane,
        tenant_a,
        SendSpec {
          account_id: acct_a,
          envelope_from: "alice@send-limit.example",
          rcpt_to_li: &one,
          raw_eml: &raw,
          msg_id: &format!("<a-{i}@send-limit.example>"),
          trace_id: i + 1,
        },
        base + i,
      )
      .await
      .expect("send under count limit");
    }
    assert!(matches!(
      send_one(
        &plane,
        tenant_a,
        SendSpec {
          account_id: acct_a,
          envelope_from: "alice@send-limit.example",
          rcpt_to_li: &one,
          raw_eml: &raw,
          msg_id: "<a-over@send-limit.example>",
          trace_id: 3,
        },
        base + 10,
      )
      .await,
      Err(Error::QuotaExceeded)
    ));
    assert_eq!(
      plane
        .quota_group_usage_today(tenant_a, grp_a, base + 10)
        .await
        .expect("group a usage")
        .sent_cnt,
      2
    );
    for (scope, scope_id) in [
      (QUOTA_SCOPE_ACCOUNT, acct_a),
      (QUOTA_SCOPE_DOMAIN, dom_a),
      (QUOTA_SCOPE_TENANT, tenant_a.get()),
    ] {
      assert_eq!(
        plane
          .daily_quota_usage(tenant_a, scope, scope_id, base + 10)
          .await
          .expect("scope a usage"),
        2
      );
    }

    // 2) daily_send_byte_limit=2*raw_len: third send rejected without partial byte/count leak.
    let (tenant_b, dom_b, acct_b) =
      setup_tenant_account(&plane, 502, "byte-limit.example", "bob").await;
    let grp_b = create_group(
      &plane,
      tenant_b,
      GroupSpec {
        group_name: "byte-limit",
        daily_send_limit: 0,
        daily_send_byte_limit: raw_len * 2,
        daily_forward_limit: 0,
        burst_per_min: 0,
        reset_tz_offset_min: 0,
      },
      5,
    )
    .await;
    plane
      .assign_quota_group(tenant_b, QUOTA_MEMBER_DOMAIN, dom_b, grp_b, 6)
      .await
      .expect("bind b");
    for i in 0..2_u64 {
      send_one(
        &plane,
        tenant_b,
        SendSpec {
          account_id: acct_b,
          envelope_from: "bob@byte-limit.example",
          rcpt_to_li: &one,
          raw_eml: &raw,
          msg_id: &format!("<b-{i}@byte-limit.example>"),
          trace_id: i + 1,
        },
        base + i,
      )
      .await
      .expect("send under byte limit");
    }
    assert!(matches!(
      send_one(
        &plane,
        tenant_b,
        SendSpec {
          account_id: acct_b,
          envelope_from: "bob@byte-limit.example",
          rcpt_to_li: &one,
          raw_eml: &raw,
          msg_id: "<b-over@byte-limit.example>",
          trace_id: 3,
        },
        base + 10,
      )
      .await,
      Err(Error::QuotaExceeded)
    ));
    let usage_b = plane
      .quota_group_usage_today(tenant_b, grp_b, base + 10)
      .await
      .expect("group b usage");
    assert_eq!(usage_b.sent_cnt, 2);
    assert_eq!(usage_b.sent_byte, raw_len * 2);
    let tenant_b_row = plane
      .daily_quota_record(tenant_b, QUOTA_SCOPE_TENANT, tenant_b.get(), base + 10)
      .await
      .expect("tenant b row");
    assert_eq!(tenant_b_row.sent_cnt, 2);
    assert_eq!(tenant_b_row.sent_byte, raw_len * 2);

    // 3) daily_forward_limit=2: third forward rejected and domain/tenant/group all stay at 2.
    let (tenant_c, dom_c, _) =
      setup_tenant_account(&plane, 503, "forward-limit.example", "carol").await;
    let grp_c = create_group(
      &plane,
      tenant_c,
      GroupSpec {
        group_name: "forward-limit",
        daily_send_limit: 0,
        daily_send_byte_limit: 0,
        daily_forward_limit: 2,
        burst_per_min: 0,
        reset_tz_offset_min: 0,
      },
      5,
    )
    .await;
    plane
      .assign_quota_group(tenant_c, QUOTA_MEMBER_DOMAIN, dom_c, grp_c, 6)
      .await
      .expect("bind c");
    for i in 0..2_u64 {
      plane
        .check_and_bump_forward_quota(tenant_c, dom_c, 1, raw_len, base + i)
        .await
        .expect("forward under limit");
    }
    assert!(matches!(
      plane
        .check_and_bump_forward_quota(tenant_c, dom_c, 1, raw_len, base + 10)
        .await,
      Err(Error::QuotaExceeded)
    ));
    let usage_c = plane
      .quota_group_usage_today(tenant_c, grp_c, base + 10)
      .await
      .expect("group c usage");
    assert_eq!(usage_c.forward_cnt, 2);
    assert_eq!(usage_c.sent_byte, raw_len * 2);
    for (scope, scope_id) in [
      (QUOTA_SCOPE_DOMAIN, dom_c),
      (QUOTA_SCOPE_TENANT, tenant_c.get()),
    ] {
      let row = plane
        .daily_quota_record(tenant_c, scope, scope_id, base + 10)
        .await
        .expect("scope c row");
      assert_eq!(row.forward_cnt, 2);
      assert_eq!(row.sent_byte, raw_len * 2);
    }

    // 4) burst_per_min=2: third send rejects and rolls back daily counters; 60s later succeeds.
    let (tenant_d, dom_d, acct_d) =
      setup_tenant_account(&plane, 504, "burst-limit.example", "dave").await;
    let grp_d = create_group(
      &plane,
      tenant_d,
      GroupSpec {
        group_name: "burst-limit",
        daily_send_limit: 0,
        daily_send_byte_limit: 0,
        daily_forward_limit: 0,
        burst_per_min: 2,
        reset_tz_offset_min: 0,
      },
      5,
    )
    .await;
    plane
      .assign_quota_group(tenant_d, QUOTA_MEMBER_DOMAIN, dom_d, grp_d, 6)
      .await
      .expect("bind d");
    let burst_base = base + 100_000;
    for i in 0..2_u64 {
      send_one(
        &plane,
        tenant_d,
        SendSpec {
          account_id: acct_d,
          envelope_from: "dave@burst-limit.example",
          rcpt_to_li: &one,
          raw_eml: &raw,
          msg_id: &format!("<d-{i}@burst-limit.example>"),
          trace_id: i + 1,
        },
        burst_base + i * 1_000,
      )
      .await
      .expect("send under burst limit");
    }
    assert!(matches!(
      send_one(
        &plane,
        tenant_d,
        SendSpec {
          account_id: acct_d,
          envelope_from: "dave@burst-limit.example",
          rcpt_to_li: &one,
          raw_eml: &raw,
          msg_id: "<d-over@burst-limit.example>",
          trace_id: 3,
        },
        burst_base + 2_000,
      )
      .await,
      Err(Error::QuotaExceeded)
    ));
    for (scope, scope_id) in [
      (QUOTA_SCOPE_ACCOUNT, acct_d),
      (QUOTA_SCOPE_DOMAIN, dom_d),
      (QUOTA_SCOPE_GROUP, grp_d),
      (QUOTA_SCOPE_TENANT, tenant_d.get()),
    ] {
      assert_eq!(
        plane
          .daily_quota_usage(tenant_d, scope, scope_id, burst_base + 2_000)
          .await
          .expect("scope d usage"),
        2
      );
    }
    send_one(
      &plane,
      tenant_d,
      SendSpec {
        account_id: acct_d,
        envelope_from: "dave@burst-limit.example",
        rcpt_to_li: &one,
        raw_eml: &raw,
        msg_id: "<d-recover@burst-limit.example>",
        trace_id: 4,
      },
      burst_base + 62_000,
    )
    .await
    .expect("burst window recovered");
    assert_eq!(
      plane
        .quota_group_usage_today(tenant_d, grp_d, burst_base + 62_000)
        .await
        .expect("group d usage")
        .sent_cnt,
      3
    );

    // 5) UTC lazy rollover resets the group bucket without any background task.
    let (tenant_e, dom_e, acct_e) =
      setup_tenant_account(&plane, 505, "utc-rollover.example", "erin").await;
    let grp_e = create_group(
      &plane,
      tenant_e,
      GroupSpec {
        group_name: "utc-rollover",
        daily_send_limit: 1,
        daily_send_byte_limit: 0,
        daily_forward_limit: 0,
        burst_per_min: 0,
        reset_tz_offset_min: 0,
      },
      5,
    )
    .await;
    plane
      .assign_quota_group(tenant_e, QUOTA_MEMBER_DOMAIN, dom_e, grp_e, 6)
      .await
      .expect("bind e");
    let day0 = 70 * MS_PER_UTC_DAY + 10;
    let day1 = 71 * MS_PER_UTC_DAY + 10;
    assert_ne!(group_day_bucket(day0, 0), group_day_bucket(day1, 0));
    send_one(
      &plane,
      tenant_e,
      SendSpec {
        account_id: acct_e,
        envelope_from: "erin@utc-rollover.example",
        rcpt_to_li: &one,
        raw_eml: &raw,
        msg_id: "<e-0@utc-rollover.example>",
        trace_id: 1,
      },
      day0,
    )
    .await
    .expect("send day0");
    assert!(matches!(
      send_one(
        &plane,
        tenant_e,
        SendSpec {
          account_id: acct_e,
          envelope_from: "erin@utc-rollover.example",
          rcpt_to_li: &one,
          raw_eml: &raw,
          msg_id: "<e-over@utc-rollover.example>",
          trace_id: 2,
        },
        day0 + 5,
      )
      .await,
      Err(Error::QuotaExceeded)
    ));
    send_one(
      &plane,
      tenant_e,
      SendSpec {
        account_id: acct_e,
        envelope_from: "erin@utc-rollover.example",
        rcpt_to_li: &one,
        raw_eml: &raw,
        msg_id: "<e-1@utc-rollover.example>",
        trace_id: 3,
      },
      day1,
    )
    .await
    .expect("send day1");
    let usage_e = plane
      .quota_group_usage_today(tenant_e, grp_e, day1)
      .await
      .expect("group e usage");
    assert_eq!(usage_e.day_bucket, group_day_bucket(day1, 0));
    assert_eq!(usage_e.sent_cnt, 1);
    assert_eq!(
      plane
        .daily_quota_usage(tenant_e, QUOTA_SCOPE_TENANT, tenant_e.get(), day1)
        .await
        .expect("tenant e usage"),
      1
    );
  }));
}
