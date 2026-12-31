//! GV2_35 Slice 2B tests: forward quota deduction and outbox creation commit atomically
//! inside one `KvRelTxn` with zero quota leak on object write or transaction stage/commit failures.

use core::{
  future::Future,
  hint::spin_loop,
  net::{IpAddr, Ipv6Addr, SocketAddr},
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::error::Error as StdError;

use anydb_mail_core::{
  ACTION_FORWARD, DkimKeyring, Error as MailCoreErr, MS_PER_UTC_DAY, MailAllocCategory, MailPlane,
  OutboxReq, QUOTA_MEMBER_DOMAIN, QUOTA_SCOPE_DOMAIN, QUOTA_SCOPE_FORWARD, QUOTA_SCOPE_GROUP,
  QUOTA_SCOPE_TENANT, ROUTE_EXACT, RouteRuleReq, UpsertQuotaGroupReq, blob_ref, forward_object_key,
  placement_for_size,
};
use anydb_mail_server::{Error, InboundTxReq, MailServer, MailServerConfig, RouteOutcome};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{ListPageReq, ObjKey, ObjStore, PutCond};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoErr, ProtoResult};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{EngineId, TenantId};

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

#[derive(Clone, Copy, Default)]
struct NoopEmitter;

impl EventEmitSpi for NoopEmitter {
  fn has_rules(&self, _tenant_id: TenantId, _engine_id: EngineId, _is_sys: bool) -> bool {
    false
  }

  fn stage_in_txn<S: EventTxnSink>(
    &self,
    _sink: &mut S,
    _ctx: &TriggerCtx,
    _req: &EventStageReq<'_>,
  ) -> ProtoResult<usize> {
    Ok(0)
  }
}

#[derive(Clone, Copy, Default)]
struct FailingEmitter;

impl EventEmitSpi for FailingEmitter {
  fn has_rules(&self, _tenant_id: TenantId, _engine_id: EngineId, _is_sys: bool) -> bool {
    true
  }

  fn stage_in_txn<S: EventTxnSink>(
    &self,
    _sink: &mut S,
    _ctx: &TriggerCtx,
    _req: &EventStageReq<'_>,
  ) -> ProtoResult<usize> {
    Err(ProtoErr::EmitFailed("injected outbox stage failure".into()))
  }
}

fn peer_v6() -> SocketAddr {
  SocketAddr::new(
    IpAddr::V6(Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, 0x35)),
    2525,
  )
}

async fn setup_forward_plane(
  tenant_raw: u64,
) -> Result<(TenantId, u64, u64, MailPlane<MemKvStore, MemObjStore>), Box<dyn StdError>> {
  let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new())?
    .with_dkim_keyring(DkimKeyring::with_key(1, [0x35_u8; 32]));
  let tid = TenantId::new(tenant_raw).ok_or("non-zero tenant")?;
  let pool = plane
    .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
    .await?;
  let (dom, _) = plane
    .create_domain(tid, "atomic-fwd.example", 0, pool.pool_id, 1)
    .await?;
  plane.verify_domain(tid, dom.domain_id, 2).await?;
  let grp = plane
    .upsert_quota_group(&UpsertQuotaGroupReq {
      tenant_id: tid,
      group_id: None,
      group_name: "atomic-fwd-group",
      daily_send_limit: 20,
      daily_send_byte_limit: 0,
      daily_forward_limit: 5,
      burst_per_min: 1,
      reset_tz_offset_min: 0,
      enabled: true,
      now_ms: 3,
    })
    .await?;
  plane
    .assign_quota_group(tid, QUOTA_MEMBER_DOMAIN, dom.domain_id, grp.group_id, 4)
    .await?;
  plane
    .allow_forward_dest(tid, "dest@outside.example", false, 5)
    .await?;
  plane
    .create_route_rule(&RouteRuleReq {
      tenant_id: tid,
      domain_id: dom.domain_id,
      priority: 1,
      match_kind: ROUTE_EXACT,
      match_pattern: "fwd",
      action: ACTION_FORWARD,
      action_target: "dest@outside.example",
      stop_on_match: true,
    })
    .await?;
  Ok((tid, dom.domain_id, grp.group_id, plane))
}

#[test]
fn gv2_35_stage_failure_rolls_back_forward_quota_and_burst_atomically()
-> Result<(), Box<dyn StdError>> {
  block_on(Box::pin(async {
    let (tid, dom_id, grp_id, plane) = setup_forward_plane(601).await?;
    let day0 = 10 * MS_PER_UTC_DAY;

    let fail_srv =
      MailServer::try_with_parts(plane.clone(), MailServerConfig::default(), FailingEmitter)?
        .with_bucket_resource_id(1);
    let route_ctx = match fail_srv
      .route_recipient("fwd@atomic-fwd.example", day0)
      .await?
    {
      RouteOutcome::Accept(ctx) => ctx,
      other => return Err(format!("expected Accept, got {other:?}").into()),
    };

    let mut tx_fail = fail_srv.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.orig.example",
      sender: "s@orig.example",
      rcpt_li: vec![("fwd@atomic-fwd.example".to_owned(), route_ctx.clone())],
      tls_used: true,
    });
    fail_srv.append_chunk(
      &mut tx_fail,
      b"From: <s@orig.example>\r\nSubject: rollback\r\n\r\nbody",
    )?;
    if fail_srv.commit_tx_at(tx_fail, day0 + 1).await.is_ok() {
      return Err("injected stage failure must abort dispatch_forward".into());
    }

    for (scope, scope_id) in [
      (QUOTA_SCOPE_FORWARD, grp_id),
      (QUOTA_SCOPE_GROUP, grp_id),
      (QUOTA_SCOPE_DOMAIN, dom_id),
      (QUOTA_SCOPE_TENANT, tid.get()),
    ] {
      let row = plane.daily_quota_record(tid, scope, scope_id, day0).await?;
      assert_eq!(row.forward_cnt, 0, "scope {scope} forward_cnt leaked");
      assert_eq!(row.sent_cnt, 0, "scope {scope} sent_cnt leaked");
      assert_eq!(row.sent_byte, 0, "scope {scope} sent_byte leaked");
    }
    assert!(plane.list_outbox(tid).await?.is_empty());
    assert!(
      plane
        .obj()
        .list_page(&ListPageReq::prefix("", 100))
        .await?
        .item_li
        .is_empty()
    );

    // Burst window (burst_per_min=1) was also rolled back, so immediate healthy retry succeeds.
    let ok_srv =
      MailServer::try_with_parts(plane.clone(), MailServerConfig::default(), NoopEmitter)?
        .with_bucket_resource_id(1);
    let mut tx_ok = ok_srv.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.orig.example",
      sender: "s@orig.example",
      rcpt_li: vec![("fwd@atomic-fwd.example".to_owned(), route_ctx)],
      tls_used: true,
    });
    ok_srv.append_chunk(
      &mut tx_ok,
      b"From: <s@orig.example>\r\nSubject: ok\r\n\r\nbody",
    )?;
    ok_srv.commit_tx_at(tx_ok, day0 + 2).await?;

    let fwd_row = plane
      .daily_quota_record(tid, QUOTA_SCOPE_FORWARD, grp_id, day0)
      .await?;
    assert_eq!(fwd_row.forward_cnt, 1);
    assert_eq!(plane.list_outbox(tid).await?.len(), 1);
    Ok(())
  }))
}

#[test]
fn gv2_35_obj_put_and_txn_conflict_failures_leave_zero_quota_delta() -> Result<(), Box<dyn StdError>>
{
  block_on(Box::pin(async {
    let (tid, dom_id, grp_id, plane) = setup_forward_plane(602).await?;
    let day0 = 12 * MS_PER_UTC_DAY;

    // 1. Pre-seed expected outbox object key (outbox_id=1 on fresh allocator) to trigger PutCond::if_absent failure.
    let clash_key = ObjKey::parse(&forward_object_key(tid.get(), 1))?;
    let _ = plane
      .obj()
      .put(&clash_key, b"occupied", PutCond::if_absent())
      .await?;

    let srv = MailServer::try_with_parts(plane.clone(), MailServerConfig::default(), NoopEmitter)?
      .with_bucket_resource_id(1);
    let route_ctx = match srv.route_recipient("fwd@atomic-fwd.example", day0).await? {
      RouteOutcome::Accept(ctx) => ctx,
      other => return Err(format!("expected Accept, got {other:?}").into()),
    };
    let mut tx_obj_fail = srv.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.orig.example",
      sender: "s@orig.example",
      rcpt_li: vec![("fwd@atomic-fwd.example".to_owned(), route_ctx)],
      tls_used: true,
    });
    srv.append_chunk(
      &mut tx_obj_fail,
      b"From: <s@orig.example>\r\nSubject: obj-fail\r\n\r\nbody",
    )?;
    let obj_err = match srv.commit_tx_at(tx_obj_fail, day0 + 1).await {
      Ok(_) => return Err("object if_absent conflict must fail dispatch_forward".into()),
      Err(err) => err,
    };
    assert!(matches!(obj_err, Error::Obj(_)));

    // 2. Direct create_forward_outbox_with_quota_and_id stage error rolls back quota + outbox row.
    let outbox_id = plane.alloc_id(MailAllocCategory::Outbox).await?;
    let raw_key = forward_object_key(tid.get(), outbox_id);
    let target_li = vec!["dest@outside.example".to_owned()];
    let direct_res = plane
      .create_forward_outbox_with_quota_and_id(
        outbox_id,
        1,
        128,
        &OutboxReq {
          tenant_id: tid,
          domain_id: dom_id,
          account_id: None,
          message_id: 0,
          envelope_from: "s@orig.example",
          rcpt_domain: "outside.example",
          rcpt_to_li: &target_li,
          raw_blob_ref: blob_ref(1, &raw_key, b"payload", placement_for_size(7)),
          trace_id: 99,
          hop_depth: 1,
          now_ms: day0 + 2,
        },
        |_writer, _outbox| Err::<(), MailCoreErr>(MailCoreErr::Conflict),
      )
      .await;
    assert!(matches!(direct_res, Err(MailCoreErr::Conflict)));

    for (scope, scope_id) in [
      (QUOTA_SCOPE_FORWARD, grp_id),
      (QUOTA_SCOPE_GROUP, grp_id),
      (QUOTA_SCOPE_DOMAIN, dom_id),
      (QUOTA_SCOPE_TENANT, tid.get()),
    ] {
      let row = plane.daily_quota_record(tid, scope, scope_id, day0).await?;
      assert_eq!(
        row.forward_cnt, 0,
        "scope {scope} forward_cnt must remain 0"
      );
      assert_eq!(row.sent_cnt, 0, "scope {scope} sent_cnt must remain 0");
      assert_eq!(row.sent_byte, 0, "scope {scope} sent_byte must remain 0");
    }
    assert!(plane.list_outbox(tid).await?.is_empty());
    Ok(())
  }))
}
