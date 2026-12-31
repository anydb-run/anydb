//! EM1_03 integration tests: 5 mail usage settlement points over per-core SPSC rings,
//! R03 `usage_delta` / `usage_rollup` persistence under `EngineId::MAIL`, cross-DB/snapshot
//! read consistency, and parent-child tenant subtree aggregation with sibling/parent isolation.
#![cfg(all(feature = "role-sql", feature = "mail_send"))]

#[path = "pg_tenant_support/mod.rs"]
mod support;

use core::{
  future::Future,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  time::Duration,
};
use std::{
  error,
  io::{BufRead, BufReader, Write},
  net::{TcpListener, TcpStream},
  rc::Rc,
  result::Result as StdResult,
  thread::sleep as std_sleep,
};

use anydb_base::{OrgId, RoleId, TimeoutBudget, TimeoutCeiling};
use anydb_mail_core::{
  ACTION_FORWARD, ACTION_MAILBOX, CreateAccountReq, DkimKeyring, MailPlane,
  MailQuotaGroupMemberRecord, QUOTA_MEMBER_DOMAIN, ROUTE_EXACT, RouteRuleReq, forward_object_key,
};
use anydb_mail_server::{
  AttemptOutcome, AuthReport, DmarcPolicyAction, Error as MailSrvErr, InboundAuthInput,
  InboundAuthSpi, InboundTxReq, LocalAuthVerifier, MAIL_USAGE_HOUR_MS, MailOutboxScheduler,
  MailPrincipal, MailRouteCtx, MailServer, MailServerConfig, MailUsageBatch, MailUsageDelta,
  MailUsagePoint, MailUsageSink, OutboxAttemptCompleteReq, RouteOutcome, SchedulerCfg, SubmitTxReq,
  collect_tenant_subtree, flush_mail_usage_batch, fold_delta_into_batch, fold_mail_usage_to_rollup,
  query_mail_usage_scoped, query_mail_usage_subtree,
};
use anydb_mock_kv::{
  MemKvStore,
  spi::{MockKvCluster, ScopedMemKvStore},
};
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_pg_engine::{
  AnyDbConfig, CreateRoleSpec, EmbedSqlSession, EngineCtx, PgModule, SharedEngineCfg,
  auth::try_auth_lookup,
};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_rel_sys::{USAGE_SUBJECT_MAIL_DOMAIN, USAGE_SUBJECT_MAIL_GROUP, USAGE_SUBJECT_TENANT};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_obj::{ObjKey, ObjStore};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoResult};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::{
  CAP_TENANT_ADMIN, CapMask, CreateChildReq, TenantMeta, TriggerCtx, sys_table_id,
};
use anydb_spi_type::{DatabaseId, EngineId, EngineMask, SchemaId, TenantId};
use anydb_srv::service::{
  MailUsageFoldState, PreloadedServices, PreloadedSpawnOpt, fold_sealed_mail_usage,
  init_root_mail_base, spawn_core_services_preloaded,
};
use anydb_tenant::TenantPlane;
use anydb_usage::{
  GRANULARITY_LIFETIME, all_colocated_range, decode_usage_delta_row, decode_usage_rollup_row,
};
use hio::{Runtime, spawn_blocking};
use hio_chan::{LocalRx, LocalTx, spsc};
use hio_sync::AbortSource;
use ihash::{HashMap, HashMapExt};

type TestResult = StdResult<(), Box<dyn error::Error>>;
type TestEngine = Rc<EngineCtx<ScopedMemKvStore, support::TestPlane>>;
type TestSess = EmbedSqlSession<ScopedMemKvStore, support::TestPlane>;
type DeltaRx = LocalRx<spsc::Ring<MailUsageDelta>>;
type TestMailSrv<V, U> = MailServer<MemKvStore, MemObjStore, NoopEmitter, V, U>;

fn run_rt<F: Future<Output = TestResult>>(fut: F) -> TestResult {
  Runtime::new()?.block_on(Box::pin(fut))
}

#[derive(Clone, Copy, Default)]
struct NoopEmitter;
impl EventEmitSpi for NoopEmitter {
  fn has_rules(&self, _: TenantId, _: EngineId, _: bool) -> bool {
    false
  }
  fn stage_in_txn<S: EventTxnSink>(
    &self,
    _: &mut S,
    _: &TriggerCtx,
    _: &EventStageReq<'_>,
  ) -> ProtoResult<usize> {
    Ok(0)
  }
}

#[derive(Clone, Copy, Default)]
struct RejectDmarcVerifier;
impl InboundAuthSpi for RejectDmarcVerifier {
  async fn verify(&self, _: SocketAddr, _: &str, _: &str, _: &[u8]) -> u16 {
    0
  }
  async fn verify_report(&self, _: &InboundAuthInput<'_>) -> AuthReport {
    let mut rep = AuthReport::unverified();
    rep.dmarc_action = DmarcPolicyAction::Reject;
    rep
  }
}

#[derive(Clone)]
struct CoreRingSink(Rc<LocalTx<spsc::Ring<MailUsageDelta>>>);
impl MailUsageSink for CoreRingSink {
  fn record(&self, delta: MailUsageDelta) {
    if !delta.is_zero() {
      let _ = self.0.try_send(delta);
    }
  }
}

fn pass_through_local_ring(rx: &DeltaRx) -> StdResult<MailUsageBatch, Box<dyn error::Error>> {
  let (ltx, lrx) = spsc::bounded_local_async::<MailUsageBatch>(4);
  let mut batch = MailUsageBatch::default();
  while let Ok(d) = rx.try_recv() {
    fold_delta_into_batch(&mut batch, &d);
  }
  ltx.try_send(batch).map_err(|_| "local ring full")?;
  Ok(lrx.try_recv().map_err(|_| "local ring empty")?)
}

fn mk_srv<V: InboundAuthSpi, U: MailUsageSink>(
  p: &MailPlane<MemKvStore, MemObjStore>,
  v: V,
  u: U,
) -> StdResult<TestMailSrv<V, U>, Box<dyn error::Error>> {
  Ok(
    MailServer::try_with_parts(p.clone(), MailServerConfig::default(), NoopEmitter)?
      .with_bucket_resource_id(1)
      .with_verifier(v)
      .with_usage_sink(u),
  )
}

async fn assert_kv_mail<B: KvStore>(
  kv: &B,
  is_rollup: bool,
  ts: u64,
  tid: TenantId,
  ids: (u64, u64),
  exp: Option<(u64, u64, u64)>,
) -> TestResult {
  let target = if is_rollup {
    sys_table_id::USAGE_ROLLUP.get()
  } else {
    sys_table_id::USAGE_DELTA.get()
  };
  let range = all_colocated_range();
  let start = range.begin.as_key().unwrap_or_default();
  let end = range.end.as_key().unwrap_or_default();
  let mut map = HashMap::new();
  for p in kv
    .scan(&KeyRange::forward(start, end, usize::MAX), None, None)
    .await?
  {
    let ok_tbl = p.key.len() >= 19
      && p.key[0] == b's'
      && p.key[1] == 8
      && p.key[18] == b'r'
      && p.key[10..18].try_into().ok().map(u64::from_be_bytes) == Some(target);
    if !ok_tbl {
      continue;
    }
    if is_rollup {
      let r = decode_usage_rollup_row(&p.key, &p.val)?;
      if r.engine_id == EngineId::MAIL.get()
        && r.granularity == GRANULARITY_LIFETIME
        && r.tenant_id == tid.get()
      {
        map.insert(
          (r.subject_kind, r.subject_id),
          (r.req_cnt, r.in_byte, r.out_byte),
        );
      }
    } else {
      let r = decode_usage_delta_row(&p.key, &p.val)?;
      if r.engine_id == EngineId::MAIL.get() && r.hour_ts == ts && r.tenant_id == tid.get() {
        map.insert(
          (r.subject_kind, r.subject_id),
          (r.req_cnt, r.in_byte, r.out_byte),
        );
      }
    }
  }
  match exp {
    None => assert!(map.is_empty()),
    Some(v) => {
      for pair in [
        (USAGE_SUBJECT_TENANT, tid.get()),
        (USAGE_SUBJECT_MAIL_DOMAIN, ids.0),
        (USAGE_SUBJECT_MAIL_GROUP, ids.1),
      ] {
        assert_eq!(map.get(&pair), Some(&v));
      }
    }
  }
  Ok(())
}

async fn add_rule(
  plane: &MailPlane<MemKvStore, MemObjStore>,
  tid: TenantId,
  domain_id: u64,
  spec: (u32, &str, u8, &str),
) -> TestResult {
  plane
    .create_route_rule(&RouteRuleReq {
      tenant_id: tid,
      domain_id,
      priority: spec.0,
      match_kind: ROUTE_EXACT,
      match_pattern: spec.1,
      action: spec.2,
      action_target: spec.3,
      stop_on_match: true,
    })
    .await?;
  Ok(())
}

async fn seed_mail_domain_inbox(
  plane: &MailPlane<MemKvStore, MemObjStore>,
  tid: TenantId,
  domain: &str,
  base_id: u64,
  group_id: u64,
) -> StdResult<(u64, u64), Box<dyn error::Error>> {
  let (dom, _) = plane.create_domain(tid, domain, base_id, 1, 12).await?;
  plane.verify_domain(tid, dom.domain_id, 13).await?;
  plane.dkim_rotate_immediate(tid, dom.domain_id, 14).await?;
  let acct = plane
    .create_account(&CreateAccountReq {
      tenant_id: tid,
      domain_id: dom.domain_id,
      local_part: "inbox",
      password: b"pass",
      principal_id: Some(1),
      storage_quota_byte: 4 * 1024 * 1024,
      now_ms: 15,
    })
    .await?;
  add_rule(
    plane,
    tid,
    dom.domain_id,
    (1, "inbox", ACTION_MAILBOX, &acct.account_id.to_string()),
  )
  .await?;
  if group_id > 0 {
    let mut gtxn = plane
      .rel()
      .begin(
        tid,
        DatabaseId::new(1),
        SchemaId::new(1),
        MailQuotaGroupMemberRecord::TABLE,
      )
      .await?;
    MailQuotaGroupMemberRecord::put(
      &mut gtxn,
      &MailQuotaGroupMemberRecord {
        tenant_id: tid.get(),
        member_kind: QUOTA_MEMBER_DOMAIN,
        member_id: dom.domain_id,
        group_id,
        created_ms: 4,
      },
    )
    .await?;
    gtxn.commit().await?;
    plane
      .allow_forward_dest_by_operator(TenantId::ROOT, true, tid, "fwd@external.example", 6)
      .await?;
    add_rule(
      plane,
      tid,
      dom.domain_id,
      (2, "fwd", ACTION_FORWARD, "fwd@external.example"),
    )
    .await?;
  }
  Ok((dom.domain_id, acct.account_id))
}

async fn send_inbound<V: InboundAuthSpi, U: MailUsageSink>(
  srv: &MailServer<MemKvStore, MemObjStore, NoopEmitter, V, U>,
  rcpt: &str,
  ctx: MailRouteCtx,
  raw: &[u8],
  now_ms: u64,
) -> StdResult<String, MailSrvErr> {
  let mut tx = srv.begin_inbound_tx(InboundTxReq {
    peer: SocketAddr::from(([127, 0, 0, 1], 2525)),
    helo: "mx.ext.example",
    sender: "sender@ext.example",
    rcpt_li: vec![(rcpt.to_owned(), ctx)],
    tls_used: true,
  });
  srv.append_chunk(&mut tx, raw)?;
  srv.commit_tx_at(tx, now_ms).await
}

async fn submit_and_complete<U: MailUsageSink>(
  srv: &MailServer<MemKvStore, MemObjStore, NoopEmitter, LocalAuthVerifier, U>,
  prin: &MailPrincipal,
  rcpt: &str,
  ok: bool,
  now_ms: u64,
) -> StdResult<u64, Box<dyn error::Error>> {
  let mut tx = srv.begin_submit_tx(SubmitTxReq {
    peer: SocketAddr::from(([127, 0, 0, 1], 2525)),
    helo: "client.local",
    sender: &prin.mailbox,
    rcpt_li: vec![rcpt.to_owned()],
    principal: prin.clone(),
    tls_used: true,
  });
  let from = format!("From: <{}>\r\n", prin.mailbox);
  srv.append_chunk(&mut tx, from.as_bytes())?;
  srv.append_chunk(&mut tx, b"Subject: out\r\n\r\nhello out\r\n")?;
  let ob_id: u64 = srv.commit_tx_at(tx, now_ms).await?.parse()?;
  let mut sched = MailOutboxScheduler::new(SchedulerCfg {
    shard_bucket: (ob_id % 64) as u16,
    host_id: 1,
    lease_ms: 30_000,
    max_retry: 2,
    base_backoff_ms: 100,
    max_backoff_ms: 1_000,
  });
  let tick = srv
    .tick_outbox_and_bounce(&mut sched, prin.tenant_id, now_ms + 1)
    .await?;
  let leased = tick
    .claimed
    .iter()
    .find(|c| c.record.outbox_id == ob_id)
    .ok_or("missing leased")?;
  let size = leased.record.raw_blob_ref().map_or(0, |b| b.size_byte);
  let outcome = if ok {
    AttemptOutcome::Delivered
  } else {
    AttemptOutcome::Permanent
  };
  let smtp_code = Some(if ok { 250 } else { 550 });
  let err_code = if ok { 0 } else { 550 };
  srv
    .complete_outbox_attempt(
      &mut sched,
      &OutboxAttemptCompleteReq {
        tenant_id: prin.tenant_id,
        leased,
        outcome,
        smtp_code,
        enhanced_code: None,
        diagnostic: "done",
        err_code,
        mx_host: Some("mx.dest.example"),
        src_ip: None,
        orig_headers: None,
        now_ms: now_ms + 2,
      },
    )
    .await?;
  Ok(size)
}

async fn exec_ok(
  session: &mut TestSess,
  sql: &str,
) -> StdResult<Vec<Vec<String>>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|d| format!("sql `{sql}` ({}): {}", d.sqlstate, d.message))?;
  let Some(ExecOutput::RowSet(b)) = out.into_iter().next() else {
    return Ok(Vec::new());
  };
  Ok(
    b.row_li
      .into_iter()
      .map(|r| {
        r.iter()
          .map(|c| {
            c.map(|v| String::from_utf8_lossy(v).into_owned())
              .unwrap_or_default()
          })
          .collect()
      })
      .collect(),
  )
}

async fn seed_sess(
  engine: &TestEngine,
  org_name: &str,
  db_name: &str,
  role_name: &str,
) -> StdResult<(TenantMeta, TestSess), Box<dyn error::Error>> {
  let (org, db, role) = engine
    .seed(org_name, db_name, role_name, TimeoutCeiling::default())
    .await?;
  let sess = EmbedSqlSession::new(
    Rc::clone(engine),
    try_auth_lookup(org.clone(), db, role)?.identity,
  );
  Ok((org, sess))
}

async fn mk_db_admin_sess(
  engine: &TestEngine,
  org: &TenantMeta,
  db_name: &str,
  role_name: &str,
) -> StdResult<TestSess, Box<dyn error::Error>> {
  let db = engine
    .ensure_database(OrgId::new(org.tenant_id), db_name, RoleId::new(1))
    .await?;
  let role = engine
    .create_role(CreateRoleSpec::login(
      OrgId::new(org.tenant_id),
      db.db_id,
      role_name,
      true,
      CapMask::from_raw(CAP_TENANT_ADMIN),
      None,
    ))
    .await?;
  Ok(EmbedSqlSession::new(
    Rc::clone(engine),
    try_auth_lookup(org.clone(), db, role)?.identity,
  ))
}

async fn mk_child(
  tp: &support::TestPlane,
  parent: TenantId,
  name: &str,
) -> StdResult<(TenantMeta, TenantId), Box<dyn error::Error>> {
  let meta = tp
    .create_child(CreateChildReq {
      caller: TenantId::ROOT,
      parent_id: parent,
      name,
      route_slug: None,
      requested: None,
      timeout: None,
    })
    .await?;
  Ok((
    meta.clone(),
    TenantId::new(meta.tenant_id).ok_or("child tid")?,
  ))
}

fn put_s(b: &mut MailUsageBatch, tid: TenantId, sc: (u64, u64), v: (u64, u64, u64), hr: u64) {
  fold_delta_into_batch(
    b,
    &MailUsageDelta {
      tenant_id: tid,
      domain_id: sc.0,
      quota_group_id: sc.1,
      point: if v.1 > 0 {
        MailUsagePoint::InboundAccept
      } else {
        MailUsagePoint::OutboundSuccess
      },
      msg_cnt: v.0,
      in_byte: v.1,
      out_byte: v.2,
      now_ms: MAIL_USAGE_HOUR_MS * hr + 100,
    },
  );
}

fn send_smtp_accept_and_reject(port: u16, ok_rcpt: &str, bad_rcpt: &str) -> StdResult<(), String> {
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
  let s = (0..80)
    .find_map(|_| {
      TcpStream::connect(addr).ok().or_else(|| {
        std_sleep(Duration::from_millis(25));
        None
      })
    })
    .ok_or("smtp timeout")?;
  s.set_read_timeout(Some(Duration::from_secs(3)))
    .map_err(|e| e.to_string())?;
  let (mut w, mut r) = (s.try_clone().map_err(|e| e.to_string())?, BufReader::new(s));
  let mut reply = || -> StdResult<String, String> {
    let (mut out, mut line) = (String::new(), String::new());
    while r.read_line(&mut line).map_err(|e| e.to_string())? > 0 {
      let cont = line.len() >= 4 && line.as_bytes()[3] == b'-';
      out.push_str(&line);
      line.clear();
      if !cont {
        return Ok(out);
      }
    }
    Err(String::from("EOF"))
  };
  if !reply()?.starts_with("220 ") {
    return Err(String::from("bad greeting"));
  }
  for (cmd, pfx) in [
    ("EHLO em1-03.test\r\n", "250"),
    ("MAIL FROM:<s@ext.test>\r\n", "250"),
    (&format!("RCPT TO:<{bad_rcpt}>\r\n"), "550"),
    ("RSET\r\n", "250"),
    ("MAIL FROM:<s@ext.test>\r\n", "250"),
    (&format!("RCPT TO:<{ok_rcpt}>\r\n"), "250"),
    ("DATA\r\n", "354"),
    (
      "From: <s@ext.test>\r\nSubject: em1_03\r\n\r\nhi\r\n.\r\n",
      "250",
    ),
    ("QUIT\r\n", "221"),
  ] {
    w.write_all(cmd.as_bytes()).map_err(|e| e.to_string())?;
    if !reply()?.starts_with(pfx) {
      return Err(format!("cmd `{}` bad reply", cmd.trim()));
    }
  }
  Ok(())
}

#[test]
fn em1_03_five_settlement_points_and_per_core_ring_flush() -> TestResult {
  run_rt(async {
    let kv = MemKvStore::new();
    let plane = MailPlane::new(kv.clone(), MemObjStore::new())?
      .with_dkim_keyring(DkimKeyring::with_key(1, [0x42_u8; 32]));
    let tid = TenantId::new(101).ok_or("tid")?;
    plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await?;
    let group_id = 501_u64;
    let (dom_id, acct_id) =
      seed_mail_domain_inbox(&plane, tid, "alpha.example", 0, group_id).await?;
    let ((tx0, rx0), (tx1, rx1)) = (
      spsc::bounded_local_async::<MailUsageDelta>(128),
      spsc::bounded_local_async::<MailUsageDelta>(128),
    );
    let (c0_sink, c1_sink) = (CoreRingSink(Rc::new(tx0)), CoreRingSink(Rc::new(tx1)));
    let srv0 = mk_srv(&plane, LocalAuthVerifier, c0_sink.clone())?;
    let srv_dmarc = mk_srv(&plane, RejectDmarcVerifier, c0_sink)?;
    let srv1 = mk_srv(&plane, LocalAuthVerifier, c1_sink)?;
    let now_ms = MAIL_USAGE_HOUR_MS * 100 + 5_000;
    let RouteOutcome::Accept(actx) = srv0.route_recipient("inbox@alpha.example", now_ms).await?
    else {
      return Err("accept".into());
    };
    let raw_acc = b"From: a@ext.example\r\nSubject: a\r\n\r\nhi\r\n";
    let raw_dm = b"From: s@ext.example\r\nSubject: r\r\n\r\nno\r\n";
    let raw_fwd = b"From: f@ext.example\r\nSubject: f\r\n\r\nfwd\r\n";
    let _ = send_inbound(&srv0, "inbox@alpha.example", actx.clone(), raw_acc, now_ms).await?;
    let nobody = srv0.route_recipient("nobody@alpha.example", now_ms).await?;
    assert!(matches!(nobody, RouteOutcome::PermFail { code: 550, .. }));
    let dmarc = send_inbound(&srv_dmarc, "inbox@alpha.example", actx, raw_dm, now_ms).await;
    assert!(matches!(dmarc, Err(MailSrvErr::DmarcRejected)));
    let prin = MailPrincipal {
      tenant_id: tid,
      domain_id: dom_id,
      account_id: acct_id,
      principal_id: None,
      mailbox: String::from("inbox@alpha.example"),
    };
    let ok_bytes = submit_and_complete(&srv1, &prin, "ok@dest.example", true, now_ms).await?;
    let bnc_bytes =
      submit_and_complete(&srv1, &prin, "bad@dest2.example", false, now_ms + 10).await?;
    let RouteOutcome::Accept(fctx) = srv1.route_recipient("fwd@alpha.example", now_ms).await?
    else {
      return Err("fwd".into());
    };
    let fwd_out = send_inbound(&srv1, "fwd@alpha.example", fctx, raw_fwd, now_ms + 20).await?;
    let fwd_id: u64 = fwd_out.parse().map_err(|_| "fwd outbox id")?;
    let hr = now_ms / MAIL_USAGE_HOUR_MS;
    assert_kv_mail(&kv, false, hr, tid, (dom_id, group_id), None).await?;
    let b0 = pass_through_local_ring(&rx0)?;
    let b1 = pass_through_local_ring(&rx1)?;
    // `ForwardSuccess` bills the outbound payload after loop headers and the ARC set are prepended.
    let fwd_key = ObjKey::parse(&forward_object_key(tid.get(), fwd_id))?;
    let fwd_payload = plane.obj().get(&fwd_key).await?.data;
    let fwd_text = String::from_utf8_lossy(&fwd_payload);
    assert!(fwd_payload.len() > raw_fwd.len() && fwd_text.contains("ARC-Seal:"));
    assert!(fwd_text.contains("X-AnyDB-Loop:"));
    let exp_in = (raw_acc.len() + raw_dm.len()) as u64;
    let exp_out = ok_bytes + bnc_bytes + (fwd_payload.len() as u64);
    let c0 = b0.values().next().copied().unwrap_or_default();
    let c1 = b1.values().next().copied().unwrap_or_default();
    assert_eq!((c0.req_cnt, c0.in_byte, c0.out_byte), (3, exp_in, 0));
    assert_eq!((c1.req_cnt, c1.in_byte, c1.out_byte), (3, 0, exp_out));
    flush_mail_usage_batch(&kv, &b0).await?;
    flush_mail_usage_batch(&kv, &b1).await?;
    let expect = Some((6_u64, exp_in, exp_out));
    assert_kv_mail(&kv, false, hr, tid, (dom_id, group_id), expect).await?;
    assert_eq!(fold_mail_usage_to_rollup(&kv, hr + 1).await?, 3);
    assert_kv_mail(&kv, false, hr, tid, (dom_id, group_id), None).await?;
    assert_kv_mail(&kv, true, 0, tid, (dom_id, group_id), expect).await?;
    let r = query_mail_usage_subtree(&kv, tid).await?;
    assert!(r.total.req_cnt == 6 && r.total.delta_req_cnt == 0 && r.total.rollup_req_cnt == 6);
    Ok(())
  })
}

#[path = "em1_03_mail_usage_test/part2.rs"]
mod part2;
