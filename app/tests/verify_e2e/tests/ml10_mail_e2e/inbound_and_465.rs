//! Additional ML10 gate E2E tests covering SMTPS 465 implicit TLS + DKIM,
//! PTR-invalid fallback to the public IPv4 pool, and Inbound25 loop protection.

use core::{
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
  pin::pin,
  time::Duration,
};
use std::{
  net::TcpListener as StdTcpListener,
  rc::Rc,
  sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
    mpsc::{self, TryRecvError},
  },
  thread,
  time::Instant,
};

use anydb_mail_core::{HEALTH_ONLINE, HostHealthRecord, IpPoolMemberRecord};
use anydb_net::Shutdown;
use anydb_spi_type::TenantId;
use anydb_srv::{
  role::{CompiledRoleMask, validate_node_roles},
  server::{
    node_kv::{NodeKvBootOpts, boot_node_kv_with_mesh},
    node_obj::boot_node_obj,
  },
  service::{
    AUTH_MASK_DKIM_PASS, DnsAuthVerifier, HostIpRecord, InboundAuthInput, InboundAuthSpi,
    MailPlane, MailSourcePicker,
  },
};
use hio::{Either, Runtime, select, time::sleep};
use hio_conn::{DialContext, SourceIpPickerSpi};

use super::{
  DirGuard, PG_DATABASE, PG_PASSWORD, PG_USER, free_tcp_port,
  inbound_465_harness::{
    ImplicitTlsSmtpClient, OnboardDomainOpts, Submit465GatewayCfg, ensure_default_pool, err_str,
    gateway_daemon_cfg, now_epoch_ms, onboard_domain_and_account, smtp_deliver_raw,
    spawn_storage_node, spawn_submit_465_gateway, write_gateway_mail_conf,
  },
  submit_wire, unique_dir, wait_pg_scalar, wire,
};

/// Requests sent to the gateway thread driving the mail source picker test.
enum PtrReq {
  /// Run one source pick.
  Pick,
  /// Toggle IPv6 PTR readiness on host 1 through the internal mail plane.
  SetPtr(bool),
  /// Stop the picker loop.
  Stop,
}

#[test]
fn ml10_submit_465_implicit_tls_auth_plain_and_dkim_e2e() {
  // Disable `mail/ip.nt` on the storage node so it does not race with the gateway's
  // `send_direct` relay to claim `TenantId::ROOT` `OUTBOX_PENDING`.
  let mut storage = spawn_storage_node("ml10_465_store", vec![free_tcp_port()], false);
  let gw_dir = DirGuard(unique_dir("ml10_465_gw"));
  let submit_port = free_tcp_port();
  let submit_addr = SocketAddr::from(([127, 0, 0, 1], submit_port));
  let sink_listener = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind sink");
  let sink_addr = sink_listener.local_addr().expect("sink addr");
  let sink_handle = thread::spawn(move || submit_wire::run_smtp_sink_once(sink_listener));

  write_gateway_mail_conf(&gw_dir.0, submit_port).expect("write gw mail conf");
  let dns_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), storage.dns_port);
  let domain_name = String::from("submit465.ml10.example");
  let local_part = String::from("alice");
  let password = String::from("smtps-465-secret");
  let sink_rcpt = String::from("bob@sink.ml10.example");

  let (gw, _tid, domain_id) = spawn_submit_465_gateway(Submit465GatewayCfg {
    conf_dir: gw_dir.0.clone(),
    peer1: storage.peer_addr,
    submit_addr,
    dns_addr,
    sink_addr,
    sink_rcpt: sink_rcpt.clone(),
    root_base: storage.root_base.clone(),
    domain_name: domain_name.clone(),
    local_part: local_part.clone(),
    password: password.clone(),
  })
  .expect("boot submit 465 gateway");

  let domain_row = wait_pg_scalar(
    storage.pg_addr,
    PG_USER,
    PG_PASSWORD,
    PG_DATABASE,
    &format!("SELECT domain_id FROM anydb.mail_domain WHERE domain_norm = '{domain_name}'"),
    Duration::from_secs(10),
  );
  assert_eq!(domain_row.as_deref(), Some(domain_id.to_string().as_str()));

  let (ehlo_caps, bad_auth_code, submit_code, quit_code) = Runtime::new()
    .expect("client runtime")
    .block_on(Box::pin(async {
      let mut client = ImplicitTlsSmtpClient::connect(submit_addr, "anydb.local")
        .await
        .expect("implicit TLS connect");
      let (banner_code, banner_text) = client.read_reply().await.expect("465 banner");
      assert_eq!(banner_code, 220, "unexpected 465 banner: {banner_text}");

      let (ehlo_code, ehlo_caps) = client
        .cmd(b"EHLO client.ml10.example\r\n")
        .await
        .expect("EHLO");
      assert_eq!(ehlo_code, 250, "unexpected EHLO reply: {ehlo_caps}");

      let bad_b64 =
        wire::base64_encode(format!("\0{local_part}@{domain_name}\0wrong-pw").as_bytes());
      let (bad_auth_code, bad_auth_msg) = client
        .cmd(format!("AUTH PLAIN {bad_b64}\r\n").as_bytes())
        .await
        .expect("bad AUTH PLAIN");
      assert_eq!(bad_auth_code, 535, "expected 535, got: {bad_auth_msg}");

      let ok_b64 =
        wire::base64_encode(format!("\0{local_part}@{domain_name}\0{password}").as_bytes());
      let (ok_auth_code, ok_auth_msg) = client
        .cmd(format!("AUTH PLAIN {ok_b64}\r\n").as_bytes())
        .await
        .expect("valid AUTH PLAIN");
      assert_eq!(ok_auth_code, 235, "expected 235, got: {ok_auth_msg}");

      let (mail_code, _) = client
        .cmd(format!("MAIL FROM:<{local_part}@{domain_name}>\r\n").as_bytes())
        .await
        .expect("MAIL FROM");
      assert_eq!(mail_code, 250);

      let (rcpt_code, _) = client
        .cmd(format!("RCPT TO:<{sink_rcpt}>\r\n").as_bytes())
        .await
        .expect("RCPT TO");
      assert_eq!(rcpt_code, 250);

      let (data_code, _) = client.cmd(b"DATA\r\n").await.expect("DATA");
      assert_eq!(data_code, 354);

      let msg = format!(
        "From: <{local_part}@{domain_name}>\r\n\
         To: <{sink_rcpt}>\r\n\
         Subject: ML10 465 implicit TLS DKIM test\r\n\
         Message-ID: <ml10-465@submit465.ml10.example>\r\n\
         \r\n\
         hello over implicit tls 465\r\n.\r\n"
      );
      let (submit_code, submit_msg) = client.cmd(msg.as_bytes()).await.expect("DATA dot");
      assert_eq!(submit_code, 250, "submit failed: {submit_msg}");

      let (quit_code, _) = client.cmd(b"QUIT\r\n").await.expect("QUIT");
      (ehlo_caps, bad_auth_code, submit_code, quit_code)
    }));

  assert!(ehlo_caps.contains("AUTH") && ehlo_caps.contains("PLAIN"));
  assert!(!ehlo_caps.contains("STARTTLS"));
  assert_eq!(bad_auth_code, 535);
  assert_eq!(submit_code, 250);
  assert_eq!(quit_code, 221);

  let raw_delivered = sink_handle
    .join()
    .expect("join sink")
    .expect("receive delivered message");
  let delivered_text = String::from_utf8_lossy(&raw_delivered);
  assert!(
    delivered_text.contains("DKIM-Signature:"),
    "expected DKIM-Signature header in delivered mail:\n{delivered_text}"
  );

  let auth_report = Runtime::new()
    .expect("verify runtime")
    .block_on(Box::pin(async {
      let verifier = DnsAuthVerifier::new(submit_wire::LiveUdpDns {
        port: storage.dns_port,
      });
      verifier
        .verify_report(&InboundAuthInput {
          peer: SocketAddr::from(([127, 0, 0, 1], 465)),
          helo: "mx-gw.ml10.example",
          sender: &format!("{local_part}@{domain_name}"),
          raw_eml: &raw_delivered,
        })
        .await
    }));
  assert_ne!(auth_report.mask & AUTH_MASK_DKIM_PASS, 0);
  assert!(
    auth_report
      .dkim_passed_domains
      .iter()
      .any(|dom| dom == &domain_name)
  );

  gw.stop_and_join().expect("stop 465 gateway");
  let status = storage.child.terminate_and_reap(Duration::from_secs(60));
  assert!(status.success(), "storage node exit failed: {status:?}");
}

#[test]
fn ml10_ptr_invalid_falls_back_to_public_ipv4_pool_e2e() {
  let mut storage = spawn_storage_node("ml10_ptr_store", vec![free_tcp_port()], true);
  let gw_dir = DirGuard(unique_dir("ml10_ptr_gw"));
  let dummy_port = free_tcp_port();
  write_gateway_mail_conf(&gw_dir.0, dummy_port).expect("write gw conf");

  let cfg = gateway_daemon_cfg(2, gw_dir.0.clone(), storage.peer_addr);
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");
  let domain_name = String::from("ptrfallback.ml10.example");
  let root_base = storage.root_base.clone();
  let pg_addr = storage.pg_addr;

  let (tx_req, rx_req) = mpsc::channel::<PtrReq>();
  let (tx_res, rx_res) = mpsc::channel::<Result<(Option<IpAddr>, u64), String>>();
  let stop = Arc::new(AtomicBool::new(false));
  let stop_flag = Arc::clone(&stop);

  let join = thread::Builder::new()
    .name(String::from("ml10_ptr_gw"))
    .stack_size(16 * 1024 * 1024)
    .spawn(move || -> Result<(), String> {
      let gw_stop = Shutdown::new();
      Runtime::new().map_err(err_str)?.block_on(Box::pin(async {
        let (obj_opt, mut obj_listeners) = boot_node_obj(&cfg, roles, 0, &gw_stop)
          .await
          .map_err(err_str)?;
        let (kv_opt, mut kv_listeners) = boot_node_kv_with_mesh(
          &cfg,
          roles,
          NodeKvBootOpts {
            node_id: 2,
            core_idx: 0,
            obj: obj_opt.clone(),
            mesh: None,
          },
          &gw_stop,
        )
        .await
        .map_err(err_str)?;
        let obj = obj_opt.ok_or_else(|| String::from("missing obj"))?;
        let kv = kv_opt.ok_or_else(|| String::from("missing kv"))?;
        let mail_plane = Rc::new(MailPlane::new(kv.clone(), obj).map_err(err_str)?);

        let pool_id = ensure_default_pool(&mail_plane, now_epoch_ms()).await?;
        let (_tid, _dom_id) = onboard_domain_and_account(
          kv,
          &mail_plane,
          OnboardDomainOpts {
            tenant_name: Some("ml10_ptr_org"),
            domain_name: &domain_name,
            local_part: "alice",
            password: "ptr-pw",
            root_base: &root_base,
            with_dkim_dns: false,
          },
        )
        .await?;

        let host_rec = HostIpRecord {
          host_id: 1,
          tenant_id: TenantId::ROOT.get(),
          host_name: String::from("mx-ptr-test"),
          role_mask: 1,
          ipv4_raw: HostIpRecord::encode_ipv4_li(&[[198, 51, 100, 42]]),
          v6_prefix: Some(vec![0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 2]),
          v6_ptr_delegated: false,
          weight: 100,
          warmup_started_ms: None,
          reported_ms: now_epoch_ms(),
        };
        mail_plane
          .report_host_ip(TenantId::ROOT, &host_rec)
          .await
          .map_err(err_str)?;

        let mut pg = wire::PgConn::connect(pg_addr, PG_USER, PG_PASSWORD, PG_DATABASE)?;
        for sql in [
          String::from(
            "INSERT INTO anydb.mail_host_health (host_id, tenant_id, health_state, \
             v6_egress_ok, v6_ptr_ready, last_heartbeat_ms, last_self_check_ms, \
             last_ptr_check_ms) VALUES (1, 1, 0, true, false, 1000, 1000, 0)",
          ),
          format!(
            "INSERT INTO anydb.mail_ip_pool_member (pool_id, host_id, family_u8, addr_key, \
             tenant_id, addr_v4_raw, v6_prefix, weight, warmup_started_ms, enabled) \
             VALUES ({pool_id}, 1, 4, '\\xc633642a', 1, '\\xc633642a', NULL, 100, NULL, true)"
          ),
          format!(
            "INSERT INTO anydb.mail_ip_pool_member (pool_id, host_id, family_u8, addr_key, \
             tenant_id, addr_v4_raw, v6_prefix, weight, warmup_started_ms, enabled) \
             VALUES ({pool_id}, 1, 6, '\\x20010db800000002', 1, NULL, \
             '\\x20010db800000002', 100, NULL, true)"
          ),
        ] {
          let err = pg
            .exec(&sql)
            .expect_err("direct mail infrastructure DML must be rejected");
          assert!(err.contains("42501"), "expected 42501, got {err}");
        }
        let _ = pg.close();
        let root = TenantId::ROOT;
        mail_plane
          .put_host_health(
            root,
            &HostHealthRecord {
              host_id: 1,
              tenant_id: root.get(),
              health_state: HEALTH_ONLINE,
              v6_egress_ok: true,
              v6_ptr_ready: false,
              last_heartbeat_ms: 1000,
              last_self_check_ms: 1000,
              last_ptr_check_ms: 0,
            },
          )
          .await
          .map_err(err_str)?;
        mail_plane
          .add_pool_member(
            root,
            &IpPoolMemberRecord {
              pool_id,
              host_id: 1,
              family_u8: 4,
              addr_key: vec![0xc6, 0x33, 0x64, 0x2a],
              tenant_id: root.get(),
              addr_v4_raw: Some(vec![0xc6, 0x33, 0x64, 0x2a]),
              v6_prefix: None,
              weight: 100,
              warmup_started_ms: None,
              enabled: true,
            },
          )
          .await
          .map_err(err_str)?;
        mail_plane
          .add_pool_member(
            root,
            &IpPoolMemberRecord {
              pool_id,
              host_id: 1,
              family_u8: 6,
              addr_key: vec![0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 2],
              tenant_id: root.get(),
              addr_v4_raw: None,
              v6_prefix: Some(vec![0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 2]),
              weight: 100,
              warmup_started_ms: None,
              enabled: true,
            },
          )
          .await
          .map_err(err_str)?;

        let picker = MailSourcePicker::new(Rc::clone(&mail_plane));
        let target_v6: SocketAddr = "[2001:db8:9::1]:25".parse().map_err(err_str)?;
        let ctx = DialContext {
          target_host: "mx.remote.example",
          target_addr: target_v6,
          sender_domain: &domain_name,
          attempt: 0,
        };

        loop {
          if stop_flag.load(Ordering::Acquire) {
            gw_stop.trigger();
            break;
          }
          match rx_req.try_recv() {
            Ok(PtrReq::Pick) => {
              let picked = picker.pick_source(&ctx).await.map_err(err_str);
              let _ = tx_res.send(picked.map(|ip| (ip, picker.pick_cnt())));
            }
            Ok(PtrReq::SetPtr(ready)) => {
              let mut health = mail_plane
                .get_host_health(root, 1)
                .await
                .map_err(err_str)?
                .ok_or_else(|| String::from("missing host health for PTR toggle"))?;
              health.v6_ptr_ready = ready;
              health.last_ptr_check_ms = if ready { 2000 } else { 3000 };
              mail_plane
                .put_host_health(root, &health)
                .await
                .map_err(err_str)?;
            }
            Ok(PtrReq::Stop) | Err(TryRecvError::Disconnected) => {
              gw_stop.trigger();
              break;
            }
            Err(TryRecvError::Empty) => {}
          }
          let mut wait_stop = pin!(gw_stop.wait());
          let mut tick = pin!(sleep(Duration::from_millis(10)));
          if matches!(select(&mut wait_stop, &mut tick).await, Either::Left(())) {
            break;
          }
        }
        for handle in kv_listeners.drain(..) {
          let _ = handle.await;
        }
        for handle in obj_listeners.drain(..) {
          let _ = handle.await;
        }
        Ok::<(), String>(())
      }))
    })
    .expect("spawn ptr gw");

  // Wait until gateway seeded pool members and health before first pick.
  let wait_deadline = Instant::now() + Duration::from_secs(15);
  loop {
    if let Ok(mut check_pg) = wire::PgConn::connect(pg_addr, PG_USER, PG_PASSWORD, PG_DATABASE) {
      let ready = check_pg
        .scalar("SELECT count(*) FROM anydb.mail_ip_pool_member WHERE host_id = 1")
        .ok()
        .flatten();
      let _ = check_pg.close();
      if ready.as_deref() == Some("2") {
        break;
      }
    }
    assert!(
      Instant::now() < wait_deadline,
      "timed out waiting for mail_ip_pool_member seed rows"
    );
    thread::sleep(Duration::from_millis(50));
  }

  tx_req.send(PtrReq::Pick).expect("req 1");
  let (first_ip, cnt1) = rx_res
    .recv_timeout(Duration::from_secs(10))
    .expect("res 1")
    .expect("pick 1");
  assert_eq!(first_ip, Some(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 42))));
  assert_eq!(cnt1, 1);

  // Direct SQL updates of host health are rejected and cannot toggle PTR.
  let mut pg = wire::PgConn::connect(pg_addr, PG_USER, PG_PASSWORD, PG_DATABASE).expect("pg upd 1");
  let err = pg
    .exec(
      "UPDATE anydb.mail_host_health SET v6_ptr_ready = true, last_ptr_check_ms = 2000 \
       WHERE tenant_id = 1 AND host_id = 1",
    )
    .expect_err("direct host health UPDATE must be rejected");
  assert!(err.contains("42501"), "expected 42501, got {err}");
  let _ = pg.close();

  // Enable PTR readiness through the internal mail plane: the picker must
  // select the IPv6 address from prefix 2001:db8:0:2::/64.
  tx_req.send(PtrReq::SetPtr(true)).expect("ptr ready");
  tx_req.send(PtrReq::Pick).expect("req 2");
  let (second_ip, cnt2) = rx_res
    .recv_timeout(Duration::from_secs(10))
    .expect("res 2")
    .expect("pick 2");
  let expected_prefix = Ipv6Addr::new(0x2001, 0x0db8, 0, 2, 0, 0, 0, 0).segments();
  match second_ip {
    Some(IpAddr::V6(addr)) => assert_eq!(addr.segments()[..4], expected_prefix[..4]),
    other => panic!("expected IPv6 primary when PTR ready, got {other:?}"),
  }
  assert_eq!(cnt2, 2);

  // Drop PTR readiness again: automatic fallback to the public IPv4 pool.
  let mut pg2 =
    wire::PgConn::connect(pg_addr, PG_USER, PG_PASSWORD, PG_DATABASE).expect("pg upd 2");
  let err = pg2
    .exec(
      "UPDATE anydb.mail_host_health SET v6_ptr_ready = false, last_ptr_check_ms = 3000 \
       WHERE tenant_id = 1 AND host_id = 1",
    )
    .expect_err("direct host health UPDATE must be rejected");
  assert!(err.contains("42501"), "expected 42501, got {err}");
  let _ = pg2.close();

  tx_req.send(PtrReq::SetPtr(false)).expect("ptr down");
  tx_req.send(PtrReq::Pick).expect("req 3");
  let (third_ip, cnt3) = rx_res
    .recv_timeout(Duration::from_secs(10))
    .expect("res 3")
    .expect("pick 3");
  assert_eq!(third_ip, Some(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 42))));
  assert_eq!(cnt3, 3);

  let _ = tx_req.send(PtrReq::Stop);
  stop.store(true, Ordering::Release);
  join.join().expect("join ptr gw").expect("ptr gw ok");
  let status = storage.child.terminate_and_reap(Duration::from_secs(60));
  assert!(status.success(), "storage node exit failed: {status:?}");
}

#[test]
fn ml10_inbound_25_receive_and_loop_depth_exceeded_e2e() {
  let inbound_port = free_tcp_port();
  let mut storage = spawn_storage_node("ml10_in25_store", vec![inbound_port], true);
  let gw_dir = DirGuard(unique_dir("ml10_in25_gw"));
  write_gateway_mail_conf(&gw_dir.0, free_tcp_port()).expect("write gw conf");

  let cfg = gateway_daemon_cfg(2, gw_dir.0.clone(), storage.peer_addr);
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");
  let domain_name = String::from("inbound25.ml10.example");
  let seed_domain = domain_name.clone();
  let seed_root_base = storage.root_base.clone();

  let domain_id = thread::Builder::new()
    .name(String::from("ml10_in25_seed"))
    .stack_size(16 * 1024 * 1024)
    .spawn(move || {
      Runtime::new()
        .expect("seed runtime")
        .block_on(Box::pin(async {
          let stop = Shutdown::new();
          let (obj_opt, mut obj_listeners) = Box::pin(boot_node_obj(&cfg, roles, 0, &stop))
            .await
            .expect("boot obj");
          let (kv_opt, mut kv_listeners) = Box::pin(boot_node_kv_with_mesh(
            &cfg,
            roles,
            NodeKvBootOpts {
              node_id: 2,
              core_idx: 0,
              obj: obj_opt.clone(),
              mesh: None,
            },
            &stop,
          ))
          .await
          .expect("boot kv");
          let obj = obj_opt.expect("obj backend");
          let kv = kv_opt.expect("kv backend");
          let mail_plane = MailPlane::new(kv.clone(), obj).expect("mail plane");
          let (_tid, domain_id) = Box::pin(onboard_domain_and_account(
            kv,
            &mail_plane,
            OnboardDomainOpts {
              tenant_name: Some("ml10_in25_org"),
              domain_name: &seed_domain,
              local_part: "alice",
              password: "placeholder-pw",
              root_base: &seed_root_base,
              with_dkim_dns: false,
            },
          ))
          .await
          .expect("onboard inbound domain");
          stop.trigger();
          for handle in kv_listeners.drain(..) {
            // reason: wait for gateway kv listener shutdown on test cleanup
            let _ = handle.await;
          }
          for handle in obj_listeners.drain(..) {
            // reason: wait for gateway obj listener shutdown on test cleanup
            let _ = handle.await;
          }
          domain_id
        }))
    })
    .expect("spawn in25 seed thread")
    .join()
    .expect("join in25 seed thread");

  // 1. Positive Inbound25 SMTP delivery lands in `anydb.mail_message`.
  let ok_reply = smtp_deliver_raw(
    inbound_port,
    "mx.remote.test",
    "outside@remote.test",
    &format!("alice@{domain_name}"),
    &format!(
      "Received: from remote.test by mx.inbound25.test; Mon, 29 Dec 2026 00:00:00 +0000\r\n\
       From: <outside@remote.test>\r\n\
       To: <alice@{domain_name}>\r\n\
       Subject: normal inbound25 delivery\r\n\
       Message-ID: <in25-ok@{domain_name}>\r\n\
       \r\n\
       hello inbound 25\r\n"
    ),
  )
  .expect("normal inbound delivery");
  assert!(ok_reply.starts_with("250"), "unexpected reply: {ok_reply}");

  let mut pg = wire::PgConn::connect(storage.pg_addr, PG_USER, PG_PASSWORD, PG_DATABASE)
    .expect("pg after normal delivery");
  let count_before = pg
    .scalar(&format!(
      "SELECT count(*) FROM anydb.mail_message WHERE direction = 0 AND domain_id = {domain_id}"
    ))
    .expect("count before");
  assert_eq!(count_before.as_deref(), Some("1"));

  // 2. Excess `Received:` hop depth (> 50) triggers `Error::LoopDepthExceeded` (`550 5.4.6`).
  let mut looping_eml = String::new();
  for hop in 0..52_u16 {
    looping_eml.push_str(&format!(
      "Received: from hop{hop}.loop.test by mx.inbound25.test; Mon, 29 Dec 2026 00:00:{hop:02} +0000\r\n"
    ));
  }
  looping_eml.push_str(&format!(
    "From: <outside@remote.test>\r\n\
     To: <alice@{domain_name}>\r\n\
     Subject: loop depth exceeded inbound25\r\n\
     Message-ID: <in25-loop@{domain_name}>\r\n\
     \r\n\
     looping payload\r\n"
  ));
  let loop_reply = smtp_deliver_raw(
    inbound_port,
    "mx.loop.test",
    "outside@remote.test",
    &format!("alice@{domain_name}"),
    &looping_eml,
  )
  .expect("looping inbound attempt");
  assert!(
    loop_reply.starts_with("550") && loop_reply.contains("5.4.6"),
    "expected 550 5.4.6 loop depth rejection, got: {loop_reply}"
  );

  let count_after = pg
    .scalar(&format!(
      "SELECT count(*) FROM anydb.mail_message WHERE direction = 0 AND domain_id = {domain_id}"
    ))
    .expect("count after");
  assert_eq!(count_after.as_deref(), Some("1"));
  let _ = pg.close();

  let status = storage.child.terminate_and_reap(Duration::from_secs(60));
  assert!(status.success(), "storage node exit failed: {status:?}");
}
