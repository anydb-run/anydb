use super::*;

#[test]
fn ml11_rejects_bare_cr_lf_smuggling_in_commands_and_data() {
  assert_eq!(parse_cmd_line("NOOP\n"), None);
  assert_eq!(parse_cmd_line("NOOP\r"), None);
  assert_eq!(parse_cmd_line("NOOP\rEHLO x\r\n"), None);
  assert_eq!(parse_cmd_line("NOOP\r\n"), Some(("NOOP".to_owned(), "")));

  let smuggle_payloads: [&[u8]; 5] = [
    b"Subject: x\r\n\r\nbody.\nMAIL FROM:<evil@attacker.test>\r\n\r\n.\r\n",
    b"Subject: x\r\n\r\nbody\r.\r\nMAIL FROM:<evil@attacker.test>\r\n\r\n.\r\n",
    b"Subject: x\r\n\r\nbody\n.\r\nMAIL FROM:<evil@attacker.test>\r\n\r\n.\r\n",
    b"Subject: x\r\n\r\nbody\r\n.\nMAIL FROM:<evil@attacker.test>\r\n\r\n.\r\n",
    b"Subject: x\r\n\r\nbare\rcr\r\n.\r\nMAIL FROM:<evil@attacker.test>\r\n",
  ];

  for payload in smuggle_payloads {
    let (exec, core, pool) = setup();
    let mail_from_cnt = Rc::new(Cell::new(0));
    let route = RecordingRoute {
      mail_from_cnt: Rc::clone(&mail_from_cnt),
    };
    let mail_li = Rc::new(RefCell::new(Vec::new()));
    let abort_cnt = Rc::new(Cell::new(0));
    let deliver = CaptureDeliver {
      mail_li: Rc::clone(&mail_li),
      abort_cnt: Rc::clone(&abort_cnt),
    };

    exec.block_on(Box::pin(async {
      let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind");
      let addr = listener.local_addr().expect("addr");
      let server = Rc::new(SmtpServer::plaintext(
        SmtpServerCfg::inbound("mx.test"),
        Rc::clone(&pool),
      ));
      let abort = AbortSource::new();
      let token = abort.token();
      let srv_task = spawn_local(async move {
        let _ = server
          .serve_inbound_listener(listener, Rc::new(route), Rc::new(deliver), &token)
          .await;
      });

      let tcp = TcpStream::connect(core, addr).await.expect("connect");
      let mut cli = RawClient::plain(tcp, pool);
      assert_eq!(cli.read_reply().await.expect("220").0, 220);
      cli.write_raw(b"EHLO peer.test\r\n").await;
      assert_eq!(cli.read_reply().await.expect("ehlo").0, 250);
      cli
        .write_raw(b"MAIL FROM:<a@peer.test>\r\nRCPT TO:<u@mx.test>\r\nDATA\r\n")
        .await;
      assert_eq!(cli.read_reply().await.expect("mail").0, 250);
      assert_eq!(cli.read_reply().await.expect("rcpt").0, 250);
      assert_eq!(cli.read_reply().await.expect("data").0, 354);

      // Stream byte-by-byte / small slices across framing boundaries.
      for chunk in payload.chunks(3) {
        if !cli.try_write_raw(chunk).await {
          break;
        }
        yield_now().await;
      }
      let (code, msg) = cli.read_reply().await.expect("500 smuggle");
      assert_eq!(code, 500, "smuggling must fail with 500: {msg}");
      assert!(msg.starts_with("5.5.2"));
      assert!(
        cli.read_reply().await.is_none(),
        "session must close after smuggling"
      );

      abort.abort();
      let _ = srv_task.await;
    }));

    assert_eq!(
      mail_from_cnt.get(),
      1,
      "injected MAIL FROM must never execute"
    );
    assert!(mail_li.borrow().is_empty());
    assert_eq!(abort_cnt.get(), 1);
  }

  // Command line bare LF must be rejected with 500 5.5.2.
  let (exec, core, pool) = setup();
  let route = RecordingRoute::default();
  let deliver = CaptureDeliver::default();
  exec.block_on(Box::pin(async {
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = Rc::new(SmtpServer::plaintext(
      SmtpServerCfg::inbound("mx.test"),
      Rc::clone(&pool),
    ));
    let abort = AbortSource::new();
    let token = abort.token();
    let srv_task = spawn_local(async move {
      let _ = server
        .serve_inbound_listener(listener, Rc::new(route), Rc::new(deliver), &token)
        .await;
    });

    let tcp = TcpStream::connect(core, addr).await.expect("connect");
    let mut cli = RawClient::plain(tcp, pool);
    assert_eq!(cli.read_reply().await.expect("220").0, 220);
    cli.write_raw(b"EHLO peer.test\n").await;
    let (code, _) = cli.read_reply().await.expect("500");
    assert_eq!(code, 500);
    assert!(cli.read_reply().await.is_none());

    abort.abort();
    let _ = srv_task.await;
  }));
}

#[test]
fn ml14_conn_limits_session_lifetime_bad_cmd_and_real_client_ip() {
  let (exec, core, pool) = setup();
  let route = RecordingRoute::default();
  let deliver = CaptureDeliver::default();

  exec.block_on(Box::pin(async {
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let mut cfg = SmtpServerCfg::inbound("mx.test");
    cfg.max_conn = 2;
    cfg.max_conn_per_ip = 2;
    cfg.max_bad_cmd = 3;
    cfg.session_timeout = Duration::from_millis(60);
    cfg.io_timeout = Duration::from_millis(200);
    let server = Rc::new(SmtpServer::plaintext(cfg, Rc::clone(&pool)));
    let abort = AbortSource::new();
    let token = abort.token();
    let srv_task = spawn_local(async move {
      let _ = server
        .serve_inbound_listener(listener, Rc::new(route), Rc::new(deliver), &token)
        .await;
    });

    // Open 2 concurrent connections up to max_conn=2.
    let mut c1 = RawClient::plain(
      TcpStream::connect(core.clone(), addr).await.unwrap(),
      Rc::clone(&pool),
    );
    let mut c2 = RawClient::plain(
      TcpStream::connect(core.clone(), addr).await.unwrap(),
      Rc::clone(&pool),
    );
    assert_eq!(c1.read_reply().await.expect("c1 220").0, 220);
    assert_eq!(c2.read_reply().await.expect("c2 220").0, 220);

    // 3rd concurrent connection is rejected with 421 4.3.2.
    let mut c3 = RawClient::plain(
      TcpStream::connect(core.clone(), addr).await.unwrap(),
      Rc::clone(&pool),
    );
    let (code3, _) = c3.read_reply().await.expect("c3 421");
    assert_eq!(code3, 421);
    assert!(c3.read_reply().await.is_none());

    // c1 hits max_bad_cmd=3 and disconnects with 421 4.7.0.
    c1.write_raw(b"BOGUS1\r\n").await;
    assert_eq!(c1.read_reply().await.expect("bad1").0, 500);
    c1.write_raw(b"BOGUS2\r\n").await;
    assert_eq!(c1.read_reply().await.expect("bad2").0, 500);
    c1.write_raw(b"BOGUS3\r\n").await;
    assert_eq!(c1.read_reply().await.expect("bad3").0, 500);
    assert_eq!(c1.read_reply().await.expect("421 bad").0, 421);
    assert!(c1.read_reply().await.is_none());

    // c2 keeps sending NOOP past session_timeout (60ms < io_timeout 200ms) -> Slowloris cut off!
    sleep(Duration::from_millis(35)).await;
    c2.write_raw(b"NOOP\r\n").await;
    assert_eq!(c2.read_reply().await.expect("noop").0, 250);
    sleep(Duration::from_millis(40)).await;
    let _ = c2.try_write_raw(b"NOOP\r\n").await;
    assert!(
      c2.read_reply().await.is_none(),
      "session deadline must terminate idle/slow client"
    );

    abort.abort();
    let _ = srv_task.await;
  }));

  // Verify submission AUTH passes real client IP (`127.0.0.1`), requires EHLO, and cuts off after max_auth_fail=2.
  let (exec, core, pool) = setup();
  let seen_hosts = Rc::new(RefCell::new(Vec::new()));
  let auth = CaptureIpAuth {
    seen_hosts: Rc::clone(&seen_hosts),
  };
  let deliver = CaptureDeliver::default();
  exec.block_on(Box::pin(async {
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind 587");
    let addr = listener.local_addr().expect("addr");
    let mut cfg = SmtpServerCfg::submit_587("submit.example.test");
    cfg.max_auth_fail = 2;
    let server = Rc::new(SmtpServer::with_cert_store(
      cfg,
      test_cert_store(),
      Rc::clone(&pool),
    ));
    let abort = AbortSource::new();
    let token = abort.token();
    let srv_task = spawn_local(async move {
      let _ = server
        .serve_submit_listener(listener, Rc::new(auth), Rc::new(deliver), &token)
        .await;
    });

    let mut cli = RawClient::plain(TcpStream::connect(core, addr).await.unwrap(), pool);
    assert_eq!(cli.read_reply().await.expect("220").0, 220);
    cli.write_raw(b"STARTTLS\r\n").await;
    assert_eq!(cli.read_reply().await.expect("220 tls").0, 220);
    cli.upgrade_tls("localhost").await;

    // Skipping EHLO before AUTH returns 503.
    let bad_auth = b64_encode(b"\0alice@example.test\0wrong");
    cli
      .write_raw(format!("AUTH PLAIN {bad_auth}\r\n").as_bytes())
      .await;
    assert_eq!(cli.read_reply().await.expect("503").0, 503);

    cli.write_raw(b"EHLO mua.test\r\n").await;
    assert_eq!(cli.read_reply().await.expect("ehlo").0, 250);

    // 1st wrong AUTH -> 535; 2nd wrong AUTH -> 455 close.
    cli
      .write_raw(format!("AUTH PLAIN {bad_auth}\r\n").as_bytes())
      .await;
    assert_eq!(cli.read_reply().await.expect("535").0, 535);
    cli
      .write_raw(format!("AUTH PLAIN {bad_auth}\r\n").as_bytes())
      .await;
    let (code, _) = cli.read_reply().await.expect("455");
    assert_eq!(code, 455);
    assert!(cli.read_reply().await.is_none());

    abort.abort();
    let _ = srv_task.await;
  }));

  let hosts = seen_hosts.borrow();
  assert_eq!(hosts.as_slice(), ["127.0.0.1", "127.0.0.1"]);
}
