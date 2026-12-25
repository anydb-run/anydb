use super::*;

#[test]
fn proto_parsers_and_sanitizers() {
  assert_eq!(
    parse_cmd_line("mail from:<a@example.test>\r\n"),
    Some(("MAIL".to_owned(), "from:<a@example.test>"))
  );
  assert_eq!(
    parse_cmd_line("STARTTLS\t\r\n"),
    Some(("STARTTLS".to_owned(), ""))
  );
  assert_eq!(parse_cmd_line("\r\n"), None);

  assert_eq!(
    parse_envelope_addr("FROM:<>", "FROM", true),
    Some(String::new())
  );
  assert_eq!(parse_envelope_addr("FROM:<>", "FROM", false), None);
  assert_eq!(
    parse_envelope_addr("FROM:<alice@example.test> SIZE=2048", "FROM", true),
    Some("alice@example.test".to_owned())
  );
  assert_eq!(
    extract_size_param("FROM:<alice@example.test> SIZE=2048 BODY=8BITMIME"),
    Some(2048)
  );
  assert_eq!(
    parse_envelope_addr("FROM:alice@example.test", "FROM", true),
    None
  );
  assert_eq!(parse_envelope_addr("TO:<a@b@c.test>", "TO", false), None);
  assert_eq!(
    split_email_domain("alice@example.test"),
    Some("example.test")
  );
  assert_eq!(
    parse_reply_code("250-PIPELINING\r\n"),
    Some((250, true, "PIPELINING"))
  );
  assert_eq!(parse_reply_code("250 OK\r\n"), Some((250, false, "OK")));
  assert_eq!(parse_reply_code("221"), Some((221, false, "")));
  assert_eq!(sanitize_reply_msg("ok\r\n250 injected"), "ok  250 injected");
}

#[cfg(feature = "send")]
#[test]
fn proto_auth_plain_decode() {
  let encoded = STANDARD.encode(b"\0alice@example.test\0p@ss\x01");
  assert_eq!(
    decode_auth_plain(&encoded),
    Some(("alice@example.test".to_owned(), b"p@ss\x01".to_vec()))
  );
  assert_eq!(decode_auth_plain("not-valid-base64!!!"), None);
}

#[cfg(feature = "recv")]
#[test]
fn inbound_25_dot_unstuff_reject_size_and_starttls() {
  let (exec, core, pool) = setup();
  let mail_li = Rc::new(RefCell::new(Vec::new()));
  let abort_cnt = Rc::new(Cell::new(0));
  let deliver = CaptureDeliver {
    mail_li: Rc::clone(&mail_li),
    abort_cnt: Rc::clone(&abort_cnt),
  };

  exec.block_on(async {
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind 25");
    let addr = listener.local_addr().expect("addr");

    let mut cfg = SmtpServerCfg::inbound("mx.example.test");
    cfg.max_msg_byte = 128;
    let server = Rc::new(SmtpServer::with_cert_store(
      cfg,
      test_cert_store(),
      Rc::clone(&pool),
    ));
    let abort = AbortSource::new();
    let token = abort.token();

    let srv_task = spawn_local(async move {
      server
        .serve_inbound_listener(listener, Rc::new(TestRoute), Rc::new(deliver), &token)
        .await
        .expect("serve inbound");
    });

    let tcp = TcpStream::connect(core, addr).await.expect("connect");
    let mut cli = TestClient::plain(tcp, pool);
    assert_eq!(cli.read_reply().await.0, 220);

    cli.write_raw(b"EHLO client.example\r\n").await;
    let (code, ehlo_txt) = cli.read_reply().await;
    assert_eq!(code, 250);
    assert!(ehlo_txt.contains("STARTTLS"));
    assert!(!ehlo_txt.contains("AUTH"));

    // Upgrade via opportunistic STARTTLS and ensure session requires fresh EHLO.
    cli.write_raw(b"STARTTLS\r\n").await;
    assert_eq!(cli.read_reply().await.0, 220);
    cli.upgrade_tls("localhost").await;

    cli.write_raw(b"MAIL FROM:<>\r\n").await;
    assert_eq!(cli.read_reply().await.0, 503);

    cli.write_raw(b"EHLO client.example\r\n").await;
    let (code, ehlo_tls) = cli.read_reply().await;
    assert_eq!(code, 250);
    assert!(!ehlo_tls.contains("STARTTLS"));

    // SIZE parameter rejection.
    cli.write_raw(b"MAIL FROM:<> SIZE=999\r\n").await;
    assert_eq!(cli.read_reply().await.0, 552);

    // Pipelined valid envelope + one rejected recipient.
    cli
      .write_raw(b"MAIL FROM:<>\r\nRCPT TO:<bad@example.test>\r\nRCPT TO:<ok@example.test>\r\n")
      .await;
    assert_eq!(cli.read_reply().await.0, 250);
    assert_eq!(cli.read_reply().await.0, 550);
    assert_eq!(cli.read_reply().await.0, 250);

    cli.write_raw(b"DATA\r\n").await;
    assert_eq!(cli.read_reply().await.0, 354);
    cli
      .write_raw(b"Subject: hi\r\n\r\n..dot line\r\nplain\r\n.\r\n")
      .await;
    let (data_code, data_msg) = cli.read_reply().await;
    assert_eq!(data_code, 250);
    assert!(data_msg.contains("queued as Q0001"));

    // Streamed DATA overflow triggers abort + 552.
    cli
      .write_raw(b"MAIL FROM:<sender@example.test>\r\nRCPT TO:<ok@example.test>\r\nDATA\r\n")
      .await;
    assert_eq!(cli.read_reply().await.0, 250);
    assert_eq!(cli.read_reply().await.0, 250);
    assert_eq!(cli.read_reply().await.0, 354);
    let big = format!("{}\r\n.\r\n", "A".repeat(200));
    cli.write_raw(big.as_bytes()).await;
    assert_eq!(cli.read_reply().await.0, 552);

    cli.write_raw(b"QUIT\r\n").await;
    assert_eq!(cli.read_reply().await.0, 221);

    abort.abort();
    yield_now().await;
    let _ = srv_task.await;
  });

  assert_eq!(abort_cnt.get(), 1);
  let stored = mail_li.borrow();
  assert_eq!(stored.len(), 1);
  assert_eq!(stored[0].inbound_sender, "");
  assert_eq!(
    stored[0].inbound_rcpt_li,
    vec![(
      "ok@example.test".to_owned(),
      "box:ok@example.test".to_owned()
    )]
  );
  assert!(stored[0].tls_used);
  assert_eq!(stored[0].body, b"Subject: hi\r\n\r\n.dot line\r\nplain\r\n");
}

#[cfg(feature = "send")]
#[test]
fn submit_465_implicit_tls_plain_and_login_auth() {
  let (exec, core, pool) = setup();
  let mail_li = Rc::new(RefCell::new(Vec::new()));
  let deliver = CaptureDeliver {
    mail_li: Rc::clone(&mail_li),
    abort_cnt: Rc::new(Cell::new(0)),
  };

  exec.block_on(async {
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let cfg = SmtpServerCfg::submit_465("smtp.example.test");
    let server = Rc::new(SmtpServer::with_cert_store(
      cfg,
      test_cert_store(),
      Rc::clone(&pool),
    ));
    let abort = AbortSource::new();
    let token = abort.token();

    let srv_task = spawn_local(async move {
      server
        .serve_submit_listener(listener, Rc::new(TestAuth), Rc::new(deliver), &token)
        .await
        .expect("serve 465");
    });

    let tcp = TcpStream::connect(core.clone(), addr)
      .await
      .expect("connect");
    let connector = TlsConnector::new(test_client_tls_cfg(), Rc::clone(&pool));
    let tls = connector
      .connect("localhost", tcp)
      .await
      .expect("tls connect");
    let mut cli = TestClient::tls(tls, Rc::clone(&pool));
    assert_eq!(cli.read_reply().await.0, 220);

    cli.write_raw(b"EHLO mua.example\r\n").await;
    let (code, ehlo_txt) = cli.read_reply().await;
    assert_eq!(code, 250);
    assert!(ehlo_txt.contains("AUTH PLAIN LOGIN"));
    assert!(!ehlo_txt.contains("STARTTLS"));

    // Unauthenticated MAIL FROM rejected.
    cli.write_raw(b"MAIL FROM:<alice@example.test>\r\n").await;
    assert_eq!(cli.read_reply().await.0, 530);

    // Wrong password returns 535.
    let bad = STANDARD.encode(b"\0alice@example.test\0wrong");
    cli
      .write_raw(format!("AUTH PLAIN {bad}\r\n").as_bytes())
      .await;
    assert_eq!(cli.read_reply().await.0, 535);

    // Valid AUTH PLAIN succeeds and delivers.
    let good = STANDARD.encode(b"\0alice@example.test\0s3cr3t!");
    cli
      .write_raw(format!("AUTH PLAIN {good}\r\n").as_bytes())
      .await;
    assert_eq!(cli.read_reply().await.0, 235);

    cli
      .write_raw(b"MAIL FROM:<alice@example.test>\r\nRCPT TO:<bob@example.test>\r\nDATA\r\n")
      .await;
    assert_eq!(cli.read_reply().await.0, 250);
    assert_eq!(cli.read_reply().await.0, 250);
    assert_eq!(cli.read_reply().await.0, 354);
    cli.write_raw(b"Subject: plain\r\n\r\nhello\r\n.\r\n").await;
    assert_eq!(cli.read_reply().await.0, 250);

    cli.write_raw(b"QUIT\r\n").await;
    assert_eq!(cli.read_reply().await.0, 221);

    // Second connection using AUTH LOGIN over implicit TLS.
    let tcp2 = TcpStream::connect(core, addr).await.expect("connect 2");
    let tls2 = connector
      .connect("localhost", tcp2)
      .await
      .expect("tls connect 2");
    let mut cli2 = TestClient::tls(tls2, pool);
    assert_eq!(cli2.read_reply().await.0, 220);
    cli2.write_raw(b"EHLO mua.example\r\n").await;
    assert_eq!(cli2.read_reply().await.0, 250);
    cli2.write_raw(b"AUTH LOGIN\r\n").await;
    assert_eq!(cli2.read_reply().await.0, 334);
    let u = STANDARD.encode(b"alice@example.test");
    cli2.write_raw(format!("{u}\r\n").as_bytes()).await;
    assert_eq!(cli2.read_reply().await.0, 334);
    let p = STANDARD.encode(b"s3cr3t!");
    cli2.write_raw(format!("{p}\r\n").as_bytes()).await;
    assert_eq!(cli2.read_reply().await.0, 235);
    cli2
      .write_raw(b"MAIL FROM:<alice@example.test>\r\nRCPT TO:<dave@example.test>\r\nDATA\r\n")
      .await;
    assert_eq!(cli2.read_reply().await.0, 250);
    assert_eq!(cli2.read_reply().await.0, 250);
    assert_eq!(cli2.read_reply().await.0, 354);
    cli2
      .write_raw(b"Subject: login\r\n\r\nhello2\r\n.\r\n")
      .await;
    assert_eq!(cli2.read_reply().await.0, 250);
    cli2.write_raw(b"QUIT\r\n").await;
    assert_eq!(cli2.read_reply().await.0, 221);

    abort.abort();
    yield_now().await;
    let _ = srv_task.await;
  });

  let stored = mail_li.borrow();
  assert_eq!(stored.len(), 2);
  assert_eq!(stored[0].submit_principal, "uid:alice@example.test");
  assert_eq!(
    stored[0].submit_rcpt_li,
    vec!["bob@example.test".to_owned()]
  );
  assert!(stored[0].tls_used);
  assert_eq!(stored[1].submit_principal, "uid:alice@example.test");
  assert_eq!(
    stored[1].submit_rcpt_li,
    vec!["dave@example.test".to_owned()]
  );
  assert!(stored[1].tls_used);
}
