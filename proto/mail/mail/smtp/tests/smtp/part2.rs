use super::*;

#[cfg(feature = "send")]
#[test]
fn submit_465_auth_login_and_587_mandatory_starttls() {
  let (exec, core, pool) = setup();
  let mail_li = Rc::new(RefCell::new(Vec::new()));
  let deliver = CaptureDeliver {
    mail_li: Rc::clone(&mail_li),
    abort_cnt: Rc::new(Cell::new(0)),
  };

  exec.block_on(Box::pin(async {
    // Port 587 server.
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind 587");
    let addr = listener.local_addr().expect("addr");
    let cfg = SmtpServerCfg::submit_587("submit.example.test");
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
        .expect("serve 587");
    });

    let tcp = TcpStream::connect(core, addr).await.expect("connect");
    let mut cli = TestClient::plain(tcp, pool);
    assert_eq!(cli.read_reply().await.0, 220);

    // Before STARTTLS: AUTH is hidden and rejected.
    cli.write_raw(b"EHLO mua.example\r\n").await;
    let (code, ehlo_plain) = cli.read_reply().await;
    assert_eq!(code, 250);
    assert!(ehlo_plain.contains("STARTTLS"));
    assert!(!ehlo_plain.contains("AUTH"));

    let good = b64_encode(b"\0alice@example.test\0s3cr3t!");
    cli
      .write_raw(format!("AUTH PLAIN {good}\r\n").as_bytes())
      .await;
    assert_eq!(cli.read_reply().await.0, 538);

    cli.write_raw(b"MAIL FROM:<alice@example.test>\r\n").await;
    assert_eq!(cli.read_reply().await.0, 530);

    // Upgrade via STARTTLS -> AUTH LOGIN becomes available.
    cli.write_raw(b"STARTTLS\r\n").await;
    assert_eq!(cli.read_reply().await.0, 220);
    cli.upgrade_tls("localhost").await;

    cli.write_raw(b"EHLO mua.example\r\n").await;
    let (code, ehlo_tls) = cli.read_reply().await;
    assert_eq!(code, 250);
    assert!(ehlo_tls.contains("AUTH PLAIN LOGIN"));
    assert!(!ehlo_tls.contains("STARTTLS"));

    cli.write_raw(b"AUTH LOGIN\r\n").await;
    assert_eq!(cli.read_reply().await.0, 334);
    let u = b64_encode(b"alice@example.test");
    cli.write_raw(format!("{u}\r\n").as_bytes()).await;
    assert_eq!(cli.read_reply().await.0, 334);
    let p = b64_encode(b"s3cr3t!");
    cli.write_raw(format!("{p}\r\n").as_bytes()).await;
    assert_eq!(cli.read_reply().await.0, 235);

    cli
      .write_raw(b"MAIL FROM:<alice@example.test>\r\nRCPT TO:<carol@example.test>\r\nDATA\r\n")
      .await;
    assert_eq!(cli.read_reply().await.0, 250);
    assert_eq!(cli.read_reply().await.0, 250);
    assert_eq!(cli.read_reply().await.0, 354);
    cli
      .write_raw(b"Subject: starttls\r\n\r\nbody\r\n.\r\n")
      .await;
    assert_eq!(cli.read_reply().await.0, 250);

    cli.write_raw(b"QUIT\r\n").await;
    assert_eq!(cli.read_reply().await.0, 221);

    abort.abort();
    yield_now().await;
    let _ = srv_task.await;
  }));

  let stored = mail_li.borrow();
  assert_eq!(stored.len(), 1);
  assert_eq!(stored[0].submit_principal, "uid:alice@example.test");
  assert_eq!(
    stored[0].submit_rcpt_li,
    vec!["carol@example.test".to_owned()]
  );
  assert!(stored[0].tls_used);
}

#[cfg(feature = "recv")]
#[test]
fn idle_smtp_sessions_hold_zero_pooled_blocks() {
  let (exec, core, _cli_pool) = setup();
  let srv_pool = Rc::new(BufPool::new());
  let deliver = CaptureDeliver::default();

  exec.block_on(Box::pin(async {
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind 25");
    let addr = listener.local_addr().expect("addr");
    let server = Rc::new(SmtpServer::plaintext(
      SmtpServerCfg::inbound("mx.example.test"),
      Rc::clone(&srv_pool),
    ));
    let deliver = Rc::new(deliver);

    let mut srv_tasks = Vec::new();
    let mut clients = Vec::new();
    for _ in 0..32 {
      let srv = Rc::clone(&server);
      let del = Rc::clone(&deliver);
      let accept_fut = listener.accept();
      let cli_fut = TcpStream::connect(core.clone(), addr);
      let (accepted, cli_tcp) = hio_exec::join(accept_fut, cli_fut).await;
      let (stream, peer) = accepted.expect("accept");
      let cli_tcp = cli_tcp.expect("connect");
      srv_tasks.push(spawn_local(async move {
        let _ = srv
          .serve_inbound_conn(stream, peer, &TestRoute, del.as_ref())
          .await;
      }));
      let mut cli = TestClient::plain(cli_tcp, core.shared_pool());
      assert_eq!(cli.read_reply().await.0, 220);
      cli.write_raw(b"EHLO peer.example\r\n").await;
      assert_eq!(cli.read_reply().await.0, 250);
      clients.push(cli);
    }

    // Let all server tasks finish draining their EHLO buffers and park waiting on next command.
    yield_now().await;
    assert_eq!(
      srv_pool.total_live_block_cnt(),
      0,
      "idle SMTP sessions must return all read/write buffers to BufPool"
    );

    for mut cli in clients {
      cli.write_raw(b"QUIT\r\n").await;
      assert_eq!(cli.read_reply().await.0, 221);
    }
    yield_now().await;
    for task in srv_tasks {
      let _ = task.await;
    }
    assert_eq!(srv_pool.total_live_block_cnt(), 0);
  }));
}

#[cfg(feature = "recv")]
#[test]
fn stream_1mib_data_reuses_bounded_pool_blocks() {
  let (exec, core, _cli_pool) = setup();
  let srv_pool = Rc::new(BufPool::new());
  let mail_li = Rc::new(RefCell::new(Vec::new()));
  let deliver = CaptureDeliver {
    mail_li: Rc::clone(&mail_li),
    abort_cnt: Rc::new(Cell::new(0)),
  };

  exec.block_on(Box::pin(async {
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind 25");
    let addr = listener.local_addr().expect("addr");
    let server = Rc::new(SmtpServer::plaintext(
      SmtpServerCfg::inbound("mx.example.test"),
      Rc::clone(&srv_pool),
    ));
    let abort = AbortSource::new();
    let token = abort.token();
    let srv_task = spawn_local(async move {
      server
        .serve_inbound_listener(listener, Rc::new(TestRoute), Rc::new(deliver), &token)
        .await
        .expect("serve");
    });

    let tcp = TcpStream::connect(core.clone(), addr)
      .await
      .expect("connect");
    let mut cli = TestClient::plain(tcp, core.shared_pool());
    assert_eq!(cli.read_reply().await.0, 220);
    cli
      .write_raw(
        b"EHLO big.example\r\nMAIL FROM:<a@big.example>\r\nRCPT TO:<u@example.test>\r\nDATA\r\n",
      )
      .await;
    assert_eq!(cli.read_reply().await.0, 250);
    assert_eq!(cli.read_reply().await.0, 250);
    assert_eq!(cli.read_reply().await.0, 250);
    assert_eq!(cli.read_reply().await.0, 354);

    let line = b"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcd\r\n";
    let repeat_cnt = 16 * 1024;
    let mut chunk = Vec::with_capacity(line.len() * 256);
    for _ in 0..256 {
      chunk.extend_from_slice(line);
    }
    for _ in 0..(repeat_cnt / 256) {
      cli.write_raw(&chunk).await;
    }
    cli.write_raw(b".\r\n").await;
    assert_eq!(cli.read_reply().await.0, 250);

    cli.write_raw(b"QUIT\r\n").await;
    assert_eq!(cli.read_reply().await.0, 221);

    abort.abort();
    yield_now().await;
    let _ = srv_task.await;

    assert_eq!(srv_pool.total_live_block_cnt(), 0);
    assert!(
      srv_pool.total_arena_cnt() <= 2,
      "1 MiB streaming should reuse bounded pool arenas, got {}",
      srv_pool.total_arena_cnt()
    );
    let stored = mail_li.borrow();
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].body.len(), line.len() * repeat_cnt);
  }));
}
