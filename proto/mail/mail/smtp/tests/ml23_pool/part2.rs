use super::*;

#[test]
fn ml23_opportunistic_tls_neg_cache_skips_handshake_and_respects_require_tls() {
  let (exec, core, pool) = setup();

  exec.block_on(Box::pin(async {
    let stop = AbortSource::new();
    let (smtp_addr, stats, srv_task) = spawn_mock_smtp(
      core.clone(),
      SocketAddr::from(([127, 0, 0, 1], 0)),
      Rc::clone(&pool),
      MockBehavior::BrokenStartTls,
      stop.token(),
    )
    .await;
    let (dns_addr, dns_task) = spawn_dns(
      core.clone(),
      DnsSpec::MxRecords(
        vec![(
          "brokentls.test".to_owned(),
          vec![(10, "localhost".to_owned())],
        )],
        vec![("localhost".to_owned(), vec![[127, 0, 0, 1]])],
      ),
      stop.token(),
    )
    .await;

    // Case A: opportunistic TLS remembers broken TLS for ttl=200ms and skips STARTTLS on retry.
    let mut cfg = SmtpClientCfg::new(dns_addr);
    cfg.default_port = smtp_addr.port();
    cfg.require_tls = false;
    cfg.max_pool_conn = 0;
    cfg.tls_neg_ttl = Duration::from_millis(200);
    let outbound = TestOutbound {
      picker: DynamicPicker {
        next_src: Rc::new(Cell::new(None)),
        picked_li: Rc::new(RefCell::new(Vec::new())),
      },
      dkim_key: None,
    };
    let client = SmtpClient::new(core.clone(), cfg, outbound, test_client_tls_cfg());

    let r1 = client
      .send_mail(
        "a@sender.test",
        "sender.test",
        &["u@brokentls.test".to_owned()],
        b"Subject: tls1\r\n\r\nhi 1\r\n",
      )
      .await
      .expect("mail 1");
    assert!(matches!(
      &r1[0].outcome,
      SendOutcome::Delivered { code: 250, .. }
    ));
    assert_eq!(stats.borrow().starttls_cnt, 1);

    let r2 = client
      .send_mail(
        "a@sender.test",
        "sender.test",
        &["u@brokentls.test".to_owned()],
        b"Subject: tls2\r\n\r\nhi 2\r\n",
      )
      .await
      .expect("mail 2");
    assert!(matches!(
      &r2[0].outcome,
      SendOutcome::Delivered { code: 250, .. }
    ));
    assert_eq!(
      stats.borrow().starttls_cnt,
      1,
      "within neg-cache TTL, mail 2 must skip STARTTLS"
    );

    // Advance past neg-cache TTL: STARTTLS is probed again.
    sleep(Duration::from_millis(250)).await;
    let r3 = client
      .send_mail(
        "a@sender.test",
        "sender.test",
        &["u@brokentls.test".to_owned()],
        b"Subject: tls3\r\n\r\nhi 3\r\n",
      )
      .await
      .expect("mail 3");
    assert!(matches!(
      &r3[0].outcome,
      SendOutcome::Delivered { code: 250, .. }
    ));
    assert_eq!(
      stats.borrow().starttls_cnt,
      2,
      "after neg-cache TTL expiry, STARTTLS must be attempted again"
    );

    // Case B: require_tls = true NEVER skips STARTTLS and fails at FailStage::StartTls.
    let mut strict_cfg = SmtpClientCfg::new(dns_addr);
    strict_cfg.default_port = smtp_addr.port();
    strict_cfg.require_tls = true;
    strict_cfg.max_pool_conn = 0;
    strict_cfg.tls_neg_ttl = Duration::from_millis(200);
    let strict_out = TestOutbound {
      picker: DynamicPicker {
        next_src: Rc::new(Cell::new(None)),
        picked_li: Rc::new(RefCell::new(Vec::new())),
      },
      dkim_key: None,
    };
    let strict_client = SmtpClient::new(core, strict_cfg, strict_out, test_client_tls_cfg());
    for expected_cnt in [3_usize, 4_usize] {
      let res = strict_client
        .send_mail(
          "a@sender.test",
          "sender.test",
          &["u@brokentls.test".to_owned()],
          b"Subject: strict\r\n\r\nhi\r\n",
        )
        .await
        .expect("strict tempfail");
      assert!(matches!(
        &res[0].outcome,
        SendOutcome::TempFail {
          stage: FailStage::StartTls,
          ..
        }
      ));
      assert_eq!(stats.borrow().starttls_cnt, expected_cnt);
    }

    drop(client);
    stop.abort();
    let _ = srv_task.await;
    let _ = dns_task.await;
  }));
}

#[derive(Default)]
struct CaptureRoute;

impl SmtpRouteSpi for CaptureRoute {
  type RouteCtx = String;
  type Err = &'static str;

  async fn check_mail_from(
    &self,
    _peer: SocketAddr,
    _ehlo: &str,
    _sender: &str,
  ) -> Result<EnvelopeVerdict, Self::Err> {
    Ok(EnvelopeVerdict::Accept)
  }

  async fn check_rcpt_to(
    &self,
    _peer: SocketAddr,
    _ehlo: &str,
    _sender: &str,
    rcpt: &str,
  ) -> Result<RouteDecision<Self::RouteCtx>, Self::Err> {
    Ok(RouteDecision::Accept(rcpt.to_owned()))
  }
}

#[derive(Default)]
struct CaptureDeliver {
  bodies: Rc<RefCell<Vec<Vec<u8>>>>,
}

impl SmtpDeliverSpi for CaptureDeliver {
  type Tx = Vec<u8>;
  type Err = &'static str;
  type RouteCtx = String;
  type Principal = String;

  async fn begin_inbound(
    &self,
    _meta: &InboundMeta<Self::RouteCtx>,
  ) -> Result<Self::Tx, Self::Err> {
    Ok(Vec::new())
  }

  async fn begin_submit(&self, _meta: &SubmitMeta<Self::Principal>) -> Result<Self::Tx, Self::Err> {
    Ok(Vec::new())
  }

  async fn write_chunk(&self, tx: &mut Self::Tx, chunk: &[u8]) -> Result<(), Self::Err> {
    tx.extend_from_slice(chunk);
    Ok(())
  }

  async fn commit(&self, tx: Self::Tx) -> Result<DeliverReply, Self::Err> {
    let mut list = self.bodies.borrow_mut();
    let id = format!("Q{}", list.len() + 1);
    list.push(tx);
    Ok(DeliverReply::queued(id))
  }

  async fn abort(&self, _tx: Self::Tx) {}
}

#[test]
fn ml23_prepare_payload_zero_copy_unsigned_and_dkim_large_dot_stuffed() {
  let (exec, core, pool) = setup();
  let bodies = Rc::new(RefCell::new(Vec::new()));
  let deliver = CaptureDeliver {
    bodies: Rc::clone(&bodies),
  };

  let mut raw_msg = Vec::from(
    b"From: a@sender.test\r\nTo: u@large.test\r\nSubject: Large multi-chunk\r\n\r\n.start-dot\r\n"
      .as_slice(),
  );
  let block = b"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcde\r\n";
  for _ in 0..600 {
    raw_msg.extend_from_slice(block);
  }
  raw_msg.extend_from_slice(b".end-dot\r\n");
  assert!(raw_msg.len() > 36_000, "must span multiple 16KiB chunks");

  let dkim_key = Ed25519KeyPair::generate().expect("ed25519");
  let dkim_txt = dkim_key.dkim_txt_value();

  exec.block_on(Box::pin(async {
    let stop = AbortSource::new();
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind smtp");
    let smtp_addr = listener.local_addr().expect("smtp addr");
    let srv = Rc::new(SmtpServer::plaintext(
      SmtpServerCfg::inbound("localhost"),
      Rc::clone(&pool),
    ));
    let tok = stop.token();
    let route = Rc::new(CaptureRoute);
    let deliver = Rc::new(deliver);
    let srv_task = spawn_local(async move {
      let _ = srv
        .serve_inbound_listener(listener, route, deliver, &tok)
        .await;
    });
    let (dns_addr, dns_task) = spawn_dns(
      core.clone(),
      DnsSpec::MxRecords(
        vec![("large.test".to_owned(), vec![(10, "localhost".to_owned())])],
        vec![("localhost".to_owned(), vec![[127, 0, 0, 1]])],
      ),
      stop.token(),
    )
    .await;

    // 1. Unsigned delivery preserves exact byte-for-byte payload without full to_vec() copy.
    let mut cfg = SmtpClientCfg::new(dns_addr);
    cfg.default_port = smtp_addr.port();
    let unsigned_client = SmtpClient::new(
      core.clone(),
      cfg.clone(),
      TestOutbound {
        picker: DynamicPicker {
          next_src: Rc::new(Cell::new(None)),
          picked_li: Rc::new(RefCell::new(Vec::new())),
        },
        dkim_key: None,
      },
      test_client_tls_cfg(),
    );
    let r_plain = unsigned_client
      .send_mail(
        "a@sender.test",
        "sender.test",
        &["u@large.test".to_owned()],
        &raw_msg,
      )
      .await
      .expect("unsigned send");
    assert!(matches!(
      &r_plain[0].outcome,
      SendOutcome::Delivered { code: 250, .. }
    ));

    // 2. DKIM-signed delivery prepends signature header cleanly while streaming borrowed body.
    let signed_client = SmtpClient::new(
      core,
      cfg,
      TestOutbound {
        picker: DynamicPicker {
          next_src: Rc::new(Cell::new(None)),
          picked_li: Rc::new(RefCell::new(Vec::new())),
        },
        dkim_key: Some(dkim_key),
      },
      test_client_tls_cfg(),
    );
    let r_signed = signed_client
      .send_mail(
        "a@sender.test",
        "sender.test",
        &["u@large.test".to_owned()],
        &raw_msg,
      )
      .await
      .expect("signed send");
    assert!(matches!(
      &r_signed[0].outcome,
      SendOutcome::Delivered { code: 250, .. }
    ));

    drop(unsigned_client);
    drop(signed_client);
    stop.abort();
    let _ = srv_task.await;
    let _ = dns_task.await;
  }));

  let stored = bodies.borrow();
  assert_eq!(stored.len(), 2);
  assert_eq!(stored[0], raw_msg);
  assert!(stored[1].starts_with(b"DKIM-Signature:"));
  verify_dkim_msg(&stored[1], &dkim_txt).expect("DKIM verify on large segmented payload");
}
