use super::*;

#[test]
fn ml22_esmtp_syntax_ehlo_auth_pipelining_and_helo_fallback() {
  let cfg = SmtpServerCfg::inbound("mx.test");
  let ehlo = String::from_utf8(format_ehlo_reply(&cfg, false, false)).expect("utf8");
  assert!(ehlo.contains("ENHANCEDSTATUSCODES"));
  assert!(!ehlo.contains("SMTPUTF8"));

  // Quoted local-part with '>' and escapes, domainless Postmaster, and IPv4/IPv6 literals.
  assert_eq!(
    parse_envelope_addr("FROM:<\"a>b \\\"c\\\" d\"@example.test>", "FROM", false),
    Some("\"a>b \\\"c\\\" d\"@example.test".to_owned())
  );
  assert_eq!(
    parse_envelope_addr("TO:<Postmaster>", "TO", false),
    Some("Postmaster".to_owned())
  );
  assert_eq!(
    parse_envelope_addr("FROM:<u@[192.0.2.1]>", "FROM", false),
    Some("u@[192.0.2.1]".to_owned())
  );
  assert_eq!(
    parse_envelope_addr("TO:<u@[IPv6:2001:db8::1]>", "TO", false),
    Some("u@[IPv6:2001:db8::1]".to_owned())
  );
  assert_eq!(parse_envelope_addr("TO:<u@[999.0.0.1]>", "TO", false), None);
  assert_eq!(
    parse_envelope_addr(
      &format!("TO:<{}@example.test>", "a".repeat(65)),
      "TO",
      false
    ),
    None
  );

  // Strict SIZE extraction rejects non-digits and duplicate SIZE=.
  assert_eq!(extract_size_param("FROM:<a@b.test> SIZE=+10"), None);
  assert_eq!(extract_size_param("FROM:<a@b.test> SIZE=10 SIZE=20"), None);
  assert_eq!(
    extract_size_param("FROM:<a@b.test> SIZE=512 BODY=8BITMIME"),
    Some(512)
  );

  // AUTH PLAIN rejects authzid != authcid.
  assert_eq!(
    decode_auth_plain(&STANDARD.encode(b"admin\0alice@example.test\0secret")),
    None
  );
  assert_eq!(
    decode_auth_plain(&STANDARD.encode(b"alice@example.test\0alice@example.test\0secret")),
    Some(("alice@example.test".to_owned(), b"secret".to_vec()))
  );

  // Server rejects unknown MAIL/RCPT parameters (555), malformed SIZE (501), and pipelined AUTH (501).
  let (exec, core, pool) = setup();
  let route = RecordingRoute::default();
  let deliver = CaptureDeliver::default();
  let seen_hosts = Rc::new(RefCell::new(Vec::new()));
  let auth = CaptureIpAuth {
    seen_hosts: Rc::clone(&seen_hosts),
  };
  exec.block_on(async {
    let in_listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind 25");
    let in_addr = in_listener.local_addr().expect("addr 25");
    let srv25 = Rc::new(SmtpServer::plaintext(
      SmtpServerCfg::inbound("mx.test"),
      Rc::clone(&pool),
    ));
    let abort25 = AbortSource::new();
    let tok25 = abort25.token();
    let deliver_in = Rc::new(CaptureDeliver::default());
    let route = Rc::new(route);
    let task25 = spawn_local(async move {
      let _ = srv25
        .serve_inbound_listener(in_listener, route, deliver_in, &tok25)
        .await;
    });

    let mut c25 = RawClient::plain(
      TcpStream::connect(core.clone(), in_addr).await.unwrap(),
      Rc::clone(&pool),
    );
    assert_eq!(c25.read_reply().await.expect("220").0, 220);
    c25.write_raw(b"EHLO p.test\r\n").await;
    assert_eq!(c25.read_reply().await.expect("ehlo").0, 250);
    c25.write_raw(b"MAIL FROM:<a@p.test> SIZE=bad\r\n").await;
    assert_eq!(c25.read_reply().await.expect("501").0, 501);
    c25.write_raw(b"MAIL FROM:<a@p.test> REQUIRETLS\r\n").await;
    assert_eq!(c25.read_reply().await.expect("555").0, 555);
    c25
      .write_raw(b"MAIL FROM:<\"x>y\"@p.test> BODY=8BITMIME\r\n")
      .await;
    assert_eq!(c25.read_reply().await.expect("250").0, 250);
    c25
      .write_raw(b"RCPT TO:<Postmaster> NOTIFY=NEVER\r\n")
      .await;
    assert_eq!(c25.read_reply().await.expect("555 rcpt").0, 555);
    c25.write_raw(b"RCPT TO:<Postmaster>\r\nQUIT\r\n").await;
    assert_eq!(c25.read_reply().await.expect("250 rcpt").0, 250);
    assert_eq!(c25.read_reply().await.expect("221").0, 221);

    abort25.abort();
    let _ = task25.await;

    // AUTH pipelining rejection on submission port 587.
    let sub_listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind 587");
    let sub_addr = sub_listener.local_addr().expect("addr 587");
    let srv587 = Rc::new(SmtpServer::with_cert_store(
      SmtpServerCfg::submit_587("submit.test"),
      test_cert_store(),
      Rc::clone(&pool),
    ));
    let abort587 = AbortSource::new();
    let tok587 = abort587.token();
    let task587 = spawn_local(async move {
      let _ = srv587
        .serve_submit_listener(sub_listener, Rc::new(auth), Rc::new(deliver), &tok587)
        .await;
    });

    let mut c587 = RawClient::plain(
      TcpStream::connect(core.clone(), sub_addr).await.unwrap(),
      Rc::clone(&pool),
    );
    assert_eq!(c587.read_reply().await.expect("220").0, 220);
    c587.write_raw(b"STARTTLS\r\n").await;
    assert_eq!(c587.read_reply().await.expect("220").0, 220);
    c587.upgrade_tls("localhost").await;
    c587.write_raw(b"EHLO mua.test\r\n").await;
    assert_eq!(c587.read_reply().await.expect("ehlo").0, 250);
    let cred = STANDARD.encode(b"\0alice@example.test\0good");
    c587
      .write_raw(format!("AUTH PLAIN {cred}\r\nMAIL FROM:<alice@example.test>\r\n").as_bytes())
      .await;
    assert_eq!(c587.read_reply().await.expect("501 pipeline").0, 501);
    abort587.abort();
    let _ = task587.await;

    // SmtpClient falls back from EHLO 502 to HELO on legacy servers.
    let helo_listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind legacy");
    let helo_addr = helo_listener.local_addr().expect("legacy addr");
    let helo_task = spawn_local(async move {
      let (stream, _) = helo_listener.accept().await.expect("accept");
      let mut srv = RawClient::plain(stream, Rc::clone(&pool));
      srv.write_raw(b"220 legacy.test SMTP\r\n").await;
      let ehlo = srv.read_line_opt().await.expect("ehlo");
      assert!(ehlo.starts_with("EHLO "));
      srv.write_raw(b"502 5.5.1 EHLO unsupported\r\n").await;
      let helo = srv.read_line_opt().await.expect("helo");
      assert!(helo.starts_with("HELO "));
      srv.write_raw(b"250 legacy.test\r\n").await;
      let mail = srv.read_line_opt().await.expect("mail");
      assert_eq!(mail, "MAIL FROM:<a@sender.test>\r\n");
      srv.write_raw(b"250 OK\r\n").await;
      let rcpt = srv.read_line_opt().await.expect("rcpt");
      assert_eq!(rcpt, "RCPT TO:<b@legacy.test>\r\n");
      srv.write_raw(b"250 OK\r\n").await;
      assert_eq!(srv.read_line_opt().await.expect("data"), "DATA\r\n");
      srv.write_raw(b"354 Go\r\n").await;
      while let Some(line) = srv.read_line_opt().await {
        if line == ".\r\n" {
          break;
        }
      }
      srv.write_raw(b"250 Queued\r\n").await;
      let _ = srv.read_line_opt().await;
    });

    let cli_cfg = SmtpClientCfg::new(SocketAddr::from(([127, 0, 0, 1], 53)));
    let client = SmtpClient::new(core, cli_cfg, SimpleOutbound, test_client_tls_cfg(false));
    let out = client
      .send_direct(
        hio_smtp::DirectTarget::new(helo_addr, "legacy.test"),
        "a@sender.test",
        "sender.test",
        &["b@legacy.test".to_owned()],
        b"Subject: helo\r\n\r\nhi\r\n",
      )
      .await
      .expect("helo fallback");
    assert!(matches!(
      &out[0].outcome,
      SendOutcome::Delivered { code: 250, .. }
    ));
    let _ = helo_task.await;
  });
  assert!(
    seen_hosts.borrow().is_empty(),
    "pipelined AUTH must not call verify"
  );
}

#[derive(Clone)]
enum TlsaTestMode {
  SecureEe { digest: Vec<u8> },
  UnsignedEe { digest: Vec<u8> },
  ServFail,
}

async fn spawn_mock_dns_server(
  core: NetCore<MockDriver>,
  smtp_port: u16,
  mode: TlsaTestMode,
  stop: hio_sync::AbortToken,
) -> (SocketAddr, hio_exec::JoinHandle<()>) {
  let udp = UdpSock::bind(core, SocketAddr::from(([127, 0, 0, 1], 0))).expect("bind dns");
  let dns_addr = udp.local_addr().expect("dns addr");
  let tlsa_owner = format!("_{smtp_port}._tcp.localhost");
  let task = spawn_local(async move {
    let mut rx = LocalBufMut::with_cap(2048);
    while !stop.is_aborted() {
      let (res, buf) = match hio_exec::select(stop.aborted(), udp.recv_from(rx)).await {
        hio_exec::Either::Left(_) => break,
        hio_exec::Either::Right(pair) => pair,
      };
      rx = buf;
      let Ok((n, peer)) = res else {
        break;
      };
      let Ok(req) = Message::decode(&rx.as_slice()[..n]) else {
        continue;
      };
      let mut header = Header {
        id: req.header.id,
        qdcount: u16::try_from(req.question_li.len()).unwrap_or(1),
        ..Header::default()
      };
      header.set_response(true);
      header.set_rd(req.header.is_rd());
      header.set_aa(true);
      header.set_rcode(RCode::NoError);
      let mut reply = Message {
        header,
        question_li: req.question_li.clone(),
        answer_li: Vec::new(),
        authority_li: Vec::new(),
        additional_li: Vec::new(),
      };
      let q = &req.question_li[0];
      if q.qtype == QType::Mx.code() && q.name.eq_ignore_ascii_case("dane.test") {
        reply.answer_li.push(ResourceRecord {
          name: q.name.clone(),
          rclass: CLASS_IN,
          ttl: 60,
          rdata: RData::Mx {
            pref: 10,
            exchange: "localhost".to_owned(),
          },
        });
      } else if q.qtype == QType::A.code() && q.name.eq_ignore_ascii_case("localhost") {
        reply.answer_li.push(ResourceRecord {
          name: q.name.clone(),
          rclass: CLASS_IN,
          ttl: 60,
          rdata: RData::A([127, 0, 0, 1]),
        });
      } else if q.qtype == QType::Tlsa.code() && q.name.eq_ignore_ascii_case(&tlsa_owner) {
        match &mode {
          TlsaTestMode::SecureEe { digest } => {
            reply.header.set_ad(true);
            reply.answer_li.push(ResourceRecord {
              name: q.name.clone(),
              rclass: CLASS_IN,
              ttl: 60,
              rdata: RData::Tlsa {
                usage: 3,
                selector: 1,
                matching_type: 1,
                data: digest.clone(),
              },
            });
          }
          TlsaTestMode::UnsignedEe { digest } => {
            reply.header.set_ad(false);
            reply.answer_li.push(ResourceRecord {
              name: q.name.clone(),
              rclass: CLASS_IN,
              ttl: 60,
              rdata: RData::Tlsa {
                usage: 3,
                selector: 1,
                matching_type: 1,
                data: digest.clone(),
              },
            });
          }
          TlsaTestMode::ServFail => {
            reply.header.set_rcode(RCode::ServFail);
          }
        }
      } else {
        reply.header.set_rcode(RCode::NxDomain);
      }
      if let Ok(bytes) = reply.encode() {
        let mut tx = LocalBufMut::with_cap(bytes.len());
        tx.put_slice(&bytes);
        let _ = udp.send_to(tx.freeze(), peer).await;
      }
    }
  });
  (dns_addr, task)
}

#[test]
fn ml16_dane_verifier_and_end_to_end_dnssec_policy() {
  let spki = independent_spki_der(LOCALHOST_CERT_DER);
  let good_digest = independent_sha256(&spki);
  let wrong_digest = vec![0xAA; 32];

  // Direct DaneCertVerifier checks: 3 1 1 match vs mismatch, and 2 1 1 TA match vs mismatch.
  let alg = rustls_graviola_quic::default_provider().signature_verification_algorithms;
  let ee_cert = CertificateDer::from(LOCALHOST_CERT_DER.to_vec());
  let name = ServerName::try_from("localhost").expect("server name");
  let now = UnixTime::now();

  let verifier_ok = DaneCertVerifier::new(
    vec![hio_dns::TlsaRecord {
      usage: 3,
      selector: 1,
      matching_type: 1,
      cert_data: good_digest.clone(),
    }],
    alg,
  );
  let _: ServerCertVerified = verifier_ok
    .verify_server_cert(&ee_cert, &[], &name, &[], now)
    .expect("3 1 1 match");

  let verifier_bad = DaneCertVerifier::new(
    vec![hio_dns::TlsaRecord {
      usage: 3,
      selector: 1,
      matching_type: 1,
      cert_data: wrong_digest.clone(),
    }],
    alg,
  );
  assert!(matches!(
    verifier_bad.verify_server_cert(&ee_cert, &[], &name, &[], now),
    Err(RustlsError::InvalidCertificate(
      CertificateError::UnknownIssuer
    ))
  ));

  let ta_ok = DaneCertVerifier::new(
    vec![hio_dns::TlsaRecord {
      usage: 2,
      selector: 1,
      matching_type: 1,
      cert_data: good_digest.clone(),
    }],
    alg,
  );
  let _: ServerCertVerified = ta_ok
    .verify_server_cert(&ee_cert, &[], &name, &[], now)
    .expect("2 1 1 match");

  // Case 1: AD=1 + valid 3 1 1 succeeds WITHOUT any WebPKI root CAs!
  let (exec, core, pool) = setup();
  let mail_li = Rc::new(RefCell::new(Vec::new()));
  let deliver = CaptureDeliver {
    mail_li: Rc::clone(&mail_li),
    abort_cnt: Rc::new(Cell::new(0)),
  };
  exec.block_on(async {
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind");
    let smtp_addr = listener.local_addr().expect("addr");
    let server = Rc::new(SmtpServer::with_cert_store(
      SmtpServerCfg::inbound("localhost"),
      test_cert_store(),
      Rc::clone(&pool),
    ));
    let stop = AbortSource::new();
    let tok = stop.token();
    let route = Rc::new(RecordingRoute::default());
    let srv_task = spawn_local(async move {
      let _ = server
        .serve_inbound_listener(listener, route, Rc::new(deliver), &tok)
        .await;
    });

    let (dns_addr, dns_task) = spawn_mock_dns_server(
      core.clone(),
      smtp_addr.port(),
      TlsaTestMode::SecureEe {
        digest: good_digest.clone(),
      },
      stop.token(),
    )
    .await;

    let mut cli_cfg = SmtpClientCfg::new(dns_addr);
    cli_cfg.default_port = smtp_addr.port();
    let client = SmtpClient::new(core, cli_cfg, SimpleOutbound, test_client_tls_cfg(false));
    let res = client
      .send_mail(
        "a@sender.test",
        "sender.test",
        &["b@dane.test".to_owned()],
        b"Subject: dane\r\n\r\nhi\r\n",
      )
      .await
      .expect("send_mail");
    assert!(matches!(
      &res[0].outcome,
      SendOutcome::Delivered { code: 250, .. }
    ));

    stop.abort();
    let _ = srv_task.await;
    let _ = dns_task.await;
  });
  assert_eq!(mail_li.borrow().len(), 1);

  // Case 2: AD=1 + mismatched 3 1 1 returns TempFail and delivers 0 messages.
  // Case 3: DNSSEC SERVFAIL returns TempFail without downgrading to plaintext.
  for mode in [
    TlsaTestMode::SecureEe {
      digest: wrong_digest.clone(),
    },
    TlsaTestMode::ServFail,
  ] {
    let (exec, core, pool) = setup();
    let mail_from_cnt = Rc::new(Cell::new(0));
    let route = Rc::new(RecordingRoute {
      mail_from_cnt: Rc::clone(&mail_from_cnt),
    });
    let deliver = CaptureDeliver::default();
    exec.block_on(async {
      let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind");
      let smtp_addr = listener.local_addr().expect("addr");
      let server = Rc::new(SmtpServer::with_cert_store(
        SmtpServerCfg::inbound("localhost"),
        test_cert_store(),
        Rc::clone(&pool),
      ));
      let stop = AbortSource::new();
      let tok = stop.token();
      let srv_task = spawn_local(async move {
        let _ = server
          .serve_inbound_listener(listener, route, Rc::new(deliver), &tok)
          .await;
      });
      let (dns_addr, dns_task) =
        spawn_mock_dns_server(core.clone(), smtp_addr.port(), mode, stop.token()).await;
      let mut cli_cfg = SmtpClientCfg::new(dns_addr);
      cli_cfg.default_port = smtp_addr.port();
      let client = SmtpClient::new(core, cli_cfg, SimpleOutbound, test_client_tls_cfg(true));
      let res = client
        .send_mail(
          "a@sender.test",
          "sender.test",
          &["b@dane.test".to_owned()],
          b"Subject: fail\r\n\r\nhi\r\n",
        )
        .await
        .expect("tempfail");
      assert!(matches!(
        &res[0].outcome,
        SendOutcome::TempFail { code: 451, .. }
      ));
      stop.abort();
      let _ = srv_task.await;
      let _ = dns_task.await;
    });
    assert_eq!(
      mail_from_cnt.get(),
      0,
      "failed DANE/DNSSEC must abort before MAIL FROM"
    );
  }

  // Case 4: AD=0 with bad TLSA record falls back to normal WebPKI opportunistic STARTTLS.
  let (exec, core, pool) = setup();
  let deliver = CaptureDeliver::default();
  let delivered_li = Rc::clone(&deliver.mail_li);
  exec.block_on(async {
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind");
    let smtp_addr = listener.local_addr().expect("addr");
    let server = Rc::new(SmtpServer::with_cert_store(
      SmtpServerCfg::inbound("localhost"),
      test_cert_store(),
      Rc::clone(&pool),
    ));
    let stop = AbortSource::new();
    let tok = stop.token();
    let route = Rc::new(RecordingRoute::default());
    let srv_task = spawn_local(async move {
      let _ = server
        .serve_inbound_listener(listener, route, Rc::new(deliver), &tok)
        .await;
    });
    let (dns_addr, dns_task) = spawn_mock_dns_server(
      core.clone(),
      smtp_addr.port(),
      TlsaTestMode::UnsignedEe {
        digest: wrong_digest,
      },
      stop.token(),
    )
    .await;
    let mut cli_cfg = SmtpClientCfg::new(dns_addr);
    cli_cfg.default_port = smtp_addr.port();
    let client = SmtpClient::new(core, cli_cfg, SimpleOutbound, test_client_tls_cfg(true));
    let res = client
      .send_mail(
        "a@sender.test",
        "sender.test",
        &["b@dane.test".to_owned()],
        b"Subject: unsigned\r\n\r\nhi\r\n",
      )
      .await
      .expect("unsigned fallback");
    assert!(matches!(
      &res[0].outcome,
      SendOutcome::Delivered { code: 250, .. }
    ));
    stop.abort();
    let _ = srv_task.await;
    let _ = dns_task.await;
  });
  assert_eq!(delivered_li.borrow().len(), 1);
}
