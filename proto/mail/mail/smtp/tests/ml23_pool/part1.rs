use super::*;

#[test]
fn ml23_pool_reuses_tcp_tls_with_rset_respects_cap_and_evicts_idle() {
  let (exec, core, pool) = setup();
  let next_src = Rc::new(Cell::new(None));
  let picked_li = Rc::new(RefCell::new(Vec::new()));

  exec.block_on(Box::pin(async {
    let stop = AbortSource::new();
    let (smtp_addr, stats, srv_task) = spawn_mock_smtp(
      core.clone(),
      SocketAddr::from(([127, 0, 0, 1], 0)),
      Rc::clone(&pool),
      MockBehavior::NormalTls,
      stop.token(),
    )
    .await;
    let (dns_addr, dns_task) = spawn_dns(
      core.clone(),
      DnsSpec::MxRecords(
        vec![("pool.test".to_owned(), vec![(10, "localhost".to_owned())])],
        vec![("localhost".to_owned(), vec![[127, 0, 0, 1]])],
      ),
      stop.token(),
    )
    .await;

    let mut cfg = SmtpClientCfg::new(dns_addr);
    cfg.default_port = smtp_addr.port();
    cfg.require_tls = true;
    cfg.max_pool_conn = 8;
    cfg.max_deliveries_per_conn = 3;
    cfg.timeouts.idle = Duration::from_millis(250);

    let outbound = TestOutbound {
      picker: DynamicPicker {
        next_src: Rc::clone(&next_src),
        picked_li: Rc::clone(&picked_li),
      },
      dkim_key: None,
    };
    let client = SmtpClient::new(core, cfg, outbound, test_client_tls_cfg());

    // 3 consecutive deliveries to the same MX reuse 1 TCP + 1 TLS session via 2 RSETs,
    // then QUIT on the 3rd because max_deliveries_per_conn = 3.
    for i in 1..=3_u8 {
      let body = format!("Subject: msg {i}\r\n\r\nhello {i}\r\n");
      let res = client
        .send_mail(
          "a@sender.test",
          "sender.test",
          &["u@pool.test".to_owned()],
          body.as_bytes(),
        )
        .await
        .expect("send");
      assert!(matches!(
        &res[0].outcome,
        SendOutcome::Delivered { mx_host, code: 250, .. } if mx_host == "localhost"
      ));
      let expected_pool_len = if i < 3 { 1 } else { 0 };
      assert_eq!(client.pool_len(), expected_pool_len);
    }
    yield_now().await;

    {
      let st = stats.borrow();
      assert_eq!(st.accept_cnt, 1, "3 mails must share 1 TCP connection");
      assert_eq!(st.tls_cnt, 1, "3 mails must share 1 TLS handshake");
      assert_eq!(st.ehlo_cnt, 2, "only pre-TLS and post-TLS EHLO once");
      assert_eq!(st.rset_cnt, 2, "2 RSET commands before mails #2 and #3");
      assert_eq!(st.mail_cnt, 3);
      assert_eq!(st.quit_cnt, 1, "3rd delivery hits cap and emits QUIT");
      assert_eq!(st.bodies.len(), 3);
    }
    let caps = client
      .cached_ehlo_caps("localhost", smtp_addr.port(), true)
      .expect("clock")
      .expect("cached post-TLS EHLO caps");
    assert!(caps.eight_bit_mime);
    assert_eq!(caps.size_limit, Some(10_485_760));

    // Mail #4 opens a fresh connection and leaves it pooled; idle timeout evicts it.
    let res4 = client
      .send_mail(
        "a@sender.test",
        "sender.test",
        &["u@pool.test".to_owned()],
        b"Subject: msg 4\r\n\r\nhello 4\r\n",
      )
      .await
      .expect("send 4");
    assert!(matches!(
      &res4[0].outcome,
      SendOutcome::Delivered { code: 250, .. }
    ));
    assert_eq!(client.pool_len(), 1);
    assert_eq!(stats.borrow().accept_cnt, 2);

    sleep(Duration::from_millis(300)).await;
    assert_eq!(client.evict_idle().expect("evict"), 1);
    assert_eq!(client.pool_len(), 0);

    // Mail #5 after idle eviction dials a new TCP connection.
    let _ = client
      .send_mail(
        "a@sender.test",
        "sender.test",
        &["u@pool.test".to_owned()],
        b"Subject: msg 5\r\n\r\nhello 5\r\n",
      )
      .await
      .expect("send 5");
    assert_eq!(stats.borrow().accept_cnt, 3);
    assert_eq!(client.pool_len(), 1);

    // Different src_ip in picker isolates pool keys: 127.0.0.2 must NOT reuse None entry.
    next_src.set(Some(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2))));
    let res6 = client
      .send_mail(
        "a@sender2.test",
        "sender2.test",
        &["u@pool.test".to_owned()],
        b"Subject: msg 6\r\n\r\nhello 6\r\n",
      )
      .await
      .expect("send 6");
    assert!(matches!(
      &res6[0].outcome,
      SendOutcome::Delivered {
        src_ip: Some(IpAddr::V4(_)),
        code: 250,
        ..
      }
    ));
    assert_eq!(stats.borrow().accept_cnt, 4);
    assert_eq!(client.pool_len(), 2);

    // Subsequent delivery with src_ip = 127.0.0.2 reuses that bucket's pooled connection via RSET.
    let res7 = client
      .send_mail(
        "a@sender2.test",
        "sender2.test",
        &["u@pool.test".to_owned()],
        b"Subject: msg 7\r\n\r\nhello 7\r\n",
      )
      .await
      .expect("send 7");
    assert!(matches!(
      &res7[0].outcome,
      SendOutcome::Delivered { code: 250, .. }
    ));
    assert_eq!(stats.borrow().accept_cnt, 4);
    assert_eq!(stats.borrow().rset_cnt, 3);
    assert_eq!(client.pool_len(), 2);

    // Switching back to None reuses the original None bucket's pooled connection via RSET.
    next_src.set(None);
    let res8 = client
      .send_mail(
        "a@sender.test",
        "sender.test",
        &["u@pool.test".to_owned()],
        b"Subject: msg 8\r\n\r\nhello 8\r\n",
      )
      .await
      .expect("send 8");
    assert!(matches!(
      &res8[0].outcome,
      SendOutcome::Delivered { code: 250, .. }
    ));
    assert_eq!(stats.borrow().accept_cnt, 4);
    assert_eq!(stats.borrow().rset_cnt, 4);
    assert_eq!(client.pool_len(), 2);

    drop(client);
    stop.abort();
    let _ = srv_task.await;
    let _ = dns_task.await;
  }));
}

#[test]
fn ml23_equal_pref_mx_and_same_family_addr_shuffling() {
  let (exec, core, pool) = setup();

  exec.block_on(Box::pin(async {
    let stop = AbortSource::new();
    let port = 25251_u16;
    let (_, stats_a, task_a) = spawn_mock_smtp(
      core.clone(),
      SocketAddr::from(([10, 20, 0, 1], port)),
      Rc::clone(&pool),
      MockBehavior::NormalPlain,
      stop.token(),
    )
    .await;
    let (_, stats_b, task_b) = spawn_mock_smtp(
      core.clone(),
      SocketAddr::from(([10, 20, 0, 2], port)),
      Rc::clone(&pool),
      MockBehavior::NormalPlain,
      stop.token(),
    )
    .await;
    let (_, stats_backup, task_bak) = spawn_mock_smtp(
      core.clone(),
      SocketAddr::from(([10, 20, 0, 3], port)),
      Rc::clone(&pool),
      MockBehavior::NormalPlain,
      stop.token(),
    )
    .await;
    let (_, stats_c, task_c) = spawn_mock_smtp(
      core.clone(),
      SocketAddr::from(([10, 20, 1, 1], port)),
      Rc::clone(&pool),
      MockBehavior::NormalPlain,
      stop.token(),
    )
    .await;
    let (_, stats_d, task_d) = spawn_mock_smtp(
      core.clone(),
      SocketAddr::from(([10, 20, 1, 2], port)),
      Rc::clone(&pool),
      MockBehavior::NormalPlain,
      stop.token(),
    )
    .await;

    let (dns_addr, dns_task) = spawn_dns(
      core.clone(),
      DnsSpec::MxRecords(
        vec![
          (
            "balanced.test".to_owned(),
            vec![
              (10, "mx-a.balanced.test".to_owned()),
              (10, "mx-b.balanced.test".to_owned()),
              (20, "mx-backup.balanced.test".to_owned()),
            ],
          ),
          (
            "multi-a.test".to_owned(),
            vec![(10, "mx.multi-a.test".to_owned())],
          ),
        ],
        vec![
          ("mx-a.balanced.test".to_owned(), vec![[10, 20, 0, 1]]),
          ("mx-b.balanced.test".to_owned(), vec![[10, 20, 0, 2]]),
          ("mx-backup.balanced.test".to_owned(), vec![[10, 20, 0, 3]]),
          (
            "mx.multi-a.test".to_owned(),
            vec![[10, 20, 1, 1], [10, 20, 1, 2]],
          ),
        ],
      ),
      stop.token(),
    )
    .await;

    let mut cfg = SmtpClientCfg::new(dns_addr);
    cfg.default_port = port;
    cfg.max_pool_conn = 0;

    let outbound = TestOutbound {
      picker: DynamicPicker {
        next_src: Rc::new(Cell::new(None)),
        picked_li: Rc::new(RefCell::new(Vec::new())),
      },
      dkim_key: None,
    };
    let client = SmtpClient::new(core, cfg, outbound, test_client_tls_cfg());

    for _ in 0..30 {
      let res = client
        .send_mail(
          "a@sender.test",
          "sender.test",
          &["u@balanced.test".to_owned()],
          b"Subject: bal\r\n\r\nhi\r\n",
        )
        .await
        .expect("send balanced");
      assert!(matches!(
        &res[0].outcome,
        SendOutcome::Delivered { code: 250, .. }
      ));
    }

    let cnt_a = stats_a.borrow().accept_cnt;
    let cnt_b = stats_b.borrow().accept_cnt;
    let cnt_bak = stats_backup.borrow().accept_cnt;
    assert_eq!(cnt_a + cnt_b, 30);
    assert!(
      cnt_a >= 5 && cnt_b >= 5,
      "skewed MX shuffle: a={cnt_a}, b={cnt_b}"
    );
    assert_eq!(
      cnt_bak, 0,
      "lower-priority MX must not be hit when pref-10 MXs succeed"
    );

    for _ in 0..30 {
      let res = client
        .send_mail(
          "a@sender.test",
          "sender.test",
          &["u@multi-a.test".to_owned()],
          b"Subject: a-rec\r\n\r\nhi\r\n",
        )
        .await
        .expect("send multi-a");
      assert!(matches!(
        &res[0].outcome,
        SendOutcome::Delivered { code: 250, .. }
      ));
    }
    let cnt_c = stats_c.borrow().accept_cnt;
    let cnt_d = stats_d.borrow().accept_cnt;
    assert_eq!(cnt_c + cnt_d, 30);
    assert!(
      cnt_c >= 5 && cnt_d >= 5,
      "skewed A shuffle: c={cnt_c}, d={cnt_d}"
    );

    stop.abort();
    let _ = task_a.await;
    let _ = task_b.await;
    let _ = task_bak.await;
    let _ = task_c.await;
    let _ = task_d.await;
    let _ = dns_task.await;
  }));
}

#[test]
fn ml23_421_450_failover_and_data_dot_timeout_no_retry() {
  let (exec, core, pool) = setup();

  exec.block_on(Box::pin(async {
    let stop = AbortSource::new();
    let port = 25252_u16;
    let (_, stats_421, task_421) = spawn_mock_smtp(
      core.clone(),
      SocketAddr::from(([10, 30, 0, 1], port)),
      Rc::clone(&pool),
      MockBehavior::Greet421,
      stop.token(),
    )
    .await;
    let (_, stats_450, task_450) = spawn_mock_smtp(
      core.clone(),
      SocketAddr::from(([10, 30, 0, 2], port)),
      Rc::clone(&pool),
      MockBehavior::Rcpt450,
      stop.token(),
    )
    .await;
    let (_, stats_ok, task_ok) = spawn_mock_smtp(
      core.clone(),
      SocketAddr::from(([10, 30, 0, 3], port)),
      Rc::clone(&pool),
      MockBehavior::NormalPlain,
      stop.token(),
    )
    .await;
    let (_, stats_dot_stall, task_dot_stall) = spawn_mock_smtp(
      core.clone(),
      SocketAddr::from(([10, 30, 1, 1], port)),
      Rc::clone(&pool),
      MockBehavior::DataDotStall {
        stall: Duration::from_millis(200),
      },
      stop.token(),
    )
    .await;
    let (_, stats_dot_bak, task_dot_bak) = spawn_mock_smtp(
      core.clone(),
      SocketAddr::from(([10, 30, 1, 2], port)),
      Rc::clone(&pool),
      MockBehavior::NormalPlain,
      stop.token(),
    )
    .await;

    let (dns_addr, dns_task) = spawn_dns(
      core.clone(),
      DnsSpec::MxRecords(
        vec![
          (
            "failover421.test".to_owned(),
            vec![
              (10, "mx421.test".to_owned()),
              (20, "mx450.test".to_owned()),
              (30, "mxok.test".to_owned()),
            ],
          ),
          (
            "dotstall.test".to_owned(),
            vec![
              (10, "mxdot.test".to_owned()),
              (20, "mxdot-bak.test".to_owned()),
            ],
          ),
        ],
        vec![
          ("mx421.test".to_owned(), vec![[10, 30, 0, 1]]),
          ("mx450.test".to_owned(), vec![[10, 30, 0, 2]]),
          ("mxok.test".to_owned(), vec![[10, 30, 0, 3]]),
          ("mxdot.test".to_owned(), vec![[10, 30, 1, 1]]),
          ("mxdot-bak.test".to_owned(), vec![[10, 30, 1, 2]]),
        ],
      ),
      stop.token(),
    )
    .await;

    let mut cfg = SmtpClientCfg::new(dns_addr);
    cfg.default_port = port;
    cfg.timeouts.data_dot = Duration::from_millis(35);

    let outbound = TestOutbound {
      picker: DynamicPicker {
        next_src: Rc::new(Cell::new(None)),
        picked_li: Rc::new(RefCell::new(Vec::new())),
      },
      dkim_key: None,
    };
    let client = SmtpClient::new(core, cfg, outbound, test_client_tls_cfg());

    // 421 banner on MX1 + 450 all-RCPT on MX2 must fail over to MX3.
    let res_failover = client
      .send_mail(
        "a@sender.test",
        "sender.test",
        &["u@failover421.test".to_owned()],
        b"Subject: failover\r\n\r\nhi\r\n",
      )
      .await
      .expect("failover");
    assert!(matches!(
      &res_failover[0].outcome,
      SendOutcome::Delivered { mx_host, code: 250, .. } if mx_host == "mxok.test"
    ));
    assert_eq!(stats_421.borrow().accept_cnt, 1);
    assert_eq!(stats_450.borrow().accept_cnt, 1);
    assert_eq!(stats_ok.borrow().bodies.len(), 1);

    // DATA dot timeout after sending .\r\n MUST NOT switch to backup MX (prevents duplicates).
    let res_dot = client
      .send_mail(
        "a@sender.test",
        "sender.test",
        &["u@dotstall.test".to_owned()],
        b"Subject: dot timeout\r\n\r\nbody\r\n",
      )
      .await
      .expect("dot timeout result");
    assert!(matches!(
      &res_dot[0].outcome,
      SendOutcome::TempFail {
        mx_host,
        code: 451,
        stage: FailStage::DataDot,
        ..
      } if mx_host == "mxdot.test"
    ));
    assert!(res_dot[0].outcome.is_ambiguous_data_dot());
    assert_eq!(stats_dot_stall.borrow().dot_received_cnt, 1);
    assert_eq!(
      stats_dot_bak.borrow().accept_cnt,
      0,
      "backup MX must never be dialed after ambiguous DATA dot timeout"
    );

    drop(client);
    stop.abort();
    let _ = task_421.await;
    let _ = task_450.await;
    let _ = task_ok.await;
    let _ = task_dot_stall.await;
    let _ = task_dot_bak.await;
    let _ = dns_task.await;
  }));
}
