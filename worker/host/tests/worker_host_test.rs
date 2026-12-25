use std::{
  cell::Cell,
  net::Ipv4Addr,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_rel_sys::{
  TRIGGER_ERROR_SCHEMA, TriggerErrorRecord, TriggerErrorRecordKey, schema_to_table_meta,
};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_obj::{PutCond, RangeSpec};
use anydb_spi_rel::{RelStaticTable, RelTxn};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};
use anydb_spi_worker::{
  ErrorRecord, ErrorSink, FetchHost, HeaderItem, ObjGetOpt, ObjGetRes, ObjHost, ObjListOpt,
  ObjOnlyIf, ObjPutOpt, SocketHost, SocketStream, WorkerErr, WorkerMethod, WorkerReq,
};
use anydb_store::KvRelEngine;
use anydb_worker_host::{
  ERROR_KEY_PREFIX, EgressDeadline, EgressPolicy, HioFetchHost, HioSocketHost, KvErrorSink,
  ObjHostAdapter,
};
use hio::{current_net_core, tcp};
use hio_buf::WriteRentExt;
use hio_cert::{bundle::server_config_builder, client::client_config_builder};
use hio_exec::{sleep, timeout};
use hio_tls::{TlsAcceptor, TlsConnector};
use hio_trait::{AsyncReadRent, AsyncWriteRent};
use hlc_clock::HlcTs;
use rcgen::generate_simple_self_signed;
use rustls::{
  RootCertStore,
  pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer},
};

#[test]
fn egress_policy_blocks_ssrf_and_enforces_allowlist() {
  let strict = EgressPolicy::strict();
  assert!(strict.check_host("127.0.0.1").is_err());
  assert!(strict.check_host("::1").is_err());
  assert!(strict.check_host("localhost").is_err());
  assert!(strict.check_host("10.0.0.1").is_err());
  assert!(strict.check_host("192.168.1.5").is_err());
  assert!(strict.check_host("169.254.169.254").is_err());
  assert!(strict.check_host("metadata.google.internal").is_err());
  assert!(strict.check_host("example.com").is_ok());

  let allow = EgressPolicy::strict().with_allow_host(".aliyuncs.com");
  assert!(allow.check_host("cdn.aliyuncs.com").is_ok());
  assert!(allow.check_host("aliyuncs.com").is_ok());
  assert!(allow.check_host("evil.com").is_err());

  // Re-resolution guard validates every returned address before any dial.
  assert!(
    strict
      .check_resolved("example.com", &["93.184.216.34".parse().unwrap()])
      .is_ok()
  );
  assert!(
    strict
      .check_resolved("example.com", &["127.0.0.1".parse().unwrap()])
      .is_err()
  );
  assert!(
    strict
      .check_resolved("example.com", &["169.254.169.254".parse().unwrap()])
      .is_err()
  );
  assert!(
    strict
      .check_resolved("example.com", &["100.64.0.1".parse().unwrap()])
      .is_err()
  );
}

#[hio::test]
async fn denied_target_never_opens_a_tcp_connection() {
  let listener = tcp::listen((Ipv4Addr::LOCALHOST, 0)).unwrap();
  let port = listener.local_addr().unwrap().port();
  let dial_cnt = Rc::new(Cell::new(0_u32));
  let dial_cnt_srv = Rc::clone(&dial_cnt);
  let srv = hio::spawn_local(async move {
    if timeout(Duration::from_millis(120), listener.accept())
      .await
      .is_ok()
    {
      dial_cnt_srv.set(dial_cnt_srv.get() + 1);
    }
  });
  let fetch = HioFetchHost::new(EgressPolicy::strict(), 2).unwrap();
  let res = fetch
    .fetch(
      WorkerReq {
        method: WorkerMethod::Get,
        url: Box::from(format!("http://127.0.0.1:{port}/denied")),
        header_li: Vec::new(),
        body: Vec::new(),
      },
      Duration::from_secs(1),
      1024,
    )
    .await;
  assert!(matches!(res, Err(WorkerErr::EgressDenied(_))));
  let socket = HioSocketHost::new(EgressPolicy::strict());
  let res = socket
    .connect_tcp("127.0.0.1", port, Duration::from_secs(1))
    .await;
  assert!(matches!(res, Err(WorkerErr::EgressDenied(_))));
  hio_exec::sleep(Duration::from_millis(80)).await;
  assert_eq!(dial_cnt.get(), 0);
  let _ = srv.await;
}

#[hio::test]
async fn redirect_and_total_timeout_budget_are_monotonic() {
  let listener = tcp::listen((Ipv4Addr::LOCALHOST, 0)).unwrap();
  let port = listener.local_addr().unwrap().port();
  let srv = hio::spawn_local(async move {
    for _ in 0..3 {
      let Ok((mut sock, _)) = listener.accept().await else {
        break;
      };
      hio::spawn_local(async move {
        let (res, buf) = sock.read(vec![0_u8; 4096]).await;
        if res.is_err() {
          return;
        }
        let text = String::from_utf8_lossy(&buf);
        if text.starts_with("GET /slow_redir ") {
          sleep(Duration::from_millis(80)).await;
          let _ = sock
            .write_all(
              b"HTTP/1.1 302 Found\r\nLocation: /slow\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                .to_vec(),
            )
            .await;
        } else if text.starts_with("GET /deny_redir ") {
          let _ = sock
            .write_all(
              b"HTTP/1.1 302 Found\r\nLocation: http://10.0.0.1/secret\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                .to_vec(),
            )
            .await;
        } else {
          sleep(Duration::from_millis(150)).await;
          let _ = sock
            .write_all(
              b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\nslow".to_vec(),
            )
            .await;
        }
        let _ = sock.flush().await;
      });
    }
  });
  let fetch = HioFetchHost::new(EgressPolicy::loopback_only(), 3).unwrap();
  let started = Instant::now();
  let res = fetch
    .fetch(
      WorkerReq {
        method: WorkerMethod::Get,
        url: Box::from(format!("http://127.0.0.1:{port}/slow_redir")),
        header_li: Vec::new(),
        body: Vec::new(),
      },
      Duration::from_millis(120),
      1024,
    )
    .await;
  let elapsed = started.elapsed();
  assert_eq!(res, Err(WorkerErr::Timeout));
  // The shared budget must not reset for the redirected hop.
  assert!(elapsed < Duration::from_millis(190));

  let denied = fetch
    .fetch(
      WorkerReq {
        method: WorkerMethod::Get,
        url: Box::from(format!("http://127.0.0.1:{port}/deny_redir")),
        header_li: Vec::new(),
        body: Vec::new(),
      },
      Duration::from_secs(1),
      1024,
    )
    .await;
  assert!(matches!(denied, Err(WorkerErr::EgressDenied(_))));
  let _ = srv.await;
  let deadline = EgressDeadline::new(Duration::from_millis(60));
  let remain = deadline.remaining().unwrap();
  assert!(remain <= Duration::from_millis(60));
  sleep(Duration::from_millis(70)).await;
  assert_eq!(deadline.remaining(), Err(WorkerErr::Timeout));
}

#[hio::test]
async fn fetch_host_get_body_cap_redirect_timeout_and_ssrf() {
  let listener = tcp::listen((Ipv4Addr::LOCALHOST, 0)).unwrap();
  let port = listener.local_addr().unwrap().port();

  let srv = hio::spawn_local(async move {
    for _ in 0..5 {
      let Ok((mut sock, _)) = listener.accept().await else {
        break;
      };
      hio::spawn_local(async move {
        let (res, buf) = sock.read(vec![0_u8; 4096]).await;
        if res.is_err() {
          return;
        }
        let req_text = String::from_utf8_lossy(&buf);
        let resp = if req_text.starts_with("GET /ok ") {
          "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello"
        } else if req_text.starts_with("GET /big ") {
          "HTTP/1.1 200 OK\r\nContent-Length: 64\r\nConnection: close\r\n\r\n0123456789012345678901234567890123456789012345678901234567890123"
        } else if req_text.starts_with("GET /redir ") {
          "HTTP/1.1 302 Found\r\nLocation: /ok\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        } else {
          sleep(Duration::from_millis(300)).await;
          "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\nslow"
        };
        let _ = sock.write_all(resp.as_bytes().to_vec()).await;
        let _ = sock.flush().await;
      });
    }
  });

  // Strict policy denies loopback immediately.
  let strict_fetch = HioFetchHost::new(EgressPolicy::strict(), 2).unwrap();
  let denied = strict_fetch
    .fetch(
      WorkerReq {
        method: WorkerMethod::Get,
        url: Box::from(format!("http://127.0.0.1:{port}/ok")),
        header_li: Vec::new(),
        body: Vec::new(),
      },
      Duration::from_secs(2),
      1024,
    )
    .await;
  assert!(matches!(denied, Err(WorkerErr::EgressDenied(_))));

  let fetch = HioFetchHost::new(EgressPolicy::loopback_only(), 2).unwrap();
  // Normal GET.
  let ok_res = fetch
    .fetch(
      WorkerReq {
        method: WorkerMethod::Get,
        url: Box::from(format!("http://127.0.0.1:{port}/ok")),
        header_li: Vec::new(),
        body: Vec::new(),
      },
      Duration::from_secs(2),
      1024,
    )
    .await
    .unwrap();
  assert_eq!(ok_res.status, 200);
  assert_eq!(ok_res.body, b"hello");

  // Body cap triggers BodyTooLarge.
  let big_res = fetch
    .fetch(
      WorkerReq {
        method: WorkerMethod::Get,
        url: Box::from(format!("http://127.0.0.1:{port}/big")),
        header_li: Vec::new(),
        body: Vec::new(),
      },
      Duration::from_secs(2),
      16,
    )
    .await;
  assert_eq!(big_res, Err(WorkerErr::BodyTooLarge { limit: 16 }));

  // Redirect hop validated and followed to /ok.
  let redir_res = fetch
    .fetch(
      WorkerReq {
        method: WorkerMethod::Get,
        url: Box::from(format!("http://127.0.0.1:{port}/redir")),
        header_li: Vec::new(),
        body: Vec::new(),
      },
      Duration::from_secs(2),
      1024,
    )
    .await
    .unwrap();
  assert_eq!(redir_res.status, 200);
  assert_eq!(redir_res.body, b"hello");

  // Slow endpoint triggers Timeout.
  let slow_res = fetch
    .fetch(
      WorkerReq {
        method: WorkerMethod::Get,
        url: Box::from(format!("http://127.0.0.1:{port}/slow")),
        header_li: Vec::new(),
        body: Vec::new(),
      },
      Duration::from_millis(50),
      1024,
    )
    .await;
  assert_eq!(slow_res, Err(WorkerErr::Timeout));

  let _ = srv.await;
}

#[hio::test]
async fn socket_host_tcp_half_close_and_tls() {
  // Plain TCP loopback echo + half-close.
  let listener = tcp::listen((Ipv4Addr::LOCALHOST, 0)).unwrap();
  let tcp_port = listener.local_addr().unwrap().port();
  let tcp_srv = hio::spawn_local(async move {
    let (mut sock, _) = listener.accept().await.unwrap();
    let mut received = Vec::new();
    loop {
      let (res, buf) = sock.read(vec![0_u8; 64]).await;
      let n = res.unwrap();
      if n == 0 {
        break;
      }
      received.extend_from_slice(&buf[..n]);
    }
    let _ = sock.write_all(received).await;
    let _ = sock.flush().await;
  });

  let dialer = HioSocketHost::new(EgressPolicy::loopback_only());
  let mut stream = dialer
    .connect_tcp("127.0.0.1", tcp_port, Duration::from_secs(2))
    .await
    .unwrap();
  stream
    .write_all(b"ping-half-close", Duration::from_secs(2))
    .await
    .unwrap();
  stream.shutdown_write().await.unwrap();
  let echoed = stream.read(64, Duration::from_secs(2)).await.unwrap();
  assert_eq!(echoed, b"ping-half-close");
  let _ = tcp_srv.await;

  // Direct TLS loopback handshake using rcgen self-signed cert.
  let cert = generate_simple_self_signed(vec![String::from("localhost")]).unwrap();
  let cert_der = cert.cert.der().to_vec();
  let key_der = cert.signing_key.serialize_der();

  let server_cfg = server_config_builder()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(
      vec![CertificateDer::from(cert_der.clone())],
      PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key_der)),
    )
    .unwrap();
  let mut roots = RootCertStore::empty();
  roots.add(CertificateDer::from(cert_der)).unwrap();
  let client_cfg = client_config_builder()
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();

  let tls_listener = tcp::listen((Ipv4Addr::LOCALHOST, 0)).unwrap();
  let tls_port = tls_listener.local_addr().unwrap().port();
  let acceptor = TlsAcceptor::new(server_cfg.into(), current_net_core().shared_pool());
  let tls_srv = hio::spawn_local(async move {
    let (sock, _) = tls_listener.accept().await.unwrap();
    let mut tls = acceptor.accept(sock).await.unwrap();
    let (res, buf) = tls.read(vec![0_u8; 32]).await;
    let n = res.unwrap();
    let _ = tls.write_all(buf[..n].to_vec()).await;
    let _ = tls.flush().await;
  });

  let tls_dialer = HioSocketHost::new(EgressPolicy::loopback_only()).with_tls(TlsConnector::new(
    client_cfg.into(),
    current_net_core().shared_pool(),
  ));
  let mut tls_stream = tls_dialer
    .connect_tls("localhost", tls_port, Duration::from_secs(2))
    .await
    .unwrap();
  tls_stream
    .write_all(b"secure-hi", Duration::from_secs(2))
    .await
    .unwrap();
  let tls_reply = tls_stream.read(32, Duration::from_secs(2)).await.unwrap();
  assert_eq!(tls_reply, b"secure-hi");
  let _ = tls_srv.await;
}

#[hio::test]
async fn obj_db_and_error_sink_adapters() {
  let mem_obj = MemObjStore::new();
  let obj = ObjHostAdapter::scoped(mem_obj.clone(), "tenant/7", false).unwrap();
  // Cross-tenant traversal must be rejected.
  assert!(matches!(
    obj.head("../tenant/8/secret.txt").await,
    Err(WorkerErr::EgressDenied(_))
  ));
  let m1 = obj
    .put(
      "ops/cert/index.js",
      b"export default {}",
      ObjPutOpt::default(),
    )
    .await
    .unwrap()
    .unwrap();
  assert_eq!(m1.key.as_str(), "ops/cert/index.js");
  // IfAbsent returns Ok(None) when object already exists.
  assert!(
    obj
      .put(
        "ops/cert/index.js",
        b"overwrite",
        ObjPutOpt {
          cond: PutCond::if_absent(),
          ..ObjPutOpt::default()
        },
      )
      .await
      .unwrap()
      .is_none()
  );
  // head + conditional get + exact byte range read.
  assert_eq!(obj.head("missing.js").await.unwrap(), None);
  let head = obj.head("ops/cert/index.js").await.unwrap().unwrap();
  assert_eq!(head.etag, m1.etag);
  let failed = obj
    .get(
      "ops/cert/index.js",
      ObjGetOpt {
        range: None,
        only_if: Some(ObjOnlyIf {
          etag_matches: Some(m1.etag.wrapping_add(1)),
          etag_does_not_match: None,
        }),
      },
    )
    .await
    .unwrap();
  assert!(matches!(failed, ObjGetRes::PreconditionFailed(_)));
  let sliced = obj
    .get(
      "ops/cert/index.js",
      ObjGetOpt {
        range: Some(RangeSpec { off: 7, len: 7 }),
        only_if: Some(ObjOnlyIf {
          etag_matches: Some(m1.etag),
          etag_does_not_match: None,
        }),
      },
    )
    .await
    .unwrap();
  match sliced {
    ObjGetRes::Body(body) => assert_eq!(body.data, b"default"),
    other => panic!("unexpected get outcome: {other:?}"),
  }
  // R2-style list with delimiter folding & cursor pagination.
  obj
    .put("assets/a.txt", b"a", ObjPutOpt::default())
    .await
    .unwrap();
  obj
    .put("assets/b.txt", b"b", ObjPutOpt::default())
    .await
    .unwrap();
  obj
    .put("assets/sub/c.txt", b"c", ObjPutOpt::default())
    .await
    .unwrap();
  let page1 = obj
    .list(ObjListOpt {
      prefix: Some(Box::from("assets/")),
      limit: 2,
      cursor: None,
      delimiter: Some(Box::from("/")),
    })
    .await
    .unwrap();
  assert_eq!(page1.object_li.len(), 2);
  assert!(page1.truncated);
  assert!(page1.cursor.is_some());
  let page2 = obj
    .list(ObjListOpt {
      prefix: Some(Box::from("assets/")),
      limit: 2,
      cursor: page1.cursor,
      delimiter: Some(Box::from("/")),
    })
    .await
    .unwrap();
  assert_eq!(page2.delimited_prefix_li, vec![Box::from("assets/sub/")]);
  assert!(!page2.truncated);

  // Read-only binding rejects put and delete_batch.
  let ro = ObjHostAdapter::scoped(mem_obj, "tenant/7", true).unwrap();
  assert!(matches!(
    ro.put("assets/d.txt", b"d", ObjPutOpt::default()).await,
    Err(WorkerErr::EgressDenied(_))
  ));
  assert!(matches!(
    ro.delete_batch(&["assets/a.txt"]).await,
    Err(WorkerErr::EgressDenied(_))
  ));
  assert_eq!(
    obj
      .delete_batch(&["ops/cert/index.js", "missing.js"])
      .await
      .unwrap(),
    1
  );
  obj
    .put("assets/dup.txt", b"dup", ObjPutOpt::default())
    .await
    .unwrap();
  assert_eq!(
    obj
      .delete_batch_idx(&["assets/dup.txt", "missing.js", "assets/dup.txt"])
      .await
      .unwrap(),
    vec![0]
  );

  let kv = MemKvStore::new();
  let sink = KvErrorSink::new(kv.clone());
  let t7 = TenantId::new(7).unwrap();
  sink
    .record_error(ErrorRecord {
      event_id: 99,
      tenant_id: t7,
      target_path: Box::from("/ops/cert/dispatch"),
      err_code: Box::from("TIMEOUT"),
      err_msg: Box::from("upstream timed out"),
      ts: HlcTs::new(1234, 0),
      attempt: 3,
    })
    .await
    .unwrap();
  let raw_err_rows = kv
    .scan(
      &KeyRange::forward(ERROR_KEY_PREFIX.as_bytes(), b"sys/erz", 10),
      None,
      None,
    )
    .await
    .unwrap();
  assert!(
    raw_err_rows.is_empty(),
    "bare sys/err/ keys must remain empty"
  );

  let rel = KvRelEngine::new(kv.clone());
  rel.register_static_table(&TRIGGER_ERROR_SCHEMA);
  rel.register_table(schema_to_table_meta(&TRIGGER_ERROR_SCHEMA));
  let rtxn = rel
    .begin(
      t7,
      DatabaseId::new(0),
      SchemaId::new(0),
      sys_table_id::TRIGGER_ERROR,
    )
    .await
    .unwrap();
  let row = TriggerErrorRecord::get(
    &rtxn,
    &TriggerErrorRecordKey {
      tenant_id: t7.get(),
      error_id: 99,
    },
  )
  .await
  .unwrap()
  .expect("unified R03 trigger_error record present");
  rtxn.rollback().await.unwrap();
  assert_eq!(row.code, 1002);
  assert_eq!(row.hop_depth, 0);
  assert_eq!(row.occurred_ms, 1234);
  assert!(row.message.contains("TIMEOUT"));
  assert!(row.message.contains("attempt=3"));
}

#[hio::test]
async fn rv18_05_redirect_query_relative_path_cross_origin_and_bad_scheme() {
  let listener_same = tcp::listen((Ipv4Addr::LOCALHOST, 0)).unwrap();
  let port_same = listener_same.local_addr().unwrap().port();
  let listener_cross = tcp::listen((Ipv4Addr::LOCALHOST, 0)).unwrap();
  let port_cross = listener_cross.local_addr().unwrap().port();

  let same_srv = hio::spawn_local(async move {
    for _ in 0..8 {
      let Ok((mut sock, _)) = listener_same.accept().await else {
        break;
      };
      hio::spawn_local(async move {
        let (res, buf) = sock.read(vec![0_u8; 4096]).await;
        if res.is_err() {
          return;
        }
        let text = String::from_utf8_lossy(&buf);
        let first_line = text.lines().next().unwrap_or("");
        if first_line.starts_with("GET / ") {
          let resp = format!(
            "HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:{port_same}?q=1\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
          );
          let _ = sock.write_all(resp.into_bytes()).await;
        } else if first_line.starts_with("GET /?q=1 ") {
          let has_auth = text
            .to_ascii_lowercase()
            .contains("authorization: bearer sec");
          let has_cookie = text.to_ascii_lowercase().contains("cookie: sid=1");
          let body = format!("q1:{has_auth}:{has_cookie}");
          let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
          );
          let _ = sock.write_all(resp.into_bytes()).await;
        } else if first_line.starts_with("GET /a/b ") {
          let _ = sock
            .write_all(
              b"HTTP/1.1 302 Found\r\nLocation: c\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                .to_vec(),
            )
            .await;
        } else if first_line.starts_with("GET /a/c ") {
          let has_auth = text
            .to_ascii_lowercase()
            .contains("authorization: bearer sec");
          let body = format!("ac:{has_auth}");
          let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
          );
          let _ = sock.write_all(resp.into_bytes()).await;
        } else if first_line.starts_with("GET /to_cross ") {
          let resp = format!(
            "HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:{port_cross}/landed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
          );
          let _ = sock.write_all(resp.into_bytes()).await;
        } else if first_line.starts_with("GET /bad_file ") {
          let _ = sock
            .write_all(
              b"HTTP/1.1 302 Found\r\nLocation: file:///etc/passwd\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                .to_vec(),
            )
            .await;
        } else if first_line.starts_with("GET /bad_js ") {
          let _ = sock
            .write_all(
              b"HTTP/1.1 302 Found\r\nLocation: javascript:alert(1)\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                .to_vec(),
            )
            .await;
        } else if first_line.starts_with("GET /bad_userinfo ") {
          let resp = format!(
            "HTTP/1.1 302 Found\r\nLocation: http://user:pass@127.0.0.1:{port_same}/a/c\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
          );
          let _ = sock.write_all(resp.into_bytes()).await;
        } else {
          let _ = sock
            .write_all(
              b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec(),
            )
            .await;
        }
        let _ = sock.flush().await;
      });
    }
  });

  let cross_srv = hio::spawn_local(async move {
    if let Ok((mut sock, _)) = listener_cross.accept().await {
      let (_, buf) = sock.read(vec![0_u8; 4096]).await;
      let text = String::from_utf8_lossy(&buf).to_ascii_lowercase();
      let leaked = text.contains("authorization:") || text.contains("cookie:");
      let body = format!("cross_leaked:{leaked}");
      let resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
      );
      let _ = sock.write_all(resp.into_bytes()).await;
      let _ = sock.flush().await;
    }
  });

  let fetch = HioFetchHost::new(EgressPolicy::loopback_only(), 3).unwrap();
  let creds = || {
    vec![
      HeaderItem::new("Authorization", "Bearer sec"),
      HeaderItem::new("Cookie", "sid=1"),
    ]
  };

  // 1. Same-origin `?q=1` redirect keeps Authorization and Cookie headers.
  let same_query = fetch
    .fetch(
      WorkerReq {
        method: WorkerMethod::Get,
        url: Box::from(format!("http://127.0.0.1:{port_same}")),
        header_li: creds(),
        body: Vec::new(),
      },
      Duration::from_secs(2),
      1024,
    )
    .await
    .unwrap();
  assert_eq!(same_query.body, b"q1:true:true");

  // 2. Relative `c` from `/a/b` resolves to `/a/c` and keeps Authorization.
  let rel_dir = fetch
    .fetch(
      WorkerReq {
        method: WorkerMethod::Get,
        url: Box::from(format!("http://127.0.0.1:{port_same}/a/b")),
        header_li: creds(),
        body: Vec::new(),
      },
      Duration::from_secs(2),
      1024,
    )
    .await
    .unwrap();
  assert_eq!(rel_dir.body, b"ac:true");

  // 3. Cross-origin (distinct port) strips Authorization & Cookie.
  let cross = fetch
    .fetch(
      WorkerReq {
        method: WorkerMethod::Get,
        url: Box::from(format!("http://127.0.0.1:{port_same}/to_cross")),
        header_li: creds(),
        body: Vec::new(),
      },
      Duration::from_secs(2),
      1024,
    )
    .await
    .unwrap();
  assert_eq!(cross.body, b"cross_leaked:false");

  // 4. Non-http(s) schemes and userinfo spoofing are rejected immediately.
  for bad_path in ["/bad_file", "/bad_js", "/bad_userinfo"] {
    let err = fetch
      .fetch(
        WorkerReq {
          method: WorkerMethod::Get,
          url: Box::from(format!("http://127.0.0.1:{port_same}{bad_path}")),
          header_li: Vec::new(),
          body: Vec::new(),
        },
        Duration::from_secs(2),
        1024,
      )
      .await
      .expect_err("forbidden redirect target rejected");
    assert!(matches!(err, WorkerErr::Io(_)));
  }

  let _ = same_srv.await;
  let _ = cross_srv.await;
}

#[hio::test]
async fn scheme_relative_redirect_preserves_host_for_egress_and_follow() {
  let listener = tcp::listen((Ipv4Addr::LOCALHOST, 0)).unwrap();
  let port = listener.local_addr().unwrap().port();
  let srv = hio::spawn_local(async move {
    for _ in 0..3 {
      let Ok((mut sock, _)) = listener.accept().await else {
        break;
      };
      hio::spawn_local(async move {
        let (res, buf) = sock.read(vec![0_u8; 4096]).await;
        if res.is_err() {
          return;
        }
        let text = String::from_utf8_lossy(&buf);
        if text.starts_with("GET /deny_rel ") {
          let _ = sock
            .write_all(
              b"HTTP/1.1 302 Found\r\nLocation: //10.0.0.1/secret\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                .to_vec(),
            )
            .await;
        } else if text.starts_with("GET /follow_rel ") {
          let resp = format!(
            "HTTP/1.1 302 Found\r\nLocation: //127.0.0.1:{port}/ok\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
          );
          let _ = sock.write_all(resp.into_bytes()).await;
        } else {
          let _ = sock
            .write_all(
              b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok".to_vec(),
            )
            .await;
        }
        let _ = sock.flush().await;
      });
    }
  });
  let fetch = HioFetchHost::new(EgressPolicy::loopback_only(), 3).unwrap();
  let denied = fetch
    .fetch(
      WorkerReq {
        method: WorkerMethod::Get,
        url: Box::from(format!("http://127.0.0.1:{port}/deny_rel")),
        header_li: Vec::new(),
        body: Vec::new(),
      },
      Duration::from_secs(1),
      1024,
    )
    .await;
  assert!(matches!(denied, Err(WorkerErr::EgressDenied(_))));

  let ok = fetch
    .fetch(
      WorkerReq {
        method: WorkerMethod::Get,
        url: Box::from(format!("http://127.0.0.1:{port}/follow_rel")),
        header_li: Vec::new(),
        body: Vec::new(),
      },
      Duration::from_secs(1),
      1024,
    )
    .await
    .unwrap();
  assert_eq!(ok.status, 200);
  assert_eq!(ok.body, b"ok");
  let _ = srv.await;
}
