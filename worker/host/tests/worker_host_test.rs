use std::{net::Ipv4Addr, time::Duration};

use anydb_kv_mock::spi::MemKvStore;
use anydb_kv_spi::{HlcTs, KeyRange, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_obj_api::MemObjStore;
use anydb_worker_host::{
  DbHostAdapter, ERROR_KEY_PREFIX, EgressPolicy, HioFetchHost, HioSocketHost, KvErrorSink,
  ObjHostAdapter,
};
use anydb_worker_spi::{
  DbHost, ErrorRecord, ErrorSink, FetchHost, ObjHost, SocketHost, SocketStream, WorkerErr,
  WorkerMethod, WorkerReq,
};
use hio::{
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  current_net_core, tcp,
  time::sleep,
};
use hio_cert::{bundle::server_config_builder, client::client_config_builder};
use hio_tls::{TlsAcceptor, TlsConnector};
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
  let obj = ObjHostAdapter::new(MemObjStore::new());
  obj
    .put("worker/1/ops/cert/index.js", b"export default {}")
    .await
    .unwrap();
  assert_eq!(
    obj.get("worker/1/ops/cert/index.js").await.unwrap(),
    b"export default {}"
  );
  assert_eq!(
    obj
      .range_read("worker/1/ops/cert/index.js", 7, 7)
      .await
      .unwrap(),
    b"default"
  );
  assert!(obj.delete("worker/1/ops/cert/index.js").await.unwrap());

  let kv = MemKvStore::new();
  let db = DbHostAdapter::new(kv.clone());
  db.write_batch(&[WriteItem {
    key: b"k1".to_vec(),
    op: WriteOp::Put(b"v1".to_vec()),
    cond: WriteCond::None,
  }])
  .await
  .unwrap();
  assert_eq!(db.get(b"k1").await.unwrap(), Some(b"v1".to_vec()));
  assert_eq!(
    db.scan(&KeyRange::forward(b"k0", b"k9", 5))
      .await
      .unwrap()
      .len(),
    1
  );

  let sink = KvErrorSink::new(kv.clone());
  sink
    .record_error(ErrorRecord {
      event_id: 99,
      tenant_id: 7,
      target_path: Box::from("/ops/cert/dispatch"),
      err_code: Box::from("TIMEOUT"),
      err_msg: Box::from("upstream timed out"),
      ts: HlcTs::new(1234, 0),
      attempt: 3,
    })
    .await
    .unwrap();
  let err_rows = kv
    .scan(
      &KeyRange::forward(ERROR_KEY_PREFIX.as_bytes(), b"sys/erz", 10),
      None,
      None,
    )
    .await
    .unwrap();
  assert_eq!(err_rows.len(), 1);
  assert!(String::from_utf8_lossy(&err_rows[0].val).contains("TIMEOUT"));
}
