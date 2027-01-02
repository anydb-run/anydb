use std::{
  cell::{Cell, RefCell},
  net::{IpAddr, Ipv4Addr, Ipv6Addr},
  rc::Rc,
  time::Duration,
};

use anydb_mock_kv::MemKvStore;
use anydb_rel_sys::{TRIGGER_ERROR_SCHEMA, TriggerErrorRecord, TriggerErrorRecordKey};
use anydb_spi_rel::{RelStaticTable, RelTxn};
use anydb_spi_tenant::{TriggerCtx, sys_table_id};
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};
use anydb_spi_worker::{
  EmailBinding, EmailBindingSpec, EmailBlobRef, OutboundEmailReq, OutboundEmailRes, SocketHost,
  SocketStream, WorkerErr, WorkerResult,
};
use anydb_store::KvRelEngine;
use anydb_worker_host::{EgressPolicy, EmailHostAdapter, HioSocketHost, interleave_addrs_rfc8305};
use hio::{
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  current_net_core,
  net::SockCfg,
  tcp::{self, DEFAULT_BACKLOG, TcpListener},
  time::{sleep, timeout},
};

#[test]
fn gv1_45_interleave_addrs_rfc8305_balances_families() {
  let v4_a = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1));
  let v4_b = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 2));
  let v6_a = IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 1));
  let v6_b = IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 2));

  assert_eq!(
    interleave_addrs_rfc8305(vec![v4_a, v4_b, v6_a]),
    vec![v6_a, v4_a, v4_b]
  );
  assert_eq!(
    interleave_addrs_rfc8305(vec![v6_a, v6_b, v4_a]),
    vec![v6_a, v4_a, v6_b]
  );
  assert_eq!(interleave_addrs_rfc8305(vec![v4_a, v4_b]), vec![v4_a, v4_b]);
  assert!(interleave_addrs_rfc8305(Vec::new()).is_empty());
}

#[hio::test]
async fn gv1_45_socket_stream_reuses_buffers_across_roundtrips() {
  let listener = tcp::listen((Ipv4Addr::LOCALHOST, 0)).expect("listen");
  let port = listener.local_addr().expect("local addr").port();
  let srv = hio::spawn_local(async move {
    let (mut sock, _) = listener.accept().await.expect("accept");
    loop {
      let (res, buf) = sock.read(vec![0_u8; 256]).await;
      let n = res.expect("read");
      if n == 0 {
        break;
      }
      let (wres, _) = sock.write_all(buf[..n].to_vec()).await;
      wres.expect("write");
      sock.flush().await.expect("flush");
    }
  });

  let dialer = HioSocketHost::new(EgressPolicy::loopback_only());
  let mut stream = dialer
    .connect_tcp("127.0.0.1", port, Duration::from_secs(2))
    .await
    .expect("connect");

  let first = vec![b'A'; 128];
  stream
    .write_all(&first, Duration::from_secs(2))
    .await
    .expect("write first");
  let echo_first = stream
    .read(256, Duration::from_secs(2))
    .await
    .expect("read first");
  assert_eq!(echo_first, first);

  let second = b"short";
  stream
    .write_all(second, Duration::from_secs(2))
    .await
    .expect("write second");
  let echo_second = stream
    .read(256, Duration::from_secs(2))
    .await
    .expect("read second");
  assert_eq!(echo_second, second);

  stream.shutdown_write().await.expect("shutdown");
  let _ = srv.await;
}

#[hio::test]
async fn gv1_45_email_loop_depth_error_preserves_existing_row_and_tracks_counts() {
  #[derive(Clone, Default)]
  struct DummyEmail {
    sent: Rc<RefCell<Vec<Box<str>>>>,
  }

  impl EmailBinding for DummyEmail {
    async fn send_email(
      &self,
      _binding: &str,
      req: OutboundEmailReq,
      _ctx: TriggerCtx,
    ) -> WorkerResult<OutboundEmailRes> {
      let accepted = 1;
      self.sent.borrow_mut().push(req.subject);
      Ok(OutboundEmailRes {
        message_id: 1,
        outbox_id: 1,
        accepted,
      })
    }

    async fn read_email_raw(
      &self,
      _blob: &EmailBlobRef,
      _offset: u64,
      _len: usize,
    ) -> WorkerResult<Vec<u8>> {
      Ok(Vec::new())
    }

    async fn create_account(&self, _tenant_id: TenantId, _address: &str) -> WorkerResult<u64> {
      Ok(1)
    }
  }

  let kv = MemKvStore::new();
  let tenant_id = TenantId::new(15).expect("tenant");
  let rel = KvRelEngine::new(kv.clone());
  rel.register_static_table(&TRIGGER_ERROR_SCHEMA);
  rel.register_table(TRIGGER_ERROR_SCHEMA.to_table_meta());

  {
    let mut txn = rel
      .begin(
        tenant_id,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::TRIGGER_ERROR,
      )
      .await
      .expect("begin seed");
    TriggerErrorRecord::put(
      &mut txn,
      &TriggerErrorRecord {
        error_id: 77,
        tenant_id: tenant_id.get(),
        rule_id: 9,
        event_id: 77,
        hop_depth: 1,
        code: 1008,
        message: String::from("existing-trigger-error"),
        occurred_ms: 1_234,
      },
    )
    .await
    .expect("put seed");
    txn.commit().await.expect("commit seed");
  }

  let adapter = EmailHostAdapter::new(
    DummyEmail::default(),
    kv,
    tenant_id,
    vec![EmailBindingSpec {
      binding: Box::from("MAIL"),
      allow_domain_li: vec![Box::from("ops.example.com")],
      max_send_per_call: 4,
    }],
  )
  .with_max_depth(3);

  let req = || OutboundEmailReq {
    from: Box::from("bot@ops.example.com"),
    to: Box::from("team@partner.example.com"),
    subject: Box::from("notice"),
    body: b"hello".to_vec(),
    header_li: Vec::new(),
  };

  adapter
    .send_email("MAIL", req(), TriggerCtx::new(77))
    .await
    .expect("send 1");
  adapter
    .send_email("MAIL", req(), TriggerCtx::new(77))
    .await
    .expect("send 2");
  assert_eq!(adapter.sent_count("MAIL"), 2);

  let err = adapter
    .send_email(
      "MAIL",
      req(),
      TriggerCtx {
        trace_id: 77,
        hop_depth: 3,
      },
    )
    .await
    .expect_err("loop depth denied");
  assert_eq!(err, WorkerErr::LoopDepthExceeded);

  let txn = rel
    .begin(
      tenant_id,
      DatabaseId::new(0),
      SchemaId::new(0),
      sys_table_id::TRIGGER_ERROR,
    )
    .await
    .expect("begin verify");
  let seeded = TriggerErrorRecord::get(
    &txn,
    &TriggerErrorRecordKey {
      tenant_id: tenant_id.get(),
      error_id: 77,
    },
  )
  .await
  .expect("get seeded")
  .expect("seeded preserved");
  assert_eq!(seeded.code, 1008);
  assert_eq!(seeded.message, "existing-trigger-error");

  let tagged_id = 77_u64 ^ 0x454d_4149_4c00_0000;
  let email_row = TriggerErrorRecord::get(
    &txn,
    &TriggerErrorRecordKey {
      tenant_id: tenant_id.get(),
      error_id: tagged_id,
    },
  )
  .await
  .expect("get email row")
  .expect("email row recorded separately");
  assert_eq!(email_row.code, 1001);
  assert_eq!(email_row.event_id, 77);
  assert_eq!(email_row.message, "LOOP_DEPTH_EXCEEDED");
}

#[hio::test]
async fn gv1_45_email_loop_error_uses_isolated_key_space() {
  #[derive(Clone, Default)]
  struct NoopEmail;

  impl EmailBinding for NoopEmail {
    async fn send_email(
      &self,
      _binding: &str,
      _req: OutboundEmailReq,
      _ctx: TriggerCtx,
    ) -> WorkerResult<OutboundEmailRes> {
      Ok(OutboundEmailRes {
        message_id: 1,
        outbox_id: 1,
        accepted: 1,
      })
    }

    async fn read_email_raw(
      &self,
      _blob: &EmailBlobRef,
      _offset: u64,
      _len: usize,
    ) -> WorkerResult<Vec<u8>> {
      Ok(Vec::new())
    }

    async fn create_account(&self, _tenant_id: TenantId, _address: &str) -> WorkerResult<u64> {
      Ok(1)
    }
  }

  let kv = MemKvStore::new();
  let tenant_id = TenantId::new(16).expect("tenant");
  let adapter = EmailHostAdapter::new(
    NoopEmail,
    kv.clone(),
    tenant_id,
    vec![EmailBindingSpec {
      binding: Box::from("MAIL"),
      allow_domain_li: vec![Box::from("ops.example.com")],
      max_send_per_call: 2,
    }],
  )
  .with_max_depth(1);

  let err = adapter
    .send_email(
      "MAIL",
      OutboundEmailReq {
        from: Box::from("bot@ops.example.com"),
        to: Box::from("team@partner.example.com"),
        subject: Box::from("loop"),
        body: Vec::new(),
        header_li: Vec::new(),
      },
      TriggerCtx {
        trace_id: 91,
        hop_depth: 1,
      },
    )
    .await
    .expect_err("loop depth denied");
  assert_eq!(err, WorkerErr::LoopDepthExceeded);
  assert_eq!(adapter.sent_count("MAIL"), 0);

  let rel = KvRelEngine::new(kv);
  rel.register_static_table(&TRIGGER_ERROR_SCHEMA);
  rel.register_table(TRIGGER_ERROR_SCHEMA.to_table_meta());
  let txn = rel
    .begin(
      tenant_id,
      DatabaseId::new(0),
      SchemaId::new(0),
      sys_table_id::TRIGGER_ERROR,
    )
    .await
    .expect("begin");
  let tagged_id = 91_u64 ^ 0x454d_4149_4c00_0000;
  let row = TriggerErrorRecord::get(
    &txn,
    &TriggerErrorRecordKey {
      tenant_id: tenant_id.get(),
      error_id: tagged_id,
    },
  )
  .await
  .expect("get tagged")
  .expect("tagged row");
  assert_eq!(row.code, 1001);
  assert_eq!(row.event_id, 91);
  let bare = TriggerErrorRecord::get(
    &txn,
    &TriggerErrorRecordKey {
      tenant_id: tenant_id.get(),
      error_id: 91,
    },
  )
  .await
  .expect("get bare");
  assert!(bare.is_none());
}

#[hio::test]
async fn gv5_61_socket_read_caps_chunk_and_shares_write_deadline() {
  let listener = tcp::listen((Ipv4Addr::LOCALHOST, 0)).expect("listen");
  let port = listener.local_addr().expect("addr").port();
  let server_payload = vec![0x5Au8; 96 * 1024];
  let srv = hio::spawn_local(async move {
    let (mut sock, _) = listener.accept().await.expect("accept");
    let _ = sock.write_all(server_payload).await;
    let drain = vec![0_u8; 64];
    let _ = sock.read(drain).await;
  });

  let dialer = HioSocketHost::new(EgressPolicy::loopback_only());
  let mut stream = dialer
    .connect_tcp("127.0.0.1", port, Duration::from_secs(2))
    .await
    .expect("connect");

  // Asking for 1 MiB in one read call must be bounded to at most 64 KiB per read.
  let first = stream
    .read(1024 * 1024, Duration::from_secs(2))
    .await
    .expect("first chunk");
  assert!(!first.is_empty());
  assert!(first.len() <= 64 * 1024);

  // Zero-duration write_all must expire immediately under the shared EgressDeadline
  // without closing the socket, so subsequent I/O on the stream still succeeds.
  let err = stream
    .write_all(b"expired", Duration::ZERO)
    .await
    .expect_err("zero deadline must time out");
  assert_eq!(err, WorkerErr::Timeout);
  assert!(
    stream
      .read(0, Duration::from_secs(1))
      .await
      .expect("read(0) remains open after pre-write timeout")
      .is_empty()
  );
  stream
    .write_all(b"ok", Duration::from_secs(2))
    .await
    .expect("stream remains writable after pre-write timeout");
  stream
    .shutdown_write()
    .await
    .expect("shutdown_write succeeds after pre-write timeout");
  drop(stream);
  timeout(Duration::from_secs(2), srv)
    .await
    .expect("server task should exit after stream drop")
    .expect("server task join");
}

#[hio::test]
async fn gv5_61_socket_mid_write_timeout_closes_stream() {
  let cfg = SockCfg::new()
    .with_reuse_addr(true)
    .with_rcv_buf(Some(4096));
  let listener = TcpListener::bind_with_opt(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    &cfg,
    DEFAULT_BACKLOG,
  )
  .expect("listen");
  let port = listener.local_addr().expect("addr").port();
  let done = Rc::new(Cell::new(false));
  let done_srv = Rc::clone(&done);
  let srv = hio::spawn_local(async move {
    let (_sock, _) = listener.accept().await.expect("accept");
    while !done_srv.get() {
      sleep(Duration::from_millis(5)).await;
    }
  });

  let dialer = HioSocketHost::new(EgressPolicy::loopback_only());
  let mut stream = dialer
    .connect_tcp("127.0.0.1", port, Duration::from_secs(2))
    .await
    .expect("connect");

  // Write enough data to fill the peer's small receive window so write_all
  // enters kernel I/O and times out mid-flight rather than before starting.
  let payload = vec![0xAB_u8; 8 * 1024 * 1024];
  let err = stream
    .write_all(&payload, Duration::from_millis(50))
    .await
    .expect_err("stalled write_all must time out");
  assert_eq!(err, WorkerErr::Timeout);

  // Once an in-flight write times out, the stream is closed and all operations fail closed.
  assert!(matches!(
    stream.read(0, Duration::from_secs(1)).await,
    Err(WorkerErr::InvalidState(_))
  ));
  assert!(matches!(
    stream.read(1, Duration::from_secs(1)).await,
    Err(WorkerErr::InvalidState(_))
  ));
  assert!(matches!(
    stream.write_all(b"after", Duration::from_secs(1)).await,
    Err(WorkerErr::InvalidState(_))
  ));
  assert!(matches!(
    stream.shutdown_write().await,
    Err(WorkerErr::InvalidState(_))
  ));

  done.set(true);
  timeout(Duration::from_secs(2), srv)
    .await
    .expect("server task should exit")
    .expect("server task join");
}
