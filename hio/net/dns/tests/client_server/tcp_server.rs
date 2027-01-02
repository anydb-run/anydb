use core::{cell::Cell, time::Duration};
use std::{net::SocketAddr, rc::Rc};

use dns_wire::{
  CLASS_IN, Header, Message, QType, Question, RData, decode_tcp_frame_len, encode_tcp_frame,
};
use hio_buf::{LocalBuf, LocalBufMut, ReadRentExt, WriteRentExt};
use hio_dns::{DnsClient, DnsError, DnsServer, DnsServerCfg, QueryMode};
use hio_exec::{Executor, now_ns, sleep, spawn_local, timeout, yield_now};
use hio_mock::{ChaosCfg, MockDriver};
use hio_net::NetCore;
use hio_sync::AbortSource;
use hio_tcp::{TcpListener, TcpStream};
use hio_trait::{DriverCfg, ErrorKind};
use hio_udp::UdpSock;

use super::{TestZone, setup};

async fn tcp_query_once(
  stream: &mut TcpStream<MockDriver>,
  id: u16,
  name: &str,
  qtype: QType,
) -> Message {
  let msg = Message {
    header: Header {
      id,
      flags: 0x0100,
      qdcount: 1,
      ..Header::default()
    },
    question_li: vec![Question {
      name: name.to_owned(),
      qtype: qtype.code(),
      qclass: CLASS_IN,
    }],
    ..Message::default()
  };
  let wire = msg.encode().expect("encode query");
  let framed = encode_tcp_frame(&wire).expect("frame query");
  let mut tx = LocalBufMut::with_cap(framed.len());
  tx.put_slice(&framed);
  let (res, back) = stream.write_all(tx.freeze()).await;
  let _ = LocalBuf::try_into_mut(back);
  res.expect("write tcp query");

  let (res, len_buf) = stream.read_exact(LocalBufMut::with_cap(2)).await;
  res.expect("read reply len");
  let frame_len = decode_tcp_frame_len(len_buf.as_slice()).expect("decode reply len");
  let (res, body_buf) = stream.read_exact(LocalBufMut::with_cap(frame_len)).await;
  res.expect("read reply body");
  Message::decode(&body_buf.as_slice()[..frame_len]).expect("decode reply")
}

#[test]
fn udp_truncation_upgrades_to_tcp_and_pipelines() {
  let (_driver, exec, core) = setup();
  let lookup_cnt = Rc::new(Cell::new(0));
  let any_called = Rc::new(Cell::new(false));
  let version = Rc::new(Cell::new(0));
  exec.block_on(async {
    let addr = SocketAddr::from(([127, 0, 0, 1], 53053));
    let udp_sock = UdpSock::bind(core.clone(), addr).expect("bind udp");
    let tcp_listener = TcpListener::bind(core.clone(), addr).expect("bind tcp");
    let abort = AbortSource::new();
    let cfg = DnsServerCfg::default();
    let udp_zone = TestZone {
      lookup_cnt: Rc::clone(&lookup_cnt),
      any_called: Rc::clone(&any_called),
      version: Rc::clone(&version),
    };
    let tcp_zone = TestZone {
      lookup_cnt: Rc::clone(&lookup_cnt),
      any_called: Rc::clone(&any_called),
      version: Rc::clone(&version),
    };
    let udp_token = abort.token();
    let tcp_token = abort.token();
    let _udp_task = spawn_local(async move {
      let _ =
        DnsServer::<MockDriver, TestZone>::serve_udp(udp_sock, &udp_zone, cfg, &udp_token).await;
    });
    let _tcp_task = spawn_local(async move {
      let _ =
        DnsServer::<MockDriver, TestZone>::serve_tcp(tcp_listener, &tcp_zone, cfg, &tcp_token)
          .await;
    });

    let client = DnsClient::new(core.clone(), Duration::from_secs(1));
    let full = client
      .query_at(addr, "big.example", QType::Txt, QueryMode::DirectNoCache)
      .await
      .expect("auto tcp upgrade");
    assert!(!full.header.is_tc());
    assert_eq!(full.answer_li.len(), 12);
    // One lookup on UDP (truncated) and one retry lookup on TCP.
    assert_eq!(lookup_cnt.get(), 2);

    // Send two pipelined DNS-over-TCP queries on a single stream.
    let mut stream = TcpStream::connect(core.clone(), addr)
      .await
      .expect("connect tcp");
    let mut batch = Vec::new();
    for (id, qtype) in [(0x1111u16, QType::A), (0x2222u16, QType::Mx)] {
      let msg = Message {
        header: Header {
          id,
          flags: 0x0100,
          qdcount: 1,
          ..Header::default()
        },
        question_li: vec![Question {
          name: "all.example".to_owned(),
          qtype: qtype.code(),
          qclass: CLASS_IN,
        }],
        ..Message::default()
      };
      let wire = msg.encode().expect("encode query");
      batch.extend_from_slice(&encode_tcp_frame(&wire).expect("frame query"));
    }
    let mut tx = LocalBufMut::with_cap(batch.len());
    tx.put_slice(&batch);
    let (res, back) = stream.write_all(tx.freeze()).await;
    let _ = LocalBuf::try_into_mut(back);
    res.expect("write pipeline");

    let mut id_li = Vec::new();
    for _ in 0..2 {
      let (res, len_buf) = stream.read_exact(LocalBufMut::with_cap(2)).await;
      res.expect("read frame len");
      let frame_len = decode_tcp_frame_len(len_buf.as_slice()).expect("decode len");
      let (res, body_buf) = stream.read_exact(LocalBufMut::with_cap(frame_len)).await;
      res.expect("read frame body");
      let msg = Message::decode(&body_buf.as_slice()[..frame_len]).expect("decode reply");
      id_li.push(msg.header.id);
    }
    assert_eq!(id_li, vec![0x1111, 0x2222]);

    abort.abort();
    yield_now().await;
  });
}

#[test]
fn tcp_server_does_not_head_of_line_block_on_idle_client() {
  let (_driver, exec, core) = setup();
  let lookup_cnt = Rc::new(Cell::new(0));
  let any_called = Rc::new(Cell::new(false));
  let version = Rc::new(Cell::new(0));
  exec.block_on(async {
    let addr = SocketAddr::from(([127, 0, 0, 1], 53054));
    let tcp_listener = TcpListener::bind(core.clone(), addr).expect("bind tcp");
    let abort = AbortSource::new();
    let cfg = DnsServerCfg {
      tcp_idle_timeout: Duration::from_secs(10),
      ..DnsServerCfg::default()
    };
    let zone = TestZone {
      lookup_cnt: Rc::clone(&lookup_cnt),
      any_called,
      version,
    };
    let token = abort.token();
    let srv_task = spawn_local(async move {
      DnsServer::<MockDriver, TestZone>::serve_tcp(tcp_listener, &zone, cfg, &token)
        .await
        .expect("serve_tcp");
    });

    // Connection 1 connects and sits completely silent.
    let _idle_conn = TcpStream::connect(core.clone(), addr)
      .await
      .expect("connect idle");
    yield_now().await;

    // Connection 2 must be served immediately without waiting for connection 1's 10s idle timeout.
    let start_ns = now_ns();
    let mut active_conn = TcpStream::connect(core.clone(), addr)
      .await
      .expect("connect active");
    let reply = timeout(
      Duration::from_millis(200),
      tcp_query_once(&mut active_conn, 0x3333, "all.example", QType::A),
    )
    .await
    .expect("active tcp client must not wait for idle client");
    assert_eq!(reply.header.id, 0x3333);
    assert_eq!(reply.answer_li[0].rdata, RData::A([192, 0, 2, 10]));
    let elapsed_ns = now_ns().saturating_sub(start_ns);
    assert!(
      elapsed_ns < 100_000_000,
      "active tcp client stalled behind idle client (elapsed_ns={elapsed_ns})"
    );

    abort.abort();
    srv_task.await.expect("join serve_tcp");
  });
}

#[test]
fn tcp_server_enforces_max_tcp_conns_and_resumes_after_release() {
  let (_driver, exec, core) = setup();
  let lookup_cnt = Rc::new(Cell::new(0));
  let any_called = Rc::new(Cell::new(false));
  let version = Rc::new(Cell::new(0));
  exec.block_on(async {
    let addr = SocketAddr::from(([127, 0, 0, 1], 53055));
    let tcp_listener = TcpListener::bind(core.clone(), addr).expect("bind tcp");
    let abort = AbortSource::new();
    let cfg = DnsServerCfg {
      max_tcp_conns: 2,
      tcp_idle_timeout: Duration::from_secs(10),
      ..DnsServerCfg::default()
    };
    let zone = TestZone {
      lookup_cnt: Rc::clone(&lookup_cnt),
      any_called,
      version,
    };
    let token = abort.token();
    let srv_task = spawn_local(async move {
      DnsServer::<MockDriver, TestZone>::serve_tcp(tcp_listener, &zone, cfg, &token)
        .await
        .expect("serve_tcp");
    });

    // Occupy both permitted concurrent TCP slots and verify each is actively served.
    let mut c1 = TcpStream::connect(core.clone(), addr)
      .await
      .expect("connect c1");
    let r1 = tcp_query_once(&mut c1, 0x4001, "all.example", QType::A).await;
    assert_eq!(r1.header.id, 0x4001);

    let mut c2 = TcpStream::connect(core.clone(), addr)
      .await
      .expect("connect c2");
    let r2 = tcp_query_once(&mut c2, 0x4002, "all.example", QType::A).await;
    assert_eq!(r2.header.id, 0x4002);
    assert_eq!(lookup_cnt.get(), 2);

    // A third client exceeds max_tcp_conns=2 and must wait in backlog until a slot frees.
    let mut c3 = TcpStream::connect(core.clone(), addr)
      .await
      .expect("connect c3");
    let msg3 = Message {
      header: Header {
        id: 0x4003,
        flags: 0x0100,
        qdcount: 1,
        ..Header::default()
      },
      question_li: vec![Question {
        name: "all.example".to_owned(),
        qtype: QType::A.code(),
        qclass: CLASS_IN,
      }],
      ..Message::default()
    };
    let framed3 = encode_tcp_frame(&msg3.encode().expect("encode3")).expect("frame3");
    let mut tx3 = LocalBufMut::with_cap(framed3.len());
    tx3.put_slice(&framed3);
    let (wres, back) = c3.write_all(tx3.freeze()).await;
    let _ = LocalBuf::try_into_mut(back);
    wres.expect("write c3");

    for _ in 0..8 {
      yield_now().await;
    }
    assert_eq!(
      lookup_cnt.get(),
      2,
      "third connection must not be accepted while max_tcp_conns=2 slots are active"
    );

    // Releasing c1 frees a slot so c3 is accepted and served immediately.
    drop(c1);
    let (res, len_buf) = timeout(
      Duration::from_millis(200),
      c3.read_exact(LocalBufMut::with_cap(2)),
    )
    .await
    .expect("c3 must be accepted after c1 closes");
    res.expect("read c3 len");
    let frame_len = decode_tcp_frame_len(len_buf.as_slice()).expect("decode c3 len");
    let (res, body_buf) = c3.read_exact(LocalBufMut::with_cap(frame_len)).await;
    res.expect("read c3 body");
    let r3 = Message::decode(&body_buf.as_slice()[..frame_len]).expect("decode c3");
    assert_eq!(r3.header.id, 0x4003);
    assert_eq!(r3.answer_li[0].rdata, RData::A([192, 0, 2, 10]));
    assert_eq!(lookup_cnt.get(), 3);

    // Multi-frame reuse on c2 with varied response sizes and clean rejection of oversized frame.
    let r2_big = tcp_query_once(&mut c2, 0x4004, "big.example", QType::Txt).await;
    assert_eq!(r2_big.header.id, 0x4004);
    assert_eq!(r2_big.answer_li.len(), 12);
    let r2_small = tcp_query_once(&mut c2, 0x4005, "all.example", QType::Mx).await;
    assert_eq!(r2_small.header.id, 0x4005);

    let mut bad_tx = LocalBufMut::with_cap(2);
    bad_tx.put_slice(&5000u16.to_be_bytes());
    let (wres, back) = c2.write_all(bad_tx.freeze()).await;
    let _ = LocalBuf::try_into_mut(back);
    wres.expect("write oversized header");
    let (eof_res, _) = timeout(
      Duration::from_millis(200),
      c2.read_exact(LocalBufMut::with_cap(1)),
    )
    .await
    .expect("oversized frame must close connection");
    let kind = eof_res.err().map(|err| err.kind());
    assert!(
      matches!(
        kind,
        Some(ErrorKind::UnexpectedEof | ErrorKind::ConnectionReset | ErrorKind::ConnectionAborted)
      ),
      "oversized frame must end the connection with an EOF-class error"
    );

    abort.abort();
    srv_task.await.expect("join serve_tcp");
  });
}

#[test]
fn tcp_server_survives_transient_accept_errors_and_serves_subsequent_queries() {
  let (driver, exec, core) = setup();
  let lookup_cnt = Rc::new(Cell::new(0));
  let any_called = Rc::new(Cell::new(false));
  let version = Rc::new(Cell::new(0));
  exec.block_on(async {
    let addr = SocketAddr::from(([127, 0, 0, 1], 53056));
    let tcp_listener = TcpListener::bind(core.clone(), addr).expect("bind tcp");
    let abort = AbortSource::new();
    let zone = TestZone {
      lookup_cnt: Rc::clone(&lookup_cnt),
      any_called,
      version,
    };
    let token = abort.token();
    let srv_task = spawn_local(async move {
      DnsServer::<MockDriver, TestZone>::serve_tcp(
        tcp_listener,
        &zone,
        DnsServerCfg::default(),
        &token,
      )
      .await
    });

    // Inject transient accept failures covering immediate retry and OOM backoff.
    driver.inject_accept_err(ErrorKind::ConnectionAborted);
    driver.inject_accept_err(ErrorKind::Interrupted);
    driver.inject_accept_err(ErrorKind::OutOfMemory);
    yield_now().await;

    let mut conn = TcpStream::connect(core.clone(), addr)
      .await
      .expect("connect after transient accept errors");
    let reply = timeout(
      Duration::from_millis(200),
      tcp_query_once(&mut conn, 0x5101, "all.example", QType::A),
    )
    .await
    .expect("serve_tcp must continue serving after transient accept failures");
    assert_eq!(reply.header.id, 0x5101);
    assert_eq!(reply.answer_li[0].rdata, RData::A([192, 0, 2, 10]));

    abort.abort();
    srv_task
      .await
      .expect("join serve_tcp")
      .expect("serve_tcp exits cleanly on abort");
  });
}

#[test]
fn tcp_server_propagates_fatal_accept_error() {
  let (driver, exec, core) = setup();
  let lookup_cnt = Rc::new(Cell::new(0));
  let any_called = Rc::new(Cell::new(false));
  let version = Rc::new(Cell::new(0));
  exec.block_on(async {
    let addr = SocketAddr::from(([127, 0, 0, 1], 53057));
    let tcp_listener = TcpListener::bind(core.clone(), addr).expect("bind tcp");
    let abort = AbortSource::new();
    let zone = TestZone {
      lookup_cnt,
      any_called,
      version,
    };
    let token = abort.token();
    driver.inject_accept_err(ErrorKind::InvalidInput);
    let err = DnsServer::<MockDriver, TestZone>::serve_tcp(
      tcp_listener,
      &zone,
      DnsServerCfg::default(),
      &token,
    )
    .await
    .expect_err("fatal accept error must terminate serve_tcp");
    assert!(
      matches!(err, DnsError::Io(ref io_err) if io_err.kind() == ErrorKind::InvalidInput),
      "unexpected error: {err:?}"
    );
  });
}

#[test]
fn tcp_server_write_honors_timeout_and_stop_abort_on_slow_reader() {
  let (driver, _wake) =
    MockDriver::with_chaos(&DriverCfg::new(), ChaosCfg::new(1).with_pipe_cap(32))
      .expect("chaos mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let core = NetCore::new(Rc::clone(&driver));
  let lookup_cnt = Rc::new(Cell::new(0));
  let any_called = Rc::new(Cell::new(false));
  let version = Rc::new(Cell::new(0));
  exec.block_on(async {
    let addr = SocketAddr::from(([127, 0, 0, 1], 53058));
    let tcp_listener = TcpListener::bind(core.clone(), addr).expect("bind tcp");
    let abort = AbortSource::new();
    let cfg = DnsServerCfg {
      max_tcp_conns: 1,
      tcp_idle_timeout: Duration::from_millis(40),
      ..DnsServerCfg::default()
    };
    let zone = TestZone {
      lookup_cnt: Rc::clone(&lookup_cnt),
      any_called: Rc::clone(&any_called),
      version: Rc::clone(&version),
    };
    let token = abort.token();
    let srv_task = spawn_local(async move {
      DnsServer::<MockDriver, TestZone>::serve_tcp(tcp_listener, &zone, cfg, &token)
        .await
        .expect("serve_tcp");
    });

    // Slow reader sends a query (<= 32B frame) and never drains the larger
    // (> 32B) answer, blocking write_pair_all until tcp_idle_timeout releases slot.
    let mut slow = TcpStream::connect(core.clone(), addr)
      .await
      .expect("connect slow");
    let q = Message {
      header: Header {
        id: 0x6001,
        flags: 0x0100,
        qdcount: 1,
        ..Header::default()
      },
      question_li: vec![Question {
        name: "all.example".to_owned(),
        qtype: QType::A.code(),
        qclass: CLASS_IN,
      }],
      ..Message::default()
    };
    let framed = encode_tcp_frame(&q.encode().expect("encode")).expect("frame");
    assert!(framed.len() <= 32);
    let mut tx = LocalBufMut::with_cap(framed.len());
    tx.put_slice(&framed);
    let (res, _) = slow.write_all(tx.freeze()).await;
    res.expect("write query to slow socket");

    sleep(Duration::from_millis(120)).await;
    drop(slow);

    // Slot was freed by write timeout; a responsive client succeeds.
    let mut fast = TcpStream::connect(core.clone(), addr)
      .await
      .expect("connect fast");
    let reply = timeout(
      Duration::from_millis(200),
      tcp_query_once(&mut fast, 0x6002, "all.example", QType::A),
    )
    .await
    .expect("slot freed after write timeout");
    assert_eq!(reply.header.id, 0x6002);
    assert_eq!(reply.answer_li[0].rdata, RData::A([192, 0, 2, 10]));

    abort.abort();
    timeout(Duration::from_millis(200), srv_task)
      .await
      .expect("abort stops serve_tcp promptly")
      .expect("join serve_tcp");
  });

  // Also verify stop.aborted() wakes a connection blocked inside write_pair_all
  // without waiting for a long tcp_idle_timeout.
  let addr2 = SocketAddr::from(([127, 0, 0, 1], 53059));
  let exec2 = Executor::with_driver_clock(Rc::clone(&driver));
  let core2 = NetCore::new(driver);
  exec2.block_on(async {
    let tcp_listener = TcpListener::bind(core2.clone(), addr2).expect("bind tcp2");
    let abort = AbortSource::new();
    let cfg = DnsServerCfg {
      max_tcp_conns: 1,
      tcp_idle_timeout: Duration::from_secs(60),
      ..DnsServerCfg::default()
    };
    let zone = TestZone {
      lookup_cnt,
      any_called,
      version,
    };
    let token = abort.token();
    let srv_task = spawn_local(async move {
      DnsServer::<MockDriver, TestZone>::serve_tcp(tcp_listener, &zone, cfg, &token)
        .await
        .expect("serve_tcp2");
    });

    let mut stalled = TcpStream::connect(core2, addr2)
      .await
      .expect("connect stalled");
    let q = Message {
      header: Header {
        id: 0x6003,
        flags: 0x0100,
        qdcount: 1,
        ..Header::default()
      },
      question_li: vec![Question {
        name: "all.example".to_owned(),
        qtype: QType::A.code(),
        qclass: CLASS_IN,
      }],
      ..Message::default()
    };
    let framed = encode_tcp_frame(&q.encode().expect("encode2")).expect("frame2");
    let mut tx = LocalBufMut::with_cap(framed.len());
    tx.put_slice(&framed);
    let (res, _) = stalled.write_all(tx.freeze()).await;
    res.expect("write query to stalled socket");
    yield_now().await;

    abort.abort();
    timeout(Duration::from_millis(200), srv_task)
      .await
      .expect("abort wakes blocked write_pair_all immediately")
      .expect("join serve_tcp2");
  });
}
