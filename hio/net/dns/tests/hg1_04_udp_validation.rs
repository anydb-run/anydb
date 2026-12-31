//! Regression tests for `HG1_04` `Resolver::query_udp_once` packet validation and socket return.

use core::time::Duration;
#[cfg(feature = "tcp")]
use std::cell::Cell;
use std::{
  cell::RefCell,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  num::NonZeroU8,
  rc::Rc,
};

use dns_wire::{CLASS_IN, Header, Message, QType, Question, RData, ResourceRecord};
use hio_buf::{LocalBuf, LocalBufMut};
use hio_dns::{AddrQType, DnsCache, DnsCfg, DnsError, MAX_PKT_LEN, Resolver};
use hio_exec::{Executor, spawn_local, yield_now};
use hio_mock::MockDriver;
use hio_net::NetCore;
#[cfg(feature = "tcp")]
use hio_tcp::TcpListener;
use hio_trait::{Domain, DriverCfg, SockCfg, SockType, UdpDriver};

type MockExec = Executor<MockDriver, Rc<MockDriver>>;
type TestSetup = (Rc<MockDriver>, MockExec, NetCore<MockDriver>);

fn setup() -> TestSetup {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let core = NetCore::new(driver.clone());
  (driver, exec, core)
}

fn encode_valid_reply(req: &Message, ip: [u8; 4]) -> Vec<u8> {
  let mut hdr = Header {
    id: req.header.id,
    qdcount: 1,
    ..Header::default()
  };
  hdr.set_response(true);
  hdr.set_rd(true);
  Message {
    header: hdr,
    question_li: req.question_li.clone(),
    answer_li: vec![ResourceRecord {
      name: req.question_li[0].name.clone(),
      rclass: CLASS_IN,
      ttl: 60,
      rdata: RData::A(ip),
    }],
    ..Message::default()
  }
  .encode()
  .expect("encode valid reply")
}

fn encode_wrong_question_reply(id: u16, ip: [u8; 4]) -> Vec<u8> {
  let mut hdr = Header {
    id,
    qdcount: 1,
    ..Header::default()
  };
  hdr.set_response(true);
  hdr.set_rd(true);
  Message {
    header: hdr,
    question_li: vec![Question {
      name: "spoof.example".to_owned(),
      qtype: QType::A.code(),
      qclass: CLASS_IN,
    }],
    answer_li: vec![ResourceRecord {
      name: "spoof.example".to_owned(),
      rclass: CLASS_IN,
      ttl: 60,
      rdata: RData::A(ip),
    }],
    ..Message::default()
  }
  .encode()
  .expect("encode wrong question")
}

fn encode_malformed_same_id(id: u16) -> Vec<u8> {
  let mut malformed = vec![0u8; 16];
  malformed[0..2].copy_from_slice(&id.to_be_bytes());
  malformed[2..4].copy_from_slice(&0x8180u16.to_be_bytes());
  malformed[4..6].copy_from_slice(&1u16.to_be_bytes());
  // Label length 63 overflows the 16-byte packet.
  malformed[12] = 63;
  malformed
}

#[test]
fn resolver_udp_ignores_malformed_and_wrong_question_before_valid_reply() {
  let (driver, exec, core) = setup();
  let unbound = core
    .open_unbound(Domain::V4, SockType::Dgram, &SockCfg::new())
    .expect("open unbound");
  let sock = unbound.adopt(core.driver()).expect("adopt");
  core
    .driver()
    .udp_bind(&sock, SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
    .expect("bind");
  let ns_addr = core.driver().udp_local_addr(&sock).expect("local addr");

  #[cfg(feature = "tcp")]
  let tcp_accepts = Rc::new(Cell::new(0u32));
  #[cfg(feature = "tcp")]
  let tcp_listener = TcpListener::bind(core.clone(), ns_addr).expect("bind tcp");

  let peers = Rc::new(RefCell::new(Vec::<SocketAddr>::new()));
  let peers_srv = Rc::clone(&peers);
  let srv_driver = Rc::clone(&driver);

  exec.block_on(Box::pin(async {
    #[cfg(feature = "tcp")]
    let _tcp_srv = {
      let tcp_accepts = Rc::clone(&tcp_accepts);
      spawn_local(Box::pin(async move {
        while let Ok((_stream, _)) = tcp_listener.accept().await {
          tcp_accepts.set(tcp_accepts.get() + 1);
        }
      }))
    };

    let _udp_srv = spawn_local(Box::pin(async move {
      loop {
        let (res, buf) = srv_driver
          .udp_recv_from(&sock, LocalBufMut::with_cap(MAX_PKT_LEN))
          .await;
        let Ok((n, peer)) = res else {
          continue;
        };
        peers_srv.borrow_mut().push(peer);
        let req = Message::decode(&buf.as_slice()[..n]).expect("decode request");
        let id = req.header.id;

        // 1. Same source + same TXID + QR=1, truncated/malformed wire payload.
        let malformed = encode_malformed_same_id(id);
        let _ = srv_driver
          .udp_send_to(&sock, LocalBuf::copy_from_slice(&malformed), peer)
          .await;

        // 2. Same source + same TXID + QR=1, valid wire packet with wrong question.
        let wrong = encode_wrong_question_reply(id, [198, 51, 100, 99]);
        let _ = srv_driver
          .udp_send_to(&sock, LocalBuf::copy_from_slice(&wrong), peer)
          .await;

        // 3. Valid reply arrives before timeout and must succeed over UDP.
        yield_now().await;
        let ok = encode_valid_reply(&req, [192, 0, 2, 44]);
        let _ = srv_driver
          .udp_send_to(&sock, LocalBuf::copy_from_slice(&ok), peer)
          .await;
      }
    }));

    let cfg = DnsCfg::new()
      .with_nameserver_li(vec![ns_addr])
      .with_timeout(Duration::from_millis(500))
      .with_attempt_cnt(NonZeroU8::new(1).expect("non-zero"));
    let resolver = Resolver::with_cache(core, cfg, DnsCache::with_clock(32, Rc::clone(&driver)));

    // Run enough queries so at least one non-rotated socket is parked and reused.
    let mut reused_after_park = false;
    for idx in 0..12u32 {
      let host = format!("target-{idx}.example");
      #[cfg(feature = "tcp")]
      let out = resolver
        .resolve_auto(&host, AddrQType::A)
        .await
        .expect("resolve_auto must succeed over UDP");
      #[cfg(not(feature = "tcp"))]
      let out = resolver
        .resolve(&host, AddrQType::A)
        .await
        .expect("resolve must succeed over UDP");
      assert_eq!(out.as_slice(), &[IpAddr::V4(Ipv4Addr::new(192, 0, 2, 44))]);

      if idx > 0 {
        let p = peers.borrow();
        if p[idx as usize] == p[idx as usize - 1] {
          reused_after_park = true;
        }
      }
    }

    assert!(
      reused_after_park,
      "pooled UDP socket must be returned and reused across queries"
    );
    #[cfg(feature = "tcp")]
    assert_eq!(
      tcp_accepts.get(),
      0,
      "malformed UDP packet must not trigger TCP fallback amplification"
    );
  }));
}

#[test]
fn resolver_udp_returns_socket_to_pool_after_timeout_on_malformed_only() {
  let (driver, exec, core) = setup();
  let unbound = core
    .open_unbound(Domain::V4, SockType::Dgram, &SockCfg::new())
    .expect("open unbound");
  let sock = unbound.adopt(core.driver()).expect("adopt");
  core
    .driver()
    .udp_bind(&sock, SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
    .expect("bind");
  let ns_addr = core.driver().udp_local_addr(&sock).expect("local addr");

  let peers = Rc::new(RefCell::new(Vec::<SocketAddr>::new()));
  let peers_srv = Rc::clone(&peers);
  let srv_driver = Rc::clone(&driver);

  exec.block_on(Box::pin(async {
    let _udp_srv = spawn_local(Box::pin(async move {
      loop {
        let (res, buf) = srv_driver
          .udp_recv_from(&sock, LocalBufMut::with_cap(MAX_PKT_LEN))
          .await;
        let Ok((n, peer)) = res else {
          continue;
        };
        peers_srv.borrow_mut().push(peer);
        let req = Message::decode(&buf.as_slice()[..n]).expect("decode request");
        if req.question_li[0].name.starts_with("timeout-") {
          let malformed = encode_malformed_same_id(req.header.id);
          let _ = srv_driver
            .udp_send_to(&sock, LocalBuf::copy_from_slice(&malformed), peer)
            .await;
        } else {
          let ok = encode_valid_reply(&req, [192, 0, 2, 55]);
          let _ = srv_driver
            .udp_send_to(&sock, LocalBuf::copy_from_slice(&ok), peer)
            .await;
        }
      }
    }));

    let cfg = DnsCfg::new()
      .with_nameserver_li(vec![ns_addr])
      .with_timeout(Duration::from_millis(50))
      .with_attempt_cnt(NonZeroU8::new(1).expect("non-zero"));
    let resolver = Resolver::with_cache(core, cfg, DnsCache::with_clock(32, Rc::clone(&driver)));

    let mut parked_after_timeout = false;
    for idx in 0..12u32 {
      let err = resolver
        .resolve(&format!("timeout-{idx}.example"), AddrQType::A)
        .await
        .expect_err("malformed-only responses must time out");
      assert!(matches!(err, DnsError::Timeout));
      let timeout_peer = *peers.borrow().last().expect("recorded timeout peer");
      if driver.live_ep_cnt() == 2 {
        let ok = resolver
          .resolve(&format!("ok-{idx}.example"), AddrQType::A)
          .await
          .expect("subsequent query reusing pooled socket must succeed");
        assert_eq!(ok.as_slice(), &[IpAddr::V4(Ipv4Addr::new(192, 0, 2, 55))]);
        let next_peer = *peers.borrow().last().expect("recorded ok peer");
        assert_eq!(
          next_peer, timeout_peer,
          "socket parked on timeout must be reused with intact tx/rx buffers"
        );
        parked_after_timeout = true;
        break;
      }
    }
    assert!(
      parked_after_timeout,
      "timed-out query must return its UDP socket to the idle pool"
    );
  }));
}
