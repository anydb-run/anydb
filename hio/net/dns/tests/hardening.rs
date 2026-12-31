//! Deterministic hardening tests for failover, truncation, CNAME bounds, TXT chunking, and IDNA.

mod common;

use core::time::Duration;
#[cfg(feature = "tcp")]
use std::net::Ipv4Addr;
use std::{
  cell::Cell,
  net::{IpAddr, SocketAddr},
  num::NonZeroU8,
  rc::Rc,
};

use common::{TEST_ADDR, addr_list, bind_udp, setup, spawn_udp_server};
use dns_wire::{CLASS_IN, Header, Message, QType, Question, RCode, RData, ResourceRecord};
#[cfg(feature = "tcp")]
use dns_wire::{EDNS_UDP_MAX, decode_tcp_frame_len, encode_tcp_frame};
#[cfg(not(feature = "tcp"))]
use hio_buf::LocalBufMut;
#[cfg(feature = "tcp")]
use hio_buf::{LocalBuf, LocalBufMut, ReadRentExt, WriteRentExt};
use hio_dns::{
  AddrQType, DnsCache, DnsCfg, DnsError, MAX_CNAME_DEPTH, MAX_PKT_LEN, Resolver, decode_reply,
  decode_tlsa_li, decode_txt_li, encode_query,
};
#[cfg(feature = "tcp")]
use hio_dns::{ClientQuery, DnsClient, QueryMode};
#[cfg(feature = "tcp")]
use hio_exec::spawn_local;
#[cfg(feature = "tcp")]
use hio_tcp::TcpListener;
#[cfg(feature = "tcp")]
use hio_trait::UdpDriver;
#[cfg(feature = "tcp")]
use hio_udp::UdpSock;

fn reply_header(id: u16, rcode: RCode, tc: bool) -> Header {
  let mut hdr = Header {
    id,
    qdcount: 1,
    ..Header::default()
  };
  hdr.set_response(true);
  hdr.set_rd(true);
  hdr.set_ra(true);
  hdr.set_tc(tc);
  hdr.set_rcode(rcode);
  hdr
}

fn build_msg(
  id: u16,
  qname: &str,
  qtype: QType,
  rcode: RCode,
  answer_li: Vec<ResourceRecord>,
) -> Message {
  Message {
    header: reply_header(id, rcode, false),
    question_li: vec![Question {
      name: qname.to_owned(),
      qtype: qtype.code(),
      qclass: CLASS_IN,
    }],
    answer_li,
    authority_li: Vec::new(),
    additional_li: Vec::new(),
  }
}

#[test]
fn idna_punycode_and_control_char_boundaries() {
  let (_driver, exec, core) = setup();
  let (sock, nameserver) = bind_udp(&core, SocketAddr::from(([127, 0, 0, 1], 0)));
  let seen_qname = Rc::new(Cell::new(false));
  let seen_srv = Rc::clone(&seen_qname);
  let _srv = spawn_udp_server(
    &exec,
    Rc::clone(&_driver),
    sock,
    Rc::new(Cell::new(0)),
    move |pkt| {
      let req = Message::decode(pkt).expect("decode query");
      if req.question_li[0].name == "xn--bcher-kva.example" {
        seen_srv.set(true);
      }
      let reply = build_msg(
        req.header.id,
        &req.question_li[0].name,
        QType::A,
        RCode::NoError,
        vec![ResourceRecord {
          name: req.question_li[0].name.clone(),
          rclass: CLASS_IN,
          ttl: 60,
          rdata: RData::A(TEST_ADDR.octets()),
        }],
      );
      Some(reply.encode().expect("encode reply"))
    },
  );

  let cfg = DnsCfg::new()
    .with_nameserver_li(vec![nameserver])
    .with_timeout(Duration::from_secs(1))
    .with_attempt_cnt(NonZeroU8::MIN);
  let resolver = Resolver::with_cache(
    core.clone(),
    cfg,
    DnsCache::with_clock(16, Rc::clone(&_driver)),
  );

  exec.block_on(async {
    // Mixed-case Unicode U-label normalizes to Punycode A-label on the wire.
    let res = resolver
      .resolve("BÜcher.Example.", AddrQType::A)
      .await
      .expect("idna resolve");
    assert_eq!(res, addr_list(&[IpAddr::V4(TEST_ADDR)]));
    assert!(seen_qname.get());

    // Equivalent ASCII A-label hits the exact same cache key without another query.
    let cached = resolver
      .resolve("XN--BCHER-KVA.EXAMPLE", AddrQType::A)
      .await
      .expect("a-label cache hit");
    assert_eq!(cached, addr_list(&[IpAddr::V4(TEST_ADDR)]));

    // Control bytes, null bytes, and internal whitespace are rejected.
    for bad in [
      "bad\0.example",
      "bad\n.example",
      "bad host.example",
      "xn--ü.example",
    ] {
      let err = resolver
        .resolve(bad, AddrQType::A)
        .await
        .expect_err("bad name must be rejected");
      assert!(
        matches!(err, DnsError::InvalidName),
        "unexpected {err:?} for {bad:?}"
      );
    }
  });

  // Raw wire query encoder rejects unencoded non-ASCII and control bytes.
  let mut wire = LocalBufMut::with_cap(MAX_PKT_LEN);
  assert!(matches!(
    encode_query(&mut wire, 1, "bücher.example", AddrQType::A),
    Err(DnsError::InvalidName)
  ));
  assert!(matches!(
    encode_query(&mut wire, 1, "bad\0.example", AddrQType::A),
    Err(DnsError::InvalidName)
  ));
}

#[test]
fn failover_on_servfail_refused_timeout_and_never_masks_nxdomain() {
  let (driver, exec, core) = setup();
  let (s1, ns1) = bind_udp(&core, SocketAddr::from(([127, 0, 0, 1], 0)));
  let (s2, ns2) = bind_udp(&core, SocketAddr::from(([127, 0, 0, 1], 0)));
  let (s3, ns3) = bind_udp(&core, SocketAddr::from(([127, 0, 0, 1], 0)));
  let c1 = Rc::new(Cell::new(0usize));
  let c2 = Rc::new(Cell::new(0usize));
  let c3 = Rc::new(Cell::new(0usize));

  // ns1: returns SERVFAIL for failover.example, NXDOMAIN for missing.example, drops timeout.example.
  let _srv1 = spawn_udp_server(&exec, Rc::clone(&driver), s1, Rc::clone(&c1), |pkt| {
    let req = Message::decode(pkt).expect("decode req");
    let qname = req.question_li[0].name.as_str();
    match qname {
      "timeout.example" => None,
      "missing.example" => Some(
        build_msg(req.header.id, qname, QType::A, RCode::NxDomain, Vec::new())
          .encode()
          .expect("encode"),
      ),
      _ => Some(
        build_msg(req.header.id, qname, QType::A, RCode::ServFail, Vec::new())
          .encode()
          .expect("encode"),
      ),
    }
  });
  // ns2: returns REFUSED for everything.
  let _srv2 = spawn_udp_server(&exec, Rc::clone(&driver), s2, Rc::clone(&c2), |pkt| {
    let req = Message::decode(pkt).expect("decode req");
    Some(
      build_msg(
        req.header.id,
        &req.question_li[0].name,
        QType::A,
        RCode::Refused,
        Vec::new(),
      )
      .encode()
      .expect("encode"),
    )
  });
  // ns3: healthy authoritative answer.
  let _srv3 = spawn_udp_server(&exec, Rc::clone(&driver), s3, Rc::clone(&c3), |pkt| {
    let req = Message::decode(pkt).expect("decode req");
    let qname = req.question_li[0].name.as_str();
    Some(
      build_msg(
        req.header.id,
        qname,
        QType::A,
        RCode::NoError,
        vec![ResourceRecord {
          name: qname.to_owned(),
          rclass: CLASS_IN,
          ttl: 60,
          rdata: RData::A(TEST_ADDR.octets()),
        }],
      )
      .encode()
      .expect("encode"),
    )
  });

  let cfg = DnsCfg::new()
    .with_nameserver_li(vec![ns1, ns2, ns3])
    .with_timeout(Duration::from_millis(50))
    .with_attempt_cnt(NonZeroU8::MIN);
  let resolver = Resolver::with_cache(core, cfg, DnsCache::with_clock(16, Rc::clone(&driver)));

  exec.block_on(async {
    // 1. SERVFAIL (ns1) -> REFUSED (ns2) -> healthy (ns3).
    let ok = resolver
      .resolve("failover.example", AddrQType::A)
      .await
      .expect("failover succeeds on ns3");
    assert_eq!(ok, addr_list(&[IpAddr::V4(TEST_ADDR)]));
    assert_eq!((c1.get(), c2.get(), c3.get()), (1, 1, 1));

    // 2. Timeout (ns1) -> REFUSED (ns2) -> healthy (ns3).
    let ok2 = resolver
      .resolve("timeout.example", AddrQType::A)
      .await
      .expect("timeout failover succeeds on ns3");
    assert_eq!(ok2, addr_list(&[IpAddr::V4(TEST_ADDR)]));
    assert_eq!((c1.get(), c2.get(), c3.get()), (2, 2, 2));

    // 3. Authoritative NXDOMAIN on ns1 must NOT failover to ns3.
    let nx = resolver
      .resolve("missing.example", AddrQType::A)
      .await
      .expect_err("nxdomain must not fall back");
    assert!(matches!(nx, DnsError::NxDomain));
    assert_eq!((c1.get(), c2.get(), c3.get()), (3, 2, 2));
  });
}

#[test]
fn codec_validates_owner_and_cname_chains_loops_and_depth() {
  // 1. Unrelated owner record in answer_li must be ignored (no RRset injection).
  let spoofed_owner = build_msg(
    0x1111,
    "legit.example",
    QType::A,
    RCode::NoError,
    vec![ResourceRecord {
      name: "evil.example".to_owned(),
      rclass: CLASS_IN,
      ttl: 60,
      rdata: RData::A([6, 6, 6, 6]),
    }],
  )
  .encode()
  .expect("encode");
  let parsed = decode_reply(&spoofed_owner, 0x1111, "legit.example", AddrQType::A).expect("decode");
  assert!(parsed.addr_li.is_empty());

  // 2. In-packet CNAME chain resolves owner and takes minimum TTL across chain.
  let chained = build_msg(
    0x1112,
    "alias.example",
    QType::Txt,
    RCode::NoError,
    vec![
      ResourceRecord {
        name: "other.example".to_owned(),
        rclass: CLASS_IN,
        ttl: 300,
        rdata: RData::Txt(b"spoof".to_vec()),
      },
      ResourceRecord {
        name: "alias.example".to_owned(),
        rclass: CLASS_IN,
        ttl: 45,
        rdata: RData::Cname("mid.example".to_owned()),
      },
      ResourceRecord {
        name: "MID.EXAMPLE".to_owned(),
        rclass: CLASS_IN,
        ttl: 30,
        rdata: RData::Cname("target.example".to_owned()),
      },
      ResourceRecord {
        name: "target.example".to_owned(),
        rclass: CLASS_IN,
        ttl: 120,
        rdata: RData::Txt([b"v=DKIM1; ", b"p=ABC"].concat()),
      },
    ],
  )
  .encode()
  .expect("encode");
  let txt_reply = decode_txt_li(&chained, 0x1112, "alias.example").expect("decode chained txt");
  assert_eq!(txt_reply.min_ttl, 30);
  assert_eq!(txt_reply.txt_li, vec!["v=DKIM1; p=ABC".to_owned()]);

  // 3. In-packet CNAME loop (a -> b -> a) is rejected as MalformedPkt.
  let looped = build_msg(
    0x1113,
    "a.example",
    QType::Tlsa,
    RCode::NoError,
    vec![
      ResourceRecord {
        name: "a.example".to_owned(),
        rclass: CLASS_IN,
        ttl: 60,
        rdata: RData::Cname("b.example".to_owned()),
      },
      ResourceRecord {
        name: "b.example".to_owned(),
        rclass: CLASS_IN,
        ttl: 60,
        rdata: RData::Cname("A.EXAMPLE".to_owned()),
      },
    ],
  )
  .encode()
  .expect("encode");
  assert!(matches!(
    decode_tlsa_li(&looped, 0x1113, "a.example"),
    Err(DnsError::MalformedPkt)
  ));

  // 4. In-packet CNAME depth exceeding MAX_CNAME_DEPTH is rejected.
  let mut deep_answers = Vec::new();
  for idx in 0..=MAX_CNAME_DEPTH {
    let owner = if idx == 0 {
      "start.example".to_owned()
    } else {
      format!("hop{idx}.example")
    };
    deep_answers.push(ResourceRecord {
      name: owner,
      rclass: CLASS_IN,
      ttl: 60,
      rdata: RData::Cname(format!("hop{}.example", idx + 1)),
    });
  }
  let too_deep = build_msg(
    0x1114,
    "start.example",
    QType::A,
    RCode::NoError,
    deep_answers,
  )
  .encode()
  .expect("encode");
  assert!(matches!(
    decode_reply(&too_deep, 0x1114, "start.example", AddrQType::A),
    Err(DnsError::MalformedPkt)
  ));
}

#[test]
fn resolver_chases_cname_referrals_and_rejects_cross_query_loops() {
  let (driver, exec, core) = setup();
  let (sock, ns) = bind_udp(&core, SocketAddr::from(([127, 0, 0, 1], 0)));
  let cnt = Rc::new(Cell::new(0usize));

  let _srv = spawn_udp_server(&exec, Rc::clone(&driver), sock, Rc::clone(&cnt), |pkt| {
    let req = Message::decode(pkt).expect("decode req");
    let qname = req.question_li[0].name.as_str();
    let answers = match qname {
      "alias.example" => vec![ResourceRecord {
        name: "alias.example".to_owned(),
        rclass: CLASS_IN,
        ttl: 25,
        rdata: RData::Cname("target.example".to_owned()),
      }],
      "target.example" => vec![ResourceRecord {
        name: "target.example".to_owned(),
        rclass: CLASS_IN,
        ttl: 90,
        rdata: RData::A(TEST_ADDR.octets()),
      }],
      "loop1.example" => vec![ResourceRecord {
        name: "loop1.example".to_owned(),
        rclass: CLASS_IN,
        ttl: 60,
        rdata: RData::Cname("loop2.example".to_owned()),
      }],
      "loop2.example" => vec![ResourceRecord {
        name: "loop2.example".to_owned(),
        rclass: CLASS_IN,
        ttl: 60,
        rdata: RData::Cname("loop1.example".to_owned()),
      }],
      _ => Vec::new(),
    };
    Some(
      build_msg(req.header.id, qname, QType::A, RCode::NoError, answers)
        .encode()
        .expect("encode"),
    )
  });

  let cfg = DnsCfg::new()
    .with_nameserver_li(vec![ns])
    .with_timeout(Duration::from_millis(200))
    .with_attempt_cnt(NonZeroU8::MIN);
  let resolver = Resolver::with_cache(core, cfg, DnsCache::with_clock(16, Rc::clone(&driver)));

  exec.block_on(async {
    // 1. Multi-packet CNAME referral resolves and caches under min(25, 90) = 25s.
    let addrs = resolver
      .resolve("alias.example", AddrQType::A)
      .await
      .expect("cname referral resolves");
    assert_eq!(addrs, addr_list(&[IpAddr::V4(TEST_ADDR)]));
    assert_eq!(cnt.get(), 2);

    // 2. Cached alias hits without hitting the wire.
    let cached = resolver
      .resolve("alias.example", AddrQType::A)
      .await
      .expect("cached alias");
    assert_eq!(cached, addr_list(&[IpAddr::V4(TEST_ADDR)]));
    assert_eq!(cnt.get(), 2);

    // 3. Cross-query CNAME loop fails immediately without timing out.
    let loop_err = resolver
      .resolve("loop1.example", AddrQType::A)
      .await
      .expect_err("cname loop must fail");
    assert!(matches!(loop_err, DnsError::MalformedPkt));
    assert_eq!(cnt.get(), 4);
  });

  // Verify the 25s min(cname_ttl, a_ttl) bound is respected on expiration.
  driver.advance_clock(Duration::from_secs(26));
  exec.block_on(async {
    let refreshed = resolver
      .resolve("alias.example", AddrQType::A)
      .await
      .expect("expired alias re-resolves");
    assert_eq!(refreshed, addr_list(&[IpAddr::V4(TEST_ADDR)]));
    assert_eq!(cnt.get(), 6);
  });
}

#[cfg(feature = "tcp")]
#[test]
fn cut_mid_rr_tc1_udp_triggers_tcp_fallback_for_client_and_resolver() {
  let (_driver, exec, core) = setup();
  let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, 53066));
  let udp_sock = UdpSock::bind(core.clone(), addr).expect("bind udp");
  let tcp_listener = TcpListener::bind(core.clone(), addr).expect("bind tcp");

  exec.block_on(async {
    let _udp = spawn_local(async move {
      loop {
        let (res, buf) = udp_sock
          .recv_from(LocalBufMut::with_cap(EDNS_UDP_MAX as usize))
          .await;
        let Ok((n, peer)) = res else {
          break;
        };
        let req = Message::decode(&buf.as_slice()[..n]).expect("udp req");
        // Build a complete reply with an answer RR, set TC=1, then cut mid-RR.
        let mut full = build_msg(
          req.header.id,
          &req.question_li[0].name,
          QType::A,
          RCode::NoError,
          vec![ResourceRecord {
            name: req.question_li[0].name.clone(),
            rclass: CLASS_IN,
            ttl: 60,
            rdata: RData::A(TEST_ADDR.octets()),
          }],
        );
        full.header.set_tc(true);
        let wire = full.encode().expect("encode");
        let cut = &wire[..wire.len() - 3];
        let mut tx = LocalBufMut::with_cap(cut.len());
        tx.put_slice(cut);
        let _ = udp_sock.send_to(tx.freeze(), peer).await;
      }
    });

    let _tcp = spawn_local(async move {
      loop {
        let Ok((mut stream, _)) = tcp_listener.accept().await else {
          break;
        };
        let (rlen, lbuf) = stream.read_exact(LocalBufMut::with_cap(2)).await;
        if rlen.is_err() {
          continue;
        }
        let flen = decode_tcp_frame_len(lbuf.as_slice()).expect("len");
        let (rbody, bbuf) = stream.read_exact(LocalBufMut::with_cap(flen)).await;
        if rbody.is_err() {
          continue;
        }
        let req = Message::decode(&bbuf.as_slice()[..flen]).expect("tcp req");
        let reply = build_msg(
          req.header.id,
          &req.question_li[0].name,
          QType::A,
          RCode::NoError,
          vec![ResourceRecord {
            name: req.question_li[0].name.clone(),
            rclass: CLASS_IN,
            ttl: 60,
            rdata: RData::A(TEST_ADDR.octets()),
          }],
        )
        .encode()
        .expect("encode");
        let framed = encode_tcp_frame(&reply).expect("frame");
        let mut tx = LocalBufMut::with_cap(framed.len());
        tx.put_slice(&framed);
        let (wres, back) = stream.write_all(tx.freeze()).await;
        let _ = LocalBuf::try_into_mut(back);
        wres.expect("write tcp");
      }
    });

    let client = DnsClient::new(core.clone(), Duration::from_millis(200));
    let msg = client
      .query(&ClientQuery::new(
        addr,
        "cut-tc.example",
        QType::A,
        QueryMode::DirectNoCache,
      ))
      .await
      .expect("client upgrades cut TC=1 to TCP");
    assert_eq!(msg.answer_li[0].rdata, RData::A(TEST_ADDR.octets()));

    let cfg = DnsCfg::new()
      .with_nameserver_li(vec![addr])
      .with_timeout(Duration::from_millis(200))
      .with_attempt_cnt(NonZeroU8::MIN);
    let resolver = Resolver::new(core, cfg);
    let resolved = resolver
      .resolve_auto("cut-tc.example", AddrQType::A)
      .await
      .expect("resolver upgrades cut TC=1 to TCP");
    assert_eq!(resolved, addr_list(&[IpAddr::V4(TEST_ADDR)]));
  });
}

#[cfg(feature = "tcp")]
#[test]
fn tcp_resolver_fails_over_when_primary_tcp_returns_malformed_packet() {
  let (_driver, exec, core) = setup();
  let ns1 = SocketAddr::from((Ipv4Addr::LOCALHOST, 53067));
  let ns2 = SocketAddr::from((Ipv4Addr::LOCALHOST, 53068));

  let udp1 = UdpSock::bind(core.clone(), ns1).expect("bind udp1");
  let tcp1 = TcpListener::bind(core.clone(), ns1).expect("bind tcp1");
  let tcp2 = TcpListener::bind(core.clone(), ns2).expect("bind tcp2");

  exec.block_on(async {
    // ns1 UDP responds with TC=1.
    let _u1 = spawn_local(async move {
      let (res, buf) = udp1.recv_from(LocalBufMut::with_cap(MAX_PKT_LEN)).await;
      let (n, peer) = res.expect("udp1 recv");
      let req = Message::decode(&buf.as_slice()[..n]).expect("udp1 req");
      let mut msg = build_msg(
        req.header.id,
        &req.question_li[0].name,
        QType::A,
        RCode::NoError,
        Vec::new(),
      );
      msg.header.set_tc(true);
      let wire = msg.encode().expect("encode");
      let mut tx = LocalBufMut::with_cap(wire.len());
      tx.put_slice(&wire);
      let _ = udp1.send_to(tx.freeze(), peer).await;
    });

    // ns1 TCP returns a malformed frame/packet.
    let _t1 = spawn_local(async move {
      let (mut stream, _) = tcp1.accept().await.expect("tcp1 accept");
      let (rlen, lbuf) = stream.read_exact(LocalBufMut::with_cap(2)).await;
      rlen.expect("len");
      let flen = decode_tcp_frame_len(lbuf.as_slice()).expect("flen");
      let _ = stream.read_exact(LocalBufMut::with_cap(flen)).await;
      let mut tx = LocalBufMut::with_cap(4);
      tx.put_slice(&[0, 2, 0xff, 0xff]);
      let (wres, back) = stream.write_all(tx.freeze()).await;
      let _ = LocalBuf::try_into_mut(back);
      wres.expect("write malformed");
    });

    // ns2 TCP answers cleanly.
    let _t2 = spawn_local(async move {
      let (mut stream, _) = tcp2.accept().await.expect("tcp2 accept");
      let (rlen, lbuf) = stream.read_exact(LocalBufMut::with_cap(2)).await;
      rlen.expect("len");
      let flen = decode_tcp_frame_len(lbuf.as_slice()).expect("flen");
      let (rbody, bbuf) = stream.read_exact(LocalBufMut::with_cap(flen)).await;
      rbody.expect("body");
      let req = Message::decode(&bbuf.as_slice()[..flen]).expect("tcp2 req");
      let reply = build_msg(
        req.header.id,
        &req.question_li[0].name,
        QType::A,
        RCode::NoError,
        vec![ResourceRecord {
          name: req.question_li[0].name.clone(),
          rclass: CLASS_IN,
          ttl: 60,
          rdata: RData::A(TEST_ADDR.octets()),
        }],
      )
      .encode()
      .expect("encode");
      let framed = encode_tcp_frame(&reply).expect("frame");
      let mut tx = LocalBufMut::with_cap(framed.len());
      tx.put_slice(&framed);
      let (wres, back) = stream.write_all(tx.freeze()).await;
      let _ = LocalBuf::try_into_mut(back);
      wres.expect("write ok");
    });

    let cfg = DnsCfg::new()
      .with_nameserver_li(vec![ns1, ns2])
      .with_timeout(Duration::from_millis(200))
      .with_attempt_cnt(NonZeroU8::MIN);
    let resolver = Resolver::new(core, cfg);
    let out = resolver
      .resolve_auto("tcp-failover.example", AddrQType::A)
      .await
      .expect("TCP leg must fail over from malformed ns1 to healthy ns2");
    assert_eq!(out, addr_list(&[IpAddr::V4(TEST_ADDR)]));
  });
}
