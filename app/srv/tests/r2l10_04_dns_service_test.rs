//! Regression checks for `R2L10_04`: shared `AuthorityService`, `MailDynamic`
//! synthesis, CDC cache invalidation across UDP/TCP, and `DrainGate` lifecycle.
#![cfg(all(feature = "dns", feature = "mail_send"))]

use core::{error::Error, time::Duration};
use std::{
  io::{Read, Write},
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream, UdpSocket},
  thread::sleep as std_sleep,
};

use anydb_dns_core::{DnsPlane, RecordReq};
use anydb_dns_server::{DkimKeyring, DnsServerConfig};
use anydb_mail_core::{HostIpRecord, MailPlane};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_spi_type::TenantId;
use anydb_srv::service::{spawn_dns_listeners_with_gate, spawn_dns_listeners_with_keyring};
use hio::{Runtime, spawn_blocking};
use hio_exec::sleep;
use sd_reload::DrainGate;

type TestResult = Result<(), Box<dyn Error>>;

fn free_dns_port() -> Result<u16, Box<dyn Error>> {
  for _ in 0..32 {
    let tcp = TcpListener::bind("127.0.0.1:0")?;
    let port = tcp.local_addr()?.port();
    drop(tcp);
    if UdpSocket::bind(("127.0.0.1", port)).is_ok() {
      return Ok(port);
    }
  }
  Err("failed to reserve a dual UDP/TCP loopback port".into())
}

fn build_dns_query(id: u16, owner: &str, qtype: u16) -> Result<Vec<u8>, Box<dyn Error>> {
  let mut pkt = Vec::with_capacity(32);
  pkt.extend_from_slice(&id.to_be_bytes());
  pkt.extend_from_slice(&[0x01, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00]);
  for label in owner.trim_end_matches('.').split('.') {
    pkt.push(u8::try_from(label.len())?);
    pkt.extend_from_slice(label.as_bytes());
  }
  pkt.push(0);
  pkt.extend_from_slice(&qtype.to_be_bytes());
  pkt.extend_from_slice(&1_u16.to_be_bytes());
  Ok(pkt)
}

fn dns_rcode(resp: &[u8]) -> u8 {
  resp[3] & 0x0F
}

fn dns_ancount(resp: &[u8]) -> u16 {
  u16::from_be_bytes([resp[6], resp[7]])
}

fn udp_query(port: u16, id: u16, owner: &str, qtype: u16) -> Result<Vec<u8>, String> {
  let req = build_dns_query(id, owner, qtype).map_err(|e| e.to_string())?;
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
  let sock = UdpSocket::bind("127.0.0.1:0").map_err(|e| e.to_string())?;
  sock
    .set_read_timeout(Some(Duration::from_millis(250)))
    .map_err(|e| e.to_string())?;
  let mut buf = [0_u8; 1024];
  for _ in 0..40 {
    let _ = sock.send_to(&req, addr);
    if let Ok((n, _)) = sock.recv_from(&mut buf)
      && n >= 12
      && buf[0..2] == id.to_be_bytes()
    {
      return Ok(buf[..n].to_vec());
    }
  }
  Err(format!(
    "timed out waiting for UDP DNS response for {owner} ({qtype})"
  ))
}

fn tcp_query(port: u16, id: u16, owner: &str, qtype: u16) -> Result<Vec<u8>, String> {
  let req = build_dns_query(id, owner, qtype).map_err(|e| e.to_string())?;
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
  for _ in 0..40 {
    if let Ok(mut stream) = TcpStream::connect(addr) {
      stream
        .set_read_timeout(Some(Duration::from_millis(500)))
        .map_err(|e| e.to_string())?;
      let len_be = u16::try_from(req.len())
        .map_err(|e| e.to_string())?
        .to_be_bytes();
      if stream
        .write_all(&len_be)
        .and_then(|()| stream.write_all(&req))
        .is_err()
      {
        continue;
      }
      let mut resp_len = [0_u8; 2];
      if stream.read_exact(&mut resp_len).is_err() {
        continue;
      }
      let mut resp = vec![0_u8; usize::from(u16::from_be_bytes(resp_len))];
      if stream.read_exact(&mut resp).is_ok() && resp.len() >= 12 && resp[0..2] == id.to_be_bytes()
      {
        return Ok(resp);
      }
    }
    std_sleep(Duration::from_millis(10));
  }
  Err(format!(
    "timed out waiting for TCP DNS response for {owner} ({qtype})"
  ))
}

fn txt_wire(text: &str) -> Result<Vec<u8>, Box<dyn Error>> {
  let bytes = text.as_bytes();
  let mut wire = Vec::with_capacity(1 + bytes.len());
  wire.push(u8::try_from(bytes.len())?);
  wire.extend_from_slice(bytes);
  Ok(wire)
}

#[test]
fn dns_listeners_synthesize_dynamic_spf_mx_fcrdns_and_honor_drain_gate() -> TestResult {
  let port = free_dns_port()?;
  Runtime::new()?.block_on(async {
    let kv = MemKvStore::new();
    let mail = MailPlane::new(kv.clone(), MemObjStore::new())?;
    mail
      .report_host_ip(
        TenantId::ROOT,
        &HostIpRecord {
          host_id: 1,
          tenant_id: TenantId::ROOT.get(),
          host_name: String::from("edge1"),
          role_mask: 1,
          ipv4_raw: vec![203, 0, 113, 10],
          v6_prefix: Some(vec![0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 1]),
          v6_ptr_delegated: true,
          weight: 10,
          warmup_started_ms: None,
          reported_ms: 1,
        },
      )
      .await?;

    let dns_plane = DnsPlane::new(kv.clone())?;
    dns_plane
      .create_zone(TenantId::ROOT, "example.com", false, 1)
      .await?;
    dns_plane
      .create_zone(TenantId::ROOT, "base.example", false, 2)
      .await?;
    dns_plane
      .create_zone(TenantId::ROOT, "ip6.arpa", true, 3)
      .await?;

    let gate = DrainGate::new();
    let stop = Shutdown::new();
    let cfg = DnsServerConfig {
      listen_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, port)).to_string(),
      listen_port: port,
      root_base: Some(String::from("base.example")),
      ..DnsServerConfig::default()
    };
    let keyring = DkimKeyring::with_key(1, [0x55_u8; 32]);
    let handle_li = spawn_dns_listeners_with_keyring(
      kv.clone(),
      &stop,
      cfg.clone(),
      Some(gate.clone()),
      keyring.clone(),
    )?;
    assert_eq!(gate.in_flight(), 2, "UDP + TCP must each hold a DrainGuard");

    // 1. Dynamic SPF (_spf TXT) must return NOERROR with the host IPv4 mechanism.
    let spf_resp = spawn_blocking(move || udp_query(port, 0x1001, "_spf.example.com", 16))
      .await
      .map_err(|e| format!("join spf: {e}"))??;
    assert_eq!(dns_rcode(&spf_resp), 0, "SPF query must succeed");
    assert!(dns_ancount(&spf_resp) >= 1, "SPF answer expected");
    const SPF_IP4: &[u8] = b"ip4:203.0.113.10";
    assert!(
      spf_resp.windows(SPF_IP4.len()).any(|w| w == SPF_IP4),
      "SPF TXT must contain synthesized ip4 mechanism"
    );

    // 2. Dynamic MX (mx. MX -> qtype 15) must return NOERROR with edge1.
    let mx_resp = spawn_blocking(move || tcp_query(port, 0x1002, "mx.example.com", 15))
      .await
      .map_err(|e| format!("join mx: {e}"))??;
    assert_eq!(dns_rcode(&mx_resp), 0, "MX query must succeed");
    assert!(dns_ancount(&mx_resp) >= 1, "MX answer expected");
    assert!(
      mx_resp.windows(5).any(|w| w == b"edge1"),
      "MX answer must reference edge1 host"
    );

    // 3. Dynamic FCrDNS (AAAA qtype 28) must synthesize the deterministic v6 address.
    let fcrdns_owner = "v6-0000000000000005.edge1.v6.base.example";
    let fcrdns_resp = spawn_blocking(move || udp_query(port, 0x1003, fcrdns_owner, 28))
      .await
      .map_err(|e| format!("join fcrdns: {e}"))??;
    assert_eq!(dns_rcode(&fcrdns_resp), 0, "FCrDNS query must succeed");
    assert!(
      dns_ancount(&fcrdns_resp) >= 1,
      "FCrDNS AAAA answer expected"
    );
    let expected_v6 = [
      0x20_u8, 0x01, 0x0d, 0xb8, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 5,
    ];
    assert!(
      fcrdns_resp.windows(16).any(|w| w == expected_v6),
      "FCrDNS response must carry synthesized IPv6 address"
    );

    // 4. Draining the gate shuts listeners down cleanly and drops guards to zero.
    gate.drained().await;
    assert_eq!(gate.in_flight(), 0);
    for handle in handle_li {
      handle.await??;
    }
    let blocked = spawn_dns_listeners_with_keyring(kv, &stop, cfg, Some(gate), keyring)?;
    assert!(
      blocked.is_empty(),
      "draining gate must refuse spawning new listeners"
    );
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn dns_cdc_invalidation_refreshes_shared_udp_and_tcp_cache_immediately() -> TestResult {
  let port = free_dns_port()?;
  Runtime::new()?.block_on(async {
    let kv = MemKvStore::new();
    let dns_plane = DnsPlane::new(kv.clone())?;
    let zone = dns_plane
      .create_zone(TenantId::ROOT, "cdc.example", false, 1)
      .await?;

    let stop = Shutdown::new();
    let cfg = DnsServerConfig {
      listen_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, port)).to_string(),
      listen_port: port,
      ..DnsServerConfig::default()
    };
    let handle_li = spawn_dns_listeners_with_gate(kv.clone(), &stop, cfg, None)?;

    // Warm the shared AuthorityService cache on UDP and verify TCP sees the cached negative answer.
    let initial_udp = spawn_blocking(move || udp_query(port, 0x2001, "txt.cdc.example", 16))
      .await
      .map_err(|e| format!("join initial udp: {e}"))??;
    assert_eq!(dns_rcode(&initial_udp), 3);
    assert_eq!(dns_ancount(&initial_udp), 0);

    let initial_tcp = spawn_blocking(move || tcp_query(port, 0x2002, "txt.cdc.example", 16))
      .await
      .map_err(|e| format!("join initial tcp: {e}"))??;
    assert_eq!(dns_rcode(&initial_tcp), 3);
    assert_eq!(dns_ancount(&initial_tcp), 0);

    // Commit a new TXT record into KV, emitting a CDC event on DNS_RECORD.
    let wire = txt_wire("after-cdc")?;
    dns_plane
      .put_record(&RecordReq {
        tenant_id: TenantId::ROOT,
        zone_id: zone.zone_id,
        owner_name: "txt.cdc.example",
        rtype: 16,
        ttl: 300,
        rdata_wire: &wire,
        now_ms: 2,
      })
      .await?;

    // Allow one CDC poll tick to deliver the event to the shared AuthorityService,
    // then verify both UDP and TCP serve the fresh record without waiting for negative TTL.
    let mut udp_ok = false;
    for attempt in 0..60_u16 {
      let resp = spawn_blocking(move || udp_query(port, 0x2100 + attempt, "txt.cdc.example", 16))
        .await
        .map_err(|e| format!("join udp after cdc: {e}"))??;
      if dns_ancount(&resp) >= 1 && resp.windows(9).any(|w| w == b"after-cdc") {
        udp_ok = true;
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(udp_ok, "UDP did not observe CDC invalidation promptly");

    let tcp_after = spawn_blocking(move || tcp_query(port, 0x2201, "txt.cdc.example", 16))
      .await
      .map_err(|e| format!("join tcp after cdc: {e}"))??;
    assert_eq!(dns_rcode(&tcp_after), 0);
    assert!(dns_ancount(&tcp_after) >= 1);
    assert!(
      tcp_after.windows(9).any(|w| w == b"after-cdc"),
      "TCP sharing the same AuthorityService must see the invalidated TXT record"
    );

    stop.trigger();
    for handle in handle_li {
      handle.await??;
    }
    Ok::<(), Box<dyn Error>>(())
  })
}
