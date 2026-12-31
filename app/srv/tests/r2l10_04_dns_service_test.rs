//! Regression checks for `R2L10_04`: shared `AuthorityService`, static vs `MailDynamic`
//! synthesis contrast, CDC cache invalidation across UDP/TCP, and `DrainGate` restart lifecycle.
#![cfg(feature = "dns")]

#[cfg(feature = "mail_send")]
#[path = "r2l10_04_dns_service/dynamic.rs"]
mod dynamic;

use core::{
  error::Error,
  sync::atomic::{AtomicU64, Ordering},
  time::Duration,
};
use std::{
  env, fs,
  io::{Read, Write},
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream, UdpSocket},
  path::{Path, PathBuf},
  process,
  thread::sleep as std_sleep,
};

use anydb_dns_core::{DnsPlane, RecordReq};
use anydb_dns_server::DnsServerConfig;
use anydb_mock_kv::MemKvStore;
use anydb_net::Shutdown;
use anydb_spi_type::TenantId;
use anydb_srv::{
  error::Result as SrvResult,
  service::{PreloadedServices, spawn_dns_listeners_with_gate},
};
use hio::{JoinHandle, Runtime, spawn_blocking};
use hio_exec::sleep;
use sd_reload::DrainGate;

type TestResult = Result<(), Box<dyn Error>>;

static TEMP_DIR_SEQ: AtomicU64 = AtomicU64::new(1);

struct TempTestDir(PathBuf);

impl TempTestDir {
  fn new(tag: &str) -> Result<Self, Box<dyn Error>> {
    let seq = TEMP_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!("anydb_r2l10_04_{tag}_{}_{}", process::id(), seq));
    if path.exists() {
      fs::remove_dir_all(&path)?;
    }
    fs::create_dir_all(&path)?;
    Ok(Self(path))
  }

  fn path(&self) -> &Path {
    &self.0
  }

  fn cleanup(self) -> Result<(), Box<dyn Error>> {
    if self.0.exists() {
      fs::remove_dir_all(&self.0)?;
    }
    Ok(())
  }
}

impl Drop for TempTestDir {
  fn drop(&mut self) {
    if self.0.exists() {
      let _ = fs::remove_dir_all(&self.0);
    }
  }
}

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

fn alloc_ports<const N: usize>() -> Result<[u16; N], Box<dyn Error>> {
  let mut out = [0_u16; N];
  for idx in 0..N {
    for _ in 0..64 {
      let port = free_dns_port()?;
      if !out[..idx].contains(&port) {
        out[idx] = port;
        break;
      }
    }
    if out[idx] == 0 {
      return Err("failed to reserve distinct dual UDP/TCP loopback ports".into());
    }
  }
  Ok(out)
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

fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
  haystack.windows(needle.len()).any(|w| w == needle)
}

async fn query_dns(
  port: u16,
  id: u16,
  owner: &str,
  qtype: u16,
  is_tcp: bool,
) -> Result<Vec<u8>, Box<dyn Error>> {
  let req = build_dns_query(id, owner, qtype)?;
  let owner_owned = owner.to_owned();
  Ok(
    spawn_blocking(move || -> Result<Vec<u8>, String> {
      let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
      if !is_tcp {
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
        return Err(format!("UDP DNS timeout for {owner_owned} ({qtype})"));
      }
      let len_be = u16::try_from(req.len())
        .map_err(|e| e.to_string())?
        .to_be_bytes();
      for _ in 0..40 {
        if let Ok(mut stream) = TcpStream::connect(addr) {
          stream
            .set_read_timeout(Some(Duration::from_millis(500)))
            .map_err(|e| e.to_string())?;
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
          if stream.read_exact(&mut resp).is_ok()
            && resp.len() >= 12
            && resp[0..2] == id.to_be_bytes()
          {
            return Ok(resp);
          }
        }
        std_sleep(Duration::from_millis(10));
      }
      Err(format!("TCP DNS timeout for {owner_owned} ({qtype})"))
    })
    .await
    .map_err(|e| format!("join dns {owner}: {e}"))??,
  )
}

async fn query_udp(port: u16, id: u16, owner: &str, qtype: u16) -> Result<Vec<u8>, Box<dyn Error>> {
  query_dns(port, id, owner, qtype, false).await
}

async fn query_tcp(port: u16, id: u16, owner: &str, qtype: u16) -> Result<Vec<u8>, Box<dyn Error>> {
  query_dns(port, id, owner, qtype, true).await
}

async fn assert_both_replaced(
  port: u16,
  id_base: u16,
  owner: &str,
  qtype: u16,
  (expected, stale): (&[u8], &[u8]),
) -> TestResult {
  let udp = query_udp(port, id_base, owner, qtype).await?;
  let tcp = query_tcp(port, id_base + 1, owner, qtype).await?;
  for resp in [&udp, &tcp] {
    assert_eq!(dns_rcode(resp), 0, "expected NOERROR for {owner}");
    assert!(dns_ancount(resp) >= 1, "expected answer for {owner}");
    assert!(
      contains_bytes(resp, expected),
      "missing payload for {owner}"
    );
    if !stale.is_empty() {
      assert!(!contains_bytes(resp, stale), "stale payload for {owner}");
    }
  }
  Ok(())
}

async fn assert_both_has(
  port: u16,
  id_base: u16,
  owner: &str,
  qtype: u16,
  expected: &[u8],
) -> TestResult {
  assert_both_replaced(port, id_base, owner, qtype, (expected, &[])).await
}

async fn assert_both_nxdomain(port: u16, id_base: u16, owner: &str, qtype: u16) -> TestResult {
  let udp = query_udp(port, id_base, owner, qtype).await?;
  let tcp = query_tcp(port, id_base + 1, owner, qtype).await?;
  assert_eq!(dns_rcode(&udp), 3, "expected UDP NXDOMAIN for {owner}");
  assert_eq!(dns_rcode(&tcp), 3, "expected TCP NXDOMAIN for {owner}");
  assert_eq!(dns_ancount(&udp), 0);
  assert_eq!(dns_ancount(&tcp), 0);
  Ok(())
}

async fn join_handles(handle_li: Vec<JoinHandle<SrvResult<()>>>) -> TestResult {
  for handle in handle_li {
    handle.await??;
  }
  Ok(())
}

fn txt_wire(text: &str) -> Result<Vec<u8>, Box<dyn Error>> {
  let bytes = text.as_bytes();
  let mut wire = Vec::with_capacity(1 + bytes.len());
  wire.push(u8::try_from(bytes.len())?);
  wire.extend_from_slice(bytes);
  Ok(wire)
}

fn dns_cfg_on(port: u16, root_base: Option<&str>) -> DnsServerConfig {
  DnsServerConfig {
    listen_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, port)).to_string(),
    listen_port: port,
    root_base: root_base.map(String::from),
    ..DnsServerConfig::default()
  }
}

async fn put_txt(
  plane: &DnsPlane<MemKvStore>,
  zone_id: u64,
  owner: &str,
  text: &str,
  now_ms: u64,
) -> TestResult {
  let wire = txt_wire(text)?;
  plane
    .put_record(&RecordReq {
      tenant_id: TenantId::ROOT,
      zone_id,
      owner_name: owner,
      rtype: 16,
      ttl: 300,
      rdata_wire: &wire,
      now_ms,
    })
    .await?;
  Ok(())
}

fn load_static_dns_cfg(dir: &Path, port: u16) -> Result<DnsServerConfig, Box<dyn Error>> {
  write_dns_conf(dir, port, None)?;
  Ok(
    PreloadedServices::load(dir, true, false)?
      .dns
      .ok_or("missing static dns config")?,
  )
}

fn write_dns_conf(dir: &Path, port: u16, root_base: Option<&str>) -> TestResult {
  let dns_nt = match root_base {
    Some(base) => {
      format!("listen_addr: 127.0.0.1:{port}\nlisten_port: {port}\nroot_base: {base}\n")
    }
    None => format!("listen_addr: 127.0.0.1:{port}\nlisten_port: {port}\n"),
  };
  fs::write(dir.join("dns.nt"), dns_nt)?;
  fs::write(
    dir.join("dns-verify.nt"),
    "max_fail_cnt: 3\ngrace_ms: 60000\n",
  )?;
  Ok(())
}

#[test]
fn dns_cdc_invalidation_refreshes_shared_udp_and_tcp_cache_immediately() -> TestResult {
  let port = free_dns_port()?;
  Runtime::new()?.block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let dns_plane = DnsPlane::new(kv.clone())?;
    let zone = dns_plane
      .create_zone(TenantId::ROOT, "cdc.example", false, 1)
      .await?;

    let stop = Shutdown::new();
    let cfg = dns_cfg_on(port, None);
    let handle_li = spawn_dns_listeners_with_gate(kv.clone(), &stop, cfg, None)?;

    // Warm the shared AuthorityService cache on UDP and verify TCP sees the cached negative answer.
    assert_both_nxdomain(port, 0x2001, "txt.cdc.example", 16).await?;

    // Commit a new TXT record into KV, emitting a CDC event on DNS_RECORD.
    put_txt(&dns_plane, zone.zone_id, "txt.cdc.example", "after-cdc", 2).await?;

    // Allow one CDC poll tick to deliver the event to the shared AuthorityService,
    // then verify both UDP and TCP serve the fresh record without waiting for negative TTL.
    let mut udp_ok = false;
    for attempt in 0..60_u16 {
      let resp = query_udp(port, 0x2100 + attempt, "txt.cdc.example", 16).await?;
      if dns_ancount(&resp) >= 1 && contains_bytes(&resp, b"after-cdc") {
        udp_ok = true;
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(udp_ok, "UDP did not observe CDC invalidation promptly");
    assert_both_has(port, 0x2201, "txt.cdc.example", 16, b"after-cdc").await?;

    stop.trigger();
    join_handles(handle_li).await
  }))
}

#[test]
fn dns_static_drain_gate_restarts_on_new_ports_without_stale_cache_across_two_rounds() -> TestResult
{
  let [port_0, port_1, port_2] = alloc_ports()?;
  let tmp = TempTestDir::new("static_drain")?;

  Runtime::new()?.block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let dns_plane = DnsPlane::new(kv.clone())?;
    let zone = dns_plane
      .create_zone(TenantId::ROOT, "cdc.example", false, 1)
      .await?;

    let cfg_0 = load_static_dns_cfg(tmp.path(), port_0)?;
    let mut prev_gate = DrainGate::new();
    let mut prev_stop = Shutdown::new();
    let mut prev_handles =
      spawn_dns_listeners_with_gate(kv.clone(), &prev_stop, cfg_0, Some(prev_gate.clone()))?;
    assert_eq!(prev_gate.in_flight(), 2);

    assert_both_nxdomain(port_0, 0x2301, "r1.cdc.example", 16).await?;
    assert_both_nxdomain(port_0, 0x2303, "r2.cdc.example", 16).await?;

    for (idx, port) in [port_1, port_2].into_iter().enumerate() {
      let round = idx + 1;
      let owner = format!("r{round}.cdc.example");
      let txt_val = format!("round-{round}");
      prev_gate.drained().await;
      assert_eq!(prev_gate.in_flight(), 0);
      let next_cfg = load_static_dns_cfg(tmp.path(), port)?;
      let blocked = spawn_dns_listeners_with_gate(
        kv.clone(),
        &prev_stop,
        next_cfg.clone(),
        Some(prev_gate.clone()),
      )?;
      assert!(blocked.is_empty());
      join_handles(prev_handles).await?;
      put_txt(
        &dns_plane,
        zone.zone_id,
        &owner,
        &txt_val,
        u64::try_from(idx + 10)?,
      )
      .await?;

      let gate = DrainGate::new();
      let stop = Shutdown::new();
      let handles = spawn_dns_listeners_with_gate(kv.clone(), &stop, next_cfg, Some(gate.clone()))?;
      assert_eq!(gate.in_flight(), 2);
      assert_both_has(
        port,
        0x2400 + u16::try_from(idx * 4)?,
        &owner,
        16,
        txt_val.as_bytes(),
      )
      .await?;

      prev_gate = gate;
      prev_handles = handles;
      prev_stop = stop;
    }

    prev_gate.drained().await;
    assert_eq!(prev_gate.in_flight(), 0);
    join_handles(prev_handles).await
  }))?;
  tmp.cleanup()
}
