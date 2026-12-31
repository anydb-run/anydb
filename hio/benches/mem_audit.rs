//! Memory budget audit harness for `tool/memAudit.js`.
//!
//! The tool builds this benchmark once per capability slice, compares the
//! stripped artifact sizes itself, and runs the `full` build on every Linux
//! host. The harness prints the five runtime budgets and exits non-zero when one
//! of them is violated:
//!
//! 1. idle single-core runtime baseline;
//! 2. idle loopback TCP connections, per connection;
//! 3. idle TLS keep-alive connections, per endpoint;
//! 4. burst allocation reclaimed after the peak passed;
//! 5. lazily initialized cross-core mesh matrix before any communication.
//!
//! Resident memory comes from Linux `/proc/self/smaps_rollup`, falling back to
//! `/proc/self/statm` and `/proc/self/status`; macOS asks `ps` for the resident
//! set. A build without the required feature reports the metric as skipped, so
//! the same file compiles for the `tcp`, `fs`, `udp` and `full` slices. A skipped
//! row is not a measurement, so a run that skips or misses a selected scenario
//! exits non-zero; the tool only runs the `full` slice, where all five scenarios
//! compile. Linux additionally needs an event loop feature (`epoll` or `uring`),
//! so the tool builds those slices as `<slice>,epoll`.
//!
//! Supported arguments:
//!
//! - `--quiet`: print only the final summary;
//! - `--json`: print one structured JSON object;
//! - `--scenario <idle|conn|tls|burst|mesh|all>`: pick scenarios, repeatable; an
//!   unknown id is a usage error rather than an empty selection;
//! - `--conn <n>`: idle TCP connection target, clamped to the open-file limit;
//! - `--keepalive <n>`: idle TLS keep-alive pair target;
//! - `--burst <n>`: burst allocation count.

#![expect(
  clippy::disallowed_macros,
  reason = "the benchmark harness prints its report to stdout"
)]
#[cfg(target_os = "linux")]
use std::fs;
#[cfg(all(feature = "tcp", unix))]
use std::hint::black_box;
use std::process::ExitCode;
#[cfg(all(feature = "tls", feature = "tcp", unix))]
#[expect(
  clippy::disallowed_types,
  reason = "rustls requires Arc for shared TLS config"
)]
use std::sync::Arc;
#[cfg(all(feature = "tcp", unix))]
use std::{
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
};
#[cfg(all(feature = "tls", feature = "tcp", unix))]
use std::{thread, time::Duration};

#[cfg(all(feature = "tcp", unix))]
use hio::{
  Runtime,
  net::NetCore,
  spawn_local,
  tcp::{TcpListener, TcpStream},
};
#[cfg(all(feature = "tls", feature = "tcp", unix))]
use hio_buf::BufPool;
#[cfg(target_os = "linux")]
use hio_buf::page_byte;
#[cfg(all(feature = "tls", feature = "tcp", unix))]
use hio_tls::{SecretExtract, TlsAcceptor, TlsConnector, USER_TLS_SIZE, ktls_compiled};
#[cfg(all(target_os = "linux", feature = "tcp"))]
use libc::{RLIM_INFINITY, RLIMIT_NOFILE, getrlimit, rlimit, setrlimit};
#[cfg(all(feature = "tls", feature = "tcp", unix))]
use rustls::{
  ClientConfig, RootCertStore, ServerConfig,
  pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer},
};
#[cfg(all(feature = "tls", feature = "tcp", unix))]
use rustls_graviola_quic::default_provider;

#[path = "mem_audit/probe_basic.rs"]
mod probe_basic;
#[path = "mem_audit/report.rs"]
mod report;

use probe_basic::{burst_metric, idle_metric, mesh_metric};
use report::{CliCfg, Metric, audit_pass, json_report, usage};

/// Bytes in one kibibyte.
const KB: u64 = 1024;
/// Bytes in one mebibyte.
#[cfg(all(feature = "tcp", unix))]
const MB: u64 = 1024 * KB;
/// Per-connection idle TCP budget.
#[cfg(all(feature = "tcp", unix))]
const CONN_LIMIT: u64 = 128;
/// Total idle TCP budget at the hundred-thousand connection target.
#[cfg(all(feature = "tcp", unix))]
const CONN_TOTAL: u64 = 13 * MB;
/// Total idle TLS budget without kernel offload.
#[cfg(all(feature = "tls", feature = "tcp", unix))]
const TLS_TOTAL: u64 = 20 * MB;
/// Total idle TLS budget once the kernel owns record protection.
#[cfg(all(feature = "tls", feature = "tcp", unix))]
const TLS_KTLS_TOTAL: u64 = 2 * MB;
/// Per-endpoint idle TLS budget at the default keep-alive target.
///
/// The runtime may clamp the pair count to the file descriptor or ephemeral
/// port limit, but the budget must not follow that clamp: it is the bar an
/// endpoint at the design target has to meet, so a small run cannot inflate it.
#[cfg(all(feature = "tls", feature = "tcp", unix))]
const TLS_LIMIT: u64 = TLS_TOTAL / (KEEPALIVE_DEFAULT as u64 * 2);
/// Per-endpoint idle TLS budget once the kernel owns record protection.
#[cfg(all(feature = "tls", feature = "tcp", unix))]
const TLS_KTLS_LIMIT: u64 = TLS_KTLS_TOTAL / (KEEPALIVE_DEFAULT as u64 * 2);
/// Default idle loopback pair target.
///
/// One pair owns a client and a server endpoint, so fifty thousand pairs reach
/// the hundred-thousand idle-connection target while this process plays both
/// ends.
const CONN_DEFAULT: usize = 50_000;
/// Default idle TLS keep-alive pair target.
///
/// One pair owns a client and a server endpoint, so five thousand pairs reach
/// the ten-thousand idle HTTPS keep-alive endpoint target. Like [`CONN_DEFAULT`]
/// this counts pairs, while the measured budget is divided by endpoints.
const KEEPALIVE_DEFAULT: usize = 5_000;
/// Default burst allocation count.
const BURST_DEFAULT: usize = 50_000;
/// Loopback listeners that widen the client ephemeral-port space.
#[cfg(all(feature = "tcp", unix))]
const CONN_PORT_CNT: usize = 4;
/// Ephemeral ports already in use by the rest of the machine.
#[cfg(all(feature = "tcp", unix, target_os = "linux"))]
const EPHEMERAL_RESERVE: usize = 1024;
/// Server name the self-signed TLS certificate carries.
#[cfg(all(feature = "tls", feature = "tcp", unix))]
const SERVER_NAME: &str = "localhost";
/// Settle time a TLS keep-alive set gets before the resident read.
#[cfg(all(feature = "tls", feature = "tcp", unix))]
const TLS_SETTLE_MS: u64 = 100;
/// Idle pool ticks a TLS keep-alive set gets before the resident read.
#[cfg(all(feature = "tls", feature = "tcp", unix))]
const TLS_TRIM_TICK_CNT: u32 = 2;

/// Reads the resident set size of this process in bytes.
#[cfg(target_os = "linux")]
fn rss_byte() -> Option<u64> {
  if let Ok(text) = fs::read_to_string("/proc/self/smaps_rollup") {
    for line in text.lines() {
      if let Some(rest) = line.strip_prefix("Rss:") {
        let kb = rest.split_whitespace().next()?.parse::<u64>().ok()?;
        return Some(kb * KB);
      }
    }
  }
  if let Ok(text) = fs::read_to_string("/proc/self/statm") {
    let page_cnt = text.split_whitespace().nth(1)?.parse::<u64>().ok()?;
    return Some(page_cnt * page_byte() as u64);
  }
  for line in fs::read_to_string("/proc/self/status").ok()?.lines() {
    if let Some(rest) = line.strip_prefix("VmRSS:") {
      let kb = rest
        .trim()
        .trim_end_matches("kB")
        .trim()
        .parse::<u64>()
        .ok()?;
      return Some(kb * KB);
    }
  }
  None
}

/// Reads the resident set size of this process in bytes through `ps`.
#[cfg(target_os = "macos")]
#[expect(
  clippy::disallowed_methods,
  reason = "macOS has no procfs, so the harness asks ps for the resident set"
)]
fn rss_byte() -> Option<u64> {
  use std::process::{Command, id};
  let pid = id().to_string();
  let out = Command::new("ps")
    .args(["-o", "rss=", "-p", pid.as_str()])
    .output()
    .ok()?;
  let kb = String::from_utf8_lossy(&out.stdout)
    .trim()
    .parse::<u64>()
    .ok()?;
  Some(kb * KB)
}

/// No portable resident-set reading is available here.
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn rss_byte() -> Option<u64> {
  None
}

/// Idle loopback TCP connections held open across the measurement.
#[cfg(all(feature = "tcp", unix))]
fn conn_metric(cfg: &CliCfg) -> Metric {
  raise_nofile();
  let cap = conn_cap().min(ephemeral_cap().saturating_mul(CONN_PORT_CNT));
  let want = cfg.conn.min(cap.max(1));
  let Ok(rt) = Runtime::new() else {
    return Metric::fail(
      "idle_tcp_conn",
      CONN_LIMIT,
      "byte/endpoint",
      false,
      String::from("runtime unavailable"),
    );
  };
  let core = NetCore::new(Rc::clone(rt.driver()));
  let before = rss_byte();
  let held = rt.block_on(async move {
    // Several destination ports widen the four-tuple space, so the ephemeral
    // range of one address no longer caps the connection count.
    let mut listener_li = Vec::with_capacity(CONN_PORT_CNT);
    let mut addr_li = Vec::with_capacity(CONN_PORT_CNT);
    for _ in 0..CONN_PORT_CNT {
      let listener =
        TcpListener::bind(core.clone(), (Ipv4Addr::LOCALHOST, 0)).expect("bind idle listener");
      addr_li.push(listener.local_addr().expect("listener address"));
      listener_li.push(listener);
    }
    let base = want / CONN_PORT_CNT;
    let rem = want % CONN_PORT_CNT;
    let mut accept_li = Vec::with_capacity(CONN_PORT_CNT);
    for (idx, listener) in listener_li.into_iter().enumerate() {
      let share = base + usize::from(idx < rem);
      accept_li.push(spawn_local(async move {
        let mut server_li = Vec::with_capacity(share);
        for _ in 0..share {
          server_li.push(listener.accept().await.expect("accept idle").0);
        }
        server_li
      }));
    }
    let addr_li: Vec<SocketAddr> = addr_li;
    let mut client_li = Vec::with_capacity(want);
    for idx in 0..want {
      let addr = addr_li[idx % CONN_PORT_CNT];
      client_li.push(
        TcpStream::connect(core.clone(), addr)
          .await
          .expect("connect idle"),
      );
    }
    let mut server_li = Vec::with_capacity(want);
    for accept in accept_li {
      server_li.extend(accept.await.expect("accept join"));
    }
    (client_li, server_li)
  });
  let after = rss_byte();
  let total = held.0.len() + held.1.len();
  black_box(&held);
  drop(held);
  match (before, after) {
    (Some(before), Some(after)) => {
      let delta = after.saturating_sub(before);
      let per = delta / u64::try_from(total.max(1)).unwrap_or(1);
      Metric {
        id: "idle_tcp_conn",
        measured: per,
        limit: CONN_LIMIT,
        unit: "byte/endpoint",
        skipped: false,
        failed: false,
        higher_better: false,
        note: format!(
          "{total} endpoints, total {delta} B, target {} B",
          CONN_TOTAL
        ),
      }
    }
    _ => Metric::fail(
      "idle_tcp_conn",
      CONN_LIMIT,
      "byte/endpoint",
      false,
      String::from("resident set unavailable"),
    ),
  }
}

#[cfg(not(all(feature = "tcp", unix)))]
fn conn_metric(_cfg: &CliCfg) -> Metric {
  Metric::skip("idle_tcp_conn", "tcp feature not compiled")
}

/// Raises `RLIMIT_NOFILE` to its hard ceiling when the soft limit is low.
#[cfg(all(feature = "tcp", unix, target_os = "linux"))]
fn raise_nofile() {
  let mut lim = rlimit {
    rlim_cur: 0,
    rlim_max: 0,
  };
  // SAFETY: `RLIMIT_NOFILE` names the open-file limit and `lim` is a live,
  // correctly aligned `struct rlimit` the kernel fills with two `rlim_t`.
  if unsafe { getrlimit(RLIMIT_NOFILE, &raw mut lim) } != 0 {
    return;
  }
  if lim.rlim_cur >= lim.rlim_max {
    return;
  }
  lim.rlim_cur = lim.rlim_max;
  // SAFETY: the same live `struct rlimit` is passed read-only, and the soft
  // limit now equals the hard ceiling, which the kernel accepts.
  let _ = unsafe { setrlimit(RLIMIT_NOFILE, &raw const lim) };
}

/// Raises the open-file limit on other unix hosts through the shell limit.
#[cfg(all(feature = "tcp", unix, not(target_os = "linux")))]
fn raise_nofile() {}

/// Highest number of loopback pairs the open-file limit admits.
#[cfg(all(feature = "tcp", unix, target_os = "linux"))]
fn conn_cap() -> usize {
  let mut lim = rlimit {
    rlim_cur: 0,
    rlim_max: 0,
  };
  // SAFETY: `RLIMIT_NOFILE` names the open-file limit and `lim` is a live,
  // correctly aligned `struct rlimit` the kernel fills with two `rlim_t`.
  if unsafe { getrlimit(RLIMIT_NOFILE, &raw mut lim) } != 0 {
    return 1;
  }
  if lim.rlim_cur == RLIM_INFINITY {
    return usize::MAX;
  }
  let soft = usize::try_from(lim.rlim_cur).unwrap_or(usize::MAX);
  // One pair uses two descriptors; keep a reserve for the driver and stdio.
  soft.saturating_sub(64) / 2
}

/// Conservative pair cap on other hosts.
#[cfg(all(feature = "tcp", unix, not(target_os = "linux")))]
fn conn_cap() -> usize {
  4096
}

/// Ephemeral ports one destination address can absorb on Linux.
#[cfg(all(feature = "tcp", unix, target_os = "linux"))]
fn ephemeral_cap() -> usize {
  let Ok(text) = fs::read_to_string("/proc/sys/net/ipv4/ip_local_port_range") else {
    return 28_000;
  };
  let mut field_li = text.split_whitespace();
  let (Some(start), Some(end)) = (field_li.next(), field_li.next()) else {
    return 28_000;
  };
  let (Ok(start), Ok(end)) = (start.parse::<usize>(), end.parse::<usize>()) else {
    return 28_000;
  };
  (end + 1)
    .saturating_sub(start)
    .saturating_sub(EPHEMERAL_RESERVE)
}

/// Conservative ephemeral-port cap on other unix hosts.
#[cfg(all(feature = "tcp", unix, not(target_os = "linux")))]
fn ephemeral_cap() -> usize {
  28_000
}

/// Builds one client and one server TLS configuration trusting a fresh
/// certificate, with traffic-secret extraction so the kernel can take over.
#[cfg(all(feature = "tls", feature = "tcp", unix))]
#[expect(
  clippy::disallowed_types,
  reason = "rustls requires Arc for shared TLS config"
)]
fn tls_pair_cfg() -> (Arc<ClientConfig>, Arc<ServerConfig>) {
  let cert_der = CertificateDer::from(hio_fixture::LOCALHOST_CERT_DER);
  let key = PrivateKeyDer::from(PrivatePkcs8KeyDer::from(hio_fixture::KEY_DER));
  let mut root_store = RootCertStore::empty();
  root_store.add(cert_der.clone()).expect("trust anchor");
  let mut client = ClientConfig::builder_with_provider(Arc::new(default_provider()))
    .with_safe_default_protocol_versions()
    .expect("safe protocol versions")
    .with_root_certificates(root_store)
    .with_no_client_auth();
  client.enable_secret_extraction();
  let mut server = ServerConfig::builder_with_provider(Arc::new(default_provider()))
    .with_safe_default_protocol_versions()
    .expect("safe protocol versions")
    .with_no_client_auth()
    .with_single_cert(vec![cert_der], key)
    .expect("server configuration");
  server.enable_secret_extraction();
  // A queued session ticket would hold the userspace machine alive and block
  // the kernel hand-off.
  server.send_tls13_tickets = 0;
  (Arc::new(client), Arc::new(server))
}

/// Idle TLS keep-alive connections held open across a real resident read.
#[cfg(all(feature = "tls", feature = "tcp", unix))]
fn tls_metric(cfg: &CliCfg) -> Metric {
  raise_nofile();
  let cap = conn_cap().min(ephemeral_cap());
  let pair_cnt = cfg.keepalive.min(cap.max(1));
  let Ok(rt) = Runtime::new() else {
    // No endpoint budget exists before the pairs are built; `Failed` alone
    // decides the verdict.
    return Metric::fail(
      "idle_tls_conn",
      0,
      "byte/endpoint",
      false,
      String::from("runtime unavailable"),
    );
  };
  let core = NetCore::new(Rc::clone(rt.driver()));
  let (client_cfg, server_cfg) = tls_pair_cfg();
  let pool = Rc::new(BufPool::new());
  let connector = TlsConnector::new(client_cfg, Rc::clone(&pool));
  let acceptor = Rc::new(TlsAcceptor::new(server_cfg, Rc::clone(&pool)));
  let before = rss_byte();
  let held = rt.block_on(async move {
    let listener = Rc::new(
      TcpListener::bind(core.clone(), (Ipv4Addr::LOCALHOST, 0)).expect("bind tls listener"),
    );
    let addr = listener.local_addr().expect("listener address");
    let mut client_li = Vec::with_capacity(pair_cnt);
    let mut server_li = Vec::with_capacity(pair_cnt);
    for _ in 0..pair_cnt {
      // The server handshake runs as a task so both endpoints progress on the
      // one executor while the client handshake is polled in the root future.
      let accept = {
        let listener = Rc::clone(&listener);
        let acceptor = Rc::clone(&acceptor);
        spawn_local(async move {
          let (sock, _) = listener.accept().await.expect("accept tls");
          let _ = sock.set_nodelay(true);
          acceptor.accept(sock).await.expect("server handshake")
        })
      };
      let sock = TcpStream::connect(core.clone(), addr)
        .await
        .expect("connect tls");
      let _ = sock.set_nodelay(true);
      let client = connector
        .connect(SERVER_NAME, sock)
        .await
        .expect("client handshake");
      let server = accept.await.expect("tls accept join");
      client_li.push(client);
      server_li.push(server);
    }
    (client_li, server_li)
  });
  // Give the allocator and the kernel a moment to reach steady state before
  // the second resident read.
  thread::sleep(Duration::from_millis(TLS_SETTLE_MS));
  // The handshake scratch blocks are back in the pool but their arenas are
  // still mapped. Two idle ticks are what the 1 Hz reclaim hook needs to unmap
  // them, so the reading covers an idle keep-alive set instead of the handshake
  // peak.
  for tick in 0..TLS_TRIM_TICK_CNT {
    let _ = pool.trim_idle_rss(u64::from(tick).saturating_mul(1_000_000_000));
  }
  let after = rss_byte();
  let offloaded = held
    .0
    .iter()
    .chain(held.1.iter())
    .filter(|stream| stream.is_ktls_offloaded())
    .count();
  let stream_cnt = held.0.len() + held.1.len();
  black_box(&held);
  drop(held);
  match (before, after) {
    (Some(before), Some(after)) => {
      let delta = after.saturating_sub(before);
      // One pair owns two endpoints, and the budget is per idle endpoint, so
      // the whole delta is divided by both ends of every pair.
      let per_endpoint = delta / u64::try_from(stream_cnt.max(1)).unwrap_or(1);
      let total_limit = if stream_cnt != 0 && offloaded == stream_cnt {
        TLS_KTLS_TOTAL
      } else {
        TLS_TOTAL
      };
      let limit = if stream_cnt != 0 && offloaded == stream_cnt {
        TLS_KTLS_LIMIT
      } else {
        TLS_LIMIT
      };
      Metric {
        id: "idle_tls_conn",
        measured: per_endpoint,
        limit,
        unit: "byte/endpoint",
        skipped: false,
        failed: false,
        higher_better: false,
        note: format!(
          "pair_cnt={pair_cnt} endpoint_cnt={stream_cnt} per_endpoint_byte={per_endpoint} measured={delta} B limit={limit} B/endpoint baseline_endpoints={} total_target={total_limit} B ktls_offloaded={offloaded}/{stream_cnt} userspace_ceiling={USER_TLS_SIZE} B pool_mapped={} B pool_live={} ktls_compiled={}",
          KEEPALIVE_DEFAULT * 2,
          pool.mapped_byte_cnt(),
          pool.total_live_block_cnt(),
          ktls_compiled()
        ),
      }
    }
    _ => Metric::fail(
      "idle_tls_conn",
      0,
      "byte/endpoint",
      false,
      String::from("resident set unavailable"),
    ),
  }
}

#[cfg(not(all(feature = "tls", feature = "tcp", unix)))]
fn tls_metric(_cfg: &CliCfg) -> Metric {
  if cfg!(feature = "tls") {
    Metric::skip("idle_tls_conn", "tcp feature not compiled")
  } else {
    Metric::skip("idle_tls_conn", "tls feature not compiled")
  }
}

fn main() -> ExitCode {
  let cfg = match CliCfg::parse() {
    Ok(cfg) => cfg,
    Err(err) if err == "help" => {
      usage();
      return ExitCode::SUCCESS;
    }
    Err(err) => {
      eprintln!("error: {err}");
      usage();
      return ExitCode::from(2);
    }
  };

  let mut metric_li = Vec::with_capacity(5);
  if cfg.wants("idle") {
    metric_li.push(idle_metric());
  }
  if cfg.wants("conn") {
    metric_li.push(conn_metric(&cfg));
  }
  if cfg.wants("tls") {
    metric_li.push(tls_metric(&cfg));
  }
  if cfg.wants("burst") {
    metric_li.push(burst_metric(&cfg));
  }
  if cfg.wants("mesh") {
    metric_li.push(mesh_metric());
  }

  let ok = audit_pass(&metric_li);
  if cfg.json {
    println!("{}", json_report(&metric_li));
  } else {
    if !cfg.quiet {
      for metric in &metric_li {
        if metric.failed {
          println!("{:<16} FAILED ({})", metric.id, metric.note);
          continue;
        }
        if metric.skipped {
          println!("{:<16} skipped ({})", metric.id, metric.note);
          continue;
        }
        let verdict = if metric.pass() { "PASS" } else { "FAIL" };
        println!(
          "{:<16} {:>10} {:<12} limit {:>10}  {verdict}  {}",
          metric.id, metric.measured, metric.unit, metric.limit, metric.note
        );
      }
    }
    println!("==> memory audit {}", if ok { "passed" } else { "failed" });
  }

  if ok {
    ExitCode::SUCCESS
  } else {
    ExitCode::FAILURE
  }
}
