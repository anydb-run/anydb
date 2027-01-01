//! GV3_51 regression tests: same-core concurrent inbound mail workers stay
//! isolated instead of head-of-line blocking behind a slow peer.

#![cfg(all(feature = "mail_send", feature = "worker_workerd"))]

use core::{
  error::Error as CoreError,
  net::{Ipv4Addr, SocketAddr},
  time::Duration,
};
use std::{
  io::{BufRead, BufReader, Write},
  net::{TcpListener, TcpStream},
  thread::sleep as std_sleep,
  time::Instant,
};

use anydb_mail_core::{ACTION_WORKER, DkimKeyring, MailPlane, ROUTE_EXACT, RouteRuleReq};
use anydb_mail_server::MailServerConfig;
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_spi_type::{EngineMask, TenantId};
use anydb_srv::{
  service::{MailPortOpt, spawn_mail_listener_for_role},
  worker_deploy::WorkerDeployService,
};
use anydb_tenant::TenantPlane;
use hio::{Runtime, spawn_blocking};
use hio_exec::sleep;
use hio_smtp::ServerRole;

type TestResult<T = ()> = Result<T, Box<dyn CoreError>>;

const SLOW_DELAY_MS: u64 = 500;

const SLOW_SCRIPT: &[u8] = br#"export default {
  async email(message, env, ctx) {
    await new Promise((resolve) => setTimeout(resolve, 500));
    message.setReject('slow denied');
  },
};
"#;

const FAST_SCRIPT: &[u8] = br#"export default {
  async email(message, env, ctx) {
    message.setReject('fast denied');
  },
};
"#;

fn free_addr() -> TestResult<SocketAddr> {
  let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
  Ok(listener.local_addr()?)
}

fn b64_encode(raw: &[u8]) -> String {
  const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  let mut out = String::with_capacity(raw.len().div_ceil(3) * 4);
  for chunk in raw.chunks(3) {
    let triple = (u32::from(chunk[0]) << 16)
      | (u32::from(*chunk.get(1).unwrap_or(&0)) << 8)
      | u32::from(*chunk.get(2).unwrap_or(&0));
    out.push(TABLE[((triple >> 18) & 0x3f) as usize] as char);
    out.push(TABLE[((triple >> 12) & 0x3f) as usize] as char);
    out.push(if chunk.len() > 1 {
      TABLE[((triple >> 6) & 0x3f) as usize] as char
    } else {
      '='
    });
    out.push(if chunk.len() > 2 {
      TABLE[(triple & 0x3f) as usize] as char
    } else {
      '='
    });
  }
  out
}

fn deploy_worker_json(tenant_id: u64, name: &str, script: &[u8]) -> String {
  let b64 = b64_encode(script);
  format!(
    "{{\"manifest\":{{\"schema_ver\":1,\"tenant_id\":{tenant_id},\"name\":\"{name}\",\"entry\":\"index.js\",\
     \"chunk_li\":[{{\"path\":\"index.js\",\"kind\":\"esm\",\"size\":{},\"crc32\":\"\",\"encoding\":\"identity\"}}],\
     \"bucket_li\":[],\"cron_li\":[],\"compat_date\":\"2026-01-01\",\"etag\":\"\"}},\
     \"chunk_li\":[{{\"path\":\"index.js\",\"data_b64\":\"{b64}\"}}]}}",
    script.len()
  )
}

fn send_smtp_raw(addr: SocketAddr, rcpt: &str, raw_msg: &str) -> Result<String, String> {
  let mut stream = None;
  for _ in 0..80 {
    if let Ok(s) = TcpStream::connect(addr) {
      stream = Some(s);
      break;
    }
    std_sleep(Duration::from_millis(25));
  }
  let s = stream.ok_or_else(|| format!("connect {addr} timed out"))?;
  s.set_read_timeout(Some(Duration::from_secs(15)))
    .map_err(|err| err.to_string())?;
  let mut w = s.try_clone().map_err(|err| err.to_string())?;
  let mut r = BufReader::new(s);
  let read_reply = |reader: &mut BufReader<TcpStream>| -> Result<String, String> {
    let mut line = String::new();
    loop {
      line.clear();
      reader.read_line(&mut line).map_err(|err| err.to_string())?;
      if line.len() < 4 || line.as_bytes()[3] != b'-' {
        return Ok(line);
      }
    }
  };

  let greeting = read_reply(&mut r)?;
  if !greeting.starts_with("220 ") {
    return Err(greeting);
  }
  for cmd in [
    String::from("EHLO gv351.test\r\n"),
    String::from("MAIL FROM:<sender@outside.test>\r\n"),
    format!("RCPT TO:<{rcpt}>\r\n"),
    String::from("DATA\r\n"),
  ] {
    w.write_all(cmd.as_bytes()).map_err(|err| err.to_string())?;
    let resp = read_reply(&mut r)?;
    if !(resp.starts_with("250 ") || resp.starts_with("354 ")) {
      let _ = w.write_all(b"QUIT\r\n");
      return Err(resp);
    }
  }
  w.write_all(raw_msg.as_bytes())
    .map_err(|err| err.to_string())?;
  w.write_all(b"\r\n.\r\n").map_err(|err| err.to_string())?;
  let end_resp = read_reply(&mut r)?;
  let _ = w.write_all(b"QUIT\r\n");
  if end_resp.starts_with("250 ") {
    Ok(end_resp)
  } else {
    Err(end_resp)
  }
}

#[test]
fn gv3_51_concurrent_inbound_worker_does_not_block_fast_peer() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();

    let tenant_plane = TenantPlane::new(kv.clone())?;
    tenant_plane.bootstrap_root(EngineMask::ALL).await?;
    let created = tenant_plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "gv3-51-mail", None)
      .await?;
    let tid = TenantId::new(created.tenant_id).ok_or("invalid tenant id")?;

    let keyring = DkimKeyring::with_key(1, [0x77_u8; 32]);
    let mp = MailPlane::new(kv.clone(), obj.clone())?.with_dkim_keyring(keyring.clone());
    let pool = mp
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await?;
    let (dom, _) = mp
      .create_domain(tid, "example.com", 1, pool.pool_id, 1)
      .await?;
    mp.verify_domain(tid, dom.domain_id, 2).await?;
    let warmup = mp.dkim_begin_rotation(tid, dom.domain_id, 3).await?;
    mp.dkim_promote(tid, dom.domain_id, warmup.slot, 4).await?;

    let deploy = WorkerDeployService::new(kv.clone(), obj.clone());
    for (name, script) in [("slow-worker", SLOW_SCRIPT), ("fast-worker", FAST_SCRIPT)] {
      let body = deploy_worker_json(tid.get(), name, script);
      deploy
        .deploy_json(body.as_bytes(), 10)
        .await
        .map_err(|err| format!("deploy {name} failed: {err}"))?;
    }

    for (prio, local, target) in [(1, "slow", "slow-worker"), (2, "fast", "fast-worker")] {
      mp.create_route_rule(&RouteRuleReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        priority: prio,
        match_kind: ROUTE_EXACT,
        match_pattern: local,
        action: ACTION_WORKER,
        action_target: target,
        stop_on_match: true,
      })
      .await?;
    }

    let addr = free_addr()?;
    let stop = Shutdown::new();
    let cfg = MailServerConfig {
      hostname: String::from("mx.example.com"),
      port_li: vec![addr.port()],
      bucket_resource_id: Some(1),
      ..MailServerConfig::default()
    };
    let handle = spawn_mail_listener_for_role(
      kv,
      obj,
      &stop,
      MailPortOpt {
        mail_cfg: &cfg,
        addr,
        role: ServerRole::Inbound25,
        gate: None,
        dkim_keyring: &keyring,
      },
    )?;

    let slow_raw = String::from(
      "From: <sender@outside.test>\r\nTo: <slow@example.com>\r\nSubject: slow\r\n\r\nhang",
    );
    let fast_raw = String::from(
      "From: <sender@outside.test>\r\nTo: <fast@example.com>\r\nSubject: fast\r\n\r\nquick",
    );

    // Warm up process-wide V8 startup and runtime caches before timing concurrent peers.
    let warmup_raw = fast_raw.clone();
    let warmup_res =
      spawn_blocking(move || send_smtp_raw(addr, "fast@example.com", &warmup_raw)).await?;
    let warmup_err = warmup_res.err().ok_or("warmup fast worker must reject")?;
    assert!(
      warmup_err.starts_with("550 5.7.1 fast denied"),
      "unexpected warmup fast reply: {warmup_err}"
    );

    let slow_started = Instant::now();
    let slow_handle = spawn_blocking(move || send_smtp_raw(addr, "slow@example.com", &slow_raw));
    sleep(Duration::from_millis(100)).await;
    let started = Instant::now();
    let fast_res =
      spawn_blocking(move || send_smtp_raw(addr, "fast@example.com", &fast_raw)).await?;
    let elapsed = started.elapsed();
    let fast_err = fast_res.err().ok_or("fast worker must reject")?;
    assert!(
      fast_err.starts_with("550 5.7.1 fast denied"),
      "unexpected fast reply: {fast_err}"
    );
    assert!(
      !slow_handle.is_finished(),
      "fast peer finished only after slow peer completed (elapsed={elapsed:?})"
    );
    assert!(
      elapsed < Duration::from_millis(120),
      "fast peer took {elapsed:?} while slow peer was blocked"
    );

    let slow_res = slow_handle.await?;
    let slow_elapsed = slow_started.elapsed();
    let slow_err = slow_res.err().ok_or("slow worker must reject")?;
    assert!(
      slow_err.starts_with("550 5.7.1 slow denied"),
      "unexpected slow reply: {slow_err}"
    );
    assert!(
      slow_elapsed >= Duration::from_millis(SLOW_DELAY_MS.saturating_sub(50)),
      "slow peer finished unexpectedly early in {slow_elapsed:?}"
    );
    assert!(
      elapsed.saturating_mul(3) < slow_elapsed,
      "fast peer ({elapsed:?}) did not stay well under slow peer duration ({slow_elapsed:?})"
    );

    stop.trigger();
    handle.await??;
    Ok(())
  }))
}
