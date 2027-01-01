//! EM1_05 host production wiring integration tests: `MailServer::with_worker_handler`
//! via `spawn_mail_listener_for_role`, synchronous SMTP `DATA` `Reject (550 5.7.1)`,
//! `Forward` with multi-chunk `message.raw` streaming, timeout `451` fallback, and
//! bounded `TransientEmailRawStore` lease lifecycle.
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
};

use anydb_mail_core::{ACTION_WORKER, DkimKeyring, MailPlane, ROUTE_EXACT, RouteRuleReq};
use anydb_mail_server::MailServerConfig;
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_spi_obj::{ListPageReq, ObjStore};
use anydb_spi_type::{EngineMask, TenantId};
use anydb_spi_worker::{EmailBlobRef, WorkerErr};
use anydb_srv::{
  service::{MailPortOpt, spawn_mail_listener_for_role},
  worker_deploy::WorkerDeployService,
  worker_host::TransientEmailRawStore,
};
use anydb_tenant::TenantPlane;
use hio::{Runtime, spawn_blocking};
use hio_smtp::ServerRole;

type TestResult<T = ()> = Result<T, Box<dyn CoreError>>;

const REJECT_SCRIPT: &[u8] = br#"export default {
  async email(message, env, ctx) {
    message.setReject('spam denied by workerd');
  },
};
"#;

const FORWARD_RAW_SCRIPT: &[u8] = br#"export default {
  async email(message, env, ctx) {
    const reader = message.raw.getReader();
    let total = 0;
    let chunkCnt = 0;
    let maxChunk = 0;
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      total += value.length;
      chunkCnt += 1;
      if (value.length > maxChunk) maxChunk = value.length;
    }
    await message.forward('verified@remote.example', {
      'x-raw-total': String(total),
      'x-raw-chunks': String(chunkCnt),
      'x-raw-max-chunk': String(maxChunk),
    });
  },
};
"#;

const SLOW_SCRIPT: &[u8] = br#"export default {
  async email(message, env, ctx) {
    await new Promise((resolve) => setTimeout(resolve, 6500));
    message.setReject('too late');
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
    String::from("EHLO em105.test\r\n"),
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

fn extract_header_value<'a>(raw: &'a str, name: &str) -> Option<&'a str> {
  for line in raw.split("\r\n") {
    if line.is_empty() {
      break;
    }
    if let Some((k, v)) = line.split_once(':')
      && k.trim().eq_ignore_ascii_case(name)
    {
      return Some(v.trim());
    }
  }
  None
}

#[test]
fn em1_05_mail_bridge_worker_reject_550_forward_raw_chunked_and_timeout_451() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();

    let tenant_plane = TenantPlane::new(kv.clone())?;
    tenant_plane.bootstrap_root(EngineMask::ALL).await?;
    let created = tenant_plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "em1-05-mail", None)
      .await?;
    let tid = TenantId::new(created.tenant_id).ok_or("invalid tenant id")?;

    let keyring = DkimKeyring::with_key(1, [0x66_u8; 32]);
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
    mp.allow_forward_dest(tid, "verified@remote.example", false, 5)
      .await?;

    let deploy = WorkerDeployService::new(kv.clone(), obj.clone());
    for (name, script) in [
      ("reject-worker", REJECT_SCRIPT),
      ("forward-worker", FORWARD_RAW_SCRIPT),
      ("slow-worker", SLOW_SCRIPT),
    ] {
      let body = deploy_worker_json(tid.get(), name, script);
      deploy
        .deploy_json(body.as_bytes(), 10)
        .await
        .map_err(|err| format!("deploy {name} failed: {err}"))?;
    }

    for (prio, local, target) in [
      (1, "reject", "reject-worker"),
      (2, "fwd", "forward-worker"),
      (3, "slow", "slow-worker"),
    ] {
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
      obj.clone(),
      &stop,
      MailPortOpt {
        mail_cfg: &cfg,
        addr,
        role: ServerRole::Inbound25,
        gate: None,
        dkim_keyring: &keyring,
      },
    )?;

    let mail_prefix = format!("mail/{}/", tid.get());

    // 1. Synchronous worker Reject returns SMTP 550 5.7.1 with zero mail object writes.
    let reject_raw = String::from(
      "From: <sender@outside.test>\r\nTo: <reject@example.com>\r\nSubject: bad\r\n\r\nspam body",
    );
    let reject_err = spawn_blocking(move || send_smtp_raw(addr, "reject@example.com", &reject_raw))
      .await?
      .expect_err("reject worker must return SMTP 550");
    assert!(
      reject_err.starts_with("550 5.7.1 spam denied by workerd"),
      "unexpected reject reply: {reject_err}"
    );
    let after_reject = obj.list_page(&ListPageReq::prefix(&mail_prefix, 100)).await?;
    assert!(
      after_reject.item_li.is_empty(),
      "reject must not write mail objects"
    );

    // 2. Synchronous worker Forward streams unpersisted >200 KiB raw payload across multiple chunks.
    let mut fwd_msg = String::from(
      "From: <sender@outside.test>\r\nTo: <fwd@example.com>\r\nSubject: big-raw\r\nMessage-ID: <em105-fwd@outside.test>\r\n\r\n",
    );
    let line = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcd\r\n";
    for _ in 0..3200 {
      fwd_msg.push_str(line);
    }
    let min_raw_len = fwd_msg.len();
    assert!(min_raw_len > 200 * 1024);

    let fwd_reply = spawn_blocking(move || send_smtp_raw(addr, "fwd@example.com", &fwd_msg))
      .await?
      .map_err(|err| format!("forward delivery failed: {err}"))?;
    assert!(
      fwd_reply.starts_with("250 "),
      "unexpected fwd reply: {fwd_reply}"
    );

    let after_fwd = obj.list_page(&ListPageReq::prefix(&mail_prefix, 100)).await?;
    assert_eq!(
      after_fwd.item_li.len(),
      1,
      "forward must stage one outbox object"
    );
    let stored = obj.get(&after_fwd.item_li[0].key).await?;
    let stored_text = String::from_utf8_lossy(&stored.data);
    let raw_total: usize = extract_header_value(&stored_text, "X-Raw-Total")
      .ok_or("missing X-Raw-Total header")?
      .parse()?;
    let raw_chunks: usize = extract_header_value(&stored_text, "X-Raw-Chunks")
      .ok_or("missing X-Raw-Chunks header")?
      .parse()?;
    let raw_max_chunk: usize = extract_header_value(&stored_text, "X-Raw-Max-Chunk")
      .ok_or("missing X-Raw-Max-Chunk header")?
      .parse()?;
    assert!(
      raw_total >= min_raw_len,
      "worker read {raw_total} bytes, expected >= {min_raw_len}"
    );
    assert!(
      raw_chunks >= 4,
      "expected >= 4 raw chunks, got {raw_chunks}"
    );
    assert!(
      raw_max_chunk > 0 && raw_max_chunk <= 65_536,
      "expected bounded chunk <= 65536, got {raw_max_chunk}"
    );

    // 3. Synchronous worker timeout falls back to SMTP 451 with zero extra mail objects.
    let slow_raw = String::from(
      "From: <sender@outside.test>\r\nTo: <slow@example.com>\r\nSubject: slow\r\n\r\nhang",
    );
    let slow_err = spawn_blocking(move || send_smtp_raw(addr, "slow@example.com", &slow_raw))
      .await?
      .expect_err("slow worker must time out with 451");
    assert!(
      slow_err.starts_with("451 "),
      "unexpected timeout reply: {slow_err}"
    );
    let after_slow = obj.list_page(&ListPageReq::prefix(&mail_prefix, 100)).await?;
    assert_eq!(
      after_slow.item_li.len(),
      1,
      "timeout must not write any new mail objects"
    );

    stop.trigger();
    handle.await??;
    Ok(())
  }))
}

#[test]
fn em1_05_transient_email_raw_store_chunking_isolation_and_drop() {
  let store = TransientEmailRawStore::default();
  let t1 = TenantId::new(11).expect("t1");
  let t2 = TenantId::new(12).expect("t2");
  let payload: Vec<u8> = (0..150_000_usize).map(|i| (i % 251) as u8).collect();

  let (key, guard) = store
    .register(t1, &payload)
    .expect("register transient stream");
  assert!(TransientEmailRawStore::is_transient_key(&key));

  let blob = EmailBlobRef {
    tenant_id: t1,
    account_id: 0,
    message_id: 0,
    object_key: key.clone(),
    len: payload.len() as u64,
  };
  let c1 = store.read_chunk(&blob, 0, 65_536).expect("read chunk 1");
  let c2 = store
    .read_chunk(&blob, 65_536, 65_536)
    .expect("read chunk 2");
  let c3 = store
    .read_chunk(&blob, 131_072, payload.len() - 131_072)
    .expect("read chunk 3");
  let mut rebuilt = Vec::with_capacity(payload.len());
  rebuilt.extend_from_slice(&c1);
  rebuilt.extend_from_slice(&c2);
  rebuilt.extend_from_slice(&c3);
  assert_eq!(rebuilt, payload);

  // Oversized chunk above 4 MiB fails closed with BodyTooLarge.
  let too_big = store
    .read_chunk(&blob, 0, 4 * 1024 * 1024 + 1)
    .expect_err("oversized read must fail");
  assert!(matches!(too_big, WorkerErr::BodyTooLarge { .. }));

  // Cross-tenant read fails closed with EmailDenied.
  let wrong_tenant_blob = EmailBlobRef {
    tenant_id: t2,
    ..blob.clone()
  };
  assert!(matches!(
    store.read_chunk(&wrong_tenant_blob, 0, 16),
    Err(WorkerErr::EmailDenied(_))
  ));

  // Dropping lease immediately invalidates transient stream without falling back to ObjStore.
  drop(guard);
  assert!(matches!(
    store.read_chunk(&blob, 0, 16),
    Err(WorkerErr::EmailDenied(_))
  ));
}
