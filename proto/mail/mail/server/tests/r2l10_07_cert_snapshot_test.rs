//! Regression checks for `R2L10_07`: pre-loaded `MailCertStore` snapshots, async TLS preload,
//! and atomic rollback of runtime configuration reloads.

mod support;

use core::{
  cell::Cell,
  error::Error as CoreError,
  future::{Future, Ready, poll_fn, ready},
  hint::spin_loop,
  pin::{Pin, pin},
  result::Result as CoreResult,
  task::{Context, Poll, Waker},
};
use std::{
  cell::RefCell,
  env, fs,
  net::SocketAddr,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mail_core::{CreateAccountReq, MailPlane};
use anydb_mail_server::{
  AUTH_FAIL_LIMIT, Error as MailErr, InboundTxReq, MailCertSnapshot, MailCertStore, MailServer,
  MailServerConfig, load_cert_snapshot_async,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_type::TenantId;
use hio_cert_trait::{CertChain, CertLoader, PrivateKey};
use support::TestNoopEmitter;

type TestResult<T = ()> = Result<T, Box<dyn CoreError>>;

const DELAY_YIELDS: u32 = 6;
const OLD_HOST: &str = "old.example";
const OLD_TTL_MS: u64 = 60_000;
const OLD_CACHE_BYTE: usize = 16 * 1024;
const OLD_BUDGET_BYTE: usize = 1024 * 1024;
const OLD_BUCKET: u64 = 7;

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut cx = Context::from_waker(Waker::noop());
  let mut fut = pin!(fut);
  loop {
    match Pin::as_mut(&mut fut).poll(&mut cx) {
      Poll::Ready(val) => return val,
      Poll::Pending => spin_loop(),
    }
  }
}

fn block_on_with_ticks<F: Future>(fut: F) -> (F::Output, u64) {
  let ticks = Rc::new(Cell::new(0_u64));
  let tick_counter = Rc::clone(&ticks);
  let mut fut = pin!(fut);
  let mut ticker = pin!(poll_fn(move |_cx| {
    tick_counter.set(tick_counter.get().saturating_add(1));
    Poll::<()>::Pending
  }));
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    match fut.as_mut().poll(&mut cx) {
      Poll::Ready(out) => return (out, ticks.get()),
      Poll::Pending => {
        let _ = ticker.as_mut().poll(&mut cx);
      }
    }
  }
}

fn temp_pem_pair(tag: &str) -> TestResult<(PathBuf, PathBuf)> {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let base = env::temp_dir().join(format!("anydb-r2l10-07-{tag}-{}-{nonce}", process::id()));
  fs::create_dir_all(&base)?;
  let cert_path = base.join("cert.pem");
  let key_path = base.join("key.pem");
  fs::write(&cert_path, "CERT-PEM-DATA")?;
  fs::write(&key_path, "KEY-PEM-DATA")?;
  Ok((cert_path, key_path))
}

struct PemReaderState {
  cert: String,
  key: String,
  cert_read_cnt: u64,
  key_read_cnt: u64,
}

impl PemReaderState {
  fn new(cert: &str, key: &str) -> Self {
    Self {
      cert: cert.to_owned(),
      key: key.to_owned(),
      cert_read_cnt: 0,
      key_read_cnt: 0,
    }
  }

  fn read_pair(&self) -> (u64, u64) {
    (self.cert_read_cnt, self.key_read_cnt)
  }
}

async fn auth_plane() -> TestResult<MailPlane<MemKvStore, MemObjStore>> {
  let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new())?;
  let tenant_id = TenantId::new(2).ok_or("tenant")?;
  let pool = plane
    .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
    .await?;
  let (domain, _) = plane
    .create_domain(tenant_id, "example.com", 1, pool.pool_id, 1)
    .await?;
  plane.verify_domain(tenant_id, domain.domain_id, 2).await?;
  plane
    .create_account(&CreateAccountReq {
      tenant_id,
      domain_id: domain.domain_id,
      local_part: "alice",
      password: b"pass-v1",
      principal_id: Some(9),
      storage_quota_byte: 1024 * 1024,
      now_ms: 3,
    })
    .await?;
  Ok(plane)
}

fn poison_cfg(cert_path: Option<&str>, key_path: Option<&str>) -> MailServerConfig {
  MailServerConfig {
    hostname: String::from("poison.example"),
    auth_cache_ttl_ms: 123,
    auth_cache_max_byte: 4 * 1024,
    mem_budget_byte: 2 * 1024 * 1024,
    bucket_resource_id: Some(99),
    tls_cert_path: cert_path.map(str::to_owned),
    tls_key_path: key_path.map(str::to_owned),
    ..MailServerConfig::default()
  }
}

fn assert_server_unpolluted(server: &MailServer<MemKvStore, MemObjStore, TestNoopEmitter>) {
  assert_eq!(server.cfg().hostname, OLD_HOST);
  assert_eq!(server.auth_cache_ttl_ms(), OLD_TTL_MS);
  assert_eq!(server.auth_cache_max_byte(), OLD_CACHE_BYTE);
  assert_eq!(server.mem_budget().limit_byte(), OLD_BUDGET_BYTE);
  assert_eq!(server.bucket_resource_id(), Some(OLD_BUCKET));
  assert_eq!(
    server.cert_store().snapshot(),
    Some((String::from("OLD-CERT"), String::from("OLD-KEY")))
  );
  let srs = server.srs_codec().expect("srs codec");
  let forwarded = srs
    .forward("alice@origin.example", "fwd.example", 1_700_000_000)
    .expect("srs forward");
  assert_eq!(
    srs
      .reverse(&forwarded, 1_700_000_000, 21)
      .expect("srs reverse")
      .as_deref(),
    Some("alice@origin.example")
  );
}

#[test]
fn cert_store_preloads_pem_snapshot_before_async_load() -> TestResult {
  let empty = MailCertStore::empty();
  assert!(!empty.has_snapshot());
  assert_eq!(empty.snapshot(), None);
  assert!(block_on(Box::pin(empty.load(Some("mx.example"))))?.is_none());
  assert_eq!(empty.load_cnt(), 0);
  assert!(!MailCertStore::default().has_snapshot());

  let inline = MailCertStore::from_pem("INLINE-CERT", "INLINE-KEY");
  assert!(inline.has_snapshot());
  assert_eq!(
    inline.snapshot(),
    Some((String::from("INLINE-CERT"), String::from("INLINE-KEY")))
  );
  assert!(block_on(Box::pin(inline.load(Some("mx.example"))))?.is_some());
  assert_eq!(inline.load_cnt(), 1);
  assert!(block_on(Box::pin(inline.load(None)))?.is_some());
  assert_eq!(inline.load_cnt(), 2);

  let validated = MailCertStore::try_from_pem("CERT-V1", "KEY-V1")?;
  assert_eq!(
    validated.snapshot(),
    Some((String::from("CERT-V1"), String::from("KEY-V1")))
  );
  assert!(matches!(
    MailCertStore::try_from_pem("  ", "KEY-V1"),
    Err(MailErr::Config(_))
  ));
  assert!(matches!(
    MailCertStore::try_from_pem("CERT-V1", "\t"),
    Err(MailErr::Config(_))
  ));

  let from_snapshot =
    MailCertStore::from_snapshot(Some(MailCertSnapshot::new("SNAP-CERT", "SNAP-KEY")?))?;
  assert_eq!(
    from_snapshot.snapshot(),
    Some((String::from("SNAP-CERT"), String::from("SNAP-KEY")))
  );
  assert!(!MailCertStore::from_snapshot(None)?.has_snapshot());

  assert!(matches!(
    MailCertSnapshot::new("", "KEY"),
    Err(MailErr::Config(_))
  ));
  assert!(matches!(
    MailCertSnapshot::new("CERT", " "),
    Err(MailErr::Config(_))
  ));

  let snapshot = block_on(Box::pin(load_cert_snapshot_async(
    Some(" /virtual/cert.pem "),
    Some("/virtual/key.pem"),
    |path: &str| -> Ready<CoreResult<String, &'static str>> {
      let owned = path.to_owned();
      ready(Ok(format!("PEM:{owned}")))
    },
  )))?
  .ok_or("snapshot expected")?;
  assert_eq!(snapshot.cert_pem, "PEM:/virtual/cert.pem");
  assert_eq!(snapshot.key_pem, "PEM:/virtual/key.pem");
  let store = snapshot.into_store();
  assert_eq!(
    store.snapshot(),
    Some((
      String::from("PEM:/virtual/cert.pem"),
      String::from("PEM:/virtual/key.pem")
    ))
  );

  let read_called = Cell::new(false);
  let none = block_on(Box::pin(load_cert_snapshot_async(
    None,
    None,
    |_path: &str| -> Ready<CoreResult<String, &'static str>> {
      read_called.set(true);
      ready(Ok(String::new()))
    },
  )))?;
  assert!(none.is_none());
  assert!(!read_called.get());

  assert!(matches!(
    block_on(Box::pin(load_cert_snapshot_async(
      Some("/virtual/cert.pem"),
      None,
      |_path: &str| -> Ready<CoreResult<String, &'static str>> { ready(Ok(String::from("PEM"))) },
    ))),
    Err(MailErr::Config(_))
  ));
  assert!(matches!(
    block_on(Box::pin(load_cert_snapshot_async(
      None,
      Some("/virtual/key.pem"),
      |_path: &str| -> Ready<CoreResult<String, &'static str>> { ready(Ok(String::from("PEM"))) },
    ))),
    Err(MailErr::Config(_))
  ));

  let missing_cert = block_on(Box::pin(load_cert_snapshot_async(
    Some("/virtual/cert.pem"),
    Some("/virtual/key.pem"),
    |path: &str| -> Ready<CoreResult<String, &'static str>> {
      let result = if path == "/virtual/cert.pem" {
        Err("read tls certificate")
      } else {
        Ok(String::from("KEY"))
      };
      ready(result)
    },
  )));
  assert!(matches!(missing_cert, Err(MailErr::Config(_))));

  let missing_key = block_on(Box::pin(load_cert_snapshot_async(
    Some("/virtual/cert.pem"),
    Some("/virtual/key.pem"),
    |path: &str| -> Ready<CoreResult<String, &'static str>> {
      let result = if path == "/virtual/cert.pem" {
        Ok(String::from("CERT"))
      } else {
        Err("read tls key")
      };
      ready(result)
    },
  )));
  assert!(matches!(missing_key, Err(MailErr::Config(_))));

  let empty_cert = block_on(Box::pin(load_cert_snapshot_async(
    Some("/virtual/cert.pem"),
    Some("/virtual/key.pem"),
    |_path: &str| -> Ready<CoreResult<String, &'static str>> { ready(Ok(String::from("  "))) },
  )));
  assert!(matches!(empty_cert, Err(MailErr::Config(_))));

  let empty_key = block_on(Box::pin(load_cert_snapshot_async(
    Some("/virtual/cert.pem"),
    Some("/virtual/key.pem"),
    |path: &str| -> Ready<CoreResult<String, &'static str>> {
      let result = if path == "/virtual/cert.pem" {
        Ok(String::from("CERT"))
      } else {
        Ok(String::new())
      };
      ready(result)
    },
  )));
  assert!(matches!(empty_key, Err(MailErr::Config(_))));

  let (cert_path, key_path) = temp_pem_pair("preload")?;
  let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new())?;
  let un_preloaded = MailServerConfig {
    tls_cert_path: Some(cert_path.to_string_lossy().into_owned()),
    tls_key_path: Some(key_path.to_string_lossy().into_owned()),
    ..MailServerConfig::default()
  };
  // Existing PEM files must still fail closed without preloading instead of blocking on disk.
  assert!(matches!(
    MailServer::try_with_parts(plane.clone(), un_preloaded, TestNoopEmitter),
    Err(MailErr::Config(_))
  ));

  let prepared = MailServerConfig {
    tls_cert_snapshot: Some(MailCertSnapshot::new("CERT-SNAP", "KEY-SNAP")?),
    ..MailServerConfig::default()
  };
  let server = MailServer::try_with_parts(plane, prepared, TestNoopEmitter)?;
  assert_eq!(
    server.cert_store().snapshot(),
    Some((String::from("CERT-SNAP"), String::from("KEY-SNAP")))
  );

  let parent = cert_path.parent().map(PathBuf::from);
  let _ = fs::remove_file(&cert_path);
  let _ = fs::remove_file(&key_path);
  if let Some(dir) = parent {
    let _ = fs::remove_dir_all(&dir);
  }
  Ok(())
}

#[test]
fn mail_server_try_with_parts_rejects_zero_srs_and_zero_bucket_without_panicking() -> TestResult {
  let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new())?;
  let bad_srs = MailServerConfig {
    srs_secret: Some([0_u8; 32]),
    ..MailServerConfig::default()
  };
  assert!(matches!(
    MailServer::try_with_parts(plane.clone(), bad_srs, TestNoopEmitter),
    Err(MailErr::Config(_))
  ));

  let bad_bucket = MailServerConfig {
    bucket_resource_id: Some(0),
    ..MailServerConfig::default()
  };
  assert!(matches!(
    MailServer::try_with_parts(plane.clone(), bad_bucket, TestNoopEmitter),
    Err(MailErr::Config(_))
  ));

  let zero_msg = MailServerConfig {
    max_msg_byte: 0,
    ..MailServerConfig::default()
  };
  assert!(matches!(
    MailServer::try_with_parts(plane, zero_msg, TestNoopEmitter),
    Err(MailErr::Config(_))
  ));
  Ok(())
}

#[test]
fn async_tls_preload_yields_to_per_core_timer() -> TestResult {
  let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new())?;
  let cfg = MailServerConfig {
    tls_cert_path: Some(String::from("/virtual/cert.pem")),
    tls_key_path: Some(String::from("/virtual/key.pem")),
    ..MailServerConfig::default()
  };
  let mut delayed_reader = |path: &str| {
    let owned = path.to_owned();
    async move {
      let mut remaining = DELAY_YIELDS;
      poll_fn(|cx| {
        if remaining > 0 {
          remaining = remaining.saturating_sub(1);
          cx.waker().wake_by_ref();
          Poll::Pending
        } else {
          Poll::Ready(Ok::<String, &'static str>(format!("PEM:{owned}")))
        }
      })
      .await
    }
  };
  let (startup_res, startup_ticks) = block_on_with_ticks(MailServer::try_with_parts_async(
    plane,
    cfg,
    TestNoopEmitter,
    &mut delayed_reader,
  ));
  let mut server = startup_res?;
  assert!(
    startup_ticks >= u64::from(DELAY_YIELDS) * 2,
    "timer must keep advancing during async startup"
  );
  assert!(server.cert_store().has_snapshot());

  let reload_cfg = MailServerConfig {
    tls_cert_path: Some(String::from("/virtual/new-cert.pem")),
    tls_key_path: Some(String::from("/virtual/new-key.pem")),
    ..MailServerConfig::default()
  };
  let (reload_res, reload_ticks) =
    block_on_with_ticks(server.reload_config_async(reload_cfg, &mut delayed_reader));
  reload_res?;
  assert!(
    reload_ticks >= u64::from(DELAY_YIELDS) * 2,
    "timer must keep advancing during async reload"
  );
  assert_eq!(
    server.cert_store().snapshot(),
    Some((
      String::from("PEM:/virtual/new-cert.pem"),
      String::from("PEM:/virtual/new-key.pem")
    ))
  );
  Ok(())
}

#[test]
fn cert_snapshot_reads_once_per_startup_reload_and_serves_handshakes() -> TestResult {
  block_on(Box::pin(async {
    let state = Rc::new(RefCell::new(PemReaderState::new("CERT-V1", "KEY-V1")));
    let mut reader = {
      let state = Rc::clone(&state);
      move |path: &str| -> Ready<CoreResult<String, &'static str>> {
        let mut st = state.borrow_mut();
        let result = match path {
          "/virtual/cert.pem" => {
            st.cert_read_cnt += 1;
            Ok(st.cert.clone())
          }
          "/virtual/key.pem" => {
            st.key_read_cnt += 1;
            Ok(st.key.clone())
          }
          _ => Err("unexpected pem path"),
        };
        ready(result)
      }
    };
    let cfg = MailServerConfig {
      tls_cert_path: Some(String::from("/virtual/cert.pem")),
      tls_key_path: Some(String::from("/virtual/key.pem")),
      ..MailServerConfig::default()
    };
    let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new())?;
    let mut server =
      MailServer::try_with_parts_async(plane, cfg, TestNoopEmitter, &mut reader).await?;
    assert_eq!(state.borrow().read_pair(), (1, 1));

    for _ in 0..100 {
      let bundle = server
        .cert_store()
        .load(Some("mx.example"))
        .await?
        .ok_or("certificate bundle expected")?;
      let (chain, key) = match (&bundle.chain, &bundle.key) {
        (CertChain::Pem(chain), PrivateKey::Pem(key)) => (&**chain, &**key),
        _ => return Err("expected pem certificate bundle".into()),
      };
      assert_eq!(chain, "CERT-V1");
      assert_eq!(key, "KEY-V1");
    }
    assert_eq!(server.cert_store().load_cnt(), 100);
    assert_eq!(state.borrow().read_pair(), (1, 1));

    for round in 1_u64..=3 {
      let cert = format!("CERT-V{}", round + 1);
      let key = format!("KEY-V{}", round + 1);
      state.borrow_mut().cert = cert.clone();
      state.borrow_mut().key = key.clone();
      let reload_cfg = MailServerConfig {
        tls_cert_path: Some(String::from("/virtual/cert.pem")),
        tls_key_path: Some(String::from("/virtual/key.pem")),
        ..MailServerConfig::default()
      };
      server.reload_config_async(reload_cfg, &mut reader).await?;
      assert_eq!(state.borrow().read_pair(), (round + 1, round + 1));

      let loaded_reads = state.borrow().read_pair();
      for _ in 0..100 {
        let bundle = server
          .cert_store()
          .load(None)
          .await?
          .ok_or("certificate bundle expected")?;
        let (chain, pem_key) = match (&bundle.chain, &bundle.key) {
          (CertChain::Pem(chain), PrivateKey::Pem(pem_key)) => (&**chain, &**pem_key),
          _ => return Err("expected pem certificate bundle".into()),
        };
        assert_eq!(chain, cert.as_str());
        assert_eq!(pem_key, key.as_str());
      }
      assert_eq!(server.cert_store().load_cnt(), 100);
      assert_eq!(state.borrow().read_pair(), loaded_reads);
      assert_eq!(
        server.cert_store().snapshot(),
        Some((cert.clone(), key.clone()))
      );
    }
    Ok::<(), Box<dyn CoreError>>(())
  }))
}

#[test]
fn reload_failure_rolls_back_all_runtime_state() -> TestResult {
  block_on(Box::pin(async {
    let plane = auth_plane().await?;
    let initial_cfg = MailServerConfig {
      hostname: String::from(OLD_HOST),
      auth_cache_ttl_ms: OLD_TTL_MS,
      auth_cache_max_byte: OLD_CACHE_BYTE,
      mem_budget_byte: OLD_BUDGET_BYTE,
      bucket_resource_id: Some(OLD_BUCKET),
      tls_cert_snapshot: Some(MailCertSnapshot::new("OLD-CERT", "OLD-KEY")?),
      ..MailServerConfig::default()
    };
    let mut server = MailServer::try_with_parts(plane, initial_cfg, TestNoopEmitter)?;

    let principal = server
      .authenticate("mail.example.com", "alice@example.com", b"pass-v1")
      .await?
      .ok_or("principal expected")?;
    assert_eq!(principal.mailbox, "alice@example.com");
    for _ in 0..AUTH_FAIL_LIMIT {
      assert!(
        server
          .authenticate("198.51.100.9", "alice@example.com", b"wrong")
          .await?
          .is_none()
      );
    }
    let kdf_before = server.auth_stats().kdf_cnt;
    let hit_before = server.auth_stats().cache_hit_cnt;

    let payload = b"From: <sender@example.com>\r\n\r\nbody";
    let mut tx = server.begin_inbound_tx(InboundTxReq {
      peer: SocketAddr::from(([127, 0, 0, 1], 2525)),
      helo: "mx.example.com",
      sender: "sender@example.com",
      rcpt_li: Vec::new(),
      tls_used: false,
    });
    server.append_chunk(&mut tx, payload)?;
    let held = server.mem_budget().reserve(64)?;
    let used_before = server.mem_budget().used_byte();
    assert_eq!(used_before, payload.len() + 64);
    assert_eq!(tx.total_len(), payload.len());

    let half_cfg = poison_cfg(Some("/virtual/cert.pem"), None);
    let half_res = server
      .reload_config_async(
        half_cfg,
        |_path: &str| -> Ready<CoreResult<String, &'static str>> {
          ready(Ok(String::from("UNREAD")))
        },
      )
      .await;
    assert!(matches!(half_res, Err(MailErr::Config(_))));
    assert_eq!(tx.total_len(), payload.len());
    assert_eq!(server.mem_budget().used_byte(), used_before);
    assert_server_unpolluted(&server);

    let tls_cfg = poison_cfg(Some("/virtual/cert.pem"), Some("/virtual/key.pem"));
    let failing_res = server
      .reload_config_async(
        tls_cfg.clone(),
        |path: &str| -> Ready<CoreResult<String, &'static str>> {
          let result = if path == "/virtual/cert.pem" {
            Err("read tls certificate")
          } else {
            Ok(String::from("KEY"))
          };
          ready(result)
        },
      )
      .await;
    assert!(matches!(failing_res, Err(MailErr::Config(_))));
    assert_eq!(tx.total_len(), payload.len());
    assert_eq!(server.mem_budget().used_byte(), used_before);
    assert_server_unpolluted(&server);

    let empty_res = server
      .reload_config_async(
        tls_cfg.clone(),
        |path: &str| -> Ready<CoreResult<String, &'static str>> {
          let result = if path == "/virtual/cert.pem" {
            Ok(String::from("  "))
          } else {
            Ok(String::from("KEY"))
          };
          ready(result)
        },
      )
      .await;
    assert!(matches!(empty_res, Err(MailErr::Config(_))));
    assert_eq!(tx.total_len(), payload.len());
    assert_eq!(server.mem_budget().used_byte(), used_before);
    assert_server_unpolluted(&server);

    let key_fail_res = server
      .reload_config_async(
        tls_cfg.clone(),
        |path: &str| -> Ready<CoreResult<String, &'static str>> {
          let result = if path == "/virtual/cert.pem" {
            Ok(String::from("CERT"))
          } else {
            Err("read tls key")
          };
          ready(result)
        },
      )
      .await;
    assert!(matches!(key_fail_res, Err(MailErr::Config(_))));
    assert_eq!(tx.total_len(), payload.len());
    assert_eq!(server.mem_budget().used_byte(), used_before);
    assert_server_unpolluted(&server);

    let empty_key_res = server
      .reload_config_async(
        tls_cfg.clone(),
        |path: &str| -> Ready<CoreResult<String, &'static str>> {
          let result = if path == "/virtual/cert.pem" {
            Ok(String::from("CERT"))
          } else {
            Ok(String::from(" \t "))
          };
          ready(result)
        },
      )
      .await;
    assert!(matches!(empty_key_res, Err(MailErr::Config(_))));
    assert_eq!(tx.total_len(), payload.len());
    assert_eq!(server.mem_budget().used_byte(), used_before);
    assert_server_unpolluted(&server);

    let unloaded_res = server.reload_config(tls_cfg);
    assert!(matches!(unloaded_res, Err(MailErr::Config(_))));
    assert_eq!(tx.total_len(), payload.len());
    assert_eq!(server.mem_budget().used_byte(), used_before);
    assert_server_unpolluted(&server);

    let mut srs_cfg = poison_cfg(Some("/virtual/cert.pem"), Some("/virtual/key.pem"));
    srs_cfg.srs_secret = Some([0_u8; 32]);
    let srs_res = server
      .reload_config_async(
        srs_cfg,
        |path: &str| -> Ready<CoreResult<String, &'static str>> {
          let result = if path == "/virtual/cert.pem" {
            Ok(String::from("NEW-CERT-PEM"))
          } else {
            Ok(String::from("NEW-KEY-PEM"))
          };
          ready(result)
        },
      )
      .await;
    assert!(matches!(srs_res, Err(MailErr::Config(_))));
    assert_eq!(tx.total_len(), payload.len());
    assert_eq!(server.mem_budget().used_byte(), used_before);
    assert_server_unpolluted(&server);

    let pending_reads = Rc::new(Cell::new(0_u32));
    let pending_once = Rc::new(Cell::new(true));
    let mut pending_reader = {
      let pending_reads = Rc::clone(&pending_reads);
      let pending_once = Rc::clone(&pending_once);
      move |path: &str| {
        let owned = path.to_owned();
        let pending_reads = Rc::clone(&pending_reads);
        let pending_once = Rc::clone(&pending_once);
        async move {
          pending_reads.set(pending_reads.get().saturating_add(1));
          poll_fn(move |cx| {
            if pending_once.get() {
              pending_once.set(false);
              cx.waker().wake_by_ref();
              Poll::Pending
            } else {
              Poll::Ready(Ok::<String, &'static str>(format!("LATE:{owned}")))
            }
          })
          .await
        }
      }
    };
    let pending_cfg = poison_cfg(Some("/virtual/cert.pem"), Some("/virtual/key.pem"));
    let mut cx = Context::from_waker(Waker::noop());
    let mut pending_fut = Box::pin(server.reload_config_async(pending_cfg, &mut pending_reader));
    assert!(matches!(pending_fut.as_mut().poll(&mut cx), Poll::Pending));
    assert_eq!(pending_reads.get(), 1);
    // Dropping the half-prepared reload must release every borrowed slot untouched.
    drop(pending_fut);
    assert_eq!(pending_reads.get(), 1);
    assert_server_unpolluted(&server);
    assert_eq!(tx.total_len(), payload.len());
    assert_eq!(server.mem_budget().used_byte(), used_before);
    assert_eq!(server.auth_stats().kdf_cnt, kdf_before);
    assert_eq!(server.auth_stats().cache_hit_cnt, hit_before);
    let served = server
      .cert_store()
      .load(None)
      .await?
      .ok_or("cached certificate bundle expected")?;
    let (served_chain, served_key) = match (&served.chain, &served.key) {
      (CertChain::Pem(chain), PrivateKey::Pem(key)) => (&**chain, &**key),
      _ => return Err("expected pem certificate bundle".into()),
    };
    assert_eq!(served_chain, "OLD-CERT");
    assert_eq!(served_key, "OLD-KEY");
    assert_eq!(pending_reads.get(), 1);
    assert_eq!(tx.total_len(), payload.len());
    assert_eq!(server.mem_budget().used_byte(), used_before);

    let cached = server
      .authenticate("mail.example.com", "alice@example.com", b"pass-v1")
      .await?
      .ok_or("cached principal expected")?;
    assert_eq!(cached.mailbox, "alice@example.com");
    assert_eq!(server.auth_stats().cache_hit_cnt, hit_before + 1);
    assert_eq!(server.auth_stats().kdf_cnt, kdf_before);
    assert!(
      server
        .authenticate("198.51.100.9", "alice@example.com", b"pass-v1")
        .await?
        .is_none()
    );
    assert_eq!(server.auth_stats().kdf_cnt, kdf_before);

    server.append_chunk(&mut tx, b"!")?;
    assert_eq!(tx.total_len(), payload.len() + 1);
    assert_eq!(server.mem_budget().used_byte(), used_before + 1);
    drop(tx);
    drop(held);
    assert_eq!(server.mem_budget().used_byte(), 0);
    Ok(())
  }))
}
