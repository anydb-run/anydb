use core::future::Future;
use std::{
  cell::Cell,
  error::Error,
  net::SocketAddr,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::TimeoutBudget;
use anydb_mock_kv::MemKvStore;
use anydb_spi_tenant::{ApiTokenIssueReq, CapMask, TenantPlaneSpi, VALKEY_ALL, ValkeyOp};
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, TenantId};
use anydb_tenant::TenantPlane;
use anydb_usage::{KvUsageStore, UsageTarget, all_colocated_range, decode_usage_delta_row};
use anydb_valkey_engine::{
  METERING_ENABLED,
  wire::{Acceptor, Listeners, ServeCfg, serve_listeners},
};
use hio::{
  Either, IoResult, Runtime,
  buf::{AsyncReadRent, AsyncWriteRent, BufResult, IoBuf, IoBufMut, WriteRentExt},
  select,
  tcp::{TcpStream, connect, listen},
  time::sleep,
};
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;

struct Fixture {
  store: MemKvStore,
  plane: Rc<TenantPlane<MemKvStore>>,
  resource: u64,
  token: String,
}

async fn fixture(require_tls: bool) -> Result<Fixture, Box<dyn Error>> {
  let store = MemKvStore::new();
  let plane = Rc::new(TenantPlane::new(store.clone())?);
  plane.bootstrap_root(EngineMask::ALL).await?;
  let tenant = TenantId::ROOT;
  let admin = PrincipalId::new(1).ok_or("root")?;
  let id = plane
    .valkey_control(tenant, admin, ValkeyOp::Enable)
    .await?;
  plane
    .valkey_control(
      tenant,
      admin,
      ValkeyOp::AclSet {
        principal: admin,
        db: 0,
        prefix: b"p:".to_vec(),
        mask: VALKEY_ALL,
      },
    )
    .await?;
  if require_tls {
    plane
      .mutate_tenant(tenant, tenant, |meta| meta.require_tls = true)
      .await?;
  }
  let issued = plane
    .issue_api_token(ApiTokenIssueReq {
      tenant_id: tenant,
      caller_principal_id: admin,
      principal_id: None,
      caller_scope: None,
      caller_engine_mask: None,
      caller_resource_id: None,
      label: "example",
      engine_mask: EngineMask::one(EngineId::VALKEY).ok_or("mask")?,
      cap_mask: CapMask::from_raw(VALKEY_ALL),
      resource_id: Some(id),
      expires_ms: None,
    })
    .await?;
  Ok(Fixture {
    store,
    plane,
    resource: id.get(),
    token: issued.token,
  })
}

/// Test transport that records the certificate generation negotiated during its handshake.
struct TestTlsStream(TcpStream);

impl AsyncReadRent for TestTlsStream {
  async fn read<B: IoBufMut>(&mut self, buf: B) -> BufResult<usize, B> {
    self.0.read(buf).await
  }
}

impl AsyncWriteRent for TestTlsStream {
  async fn write<B: IoBuf>(&mut self, buf: B) -> BufResult<usize, B> {
    self.0.write(buf).await
  }

  async fn flush(&mut self) -> IoResult<()> {
    self.0.flush().await
  }

  async fn shutdown(&mut self) -> IoResult<()> {
    <_ as AsyncWriteRent>::shutdown(&mut self.0).await
  }
}

#[derive(Clone)]
struct TestTls {
  cert: Rc<Cell<u8>>,
  fail: Rc<Cell<bool>>,
  stall: Rc<Cell<bool>>,
  stalled: Rc<Cell<bool>>,
}

impl TestTls {
  fn new(cert: u8) -> Self {
    Self {
      cert: Rc::new(Cell::new(cert)),
      fail: Rc::new(Cell::new(false)),
      stall: Rc::new(Cell::new(false)),
      stalled: Rc::new(Cell::new(false)),
    }
  }
}

impl Acceptor<TestTlsStream> for TestTls {
  fn accept(
    &self,
    mut stream: TcpStream,
    tls: bool,
  ) -> impl Future<Output = Result<TestTlsStream, String>> {
    let cert = self.cert.get();
    let fail = self.fail.get();
    let stall = self.stall.get();
    let stalled = Rc::clone(&self.stalled);
    async move {
      if !tls {
        return Ok(TestTlsStream(stream));
      }
      if stall {
        stalled.set(true);
        sleep(Duration::from_secs(30)).await;
      }
      if fail {
        return Err(String::from("simulated handshake failure"));
      }
      stream
        .write_all(vec![cert])
        .await
        .0
        .map_err(|err| err.to_string())?;
      let (read, buf) = stream.read(vec![0; 1]).await;
      let read = read.map_err(|err| err.to_string())?;
      if read != 1 || buf[0] != cert {
        return Err(String::from("simulated handshake rejected"));
      }
      Ok(TestTlsStream(stream))
    }
  }
}

async fn exchange(
  addr: SocketAddr,
  request: &str,
  cert: Option<u8>,
  until: &[u8],
) -> Result<String, Box<dyn Error>> {
  let mut stream = connect(addr).await?;
  if let Some(expected) = cert {
    let (read, buf) = stream.read(vec![0; 1]).await;
    if read? != 1 {
      return Err("missing TLS handshake byte".into());
    }
    if buf[0] != expected {
      return Err(format!("certificate generation {} != {expected}", buf[0]).into());
    }
    stream.write_all(vec![buf[0]]).await.0?;
  }
  stream.write_all(request.as_bytes().to_vec()).await.0?;
  let mut replies = Vec::new();
  while !replies.windows(until.len()).any(|window| window == until) {
    let (read, raw) = stream.read(vec![0; 4096]).await;
    let read = read?;
    if read == 0 {
      break;
    }
    replies.extend_from_slice(&raw[..read]);
  }
  Ok(String::from_utf8(replies)?)
}

async fn assert_rejected(stream: &mut TcpStream) -> TestResult {
  match select(stream.read(vec![0; 1]), sleep(Duration::from_millis(500))).await {
    Either::Left((Ok(0), _)) | Either::Left((Err(_), _)) => Ok(()),
    Either::Left((Ok(n), _)) => Err(format!("over-limit connection received {n} bytes").into()),
    Either::Right(()) => Err("over-limit connection was not rejected".into()),
  }
}

async fn usage_totals(store: &MemKvStore) -> Result<(u64, u64), Box<dyn Error>> {
  let usage = KvUsageStore::new(store.clone()).with_engine(EngineId::VALKEY, store.clone());
  let abort = AbortSource::new();
  let mut total = (0_u64, 0_u64);
  usage
    .scan_stream(
      UsageTarget::Engine(EngineId::VALKEY),
      &all_colocated_range(),
      TimeoutBudget::empty(),
      &abort.token(),
      |row| {
        if let Ok(decoded) = decode_usage_delta_row(row.key.as_slice(), row.value.as_slice()) {
          total.0 = total.0.saturating_add(decoded.in_byte);
          total.1 = total.1.saturating_add(decoded.out_byte);
        }
        Ok(())
      },
    )
    .await?;
  Ok(total)
}

async fn run_frames(use_tls: bool) -> Result<(String, (u64, u64)), Box<dyn Error>> {
  let fixture = fixture(false).await?;
  let plain = listen("127.0.0.1:0")?;
  let tls = if use_tls {
    Some(listen("127.0.0.1:0")?)
  } else {
    None
  };
  let addr = match &tls {
    Some(listener) => listener.local_addr()?,
    None => plain.local_addr()?,
  };
  let stop = AbortSource::new();
  let server = serve_listeners::<_, _, _, TestTlsStream>(
    Listeners::new(plain, tls, false, TestTls::new(7)),
    Rc::clone(&fixture.plane),
    fixture.store.clone(),
    fixture.store.clone(),
    ServeCfg::new(1, 10),
    stop.token(),
  );
  let request = format!(
    "AUTH {} {}\r\nSET p:x 41\r\nGET p:x\r\n",
    fixture.resource, fixture.token
  );
  let client = async move {
    let reply = exchange(addr, &request, use_tls.then_some(7), b"$2\r\n41\r\n").await?;
    stop.abort();
    Ok::<_, Box<dyn Error>>(reply)
  };
  let both = async {
    let (server, client) = hio::join(server, client).await;
    let reply = client?;
    server?;
    Ok::<_, Box<dyn Error>>(reply)
  };
  let reply = both.await?;
  let totals = usage_totals(&fixture.store).await?;
  Ok((reply, totals))
}

async fn bounded(future: impl Future<Output = TestResult>) -> TestResult {
  match select(future, sleep(Duration::from_secs(5))).await {
    Either::Left(result) => result,
    Either::Right(()) => Err("listener test timed out".into()),
  }
}

#[test]
fn authenticated_pipeline_and_failed_reauthentication() -> TestResult {
  Runtime::new()?.block_on(bounded(async {
    let fixture = fixture(false).await?;
    let abort = AbortSource::new();
    let listener = listen("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let server = serve_listeners::<_, _, _, TestTlsStream>(
      Listeners::new(listener, None, false, TestTls::new(1)),
      Rc::clone(&fixture.plane),
      fixture.store.clone(),
      fixture.store.clone(),
      ServeCfg::new(1, 1000),
      abort.token(),
    );
    let client = async {
      let req = format!(
        concat!(
          "AUTH {} {}\r\nSET p:x 41\r\n",
          "EVAL \"return redis.call('INCR', KEYS[1])\" 1 p:x\r\n",
          "GET p:x\r\nAUTH invalid invalid\r\nGET p:x\r\n"
        ),
        fixture.resource, fixture.token
      );
      let text = exchange(addr, &req, None, b"-NOAUTH").await?;
      assert!(
        text.starts_with("+OK\r\n+OK\r\n:42\r\n$2\r\n42\r\n-WRONGPASS"),
        "{text}"
      );
      assert!(text.contains("-NOAUTH"));
      abort.abort();
      TestResult::Ok(())
    };
    let test = async {
      let (server, client) = hio::join(server, client).await;
      client?;
      server?;
      TestResult::Ok(())
    };
    test.await
  }))
}

#[test]
fn tls_required_rejects_plaintext_and_admits_tls() -> TestResult {
  Runtime::new()?.block_on(bounded(async {
    let fixture = fixture(false).await?;
    let plain = listen("127.0.0.1:0")?;
    let tls = listen("127.0.0.1:0")?;
    let plain_addr = plain.local_addr()?;
    let tls_addr = tls.local_addr()?;
    let stop = AbortSource::new();
    let server = serve_listeners::<_, _, _, TestTlsStream>(
      Listeners::new(plain, Some(tls), true, TestTls::new(3)),
      Rc::clone(&fixture.plane),
      fixture.store.clone(),
      fixture.store.clone(),
      ServeCfg::new(1, 1000),
      stop.token(),
    );
    let request = format!(
      "AUTH {} {}\r\nSET p:x 41\r\nGET p:x\r\n",
      fixture.resource, fixture.token
    );
    let client = async {
      let plain_reply = exchange(plain_addr, &request, None, b"-NOAUTH").await?;
      assert!(!plain_reply.contains("+OK"), "{plain_reply}");
      assert!(!plain_reply.contains(&fixture.token), "{plain_reply}");
      let tls_reply = exchange(tls_addr, &request, Some(3), b"$2\r\n41\r\n").await?;
      assert_eq!(tls_reply, "+OK\r\n+OK\r\n$2\r\n41\r\n");
      stop.abort();
      TestResult::Ok(())
    };
    let test = async {
      let (server, client) = hio::join(server, client).await;
      client?;
      server?;
      TestResult::Ok(())
    };
    test.await
  }))
}

#[test]
fn tenant_tls_gate_rejects_plaintext_and_admits_tls() -> TestResult {
  Runtime::new()?.block_on(bounded(async {
    let fixture = fixture(true).await?;
    let plain = listen("127.0.0.1:0")?;
    let tls = listen("127.0.0.1:0")?;
    let plain_addr = plain.local_addr()?;
    let tls_addr = tls.local_addr()?;
    let stop = AbortSource::new();
    let server = serve_listeners::<_, _, _, TestTlsStream>(
      Listeners::new(plain, Some(tls), false, TestTls::new(4)),
      Rc::clone(&fixture.plane),
      fixture.store.clone(),
      fixture.store.clone(),
      ServeCfg::new(1, 1000),
      stop.token(),
    );
    let request = format!(
      "AUTH {} {}\r\nSET p:x 41\r\nGET p:x\r\n",
      fixture.resource, fixture.token
    );
    let client = async {
      let plain_reply = exchange(plain_addr, &request, None, b"WRONGPASS").await?;
      assert!(!plain_reply.contains("+OK"), "{plain_reply}");
      let tls_reply = exchange(tls_addr, &request, Some(4), b"$2\r\n41\r\n").await?;
      assert_eq!(tls_reply, "+OK\r\n+OK\r\n$2\r\n41\r\n");
      stop.abort();
      TestResult::Ok(())
    };
    let test = async {
      let (server, client) = hio::join(server, client).await;
      client?;
      server?;
      TestResult::Ok(())
    };
    test.await
  }))
}

#[test]
fn tls_handshake_failure_and_certificate_update() -> TestResult {
  Runtime::new()?.block_on(bounded(async {
    let fixture = fixture(false).await?;
    let plain = listen("127.0.0.1:0")?;
    let tls = listen("127.0.0.1:0")?;
    let tls_addr = tls.local_addr()?;
    let stop = AbortSource::new();
    let accept = TestTls::new(1);
    accept.fail.set(true);
    let server = serve_listeners::<_, _, _, TestTlsStream>(
      Listeners::new(plain, Some(tls), false, accept.clone()),
      Rc::clone(&fixture.plane),
      fixture.store.clone(),
      fixture.store.clone(),
      ServeCfg::new(1, 1000),
      stop.token(),
    );
    let request = format!("AUTH {} {}\r\nGET p:x\r\n", fixture.resource, fixture.token);
    let client = async {
      let mut failed = connect(tls_addr).await?;
      let (read, _) = failed.read(vec![0; 1]).await;
      assert!(matches!(read, Ok(0) | Err(_)));
      accept.fail.set(false);
      let first = exchange(tls_addr, &request, Some(1), b"$-1\r\n").await?;
      assert_eq!(first, "+OK\r\n$-1\r\n");
      accept.cert.set(2);
      let missing = exchange(tls_addr, &request, Some(1), b"$-1\r\n").await;
      assert!(missing.is_err());
      let second = exchange(tls_addr, &request, Some(2), b"$-1\r\n").await?;
      assert_eq!(second, "+OK\r\n$-1\r\n");
      stop.abort();
      TestResult::Ok(())
    };
    let test = async {
      let (server, client) = hio::join(server, client).await;
      client?;
      server?;
      TestResult::Ok(())
    };
    test.await
  }))
}

#[test]
fn plain_and_tls_meter_protocol_frames_identically() -> TestResult {
  Runtime::new()?.block_on(bounded(async {
    let (plain_reply, plain_usage) = run_frames(false).await?;
    let (tls_reply, tls_usage) = run_frames(true).await?;
    assert_eq!(plain_reply, "+OK\r\n+OK\r\n$2\r\n41\r\n");
    assert_eq!(plain_reply, tls_reply);
    if METERING_ENABLED {
      assert!(plain_usage.0 > 0 && plain_usage.1 > 0);
    } else {
      assert_eq!(plain_usage, (0, 0));
    }
    assert_eq!(plain_usage, tls_usage);
    TestResult::Ok(())
  }))
}

#[test]
fn failed_authentication_never_echoes_credentials() -> TestResult {
  Runtime::new()?.block_on(bounded(async {
    let fixture = fixture(false).await?;
    let listener = listen("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let stop = AbortSource::new();
    let server = serve_listeners::<_, _, _, TestTlsStream>(
      Listeners::new(listener, None, false, TestTls::new(1)),
      Rc::clone(&fixture.plane),
      fixture.store.clone(),
      fixture.store.clone(),
      ServeCfg::new(1, 1000),
      stop.token(),
    );
    let secret = String::from("do-not-log-this-secret");
    let request = format!(
      "AUTH {} {}\r\nAUTH {} {}\r\nGET p:x\r\n",
      fixture.resource, secret, fixture.resource, fixture.token
    );
    let client = async {
      // The wire layer emits no logs; neither failed nor successful credentials may leak.
      let reply = exchange(addr, &request, None, b"$-1\r\n").await?;
      assert!(reply.starts_with("-WRONGPASS"), "{reply}");
      assert!(reply.contains("+OK"), "{reply}");
      assert!(!reply.contains(&secret), "{reply}");
      assert!(!reply.contains(&fixture.token), "{reply}");
      stop.abort();
      TestResult::Ok(())
    };
    let test = async {
      let (server, client) = hio::join(server, client).await;
      client?;
      server?;
      TestResult::Ok(())
    };
    test.await
  }))
}

#[test]
fn shutdown_interrupts_pending_tls_handshake() -> TestResult {
  Runtime::new()?.block_on(bounded(async {
    let fixture = fixture(false).await?;
    let plain = listen("127.0.0.1:0")?;
    let tls = listen("127.0.0.1:0")?;
    let tls_addr = tls.local_addr()?;
    let stop = AbortSource::new();
    let accept = TestTls::new(5);
    accept.stall.set(true);
    let stalled = Rc::clone(&accept.stalled);
    let server = serve_listeners(
      Listeners::new(plain, Some(tls), false, accept),
      Rc::clone(&fixture.plane),
      fixture.store.clone(),
      fixture.store.clone(),
      ServeCfg::new(1, 1000),
      stop.token(),
    );
    let client = async {
      let _stream = connect(tls_addr).await?;
      // Wait until the acceptor has actually parked inside the stalled handshake.
      while !stalled.get() {
        sleep(Duration::from_millis(1)).await;
      }
      stop.abort();
      TestResult::Ok(())
    };
    let test = async {
      let (server, client) = hio::join(server, client).await;
      client?;
      server?;
      TestResult::Ok(())
    };
    match select(test, sleep(Duration::from_secs(2))).await {
      Either::Left(result) => result,
      Either::Right(()) => Err(String::from("TLS shutdown timed out").into()),
    }
  }))
}

#[test]
fn plain_and_tls_share_one_connection_limit() -> TestResult {
  Runtime::new()?.block_on(bounded(async {
    let fixture = fixture(false).await?;
    let plain = listen("127.0.0.1:0")?;
    let tls = listen("127.0.0.1:0")?;
    let plain_addr = plain.local_addr()?;
    let tls_addr = tls.local_addr()?;
    let stop = AbortSource::new();
    let server = serve_listeners::<_, _, _, TestTlsStream>(
      Listeners::new(plain, Some(tls), false, TestTls::new(1)).with_max_connections(1),
      Rc::clone(&fixture.plane),
      fixture.store.clone(),
      fixture.store.clone(),
      ServeCfg::new(1, 1000),
      stop.token(),
    );
    let client = async {
      // The idle plaintext session owns the only shared connection permit.
      let mut held = connect(plain_addr).await?;
      held.write_all(b"PING\r\n".to_vec()).await.0?;
      let (read, reply) = held.read(vec![0; 64]).await;
      let read = read?;
      assert!(reply[..read].starts_with(b"-NOAUTH ") && reply[..read].ends_with(b"\r\n"));
      // While the plaintext session holds the only permit, both listeners
      // reject new connections immediately instead of queueing them.
      let mut plain_probe = connect(plain_addr).await?;
      let mut tls_probe = connect(tls_addr).await?;
      assert_rejected(&mut plain_probe).await?;
      assert_rejected(&mut tls_probe).await?;
      drop(plain_probe);
      drop(tls_probe);
      drop(held);
      // Releasing the plaintext permit lets the TLS listener serve the next
      // connection without deadlock or FIFO starvation.
      let deadline = Instant::now() + Duration::from_secs(1);
      let reply = loop {
        match exchange(tls_addr, "PING\r\n", Some(1), b"-NOAUTH").await {
          Ok(reply) => break reply,
          Err(_) if Instant::now() < deadline => {
            sleep(Duration::from_millis(10)).await;
            continue;
          }
          Err(err) => return Err(err),
        }
      };
      assert_eq!(reply, "-NOAUTH Authentication required.\r\n");
      stop.abort();
      TestResult::Ok(())
    };
    let test = async {
      let (server, client) = hio::join(server, client).await;
      client?;
      server?;
      TestResult::Ok(())
    };
    test.await
  }))
}
