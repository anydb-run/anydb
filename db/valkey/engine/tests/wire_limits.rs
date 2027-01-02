//! Wire limits: binary half-packets, ordering, exact metering and slow peers.
use core::{future::Future, pin::pin};
use std::{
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
use anydb_usage::{
  KvUsageStore, SUBJECT_DB, UsageTarget, all_colocated_range, decode_usage_delta_row,
};
use anydb_valkey_engine::{
  METERING_ENABLED,
  wire::{Listeners, PlainAccept, ServeCfg, serve_listeners},
};
use hio::{
  Either, Runtime,
  buf::{AsyncReadRent, WriteRentExt},
  select,
  tcp::{TcpStream, connect, listen},
  time::sleep,
};
use hio_sync::{AbortSource, AbortToken};

type TestResult = Result<(), Box<dyn Error>>;

struct Fixture {
  store: MemKvStore,
  plane: Rc<TenantPlane<MemKvStore>>,
  resource: u64,
  token: String,
}

async fn fixture() -> Result<Fixture, Box<dyn Error>> {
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
  let issued = plane
    .issue_api_token(ApiTokenIssueReq {
      tenant_id: tenant,
      caller_principal_id: admin,
      principal_id: None,
      caller_scope: None,
      caller_engine_mask: None,
      caller_resource_id: None,
      label: "wire-limits",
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

async fn run_listeners(
  plane: Rc<TenantPlane<MemKvStore>>,
  store: MemKvStore,
  listeners: Listeners<PlainAccept>,
  cfg: ServeCfg,
  stop: AbortToken,
) -> Result<(), String> {
  Box::pin(serve_listeners::<_, _, PlainAccept, TcpStream>(
    listeners,
    plane,
    store.clone(),
    store,
    cfg,
    stop,
  ))
  .await
}

async fn bounded<T>(
  future: impl Future<Output = Result<T, Box<dyn Error>>>,
) -> Result<T, Box<dyn Error>> {
  match select(future, sleep(Duration::from_secs(10))).await {
    Either::Left(result) => result,
    Either::Right(()) => Err("wire limits test timed out".into()),
  }
}

async fn write_bytes(stream: &mut TcpStream, data: &[u8]) -> TestResult {
  stream.write_all(data.to_vec()).await.0?;
  Ok(())
}

fn set_frame(key: &[u8], value: &[u8]) -> Vec<u8> {
  let mut req = format!("*3\r\n$3\r\nSET\r\n${}\r\n", key.len()).into_bytes();
  req.extend_from_slice(key);
  req.extend_from_slice(format!("\r\n${}\r\n", value.len()).as_bytes());
  req.extend_from_slice(value);
  req.extend_from_slice(b"\r\n");
  req
}

async fn read_exact(stream: &mut TcpStream, len: usize) -> Result<Vec<u8>, Box<dyn Error>> {
  let mut out = Vec::with_capacity(len.min(8192));
  while out.len() < len {
    let (read, buf) = match select(stream.read(vec![0; 8192]), sleep(Duration::from_secs(2))).await
    {
      Either::Left(pair) => pair,
      Either::Right(()) => return Err("timed out reading reply".into()),
    };
    let n = read?;
    if n == 0 {
      return Err("connection closed before expected reply".into());
    }
    let need = len - out.len();
    let take = n.min(need);
    out.extend_from_slice(&buf[..take]);
    if n > take {
      return Err("unexpected bytes beyond expected reply".into());
    }
  }
  Ok(out)
}

async fn expect_exact(stream: &mut TcpStream, request: &[u8], expected: &[u8]) -> TestResult {
  write_bytes(stream, request).await?;
  let reply = read_exact(stream, expected.len()).await?;
  if reply.as_slice() != expected {
    return Err(
      format!(
        "reply mismatch: got {} bytes, expected {} bytes",
        reply.len(),
        expected.len()
      )
      .into(),
    );
  }
  Ok(())
}

async fn auth(stream: &mut TcpStream, fixture: &Fixture) -> TestResult {
  let request = format!("AUTH {} {}\r\n", fixture.resource, fixture.token);
  expect_exact(stream, request.as_bytes(), b"+OK\r\n").await
}

fn auth_len(fixture: &Fixture) -> usize {
  format!("AUTH {} {}\r\n", fixture.resource, fixture.token).len()
}

async fn probe_ping(addr: SocketAddr) -> Result<TcpStream, Box<dyn Error>> {
  let mut stream = connect(addr).await?;
  write_bytes(&mut stream, b"PING\r\n").await?;
  let expected: &[u8] = b"-NOAUTH Authentication required.\r\n";
  let reply = read_exact(&mut stream, expected.len()).await?;
  if reply.as_slice() != expected {
    return Err("unexpected unauthenticated PING reply".into());
  }
  Ok(stream)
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
        if let Ok(decoded) = decode_usage_delta_row(row.key.as_slice(), row.value.as_slice())
          && decoded.subject_kind == SUBJECT_DB
        {
          total.0 = total.0.saturating_add(decoded.in_byte);
          total.1 = total.1.saturating_add(decoded.out_byte);
        }
        Ok(())
      },
    )
    .await?;
  Ok(total)
}

#[test]
fn binary_half_packets_preserve_order_and_exact_metering() -> TestResult {
  Runtime::new()?.block_on(bounded(async {
    let fixture = fixture().await?;
    let listener = listen("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let stop = AbortSource::new();
    let server = run_listeners(
      Rc::clone(&fixture.plane),
      fixture.store.clone(),
      Listeners::new(listener, None, false, PlainAccept),
      ServeCfg::new(1, 1000),
      stop.token(),
    );
    let value = b"a\0b\r\nc\xff\x00end";
    let auth_req = format!("AUTH {} {}\r\n", fixture.resource, fixture.token).into_bytes();
    let set = set_frame(b"p:bin", value);
    let set_prefix_len = set.len() - value.len() - 2;
    let mut data = set;
    data.extend_from_slice(
      b"GET p:bin\r\nPING\r\nGET p:missing\r\nNOPE\r\nSET p:bin\r\nGET p:bin\r\n",
    );
    let mut request = auth_req.clone();
    request.extend_from_slice(&data);
    let mut expected_data = b"+OK\r\n".to_vec();
    expected_data.extend_from_slice(format!("${}\r\n", value.len()).as_bytes());
    expected_data.extend_from_slice(value);
    expected_data
      .extend_from_slice(b"\r\n+PONG\r\n$-1\r\n-ERR unsupported command\r\n-ERR syntax error\r\n");
    expected_data.extend_from_slice(format!("${}\r\n", value.len()).as_bytes());
    expected_data.extend_from_slice(value);
    expected_data.extend_from_slice(b"\r\n");
    let mut expected = b"+OK\r\n".to_vec();
    expected.extend_from_slice(&expected_data);
    let split_auth = auth_req.len() / 2;
    let split_value = auth_req.len() + set_prefix_len + value.len() / 2;
    let client = async {
      let mut stream = connect(addr).await?;
      write_bytes(&mut stream, &request[..split_auth]).await?;
      sleep(Duration::from_millis(10)).await;
      write_bytes(&mut stream, &request[split_auth..split_value]).await?;
      sleep(Duration::from_millis(10)).await;
      write_bytes(&mut stream, &request[split_value..]).await?;
      let reply = read_exact(&mut stream, expected.len()).await?;
      if reply != expected {
        return Err("binary pipeline reply mismatch".into());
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
    test.await?;
    let totals = usage_totals(&fixture.store).await?;
    if METERING_ENABLED {
      assert_eq!(
        totals,
        (request.len() as u64, expected.len() as u64),
        "metered bytes must match encoded frames"
      );
    } else {
      assert_eq!(totals, (0, 0));
    }
    TestResult::Ok(())
  }))
}

#[test]
fn normal_and_error_replies_meter_exact_encoded_bytes() -> TestResult {
  Runtime::new()?.block_on(bounded(async {
    let fixture = fixture().await?;
    let listener = listen("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let stop = AbortSource::new();
    let server = run_listeners(
      Rc::clone(&fixture.plane),
      fixture.store.clone(),
      Listeners::new(listener, None, false, PlainAccept),
      ServeCfg::new(1, 1000),
      stop.token(),
    );
    let request = b"SET p:x 1\r\nGET p:x\r\nNOPE\r\nSET p:x\r\n";
    let expected = b"+OK\r\n$1\r\n1\r\n-ERR unsupported command\r\n-ERR syntax error\r\n";
    let auth_bytes = auth_len(&fixture);
    let client = async {
      let mut stream = connect(addr).await?;
      auth(&mut stream, &fixture).await?;
      expect_exact(&mut stream, request, expected).await?;
      stop.abort();
      TestResult::Ok(())
    };
    let test = async {
      let (server, client) = hio::join(server, client).await;
      client?;
      server?;
      TestResult::Ok(())
    };
    test.await?;
    let totals = usage_totals(&fixture.store).await?;
    if METERING_ENABLED {
      assert_eq!(
        totals,
        (
          (auth_bytes + request.len()) as u64,
          (5 + expected.len()) as u64
        ),
        "normal and error replies must be charged by exact encoding length"
      );
    } else {
      assert_eq!(totals, (0, 0));
    }
    TestResult::Ok(())
  }))
}

#[test]
fn stalled_half_packet_times_out_without_blocking_other_connection() -> TestResult {
  Runtime::new()?.block_on(bounded(async {
    let fixture = fixture().await?;
    let listener = listen("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let stop = AbortSource::new();
    let server = run_listeners(
      Rc::clone(&fixture.plane),
      fixture.store.clone(),
      Listeners::new(listener, None, false, PlainAccept).with_max_connections(2),
      ServeCfg::new(1, 1000).with_io_timeout(Duration::from_millis(250)),
      stop.token(),
    );
    let client = async {
      let outcome = async {
        let mut stalled = connect(addr).await?;
        write_bytes(&mut stalled, b"SET p:stall").await?;
        let mut healthy = connect(addr).await?;
        auth(&mut healthy, &fixture).await?;
        expect_exact(
          &mut healthy,
          b"SET p:live 1\r\nGET p:live\r\n",
          b"+OK\r\n$1\r\n1\r\n",
        )
        .await?;
        // Keep the healthy connection active while the stalled peer waits for
        // its read deadline, so both connections cannot expire in the same tick.
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut heartbeats = 0_u32;
        // Pin the read once so a sleep win never drops an in-flight read and
        // leaks its submission while potentially discarding unexpected bytes.
        let mut closed = pin!(stalled.read(vec![0; 64]));
        loop {
          match select(closed.as_mut(), sleep(Duration::from_millis(50))).await {
            Either::Left((Ok(0), _)) | Either::Left((Err(_), _)) => break,
            Either::Left((Ok(n), _)) => {
              return Err(format!("stalled connection received {n} bytes").into());
            }
            Either::Right(()) => {
              if Instant::now() >= deadline {
                return Err("stalled connection was not timed out".into());
              }
              expect_exact(&mut healthy, b"PING\r\n", b"+PONG\r\n").await?;
              heartbeats += 1;
            }
          }
        }
        if heartbeats == 0 {
          return Err("healthy connection sent no heartbeat while waiting".into());
        }
        expect_exact(
          &mut healthy,
          b"SET p:after 2\r\nGET p:after\r\n",
          b"+OK\r\n$1\r\n2\r\n",
        )
        .await?;
        TestResult::Ok(())
      }
      .await;
      // Always stop the server so the original client error is preserved
      // instead of being masked by the outer wait for shutdown.
      stop.abort();
      outcome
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
fn slow_reader_times_out_and_releases_connection_slot() -> TestResult {
  Runtime::new()?.block_on(bounded(async {
    let fixture = fixture().await?;
    let listener = listen("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let stop = AbortSource::new();
    let server = run_listeners(
      Rc::clone(&fixture.plane),
      fixture.store.clone(),
      Listeners::new(listener, None, false, PlainAccept).with_max_connections(1),
      ServeCfg::new(1, 1000).with_io_timeout(Duration::from_millis(120)),
      stop.token(),
    );
    let value = vec![b'z'; 64 * 1024];
    let set = set_frame(b"p:big", &value);
    let pipeline = b"GET p:big\r\n".repeat(2000);
    let client = async {
      let mut slow = connect(addr).await?;
      auth(&mut slow, &fixture).await?;
      expect_exact(&mut slow, &set, b"+OK\r\n").await?;
      write_bytes(&mut slow, &pipeline).await?;
      let deadline = Instant::now() + Duration::from_secs(3);
      let mut healthy = loop {
        match probe_ping(addr).await {
          Ok(stream) => break stream,
          Err(_) if Instant::now() < deadline => {
            sleep(Duration::from_millis(20)).await;
          }
          Err(err) => return Err(err),
        }
      };
      expect_exact(
        &mut healthy,
        b"PING\r\n",
        b"-NOAUTH Authentication required.\r\n",
      )
      .await?;
      stop.abort();
      drop(slow);
      drop(healthy);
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
fn disconnect_and_graceful_shutdown_release_connection() -> TestResult {
  Runtime::new()?.block_on(bounded(async {
    let fixture = fixture().await?;
    let listener = listen("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let stop = AbortSource::new();
    let server = run_listeners(
      Rc::clone(&fixture.plane),
      fixture.store.clone(),
      Listeners::new(listener, None, false, PlainAccept).with_max_connections(1),
      ServeCfg::new(1, 1000),
      stop.token(),
    );
    let client = async {
      let mut dropped = connect(addr).await?;
      write_bytes(&mut dropped, b"SET p:drop").await?;
      drop(dropped);
      let deadline = Instant::now() + Duration::from_secs(2);
      let mut live = loop {
        match probe_ping(addr).await {
          Ok(stream) => break stream,
          Err(_) if Instant::now() < deadline => {
            sleep(Duration::from_millis(10)).await;
          }
          Err(err) => return Err(err),
        }
      };
      stop.abort();
      match select(live.read(vec![0; 1]), sleep(Duration::from_secs(2))).await {
        Either::Left((Ok(0), _)) | Either::Left((Err(_), _)) => {}
        Either::Left((Ok(n), _)) => {
          return Err(format!("idle connection received {n} bytes after shutdown").into());
        }
        Either::Right(()) => return Err("idle connection was not closed on shutdown".into()),
      }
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
fn oversized_single_response_is_rejected_and_metered() -> TestResult {
  Runtime::new()?.block_on(bounded(async {
    let fixture = fixture().await?;
    let listener = listen("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let stop = AbortSource::new();
    let server = run_listeners(
      Rc::clone(&fixture.plane),
      fixture.store.clone(),
      Listeners::new(listener, None, false, PlainAccept),
      ServeCfg::new(1, 1000).with_output_limit(4096),
      stop.token(),
    );
    let client = async {
      let mut stream = connect(addr).await?;
      auth(&mut stream, &fixture).await?;
      let ok_value = vec![b'a'; 3000];
      let big_value = vec![b'b'; 5000];
      let set_ok = set_frame(b"p:ok", &ok_value);
      let set_big = set_frame(b"p:big", &big_value);
      let get_ok = b"GET p:ok\r\n";
      let get_big = b"GET p:big\r\n";
      let mut reply_ok = format!("${}\r\n", ok_value.len()).into_bytes();
      reply_ok.extend_from_slice(&ok_value);
      reply_ok.extend_from_slice(b"\r\n");

      expect_exact(&mut stream, &set_ok, b"+OK\r\n").await?;
      expect_exact(&mut stream, get_ok, &reply_ok).await?;
      expect_exact(&mut stream, &set_big, b"+OK\r\n").await?;

      write_bytes(&mut stream, get_big).await?;
      let err_reply: &[u8] = b"-ERR response exceeds output limit\r\n";
      let reply = read_exact(&mut stream, err_reply.len()).await?;
      if reply.as_slice() != err_reply {
        return Err("missing oversize rejection error".into());
      }
      match select(stream.read(vec![0; 1]), sleep(Duration::from_secs(2))).await {
        Either::Left((Ok(0), _)) | Either::Left((Err(_), _)) => {}
        Either::Left((Ok(n), _)) => {
          return Err(format!("oversized connection stayed open with {n} bytes").into());
        }
        Either::Right(()) => return Err("oversized connection was not closed".into()),
      }

      let input =
        (auth_len(&fixture) + set_ok.len() + get_ok.len() + set_big.len() + get_big.len()) as u64;
      let output = (5 + 5 + reply_ok.len() + 5 + err_reply.len()) as u64;
      stop.abort();
      Ok::<_, Box<dyn Error>>((input, output))
    };
    let test = async {
      let (server, client) = hio::join(server, client).await;
      let counts = client?;
      server?;
      Ok::<_, Box<dyn Error>>(counts)
    };
    let (input, output) = test.await?;
    let totals = usage_totals(&fixture.store).await?;
    assert_eq!(
      totals,
      if METERING_ENABLED {
        (input, output)
      } else {
        (0, 0)
      }
    );
    TestResult::Ok(())
  }))
}

#[test]
fn output_limit_accepts_exact_boundary_and_rejects_one_byte_over() -> TestResult {
  Runtime::new()?.block_on(bounded(async {
    let fixture = fixture().await?;
    let listener = listen("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let stop = AbortSource::new();
    let exact_value = vec![b'e'; 100];
    let over_value = vec![b'o'; 101];
    let exact_reply_len = format!("${}\r\n", exact_value.len()).len() + exact_value.len() + 2;
    let over_reply_len = format!("${}\r\n", over_value.len()).len() + over_value.len() + 2;
    if over_reply_len != exact_reply_len + 1 {
      return Err("boundary frame lengths must differ by one byte".into());
    }
    let server = run_listeners(
      Rc::clone(&fixture.plane),
      fixture.store.clone(),
      Listeners::new(listener, None, false, PlainAccept),
      ServeCfg::new(1, 1000).with_output_limit(exact_reply_len),
      stop.token(),
    );
    let set_exact = set_frame(b"p:eq", &exact_value);
    let set_over = set_frame(b"p:ov", &over_value);
    let get_exact = b"GET p:eq\r\n";
    let get_over = b"GET p:ov\r\n";
    let mut reply_exact = format!("${}\r\n", exact_value.len()).into_bytes();
    reply_exact.extend_from_slice(&exact_value);
    reply_exact.extend_from_slice(b"\r\n");
    let err_reply: &[u8] = b"-ERR response exceeds output limit\r\n";
    let client = async {
      let mut stream = connect(addr).await?;
      auth(&mut stream, &fixture).await?;
      expect_exact(&mut stream, &set_exact, b"+OK\r\n").await?;
      expect_exact(&mut stream, &set_over, b"+OK\r\n").await?;
      expect_exact(&mut stream, get_exact, &reply_exact).await?;
      write_bytes(&mut stream, get_over).await?;
      let reply = read_exact(&mut stream, err_reply.len()).await?;
      if reply.as_slice() != err_reply {
        return Err("max_output + 1 reply was not rejected".into());
      }
      match select(stream.read(vec![0; 1]), sleep(Duration::from_secs(2))).await {
        Either::Left((Ok(0), _)) | Either::Left((Err(_), _)) => {}
        Either::Left((Ok(n), _)) => {
          return Err(format!("oversized connection stayed open with {n} bytes").into());
        }
        Either::Right(()) => return Err("oversized connection was not closed".into()),
      }
      let input =
        (auth_len(&fixture) + set_exact.len() + set_over.len() + get_exact.len() + get_over.len())
          as u64;
      let output = (5 + 5 + 5 + reply_exact.len() + err_reply.len()) as u64;
      stop.abort();
      Ok::<_, Box<dyn Error>>((input, output))
    };
    let test = async {
      let (server, client) = hio::join(server, client).await;
      let counts = client?;
      server?;
      Ok::<_, Box<dyn Error>>(counts)
    };
    let (input, output) = test.await?;
    let totals = usage_totals(&fixture.store).await?;
    assert_eq!(
      totals,
      if METERING_ENABLED {
        (input, output)
      } else {
        (0, 0)
      }
    );
    TestResult::Ok(())
  }))
}

#[test]
fn same_batch_prefix_is_delivered_when_later_reply_is_oversize() -> TestResult {
  Runtime::new()?.block_on(bounded(async {
    let fixture = fixture().await?;
    let listener = listen("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let stop = AbortSource::new();
    let server = run_listeners(
      Rc::clone(&fixture.plane),
      fixture.store.clone(),
      Listeners::new(listener, None, false, PlainAccept),
      ServeCfg::new(1, 1000).with_output_limit(4096),
      stop.token(),
    );
    let big_value = vec![b'b'; 5000];
    let set_big = set_frame(b"p:batch", &big_value);
    let batch = b"PING\r\nPING\r\nGET p:batch\r\n";
    let mut expected = b"+PONG\r\n+PONG\r\n".to_vec();
    expected.extend_from_slice(b"-ERR response exceeds output limit\r\n");
    let client = async {
      let mut stream = connect(addr).await?;
      auth(&mut stream, &fixture).await?;
      expect_exact(&mut stream, &set_big, b"+OK\r\n").await?;
      write_bytes(&mut stream, batch).await?;
      let reply = read_exact(&mut stream, expected.len()).await?;
      if reply != expected {
        return Err("same-batch prefix was not preserved".into());
      }
      match select(stream.read(vec![0; 1]), sleep(Duration::from_secs(2))).await {
        Either::Left((Ok(0), _)) | Either::Left((Err(_), _)) => {}
        Either::Left((Ok(n), _)) => {
          return Err(format!("oversized connection stayed open with {n} bytes").into());
        }
        Either::Right(()) => return Err("oversized connection was not closed".into()),
      }
      let input = (auth_len(&fixture) + set_big.len() + batch.len()) as u64;
      let output = (5 + 5 + expected.len()) as u64;
      stop.abort();
      Ok::<_, Box<dyn Error>>((input, output))
    };
    let test = async {
      let (server, client) = hio::join(server, client).await;
      let counts = client?;
      server?;
      Ok::<_, Box<dyn Error>>(counts)
    };
    let (input, output) = test.await?;
    let totals = usage_totals(&fixture.store).await?;
    assert_eq!(
      totals,
      if METERING_ENABLED {
        (input, output)
      } else {
        (0, 0)
      }
    );
    TestResult::Ok(())
  }))
}

#[test]
fn zero_output_limit_is_rejected() -> TestResult {
  Runtime::new()?.block_on(bounded(async {
    let fixture = fixture().await?;
    let listener = listen("127.0.0.1:0")?;
    let stop = AbortSource::new();
    let result = run_listeners(
      Rc::clone(&fixture.plane),
      fixture.store.clone(),
      Listeners::new(listener, None, false, PlainAccept),
      ServeCfg::new(1, 1000).with_output_limit(0),
      stop.token(),
    )
    .await;
    match result {
      Err(err) if err.contains("max_output") => TestResult::Ok(()),
      Err(err) => Err(format!("unexpected zero-limit error: {err}").into()),
      Ok(()) => Err("zero output limit must fail".into()),
    }
  }))
}
