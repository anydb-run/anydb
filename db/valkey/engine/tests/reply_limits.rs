//! Per-reply output limits across pipelines, transactions and slow peers.
use core::future::Future;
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
      label: "reply-limits",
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
    Either::Right(()) => Err("reply limits test timed out".into()),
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

async fn expect_closed(stream: &mut TcpStream) -> TestResult {
  match select(stream.read(vec![0; 1]), sleep(Duration::from_secs(2))).await {
    Either::Left((Ok(0), _)) | Either::Left((Err(_), _)) => Ok(()),
    Either::Left((Ok(n), _)) => Err(format!("connection stayed open with {n} bytes").into()),
    Either::Right(()) => Err("connection was not closed".into()),
  }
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
fn per_reply_limit_allows_pipeline_sum_above_limit() -> TestResult {
  Runtime::new()?.block_on(bounded(async {
    let fixture = fixture().await?;
    let listener = listen("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let stop = AbortSource::new();
    let server = run_listeners(
      Rc::clone(&fixture.plane),
      fixture.store.clone(),
      Listeners::new(listener, None, false, PlainAccept),
      ServeCfg::new(1, 1000).with_output_limit(16),
      stop.token(),
    );
    let batch: &[u8] = b"PING\r\nPING\r\nINCR p:i\r\n";
    let get: &[u8] = b"GET p:i\r\n";
    let reset: &[u8] = b"DEL p:i\r\n";
    let reset_reply: &[u8] = b":1\r\n";
    let first_reply: &[u8] = b"+PONG\r\n+PONG\r\n:1\r\n";
    let value_1: &[u8] = b"$1\r\n1\r\n";
    let auth_bytes = auth_len(&fixture);
    let client = async {
      let mut stream = connect(addr).await?;
      auth(&mut stream, &fixture).await?;
      expect_exact(&mut stream, batch, first_reply).await?;
      expect_exact(&mut stream, get, value_1).await?;
      drop(stream);

      let mut stream = connect(addr).await?;
      auth(&mut stream, &fixture).await?;
      expect_exact(&mut stream, reset, reset_reply).await?;
      write_bytes(&mut stream, b"PI").await?;
      sleep(Duration::from_millis(10)).await;
      write_bytes(&mut stream, b"NG\r\nPING\r\n").await?;
      sleep(Duration::from_millis(10)).await;
      write_bytes(&mut stream, b"INCR p:i\r\n").await?;
      let reply = read_exact(&mut stream, first_reply.len()).await?;
      if reply.as_slice() != first_reply {
        return Err("split pipeline reply mismatch".into());
      }
      expect_exact(&mut stream, get, value_1).await?;
      let input = (2 * auth_bytes + 2 * batch.len() + 2 * get.len() + reset.len()) as u64;
      let output = (2 * 5 + 2 * first_reply.len() + 2 * value_1.len() + reset_reply.len()) as u64;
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
fn per_reply_limit_accepts_repeated_exact_and_error_frames() -> TestResult {
  Runtime::new()?.block_on(bounded(async {
    let fixture = fixture().await?;
    let listener = listen("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let stop = AbortSource::new();
    let exact_value = vec![b'e'; 100];
    let over_value = vec![b'o'; 101];
    let mut reply_exact = format!("${}\r\n", exact_value.len()).into_bytes();
    reply_exact.extend_from_slice(&exact_value);
    reply_exact.extend_from_slice(b"\r\n");
    let exact_reply_len = reply_exact.len();
    let server = run_listeners(
      Rc::clone(&fixture.plane),
      fixture.store.clone(),
      Listeners::new(listener, None, false, PlainAccept),
      ServeCfg::new(1, 1000).with_output_limit(exact_reply_len),
      stop.token(),
    );
    let set_exact = set_frame(b"p:eq", &exact_value);
    let set_over = set_frame(b"p:ov", &over_value);
    let get_exact: &[u8] = b"GET p:eq\r\n";
    let get_over: &[u8] = b"GET p:ov\r\n";
    let unsupported: &[u8] = b"-ERR unsupported command\r\n";
    let oversize: &[u8] = b"-ERR response exceeds output limit\r\n";
    let auth_bytes = auth_len(&fixture);
    let client = async {
      let mut stream = connect(addr).await?;
      auth(&mut stream, &fixture).await?;
      expect_exact(&mut stream, &set_exact, b"+OK\r\n").await?;
      expect_exact(&mut stream, &set_over, b"+OK\r\n").await?;

      let errors = b"NOPE\r\n".repeat(5);
      let mut expected_errors = Vec::new();
      for _ in 0..5 {
        expected_errors.extend_from_slice(unsupported);
      }
      expect_exact(&mut stream, &errors, &expected_errors).await?;

      let mut exact_twice = get_exact.to_vec();
      exact_twice.extend_from_slice(get_exact);
      let mut expected_exact = Vec::new();
      expected_exact.extend_from_slice(&reply_exact);
      expected_exact.extend_from_slice(&reply_exact);
      expect_exact(&mut stream, &exact_twice, &expected_exact).await?;

      let mut trailing_over = get_exact.to_vec();
      trailing_over.extend_from_slice(get_over);
      let mut expected_trailing = Vec::new();
      expected_trailing.extend_from_slice(&reply_exact);
      expected_trailing.extend_from_slice(oversize);
      write_bytes(&mut stream, &trailing_over).await?;
      let reply = read_exact(&mut stream, expected_trailing.len()).await?;
      if reply != expected_trailing {
        return Err("prefix or oversize error frame mismatch".into());
      }
      expect_closed(&mut stream).await?;

      let input = (auth_bytes
        + set_exact.len()
        + set_over.len()
        + errors.len()
        + exact_twice.len()
        + trailing_over.len()) as u64;
      let output =
        (5 + 5 + 5 + expected_errors.len() + expected_exact.len() + expected_trailing.len()) as u64;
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
fn oversize_script_reply_rolls_back_before_commit() -> TestResult {
  Runtime::new()?.block_on(bounded(async {
    let fixture = fixture().await?;
    let listener = listen("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let stop = AbortSource::new();
    let server = run_listeners(
      Rc::clone(&fixture.plane),
      fixture.store.clone(),
      Listeners::new(listener, None, false, PlainAccept),
      ServeCfg::new(1, 1000).with_output_limit(32),
      stop.token(),
    );
    let script = format!(
      "EVAL \"redis.call('SET', KEYS[1], ARGV[1]); return ARGV[1]\" 1 p:rolled {}\r\n",
      "x".repeat(64)
    );
    let err_reply: &[u8] = b"-ERR response exceeds output limit\r\n";
    let client = async {
      let mut stream = connect(addr).await?;
      auth(&mut stream, &fixture).await?;
      expect_exact(&mut stream, b"SET p:keep old\r\n", b"+OK\r\n").await?;
      let begun = fixture.store.begin_cnt();
      let mutations = fixture.store.mutation_cnt();
      let mut pipeline = b"PING\r\n".to_vec();
      pipeline.extend_from_slice(script.as_bytes());
      write_bytes(&mut stream, &pipeline).await?;
      let mut expected = b"+PONG\r\n".to_vec();
      expected.extend_from_slice(err_reply);
      let reply = read_exact(&mut stream, expected.len()).await?;
      if reply != expected {
        return Err("oversize script reply prefix mismatch".into());
      }
      expect_closed(&mut stream).await?;
      if fixture.store.begin_cnt() != begun + 1 {
        return Err("oversize script did not start exactly one transaction".into());
      }
      if fixture.store.mutation_cnt() != mutations {
        return Err("oversize script committed a mutation".into());
      }
      let mut check = connect(addr).await?;
      auth(&mut check, &fixture).await?;
      expect_exact(&mut check, b"GET p:rolled\r\n", b"$-1\r\n").await?;
      expect_exact(&mut check, b"GET p:keep\r\n", b"$3\r\nold\r\n").await?;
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
fn oversize_command_reply_rolls_back_before_commit() -> TestResult {
  Runtime::new()?.block_on(bounded(async {
    let fixture = fixture().await?;
    let listener = listen("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let stop = AbortSource::new();
    let server = run_listeners(
      Rc::clone(&fixture.plane),
      fixture.store.clone(),
      Listeners::new(listener, None, false, PlainAccept),
      ServeCfg::new(1, 1000).with_output_limit(32),
      stop.token(),
    );
    let big = "y".repeat(64);
    let push = format!("LPUSH p:list {big}\r\n");
    let err_reply: &[u8] = b"-ERR response exceeds output limit\r\n";
    let client = async {
      let mut stream = connect(addr).await?;
      auth(&mut stream, &fixture).await?;
      expect_exact(&mut stream, push.as_bytes(), b":1\r\n").await?;
      let begun = fixture.store.begin_cnt();
      let mutations = fixture.store.mutation_cnt();
      write_bytes(&mut stream, b"LPOP p:list\r\n").await?;
      let reply = read_exact(&mut stream, err_reply.len()).await?;
      if reply.as_slice() != err_reply {
        return Err("oversize LPOP reply was not rejected".into());
      }
      expect_closed(&mut stream).await?;
      if fixture.store.begin_cnt() != begun + 1 {
        return Err("oversize LPOP did not start exactly one transaction".into());
      }
      if fixture.store.mutation_cnt() != mutations {
        return Err("oversize LPOP committed a mutation".into());
      }
      let mut check = connect(addr).await?;
      auth(&mut check, &fixture).await?;
      expect_exact(&mut check, b"LLEN p:list\r\n", b":1\r\n").await?;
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
fn slow_reader_under_per_reply_limit_times_out_and_releases_slot() -> TestResult {
  Runtime::new()?.block_on(bounded(async {
    let fixture = fixture().await?;
    let listener = listen("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let stop = AbortSource::new();
    let server = run_listeners(
      Rc::clone(&fixture.plane),
      fixture.store.clone(),
      Listeners::new(listener, None, false, PlainAccept).with_max_connections(1),
      ServeCfg::new(1, 1000)
        .with_output_limit(4096)
        .with_io_timeout(Duration::from_millis(120)),
      stop.token(),
    );
    let value = vec![b'z'; 1024];
    let set = set_frame(b"p:slow", &value);
    let pipeline = b"GET p:slow\r\n".repeat(2000);
    let client = async {
      let mut slow = connect(addr).await?;
      auth(&mut slow, &fixture).await?;
      expect_exact(&mut slow, &set, b"+OK\r\n").await?;
      write_bytes(&mut slow, &pipeline).await?;
      let deadline = Instant::now() + Duration::from_secs(3);
      let mut healthy = loop {
        match probe_ping(addr).await {
          Ok(stream) => break stream,
          Err(_) if Instant::now() < deadline => sleep(Duration::from_millis(20)).await,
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
