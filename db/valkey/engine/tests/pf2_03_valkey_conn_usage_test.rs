//! Regression tests verifying connection-layer commands (`ECHO`, `QUIT`,
//! `RESET`, `CLIENT REPLY`) report exact inbound/outbound traffic bytes.
use core::future::Future;
use std::{error::Error, rc::Rc, time::Duration};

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

const NOAUTH: &[u8] = b"-NOAUTH Authentication required.\r\n";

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
  let resource = plane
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
      label: "pf2-03-valkey-conn-usage",
      engine_mask: EngineMask::one(EngineId::VALKEY).ok_or("mask")?,
      cap_mask: CapMask::from_raw(VALKEY_ALL),
      resource_id: Some(resource),
      expires_ms: None,
    })
    .await?;
  Ok(Fixture {
    store,
    plane,
    resource: resource.get(),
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
    Either::Right(()) => Err("conn usage test timed out".into()),
  }
}

async fn write_bytes(stream: &mut TcpStream, data: &[u8]) -> TestResult {
  stream.write_all(data.to_vec()).await.0?;
  Ok(())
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

async fn read_until_eof(stream: &mut TcpStream, expected: &[u8]) -> TestResult {
  let mut got = Vec::new();
  loop {
    let (read, buf) = match select(stream.read(vec![0; 4096]), sleep(Duration::from_secs(2))).await
    {
      Either::Left(pair) => pair,
      Either::Right(()) => return Err("timed out waiting for EOF".into()),
    };
    let n = read?;
    if n == 0 {
      break;
    }
    got.extend_from_slice(&buf[..n]);
  }
  if got.as_slice() != expected {
    return Err(
      format!(
        "eof reply mismatch: got {} bytes, expected {} bytes",
        got.len(),
        expected.len()
      )
      .into(),
    );
  }
  Ok(())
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
fn authenticated_echo_and_quit_record_exact_usage() -> TestResult {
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
    let auth_req = format!("AUTH {} {}\r\n", fixture.resource, fixture.token).into_bytes();
    let client = async {
      let res = async {
        let mut stream = connect(addr).await?;
        expect_exact(&mut stream, &auth_req, b"+OK\r\n").await?;

        let echo_req = b"ECHO hello\r\n";
        let echo_reply = b"$5\r\nhello\r\n";
        expect_exact(&mut stream, echo_req, echo_reply).await?;

        let quit_req = b"QUIT\r\n";
        let quit_reply = b"+OK\r\n";
        write_bytes(&mut stream, quit_req).await?;
        read_until_eof(&mut stream, quit_reply).await?;

        let input = (auth_req.len() + echo_req.len() + quit_req.len()) as u64;
        let output = (b"+OK\r\n".len() + echo_reply.len() + quit_reply.len()) as u64;
        Ok::<_, Box<dyn Error>>((input, output))
      }
      .await;
      stop.abort();
      res
    };
    let test = async {
      let (server, client) = hio::join(server, client).await;
      let counts = client?;
      server.map_err(|err| -> Box<dyn Error> { err.into() })?;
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
fn conn_reply_suppression_reset_and_unauth_usage() -> TestResult {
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
    let auth_req = format!("AUTH {} {}\r\n", fixture.resource, fixture.token).into_bytes();
    let client = async {
      let res = async {
        let mut unauth = connect(addr).await?;
        expect_exact(&mut unauth, b"ECHO nope\r\n", NOAUTH).await?;
        write_bytes(&mut unauth, b"QUIT\r\n").await?;
        read_until_eof(&mut unauth, b"+OK\r\n").await?;

        let mut stream = connect(addr).await?;
        expect_exact(&mut stream, &auth_req, b"+OK\r\n").await?;

        let suppressed_batch = b"CLIENT REPLY OFF\r\nECHO hidden\r\nCLIENT REPLY ON\r\n";
        expect_exact(&mut stream, suppressed_batch, b"+OK\r\n").await?;

        let reset_req = b"RESET\r\n";
        let reset_reply = b"+RESET\r\n";
        expect_exact(&mut stream, reset_req, reset_reply).await?;

        expect_exact(&mut stream, b"ECHO after\r\n", NOAUTH).await?;
        write_bytes(&mut stream, b"QUIT\r\n").await?;
        read_until_eof(&mut stream, b"+OK\r\n").await?;

        let input = (auth_req.len() + suppressed_batch.len() + reset_req.len()) as u64;
        let output = (b"+OK\r\n".len() + b"+OK\r\n".len() + reset_reply.len()) as u64;
        Ok::<_, Box<dyn Error>>((input, output))
      }
      .await;
      stop.abort();
      res
    };
    let test = async {
      let (server, client) = hio::join(server, client).await;
      let counts = client?;
      server.map_err(|err| -> Box<dyn Error> { err.into() })?;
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
