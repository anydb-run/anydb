//! Listener batching: one decode per frame and per-principal usage settlement.
use core::future::Future;
use std::{error::Error, rc::Rc, time::Duration};

use anydb_base::TimeoutBudget;
use anydb_mock_kv::MemKvStore;
use anydb_spi_tenant::{
  ApiTokenIssueReq, ApiTokenRevokeReq, CapMask, TenantPlaneSpi, VALKEY_ALL, ValkeyOp,
};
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
const WRONGPASS: &[u8] = b"-WRONGPASS invalid resource or API token\r\n";
const HELLO3: &[u8] = b"%3\r\n$6\r\nserver\r\n$5\r\nanydb\r\n$5\r\nproto\r\n:3\r\n\
  $4\r\nrole\r\n$6\r\nmaster\r\n";

struct Fixture {
  store: MemKvStore,
  plane: Rc<TenantPlane<MemKvStore>>,
  resource: u64,
  admin: PrincipalId,
  token: String,
  credential_id: u64,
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
      label: "wire-batch-metering",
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
    admin,
    token: issued.token,
    credential_id: issued.credential_id,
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
    Either::Right(()) => Err("batch metering test timed out".into()),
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
fn pipelined_full_packets_meter_exact_bytes_at_each_depth() -> TestResult {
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
      let mut stream = connect(addr).await?;
      write_bytes(&mut stream, &auth_req).await?;
      let auth_reply = read_exact(&mut stream, 5).await?;
      if auth_reply.as_slice() != b"+OK\r\n" {
        return Err("authentication reply mismatch".into());
      }
      let mut input = auth_req.len();
      let mut output = auth_reply.len();
      for depth in [1_usize, 16, 128] {
        let batch = b"PING\r\n".repeat(depth);
        let expected = b"+PONG\r\n".repeat(depth);
        write_bytes(&mut stream, &batch).await?;
        let reply = read_exact(&mut stream, expected.len()).await?;
        if reply != expected {
          return Err(format!("pipeline depth {depth} reply mismatch").into());
        }
        input += batch.len();
        output += expected.len();
      }
      stop.abort();
      Ok::<_, Box<dyn Error>>((input, output))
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
        (input as u64, output as u64)
      } else {
        (0, 0)
      }
    );
    TestResult::Ok(())
  }))
}

#[test]
fn reauth_protocol_switch_and_refresh_failure_settle_exact_usage() -> TestResult {
  Runtime::new()?.block_on(bounded(async {
    let fixture = fixture().await?;
    let refresh = Duration::from_millis(50);
    let listener = listen("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let stop = AbortSource::new();
    let server = run_listeners(
      Rc::clone(&fixture.plane),
      fixture.store.clone(),
      Listeners::new(listener, None, false, PlainAccept),
      ServeCfg::new(1, 1000).with_refresh(refresh),
      stop.token(),
    );
    let resource = fixture.resource;
    let token = fixture.token.clone();
    let admin = fixture.admin;
    let credential_id = fixture.credential_id;
    let plane = Rc::clone(&fixture.plane);
    let client = async move {
      let mut stream = connect(addr).await?;
      let auth_req = format!("AUTH {resource} {token}\r\n");
      expect_exact(&mut stream, auth_req.as_bytes(), b"+OK\r\n").await?;
      let set = b"SET p:x 1\r\n";
      expect_exact(&mut stream, set, b"+OK\r\n").await?;
      expect_exact(&mut stream, b"HELLO 3\r\n", HELLO3).await?;
      let gets = b"GET p:x\r\nGET p:x\r\n";
      expect_exact(&mut stream, gets, b"$1\r\n1\r\n$1\r\n1\r\n").await?;
      let bad_auth = format!("AUTH {resource} wrong-token\r\nGET p:x\r\n");
      let mut cleared = Vec::from(WRONGPASS);
      cleared.extend_from_slice(NOAUTH);
      expect_exact(&mut stream, bad_auth.as_bytes(), &cleared).await?;
      let reauth = format!("AUTH {resource} {token}\r\n");
      expect_exact(&mut stream, reauth.as_bytes(), b"+OK\r\n").await?;
      let set2 = b"SET p:y 2\r\n";
      expect_exact(&mut stream, set2, b"+OK\r\n").await?;
      assert!(
        plane
          .revoke_api_token(ApiTokenRevokeReq {
            tenant_id: TenantId::ROOT,
            caller_principal_id: admin,
            caller_scope: None,
            caller_engine_mask: None,
            caller_resource_id: None,
            credential_id,
          })
          .await?
      );
      sleep(refresh * 3).await;
      expect_exact(&mut stream, b"GET p:x\r\n", NOAUTH).await?;
      let input = (auth_req.len()
        + set.len()
        + b"HELLO 3\r\n".len()
        + gets.len()
        + reauth.len()
        + set2.len()) as u64;
      let output = (b"+OK\r\n".len()
        + b"+OK\r\n".len()
        + HELLO3.len()
        + b"$1\r\n1\r\n$1\r\n1\r\n".len()
        + b"+OK\r\n".len()
        + b"+OK\r\n".len()) as u64;
      stop.abort();
      Ok::<_, Box<dyn Error>>((input, output))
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
