//! End-to-end tests for `VK3_03`: `HELLO` protocol negotiation, malformed
//! argument rejection, `PING` echoing, and `SELECT` database isolation.

use core::{future::Future, time::Duration};
use std::{error::Error, net::SocketAddr, rc::Rc};

use anydb_mock_kv::MemKvStore;
use anydb_spi_tenant::{ApiTokenIssueReq, CapMask, TenantPlaneSpi, VALKEY_ALL, ValkeyOp};
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, TenantId};
use anydb_tenant::TenantPlane;
use anydb_valkey_engine::wire::{ServeCfg, serve};
use hio::{
  Either, Runtime,
  buf::{AsyncReadRent, WriteRentExt},
  select,
  tcp::{TcpStream, connect, listen},
  time::sleep,
};
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;

const NOPROTO_REPLY: &str = "-NOPROTO unsupported protocol version\r\n";
const NOAUTH_REPLY: &str = "-NOAUTH Authentication required.\r\n";
const SYNTAX_REPLY: &str = "-ERR syntax error\r\n";
const INTEGER_REPLY: &str = "-ERR value is not an integer or out of range\r\n";
const NOPERM_DB_REPLY: &str = "-NOPERM database not granted\r\n";
const UNSUPPORTED_REPLY: &str = "-ERR unsupported command\r\n";

struct Fixture {
  store: MemKvStore,
  plane: Rc<TenantPlane<MemKvStore>>,
  resource: u64,
  token: String,
}

async fn fixture(db: u64) -> Result<Fixture, Box<dyn Error>> {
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
        db,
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
      label: "vk3-03",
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

async fn bounded(future: impl Future<Output = TestResult>) -> TestResult {
  match select(future, sleep(Duration::from_secs(5))).await {
    Either::Left(result) => result,
    Either::Right(()) => Err("vk3_03 test timed out".into()),
  }
}

async fn run_session(
  db: u64,
  scenario: impl AsyncFnOnce(SocketAddr, &Fixture) -> TestResult,
) -> TestResult {
  let fx = fixture(db).await?;
  let listener = listen("127.0.0.1:0")?;
  let addr = listener.local_addr()?;
  let stop = AbortSource::new();
  let server = serve(
    listener,
    Rc::clone(&fx.plane),
    fx.store.clone(),
    fx.store.clone(),
    ServeCfg::new(1, 1000),
    stop.token(),
  );
  let client = async {
    let result = scenario(addr, &fx).await;
    stop.abort();
    result
  };
  let (server_res, client_res) = hio::join(server, client).await;
  client_res?;
  server_res?;
  Ok(())
}

async fn send_expect(stream: &mut TcpStream, req: &[u8], expected: &[u8]) -> TestResult {
  stream.write_all(req.to_vec()).await.0?;
  let mut got = Vec::with_capacity(expected.len());
  while got.len() < expected.len() {
    let (read, buf) = stream.read(vec![0; 4096]).await;
    let read = read?;
    if read == 0 {
      break;
    }
    got.extend_from_slice(&buf[..read]);
  }
  if got != expected {
    return Err(
      format!(
        "unexpected wire reply\nexpected: {:?}\nactual:   {:?}",
        String::from_utf8_lossy(expected),
        String::from_utf8_lossy(&got)
      )
      .into(),
    );
  }
  Ok(())
}

fn resp_cmd(part_li: &[&[u8]]) -> Vec<u8> {
  let mut out = format!("*{}\r\n", part_li.len()).into_bytes();
  for part in part_li {
    out.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
    out.extend_from_slice(part);
    out.extend_from_slice(b"\r\n");
  }
  out
}

fn hello_reply(proto: u8) -> String {
  let head = if proto == 3 { "%3\r\n" } else { "*6\r\n" };
  format!(
    "{head}$6\r\nserver\r\n$5\r\nanydb\r\n$5\r\nproto\r\n:{proto}\r\n$4\r\nrole\r\n$6\r\nmaster\r\n"
  )
}

#[test]
fn hello_negotiates_versions_and_rejects_unsupported_with_noproto() -> TestResult {
  Runtime::new()?.block_on(bounded(run_session(0, async |addr, fx| {
    let mut stream = connect(addr).await?;

    // Unauthenticated HELLO without credentials is rejected before version switch.
    send_expect(&mut stream, b"HELLO 3\r\n", NOAUTH_REPLY.as_bytes()).await?;

    // Supported versions negotiate RESP2 and RESP3 maps.
    let hello2 = format!("HELLO 2 AUTH {} {}\r\n", fx.resource, fx.token);
    send_expect(&mut stream, hello2.as_bytes(), hello_reply(2).as_bytes()).await?;

    let hello3 = format!("HELLO 3 AUTH {} {}\r\n", fx.resource, fx.token);
    send_expect(&mut stream, hello3.as_bytes(), hello_reply(3).as_bytes()).await?;

    // Bare HELLO retains the active RESP3 dialect.
    send_expect(&mut stream, b"HELLO\r\n", hello_reply(3).as_bytes()).await?;

    // Unsupported decimal versions return -NOPROTO and drop the active login.
    for req in [
      b"HELLO 0\r\n".as_slice(),
      b"HELLO 4\r\n",
      b"HELLO -1\r\n",
      b"HELLO 5000000000\r\n",
    ] {
      send_expect(&mut stream, req, NOPROTO_REPLY.as_bytes()).await?;
    }
    send_expect(&mut stream, b"PING\r\n", NOAUTH_REPLY.as_bytes()).await?;
    Ok(())
  })))
}

#[test]
fn malformed_handshake_and_session_arguments_are_rejected() -> TestResult {
  Runtime::new()?.block_on(bounded(run_session(0, async |addr, fx| {
    let mut stream = connect(addr).await?;

    for bad_control in [
      b"HELLO two\r\n".as_slice(),
      b"HELLO 3 AUTH only\r\n",
      b"HELLO 3 UNKNOWN\r\n",
      b"HELLO 3 AUTH a b AUTH c d\r\n",
      b"AUTH\r\n",
      b"AUTH a b c\r\n",
    ] {
      send_expect(&mut stream, bad_control, SYNTAX_REPLY.as_bytes()).await?;
    }

    let auth = format!("AUTH {} {}\r\n", fx.resource, fx.token);
    send_expect(&mut stream, auth.as_bytes(), b"+OK\r\n").await?;

    // Current session dispatch routes PING with >1 args to the unsupported fallback.
    send_expect(&mut stream, b"PING a b\r\n", UNSUPPORTED_REPLY.as_bytes()).await?;
    send_expect(&mut stream, b"SELECT\r\n", SYNTAX_REPLY.as_bytes()).await?;
    send_expect(&mut stream, b"SELECT 0 1\r\n", SYNTAX_REPLY.as_bytes()).await?;
    send_expect(
      &mut stream,
      b"SELECT not-a-number\r\n",
      INTEGER_REPLY.as_bytes(),
    )
    .await?;
    send_expect(&mut stream, b"SELECT -1\r\n", INTEGER_REPLY.as_bytes()).await?;
    Ok(())
  })))
}

#[test]
fn ping_echoes_message_and_select_enforces_granted_db() -> TestResult {
  Runtime::new()?.block_on(bounded(run_session(7, async |addr, fx| {
    let mut stream = connect(addr).await?;
    let auth = format!("AUTH {} {}\r\n", fx.resource, fx.token);
    send_expect(&mut stream, auth.as_bytes(), b"+OK\r\n").await?;

    send_expect(&mut stream, b"PING\r\n", b"+PONG\r\n").await?;
    send_expect(
      &mut stream,
      &resp_cmd(&[b"PING", b"hello world"]),
      b"$11\r\nhello world\r\n",
    )
    .await?;
    send_expect(&mut stream, &resp_cmd(&[b"PING", b""]), b"$0\r\n\r\n").await?;

    send_expect(&mut stream, b"SELECT 7\r\n", b"+OK\r\n").await?;
    send_expect(&mut stream, b"SELECT 0\r\n", NOPERM_DB_REPLY.as_bytes()).await?;
    send_expect(&mut stream, b"SELECT 8\r\n", NOPERM_DB_REPLY.as_bytes()).await?;
    Ok(())
  })))
}
