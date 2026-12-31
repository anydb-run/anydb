//! End-to-end tests for `VK3_39`: `ECHO`, `QUIT`, `RESET`, and `CLIENT REPLY`.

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

const NOAUTH_REPLY: &[u8] = b"-NOAUTH Authentication required.\r\n";
const SYNTAX_REPLY: &[u8] = b"-ERR syntax error\r\n";
const RESET_REPLY: &[u8] = b"+RESET\r\n";
const OK_REPLY: &[u8] = b"+OK\r\n";
const PONG_REPLY: &[u8] = b"+PONG\r\n";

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
      label: "vk3-39",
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
    Either::Right(()) => Err("vk3_39 test timed out".into()),
  }
}

async fn run_session(scenario: impl AsyncFnOnce(SocketAddr, &Fixture) -> TestResult) -> TestResult {
  let fx = fixture().await?;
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
  assert_bytes(&got, expected)
}

async fn read_until_eof(stream: &mut TcpStream, expected: &[u8]) -> TestResult {
  let mut got = Vec::new();
  loop {
    let (read, buf) = stream.read(vec![0; 4096]).await;
    let read = read?;
    if read == 0 {
      break;
    }
    got.extend_from_slice(&buf[..read]);
  }
  assert_bytes(&got, expected)
}

fn assert_bytes(got: &[u8], expected: &[u8]) -> TestResult {
  if got != expected {
    return Err(
      format!(
        "unexpected wire bytes\nexpected: {:?}\nactual:   {:?}",
        String::from_utf8_lossy(expected),
        String::from_utf8_lossy(got)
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

fn auth_cmd(fx: &Fixture) -> Vec<u8> {
  format!("AUTH {} {}\r\n", fx.resource, fx.token).into_bytes()
}

fn hello_reply(proto: u8) -> String {
  let head = if proto == 3 { "%3\r\n" } else { "*6\r\n" };
  format!(
    "{head}$6\r\nserver\r\n$5\r\nanydb\r\n$5\r\nproto\r\n:{proto}\r\n$4\r\nrole\r\n$6\r\nmaster\r\n"
  )
}

#[test]
fn echo_checks_auth_arity_and_binary_safety() -> TestResult {
  Runtime::new()?.block_on(bounded(run_session(async |addr, fx| {
    let mut stream = connect(addr).await?;

    // Unauthenticated ECHO requires login before validating arity.
    send_expect(&mut stream, b"ECHO hi\r\n", NOAUTH_REPLY).await?;
    send_expect(&mut stream, b"ECHO\r\n", NOAUTH_REPLY).await?;

    send_expect(&mut stream, &auth_cmd(fx), OK_REPLY).await?;
    send_expect(&mut stream, b"ECHO\r\n", SYNTAX_REPLY).await?;
    send_expect(&mut stream, b"ECHO a b\r\n", SYNTAX_REPLY).await?;
    send_expect(&mut stream, &resp_cmd(&[b"ECHO", b""]), b"$0\r\n\r\n").await?;
    send_expect(
      &mut stream,
      &resp_cmd(&[b"eChO", b"hello\r\n\0world"]),
      b"$13\r\nhello\r\n\0world\r\n",
    )
    .await?;
    Ok(())
  })))
}

#[test]
fn client_reply_skip_and_consecutive_switches() -> TestResult {
  Runtime::new()?.block_on(bounded(run_session(async |addr, fx| {
    let mut stream = connect(addr).await?;

    // Unauthenticated CLIENT REPLY must fail with -NOAUTH and leave mode ON.
    send_expect(&mut stream, b"CLIENT REPLY SKIP\r\n", NOAUTH_REPLY).await?;
    send_expect(&mut stream, b"CLIENT REPLY FOO\r\n", NOAUTH_REPLY).await?;
    send_expect(&mut stream, b"PING\r\n", NOAUTH_REPLY).await?;

    send_expect(&mut stream, &auth_cmd(fx), OK_REPLY).await?;

    // Malformed CLIENT / CLIENT REPLY combinations.
    for bad in [
      b"CLIENT\r\n".as_slice(),
      b"CLIENT LIST\r\n".as_slice(),
      b"CLIENT REPLY\r\n".as_slice(),
      b"CLIENT REPLY INVALID\r\n".as_slice(),
      b"CLIENT REPLY ON extra\r\n".as_slice(),
    ] {
      send_expect(&mut stream, bad, SYNTAX_REPLY).await?;
    }

    // Core VK3_39 scenario: SKIP suppresses only the first of two PINGs.
    let mut batch = Vec::new();
    batch.extend_from_slice(b"CLIENT REPLY SKIP\r\nPING\r\nPING\r\n");
    send_expect(&mut stream, &batch, PONG_REPLY).await?;

    // Consecutive SKIPs still skip only the next non-CLIENT-REPLY command.
    batch.clear();
    batch.extend_from_slice(b"CLIENT REPLY SKIP\r\nclient reply skip\r\nPING\r\nPING\r\n");
    send_expect(&mut stream, &batch, PONG_REPLY).await?;

    // SKIP followed by a write preserves execution while suppressing +OK.
    batch.clear();
    batch.extend_from_slice(b"CLIENT REPLY SKIP\r\nSET p:skip1 v1\r\nGET p:skip1\r\n");
    send_expect(&mut stream, &batch, b"$2\r\nv1\r\n").await?;

    // SKIP followed by an error suppresses the error and restores ON.
    batch.clear();
    batch.extend_from_slice(b"CLIENT REPLY SKIP\r\nUNKNOWN\r\nPING\r\n");
    send_expect(&mut stream, &batch, PONG_REPLY).await?;

    // OFF -> OFF -> SKIP -> PING -> PING stays silent; ON emits +OK and restores replies.
    batch.clear();
    batch.extend_from_slice(
      b"CLIENT REPLY OFF\r\nCLIENT REPLY OFF\r\nSET p:off1 v2\r\nCLIENT REPLY SKIP\r\nPING\r\nPING\r\nCLIENT REPLY ON\r\nGET p:off1\r\n",
    );
    send_expect(&mut stream, &batch, b"+OK\r\n$2\r\nv2\r\n").await?;

    // SKIP -> ON cancels the pending skip and emits +OK.
    batch.clear();
    batch.extend_from_slice(b"CLIENT REPLY SKIP\r\nCLIENT REPLY ON\r\nPING\r\n");
    send_expect(&mut stream, &batch, b"+OK\r\n+PONG\r\n").await?;

    // SKIP -> OFF keeps suppressing subsequent commands until ON.
    batch.clear();
    batch.extend_from_slice(
      b"CLIENT REPLY SKIP\r\nCLIENT REPLY OFF\r\nPING\r\nCLIENT REPLY ON\r\nPING\r\n",
    );
    send_expect(&mut stream, &batch, b"+OK\r\n+PONG\r\n").await?;
    Ok(())
  })))
}

#[test]
fn quit_mid_pipeline_flushes_prior_and_skips_trailing() -> TestResult {
  Runtime::new()?.block_on(bounded(run_session(async |addr, fx| {
    // Authenticated mid-pipeline QUIT stops before the trailing SET.
    let mut stream = connect(addr).await?;
    send_expect(&mut stream, &auth_cmd(fx), OK_REPLY).await?;
    let pipeline = b"PING\r\nQUIT extra\r\nSET p:after_quit bad\r\n";
    stream.write_all(pipeline.to_vec()).await.0?;
    read_until_eof(&mut stream, b"+PONG\r\n+OK\r\n").await?;

    // QUIT under CLIENT REPLY OFF closes silently without running trailing SET.
    let mut stream = connect(addr).await?;
    send_expect(&mut stream, &auth_cmd(fx), OK_REPLY).await?;
    let pipeline = b"CLIENT REPLY OFF\r\nSET p:before_quit ok\r\nQUIT\r\nSET p:after_off bad\r\n";
    stream.write_all(pipeline.to_vec()).await.0?;
    read_until_eof(&mut stream, b"").await?;

    // QUIT under CLIENT REPLY SKIP closes silently without running trailing SET.
    let mut stream = connect(addr).await?;
    send_expect(&mut stream, &auth_cmd(fx), OK_REPLY).await?;
    let pipeline = b"CLIENT REPLY SKIP\r\nQUIT\r\nSET p:after_skip bad\r\n";
    stream.write_all(pipeline.to_vec()).await.0?;
    read_until_eof(&mut stream, b"").await?;

    // Unauthenticated QUIT is allowed (CMD_NO_AUTH).
    let mut stream = connect(addr).await?;
    stream.write_all(b"QUIT\r\n".to_vec()).await.0?;
    read_until_eof(&mut stream, OK_REPLY).await?;

    // Verify only the pre-QUIT write persisted.
    let mut stream = connect(addr).await?;
    send_expect(&mut stream, &auth_cmd(fx), OK_REPLY).await?;
    send_expect(&mut stream, b"GET p:before_quit\r\n", b"$2\r\nok\r\n").await?;
    send_expect(&mut stream, b"GET p:after_quit\r\n", b"$-1\r\n").await?;
    send_expect(&mut stream, b"GET p:after_off\r\n", b"$-1\r\n").await?;
    send_expect(&mut stream, b"GET p:after_skip\r\n", b"$-1\r\n").await?;
    Ok(())
  })))
}

#[test]
fn reset_restores_defaults_and_requires_reauth() -> TestResult {
  Runtime::new()?.block_on(bounded(run_session(async |addr, fx| {
    let mut stream = connect(addr).await?;

    // RESET works while unauthenticated and rejects extra arguments.
    send_expect(&mut stream, b"RESET extra\r\n", SYNTAX_REPLY).await?;
    send_expect(&mut stream, b"RESET\r\n", RESET_REPLY).await?;

    // Authenticate with RESP3 and store a key.
    let hello3 = format!("HELLO 3 AUTH {} {}\r\n", fx.resource, fx.token);
    send_expect(&mut stream, hello3.as_bytes(), hello_reply(3).as_bytes()).await?;
    send_expect(&mut stream, b"SET p:persist 1\r\n", OK_REPLY).await?;

    // Invalid RESET under OFF does not reset auth or reply mode.
    send_expect(
      &mut stream,
      b"CLIENT REPLY OFF\r\nRESET extra\r\nPING\r\nCLIENT REPLY ON\r\nPING\r\n",
      b"+OK\r\n+PONG\r\n",
    )
    .await?;

    // Valid RESET under OFF emits +RESET, clears reply suppression, and drops auth.
    send_expect(
      &mut stream,
      b"CLIENT REPLY OFF\r\nRESET\r\nPING\r\n",
      b"+RESET\r\n-NOAUTH Authentication required.\r\n",
    )
    .await?;

    // Re-authenticate with AUTH (defaulting to RESP2) and verify keyspace data remains.
    send_expect(&mut stream, &auth_cmd(fx), OK_REPLY).await?;
    send_expect(&mut stream, b"HELLO\r\n", hello_reply(2).as_bytes()).await?;
    send_expect(&mut stream, b"GET p:persist\r\n", b"$1\r\n1\r\n").await?;

    // Valid RESET under SKIP also emits +RESET and restores ON.
    send_expect(
      &mut stream,
      b"CLIENT REPLY SKIP\r\nRESET\r\nPING\r\n",
      b"+RESET\r\n-NOAUTH Authentication required.\r\n",
    )
    .await?;
    Ok(())
  })))
}
