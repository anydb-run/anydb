//! Live-connection revocation, privilege narrowing and command authorization.
use core::future::Future;
use std::{error::Error, net::SocketAddr, rc::Rc, time::Duration};

use anydb_base::OrgId;
use anydb_mock_kv::MemKvStore;
use anydb_spi_tenant::{
  ApiTokenIssueReq, ApiTokenIssued, ApiTokenRevokeReq, AuthSession, CapMask, TenantPlaneSpi,
  TriggerCtx, VALKEY_ALL, VALKEY_READ, VALKEY_WRITE, ValkeyOp,
};
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, ResourceId, TenantId};
use anydb_tenant::TenantPlane;
use anydb_valkey_engine::{
  replica::Receiver,
  wire::{Listeners, PlainAccept, ServeCfg, serve_listeners},
};
use anydb_valkey_repl::{ReplPos, ReplicaAction, ReplicaApply, SnapshotEntry, SnapshotValue};
use hio::{
  Either, Runtime,
  buf::{AsyncReadRent, WriteRentExt},
  select,
  tcp::{TcpStream, connect, listen},
  time::sleep,
};
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;

const NOAUTH: &str = "-NOAUTH Authentication required.\r\n";
const WRONGPASS: &str = "-WRONGPASS invalid resource or API token\r\n";
const NOPERM: &str = "-NOPERM access denied\r\n";
const REFRESH: Duration = Duration::from_millis(50);
const EXPIRED: Duration = Duration::from_millis(250);

#[derive(Clone)]
struct Fixture {
  store: MemKvStore,
  plane: Rc<TenantPlane<MemKvStore>>,
  resource: u64,
  resource_id: ResourceId,
  admin: PrincipalId,
  client: PrincipalId,
  token: String,
  credential_id: u64,
}

fn root_admin(admin: PrincipalId) -> AuthSession {
  AuthSession {
    tenant_id: TenantId::ROOT,
    principal_id: admin,
    engine_id: EngineId::PG,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  }
}

async fn new_principal(
  plane: &TenantPlane<MemKvStore>,
  admin: PrincipalId,
  name: &str,
  grant: CapMask,
) -> Result<PrincipalId, Box<dyn Error>> {
  let record = plane
    .create_principal(&root_admin(admin), name, grant)
    .await?;
  Ok(PrincipalId::new(record.principal_id).ok_or("invalid principal id")?)
}

async fn set_acl(
  plane: &TenantPlane<MemKvStore>,
  admin: PrincipalId,
  principal: PrincipalId,
  prefix: &[u8],
) -> TestResult {
  plane
    .valkey_control(
      TenantId::ROOT,
      admin,
      ValkeyOp::AclSet {
        principal,
        db: 0,
        prefix: prefix.to_vec(),
        mask: VALKEY_ALL,
      },
    )
    .await?;
  Ok(())
}

async fn issue_for(
  plane: &TenantPlane<MemKvStore>,
  admin: PrincipalId,
  principal: PrincipalId,
  resource: ResourceId,
  engine: EngineId,
  cap_mask: CapMask,
) -> Result<ApiTokenIssued, Box<dyn Error>> {
  Ok(
    plane
      .issue_api_token(ApiTokenIssueReq {
        tenant_id: TenantId::ROOT,
        caller_principal_id: admin,
        principal_id: Some(principal),
        caller_scope: None,
        caller_engine_mask: None,
        caller_resource_id: None,
        label: "client",
        engine_mask: EngineMask::one(engine).ok_or("missing engine mask")?,
        cap_mask,
        resource_id: Some(resource),
        expires_ms: None,
      })
      .await?,
  )
}

async fn fixture() -> Result<Fixture, Box<dyn Error>> {
  let store = MemKvStore::new();
  let plane = Rc::new(TenantPlane::new(store.clone())?);
  plane.bootstrap_root(EngineMask::ALL).await?;
  let admin = PrincipalId::new(1).ok_or("missing root admin")?;
  let resource = plane
    .valkey_control(TenantId::ROOT, admin, ValkeyOp::Enable)
    .await?;
  let client = new_principal(&plane, admin, "client", CapMask::from_raw(VALKEY_ALL)).await?;
  set_acl(&plane, admin, client, b"p:").await?;
  let issued = issue_for(
    &plane,
    admin,
    client,
    resource,
    EngineId::VALKEY,
    CapMask::from_raw(VALKEY_ALL),
  )
  .await?;
  Ok(Fixture {
    store,
    plane,
    resource: resource.get(),
    resource_id: resource,
    admin,
    client,
    token: issued.token,
    credential_id: issued.credential_id,
  })
}

async fn send_until(
  stream: &mut TcpStream,
  request: &str,
  until: &[u8],
) -> Result<String, Box<dyn Error>> {
  stream.write_all(request.as_bytes().to_vec()).await.0?;
  let mut replies = Vec::new();
  loop {
    if replies.windows(until.len()).any(|window| window == until) {
      break;
    }
    let (read, buf) = match select(stream.read(vec![0; 4096]), sleep(Duration::from_secs(2))).await
    {
      Either::Left(reply) => reply,
      Either::Right(()) => return Err("timed out waiting for Valkey reply".into()),
    };
    let read = read?;
    if read == 0 {
      break;
    }
    replies.extend_from_slice(&buf[..read]);
  }
  Ok(String::from_utf8(replies)?)
}

async fn expect(stream: &mut TcpStream, request: &str, expected: &str) -> TestResult {
  let reply = send_until(stream, request, expected.as_bytes()).await?;
  assert_eq!(reply, expected);
  Ok(())
}

async fn auth_ok(stream: &mut TcpStream, fixture: &Fixture) -> TestResult {
  let request = format!("AUTH {} {}\r\n", fixture.resource, fixture.token);
  expect(stream, &request, "+OK\r\n").await
}

async fn serve_client<F, Fut>(fixture: Fixture, refresh: Duration, run: F) -> TestResult
where
  F: FnOnce(SocketAddr) -> Fut,
  Fut: Future<Output = TestResult>,
{
  let listener = listen("127.0.0.1:0")?;
  let addr = listener.local_addr()?;
  let stop = AbortSource::new();
  let server_fixture = fixture.clone();
  let server = serve_listeners::<_, _, PlainAccept, TcpStream>(
    Listeners::new(listener, None, false, PlainAccept),
    Rc::clone(&server_fixture.plane),
    server_fixture.store.clone(),
    server_fixture.store.clone(),
    ServeCfg::new(1, 1000).with_refresh(refresh),
    stop.token(),
  );
  let client = async move {
    let result = run(addr).await;
    stop.abort();
    result
  };
  let test = async move {
    let (server, client) = hio::join(server, client).await;
    client?;
    server?;
    TestResult::Ok(())
  };
  match select(test, sleep(Duration::from_secs(10))).await {
    Either::Left(result) => result,
    Either::Right(()) => Err("Valkey auth revoke test timed out".into()),
  }
}

fn hello_master() -> String {
  String::from(
    "%3\r\n$6\r\nserver\r\n$5\r\nanydb\r\n$5\r\nproto\r\n:3\r\n\
     $4\r\nrole\r\n$6\r\nmaster\r\n",
  )
}

#[test]
fn auth_and_hello_auth_establish_and_failed_clears_identity() -> TestResult {
  Runtime::new()?.block_on(async {
    let fixture = fixture().await?;
    let client = fixture.clone();
    serve_client(fixture, Duration::from_secs(60), move |addr| async move {
      let mut stream = connect(addr).await?;
      expect(&mut stream, "GET p:x\r\n", NOAUTH).await?;
      auth_ok(&mut stream, &client).await?;
      expect(
        &mut stream,
        "SET p:x 1\r\nGET p:x\r\n",
        "+OK\r\n$1\r\n1\r\n",
      )
      .await?;
      let bad_auth = format!("AUTH {} wrong-token\r\nGET p:x\r\n", client.resource);
      let cleared = format!("{WRONGPASS}{NOAUTH}");
      expect(&mut stream, &bad_auth, &cleared).await?;
      let hello = format!("HELLO 3 AUTH {} {}\r\n", client.resource, client.token);
      let expected = hello_master();
      expect(&mut stream, &hello, &expected).await?;
      expect(&mut stream, "GET p:x\r\n", "$1\r\n1\r\n").await?;
      let bad_hello = format!(
        "HELLO 3 AUTH {} wrong-token\r\nGET p:x\r\n",
        client.resource
      );
      expect(&mut stream, &bad_hello, &cleared).await?;
      expect(&mut stream, "HELLO 2\r\n", NOAUTH).await?;
      TestResult::Ok(())
    })
    .await
  })
}

#[test]
fn revoked_acl_is_rejected_after_refresh_on_same_connection() -> TestResult {
  Runtime::new()?.block_on(async {
    let fixture = fixture().await?;
    let client = fixture.clone();
    serve_client(fixture, REFRESH, move |addr| async move {
      let mut stream = connect(addr).await?;
      auth_ok(&mut stream, &client).await?;
      expect(&mut stream, "GET p:x\r\n", "$-1\r\n").await?;
      client
        .plane
        .valkey_control(TenantId::ROOT, client.admin, ValkeyOp::AclRm(client.client))
        .await?;
      sleep(EXPIRED).await;
      let denied = format!("{NOAUTH}{NOAUTH}{NOAUTH}");
      expect(&mut stream, "GET p:x\r\nSET p:x y\r\nPING\r\n", &denied).await?;
      let reauth = format!("AUTH {} {}\r\n", client.resource, client.token);
      expect(&mut stream, &reauth, WRONGPASS).await?;
      TestResult::Ok(())
    })
    .await
  })
}

#[test]
fn narrowed_prefix_and_long_pipeline_use_new_scope() -> TestResult {
  Runtime::new()?.block_on(async {
    let fixture = fixture().await?;
    let client = fixture.clone();
    serve_client(fixture, REFRESH, move |addr| async move {
      let mut stream = connect(addr).await?;
      auth_ok(&mut stream, &client).await?;
      expect(&mut stream, "SET p:x 1\r\n", "+OK\r\n").await?;
      set_acl(&client.plane, client.admin, client.client, b"p:ok:").await?;
      sleep(EXPIRED).await;
      let request = concat!(
        "GET p:x\r\n",
        "GET p:ok:x\r\n",
        "SET p:ok:x 2\r\n",
        "SET p:x 3\r\n",
        "EVAL \"return redis.call('GET', KEYS[1])\" 1 p:x\r\n",
        "PING\r\n"
      );
      let reply = send_until(&mut stream, request, b"+PONG\r\n").await?;
      let expected = format!(
        "{NOPERM}$-1\r\n+OK\r\n\
         {NOPERM}-NOPERM key access denied\r\n+PONG\r\n"
      );
      assert_eq!(reply, expected);
      TestResult::Ok(())
    })
    .await
  })
}

#[test]
fn disabled_role_is_rejected_after_refresh_on_same_connection() -> TestResult {
  Runtime::new()?.block_on(async {
    let fixture = fixture().await?;
    let client = fixture.clone();
    serve_client(fixture, REFRESH, move |addr| async move {
      let mut stream = connect(addr).await?;
      auth_ok(&mut stream, &client).await?;
      expect(&mut stream, "GET p:x\r\n", "$-1\r\n").await?;
      client
        .plane
        .disable_principal(&root_admin(client.admin), client.client.get())
        .await?;
      sleep(EXPIRED).await;
      let denied = format!("{NOAUTH}{NOAUTH}{NOAUTH}");
      expect(&mut stream, "GET p:x\r\nSET p:x y\r\nPING\r\n", &denied).await?;
      let reauth = format!("AUTH {} {}\r\n", client.resource, client.token);
      expect(&mut stream, &reauth, WRONGPASS).await?;
      TestResult::Ok(())
    })
    .await
  })
}

#[test]
fn revoked_token_is_rejected_after_refresh_on_same_connection() -> TestResult {
  Runtime::new()?.block_on(async {
    let fixture = fixture().await?;
    let client = fixture.clone();
    serve_client(fixture, REFRESH, move |addr| async move {
      let mut stream = connect(addr).await?;
      auth_ok(&mut stream, &client).await?;
      expect(&mut stream, "GET p:x\r\n", "$-1\r\n").await?;
      assert!(
        client
          .plane
          .revoke_api_token(ApiTokenRevokeReq {
            tenant_id: TenantId::ROOT,
            caller_principal_id: client.admin,
            caller_scope: None,
            caller_engine_mask: None,
            caller_resource_id: None,
            credential_id: client.credential_id,
          })
          .await?
      );
      sleep(EXPIRED).await;
      let denied = format!("{NOAUTH}{NOAUTH}{NOAUTH}");
      expect(&mut stream, "GET p:x\r\nSET p:x y\r\nPING\r\n", &denied).await?;
      let reauth = format!("AUTH {} {}\r\n", client.resource, client.token);
      expect(&mut stream, &reauth, WRONGPASS).await?;
      TestResult::Ok(())
    })
    .await
  })
}

#[test]
fn replica_switch_enforces_read_only_after_refresh_for_pipelines_and_scripts() -> TestResult {
  Runtime::new()?.block_on(async {
    let fixture = fixture().await?;
    let org = OrgId::new(TenantId::ROOT.get());
    let source = "127.0.0.1:6380";
    let mut receiver = Receiver::open_for(&fixture.store, org, fixture.resource, source).await?;
    let pos = ReplPos::new([b'a'; 40], 10);
    receiver
      .apply(
        vec![
          ReplicaAction::FullResync(pos),
          ReplicaAction::Snapshot(SnapshotEntry {
            db_id: 0,
            key: b"p:x".to_vec(),
            value: SnapshotValue::String(b"replica".to_vec()),
            expire_at_ms: None,
          }),
          ReplicaAction::Streaming,
        ],
        10,
      )
      .await?;
    let client = fixture.clone();
    serve_client(fixture, REFRESH, move |addr| async move {
      let mut stream = connect(addr).await?;
      auth_ok(&mut stream, &client).await?;
      expect(&mut stream, "SET p:x live\r\n", "+OK\r\n").await?;
      client
        .plane
        .valkey_control(
          TenantId::ROOT,
          client.admin,
          ValkeyOp::ReplicaSet {
            host: String::from("127.0.0.1"),
            port: 6380,
            credential_id: None,
          },
        )
        .await?;
      sleep(EXPIRED).await;
      let request = concat!(
        "GET p:x\r\n",
        "SET p:x 2\r\n",
        "MSET p:a 1 p:b 2\r\n",
        "EVAL \"return redis.call('SET', KEYS[1], 'v')\" 1 p:x\r\n",
        "PING\r\n"
      );
      let reply = send_until(&mut stream, request, b"+PONG\r\n").await?;
      assert!(
        reply.starts_with(
          "$7\r\nreplica\r\n\
           -READONLY You can't write against a read only replica.\r\n\
           -READONLY You can't write against a read only replica.\r\n"
        ),
        "{reply}"
      );
      assert_eq!(reply.matches("READONLY").count(), 3, "{reply}");
      assert!(reply.ends_with("+PONG\r\n"), "{reply}");
      TestResult::Ok(())
    })
    .await
  })
}

#[test]
fn management_commands_are_rejected_on_authenticated_connection() -> TestResult {
  Runtime::new()?.block_on(async {
    let fixture = fixture().await?;
    let client = fixture.clone();
    serve_client(fixture, Duration::from_secs(60), move |addr| async move {
      let mut stream = connect(addr).await?;
      auth_ok(&mut stream, &client).await?;
      let request = concat!(
        "ACL SETUSER alice on\r\n",
        "CONFIG SET maxmemory 0\r\n",
        "REPLICAOF 127.0.0.1 6380\r\n",
        "SLAVEOF 127.0.0.1 6380\r\n",
        "PING\r\n"
      );
      let expected = concat!(
        "-ERR unsupported command\r\n",
        "-ERR unsupported command\r\n",
        "-ERR unsupported command\r\n",
        "-ERR unsupported command\r\n",
        "+PONG\r\n"
      );
      let reply = send_until(&mut stream, request, b"+PONG\r\n").await?;
      assert_eq!(reply, expected);
      TestResult::Ok(())
    })
    .await
  })
}

#[test]
fn unconfigured_or_mismatched_grants_default_deny_and_intersect() -> TestResult {
  Runtime::new()?.block_on(async {
    let fixture = fixture().await?;
    let plane = &fixture.plane;
    let admin = fixture.admin;
    let no_acl = new_principal(plane, admin, "no-acl", CapMask::from_raw(VALKEY_ALL)).await?;
    let no_acl_token = issue_for(
      plane,
      admin,
      no_acl,
      fixture.resource_id,
      EngineId::VALKEY,
      CapMask::from_raw(VALKEY_ALL),
    )
    .await?;
    let no_role = new_principal(plane, admin, "no-role", CapMask::EMPTY).await?;
    set_acl(plane, admin, no_role, b"p:").await?;
    let no_role_token = issue_for(
      plane,
      admin,
      no_role,
      fixture.resource_id,
      EngineId::VALKEY,
      CapMask::from_raw(VALKEY_ALL),
    )
    .await?;
    let empty_cap_token = issue_for(
      plane,
      admin,
      fixture.client,
      fixture.resource_id,
      EngineId::VALKEY,
      CapMask::EMPTY,
    )
    .await?;
    let wrong_resource = ResourceId::new(fixture.resource + 1).ok_or("resource id")?;
    let wrong_resource_token = issue_for(
      plane,
      admin,
      fixture.client,
      wrong_resource,
      EngineId::VALKEY,
      CapMask::from_raw(VALKEY_ALL),
    )
    .await?;
    let wrong_engine_token = issue_for(
      plane,
      admin,
      fixture.client,
      fixture.resource_id,
      EngineId::PG,
      CapMask::from_raw(VALKEY_ALL),
    )
    .await?;
    let reader = new_principal(plane, admin, "reader", CapMask::from_raw(VALKEY_READ)).await?;
    set_acl(plane, admin, reader, b"p:").await?;
    let reader_token = issue_for(
      plane,
      admin,
      reader,
      fixture.resource_id,
      EngineId::VALKEY,
      CapMask::from_raw(VALKEY_ALL),
    )
    .await?;
    let writer = new_principal(plane, admin, "writer", CapMask::from_raw(VALKEY_ALL)).await?;
    set_acl(plane, admin, writer, b"p:").await?;
    let writer_token = issue_for(
      plane,
      admin,
      writer,
      fixture.resource_id,
      EngineId::VALKEY,
      CapMask::from_raw(VALKEY_WRITE),
    )
    .await?;
    let client = fixture.clone();
    serve_client(fixture, Duration::from_secs(60), move |addr| async move {
      let mut stream = connect(addr).await?;
      let cleared = format!("{WRONGPASS}{NOAUTH}");
      for token in [
        &no_acl_token.token,
        &no_role_token.token,
        &empty_cap_token.token,
        &wrong_resource_token.token,
        &wrong_engine_token.token,
      ] {
        let request = format!("AUTH {} {token}\r\nGET p:x\r\n", client.resource);
        expect(&mut stream, &request, &cleared).await?;
      }
      let reader_auth = format!("AUTH {} {}\r\n", client.resource, reader_token.token);
      expect(&mut stream, &reader_auth, "+OK\r\n").await?;
      let reader_request = concat!(
        "GET p:x\r\n",
        "SET p:x 1\r\n",
        "EVAL \"return 1\" 0\r\n",
        "PING\r\n"
      );
      let reply = send_until(&mut stream, reader_request, b"+PONG\r\n").await?;
      assert!(reply.starts_with("$-1\r\n"), "{reply}");
      assert!(reply.contains("NOPERM access denied"), "{reply}");
      assert!(reply.contains("NOPERM script access denied"), "{reply}");
      assert!(reply.ends_with("+PONG\r\n"), "{reply}");
      let writer_auth = format!("AUTH {} {}\r\n", client.resource, writer_token.token);
      expect(&mut stream, &writer_auth, "+OK\r\n").await?;
      expect(&mut stream, "GET p:x\r\n", NOPERM).await?;
      TestResult::Ok(())
    })
    .await
  })
}
