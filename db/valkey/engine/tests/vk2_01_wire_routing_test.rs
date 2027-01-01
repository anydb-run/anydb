//! Regression tests for `VK2_01`: unified static command routing (`CmdDesc`,
//! `ConnClass`, `may_yield`, pre-bound `CommandSpec`) and fragmented half-packet
//! zero-allocation wire decoding.

use core::{future::Future, time::Duration};
use std::{error::Error, net::SocketAddr, rc::Rc};

use anydb_mock_kv::MemKvStore;
use anydb_spi_tenant::{ApiTokenIssueReq, CapMask, TenantPlaneSpi, VALKEY_ALL, ValkeyOp};
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, TenantId};
use anydb_tenant::TenantPlane;
use anydb_valkey_engine::{
  cmd::{CmdId, ConnClass, ResolveErr, WireRoute, commands, conn_class, resolve_wire},
  wire::{ServeCfg, serve},
};
use anydb_valkey_proto::{MAX_AGGREGATE_LEN, MAX_BULK_LEN, command_spec};
use hio::{
  Either, Runtime,
  buf::{AsyncReadRent, WriteRentExt},
  select,
  tcp::{TcpStream, connect, listen},
  time::sleep,
};
use hio_sync::AbortSource;
use ihash::{HashSet, HashSetExt};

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
      label: "vk2-01",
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
    Either::Right(()) => Err("vk2_01 test timed out".into()),
  }
}

async fn run_server(scenario: impl AsyncFnOnce(SocketAddr, &Fixture) -> TestResult) -> TestResult {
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

async fn read_exact(stream: &mut TcpStream, expected: &[u8]) -> TestResult {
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
        "wire reply mismatch\nexpected: {:?}\nactual:   {:?}",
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

#[test]
fn unified_cmd_desc_binds_spec_conn_class_no_txn_and_may_yield() {
  let expected_yield = [
    CmdId::Blmove,
    CmdId::Blmpop,
    CmdId::Blpop,
    CmdId::Brpop,
    CmdId::Brpoplpush,
    CmdId::Bzmpop,
    CmdId::Bzpopmax,
    CmdId::Bzpopmin,
    CmdId::DbSize,
    CmdId::Eval,
    CmdId::EvalRo,
    CmdId::EvalSha,
    CmdId::EvalShaRo,
    CmdId::Exec,
    CmdId::Fcall,
    CmdId::FcallRo,
    CmdId::FlushDb,
    CmdId::FunctionDelete,
    CmdId::FunctionDump,
    CmdId::FunctionFlush,
    CmdId::FunctionHelp,
    CmdId::FunctionKill,
    CmdId::FunctionList,
    CmdId::FunctionLoad,
    CmdId::FunctionRestore,
    CmdId::FunctionStats,
    CmdId::Info,
    CmdId::Keys,
    CmdId::RandomKey,
    CmdId::Scan,
    CmdId::ScriptExists,
    CmdId::ScriptFlush,
    CmdId::ScriptHelp,
    CmdId::ScriptKill,
    CmdId::ScriptLoad,
    CmdId::ScriptShow,
    CmdId::Watch,
    CmdId::Xread,
    CmdId::XreadGroup,
  ];
  let mut yield_set = HashSet::new();
  for id in expected_yield {
    yield_set.insert(id);
  }

  for desc in commands() {
    assert_eq!(desc.conn_class(), ConnClass::Session);
    let bound = desc.spec();
    assert_eq!(
      bound,
      command_spec(desc.name),
      "spec mismatch for {:?}",
      desc.name
    );
    assert_eq!(
      desc.may_yield(),
      yield_set.contains(&desc.id),
      "may_yield mismatch for {:?}",
      desc.name
    );
  }

  assert!(
    matches!(
      resolve_wire(b"get", None, 1),
      WireRoute::Session(Ok(r)) if r.desc.flags.is_no_txn() && !r.desc.may_yield()
    ),
    "GET must bind NO_TXN and !may_yield in one lookup"
  );
  assert!(
    matches!(
      resolve_wire(b"set", None, 2),
      WireRoute::Session(Ok(r)) if !r.desc.flags.is_no_txn() && !r.desc.may_yield()
    ),
    "SET must not set NO_TXN or may_yield"
  );
  assert!(
    matches!(
      resolve_wire(b"bLpOp", None, 2),
      WireRoute::Session(Ok(r)) if r.desc.id == CmdId::Blpop && r.desc.may_yield()
    ),
    "BLPOP must bind may_yield case-insensitively"
  );
}

#[test]
fn single_lookup_wire_routing_handles_case_insensitive_conn_and_containers() {
  for (name, expected) in [
    (b"aUtH".as_slice(), ConnClass::Auth),
    (b"HeLlO", ConnClass::Hello),
    (b"qUiT", ConnClass::Quit),
    (b"ReSeT", ConnClass::Reset),
    (b"eChO", ConnClass::Echo),
    (b"cLiEnT", ConnClass::Client),
    (b"sUbScRiBe", ConnClass::PubSub),
    (b"uNsUbScRiBe", ConnClass::PubSub),
    (b"pSuBsCrIbE", ConnClass::PubSub),
    (b"pUnSuBsCrIbE", ConnClass::PubSub),
    (b"pUbLiSh", ConnClass::PubSub),
    (b"pUbSuB", ConnClass::PubSub),
  ] {
    assert_eq!(conn_class(name), Some(expected), "conn_class({name:?})");
    assert_eq!(
      resolve_wire(name, None, 0),
      WireRoute::Conn(expected),
      "resolve_wire({name:?})"
    );
  }

  assert_eq!(conn_class(b"GET"), None);
  assert_eq!(conn_class(b"PING"), None);
  assert_eq!(conn_class(b""), None);
  assert_eq!(conn_class(b"123"), None);

  assert!(matches!(
    resolve_wire(b"cOmMaNd", Some(b"cOuNt"), 1),
    WireRoute::Session(Ok(r)) if r.desc.id == CmdId::CommandCount
  ));
  assert!(matches!(
    resolve_wire(b"sCrIpT", Some(b"lOaD"), 2),
    WireRoute::Session(Ok(r)) if r.desc.id == CmdId::ScriptLoad && r.desc.may_yield()
  ));
  assert!(matches!(
    resolve_wire(b"fUnCtIoN", Some(b"lIsT"), 1),
    WireRoute::Session(Ok(r)) if r.desc.id == CmdId::FunctionList && r.desc.may_yield()
  ));
  assert_eq!(
    resolve_wire(b"SCRIPT|LOAD", None, 1),
    WireRoute::Session(Err(ResolveErr::Unsupported))
  );
}

#[test]
fn fragmented_half_packets_and_case_insensitive_conn_routing_over_tcp() -> TestResult {
  Runtime::new()?.block_on(bounded(run_server(async |addr, fx| {
    let mut stream = connect(addr).await?;

    // Case-insensitive HELLO 3 AUTH + SETNAME + pipelined SET/GET split mid-header,
    // mid-bulk-length, mid-bulk-payload, and mid-CRLF across separate TCP writes.
    let mut wire = Vec::new();
    wire.extend_from_slice(&resp_cmd(&[
      b"hElLo",
      b"3",
      b"aUtH",
      fx.resource.to_string().as_bytes(),
      fx.token.as_bytes(),
      b"sEtNaMe",
      b"vk2_worker",
    ]));
    wire.extend_from_slice(&resp_cmd(&[b"sEt", b"p:frag", b"hello_world"]));
    wire.extend_from_slice(&resp_cmd(&[b"cLiEnT", b"gEtNaMe"]));
    wire.extend_from_slice(&resp_cmd(&[b"cLiEnT", b"rEpLy", b"sKiP"]));
    wire.extend_from_slice(&resp_cmd(&[b"pInG"]));
    wire.extend_from_slice(&resp_cmd(&[b"gEt", b"p:frag"]));
    // >8-arg MSET exercises overflow slot reuse across fragmented reads.
    wire.extend_from_slice(&resp_cmd(&[
      b"mSeT", b"p:a1", b"1", b"p:a2", b"2", b"p:a3", b"3", b"p:a4", b"4", b"p:a5", b"5",
    ]));
    wire.extend_from_slice(&resp_cmd(&[b"eChO", b"bin\0ok"]));
    wire.extend_from_slice(&resp_cmd(&[b"rEsEt"]));
    wire.extend_from_slice(&resp_cmd(&[b"gEt", b"p:a5"]));
    wire.extend_from_slice(&resp_cmd(&[b"qUiT"]));

    // Deliberately split at small prime chunk sizes so frames break mid-header,
    // mid-bulk-length, mid-bulk, and mid-CRLF.
    let mut pos = 0;
    let steps = [2_usize, 3, 5, 7, 11, 13, 17];
    let mut step_idx = 0;
    while pos < wire.len() {
      let step = steps[step_idx % steps.len()];
      step_idx += 1;
      let end = (pos + step).min(wire.len());
      stream.write_all(wire[pos..end].to_vec()).await.0?;
      pos = end;
      sleep(Duration::from_millis(1)).await;
    }

    let mut expected = Vec::new();
    expected.extend_from_slice(
      b"%3\r\n$6\r\nserver\r\n$5\r\nanydb\r\n$5\r\nproto\r\n:3\r\n$4\r\nrole\r\n$6\r\nmaster\r\n",
    );
    expected.extend_from_slice(b"+OK\r\n");
    expected.extend_from_slice(b"$10\r\nvk2_worker\r\n");
    // CLIENT REPLY SKIP emits nothing and skips PING, so GET p:frag comes next.
    expected.extend_from_slice(b"$11\r\nhello_world\r\n");
    expected.extend_from_slice(b"+OK\r\n");
    expected.extend_from_slice(b"$6\r\nbin\0ok\r\n");
    expected.extend_from_slice(b"+RESET\r\n");
    expected.extend_from_slice(b"-NOAUTH Authentication required.\r\n");
    expected.extend_from_slice(b"+OK\r\n");

    read_exact(&mut stream, &expected).await
  })))
}

#[test]
fn malformed_lengths_close_connection_without_affecting_peers() -> TestResult {
  Runtime::new()?.block_on(bounded(run_server(async |addr, fx| {
    let bad_agg = format!("*{}\r\n", MAX_AGGREGATE_LEN + 1);
    let bad_bulk = format!("*1\r\n${}\r\n", MAX_BULK_LEN + 1);
    let cases: &[&[u8]] = &[
      b"*-2\r\n",
      bad_agg.as_bytes(),
      bad_bulk.as_bytes(),
      b"*1\r\n$3\r\nGETxy",
      b"*1\r\n:42\r\n",
    ];
    for bad in cases {
      let mut stream = connect(addr).await?;
      stream.write_all(bad.to_vec()).await.0?;
      let (n, _) = stream.read(vec![0; 64]).await;
      assert_eq!(n?, 0, "malformed wire frame must close connection: {bad:?}");
    }

    let mut healthy = connect(addr).await?;
    let auth = format!("aUtH {} {}\r\n", fx.resource, fx.token);
    healthy.write_all(auth.into_bytes()).await.0?;
    read_exact(&mut healthy, b"+OK\r\n").await?;
    healthy.write_all(b"pInG\r\n".as_slice()).await.0?;
    read_exact(&mut healthy, b"+PONG\r\n").await
  })))
}
