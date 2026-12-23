//! Contract conformance suite for `app/embed`'s `anydb_spi_proto` and `anydb_spi_net` bridge.

use std::{
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
  str::from_utf8,
  time::Duration,
};

use anydb::{PgProtocolServer, PgServerModule, module_desc, server_module_set};
use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_mock_net::conformance::check_protocol_server_spi;
use anydb_mock_proto::conformance::check_server_module_set;
use anydb_net::{
  CoreHookAdapter, NetListener, NetTcpStream, NetUdsStream, Shutdown, SpiCoreServer,
};
use anydb_pg_engine::{
  AnyDbConfig, EngineCtx, PgModule, cdc_feed::BackgroundCdcFeed,
};
use anydb_pg_net::NetCfg;
use anydb_pg_proto::{
  ClientExchange, FeMessage, SaslInitialResponse, SaslResponse, ServerSecret,
};
use anydb_pg_server::ServerCfg;
use anydb_spi_net::RawConn as SpiRawConn;
use anydb_spi_proto::{ServerModule, ServerModuleSet};
use anydb_spi_type::EngineId;
use hio::{current_net_core, net::NetCore, spawn_local, tcp::TcpStream};
use hio_buf::{ReadRentExt, WriteRentExt};
use hio_conn::{CoreCfg, ListenerCfg};
use hio_exec::timeout;

fn startup_packet() -> Vec<u8> {
  let mut body = Vec::new();
  body.extend_from_slice(&196_608_u32.to_be_bytes());
  body.extend_from_slice(b"user\0postgres\0database\0postgres\0\0");
  let len = u32::try_from(body.len() + 4).expect("startup length");
  let mut pkt = len.to_be_bytes().to_vec();
  pkt.extend_from_slice(&body);
  pkt
}

async fn send_fe(stream: &mut TcpStream, msg: &FeMessage<'_>) -> Result<(), Box<str>> {
  let mut raw = Vec::new();
  msg
    .encode(&mut raw)
    .map_err(|err| Box::<str>::from(format!("encode fe message failed: {err}")))?;
  let (res, _) = stream.write_all(raw).await;
  res.map_err(|err| Box::<str>::from(format!("write fe message failed: {err}")))
}

async fn read_be_frame(stream: &mut TcpStream) -> Result<(u8, Vec<u8>), Box<str>> {
  let (res, head) = stream.read_exact(vec![0_u8; 5]).await;
  res.map_err(|err| Box::<str>::from(format!("read frame header failed: {err}")))?;
  let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
  let body_len = len
    .checked_sub(4)
    .ok_or_else(|| Box::<str>::from(format!("invalid backend frame length {len}")))?;
  let (res, body) = stream.read_exact(vec![0_u8; body_len]).await;
  res.map_err(|err| Box::<str>::from(format!("read frame body failed: {err}")))?;
  Ok((head[0], body))
}

async fn setup_real_pg_server() -> Result<PgProtocolServer<ScopedMemKvStore, BackgroundCdcFeed>, Box<str>> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let keyspace = cluster
    .register_keyspace(&cfg.keyspace)
    .map_err(|err| Box::<str>::from(err.to_string()))?;
  let engine = Rc::new(
    EngineCtx::from_backend_with_keyspace(cluster.scoped(keyspace.clone()), keyspace, &cfg)
      .map_err(|err| Box::<str>::from(err.to_string()))?,
  );
  let (_, _, mut role) = engine
    .seed("demo", "postgres", "postgres", TimeoutCeiling::default())
    .await
    .map_err(|err| Box::<str>::from(err.to_string()))?;
  let secret = ServerSecret::from_password(b"secret", b"anydb-salt", 4096)
    .map_err(|err| Box::<str>::from(err.to_string()))?;
  role.scram_verifier = Some(secret.encode().into_bytes());
  engine
    .alter_role(&role)
    .await
    .map_err(|err| Box::<str>::from(err.to_string()))?;
  let server_cfg = ServerCfg {
    default_org: Some("demo".into()),
    idle_park_delay: Duration::from_millis(5),
    ..ServerCfg::default()
  };
  PgServerModule::open_protocol_server::<ScopedMemKvStore, BackgroundCdcFeed>(
    engine,
    0,
    Some("demo"),
    server_cfg,
    NetCfg::default(),
  )
  .map_err(|err| Box::<str>::from(err.to_string()))
}

async fn run_pg_client_roundtrip(
  core: NetCore,
  addr: SocketAddr,
) -> Result<(), Box<str>> {
  let mut client = TcpStream::connect(core, addr)
    .await
    .map_err(|err| Box::<str>::from(format!("client connect failed: {err}")))?;
  let (res, _) = client.write_all(startup_packet()).await;
  res.map_err(|err| Box::<str>::from(format!("write startup failed: {err}")))?;

  let mut exchange: Option<ClientExchange> = None;
  loop {
    let (tag, body) = read_be_frame(&mut client).await?;
    match tag {
      b'R' => {
        if body.len() < 4 {
          return Err(Box::from("truncated authentication frame"));
        }
        let code = i32::from_be_bytes([body[0], body[1], body[2], body[3]]);
        match code {
          10 => {
            let scram = ClientExchange::new("postgres", "secret")
              .map_err(|err| Box::<str>::from(err.to_string()))?;
            let first = scram.first();
            send_fe(
              &mut client,
              &FeMessage::SaslInitialResponse(SaslInitialResponse {
                mechanism: "SCRAM-SHA-256",
                data: Some(first.as_bytes()),
              }),
            )
            .await?;
            exchange = Some(scram);
          }
          11 => {
            let text = from_utf8(&body[4..]).map_err(|err| Box::<str>::from(err.to_string()))?;
            let scram = exchange
              .as_mut()
              .ok_or_else(|| Box::<str>::from("missing SCRAM exchange"))?;
            let final_msg = scram
              .final_message(text)
              .map_err(|err| Box::<str>::from(err.to_string()))?;
            send_fe(
              &mut client,
              &FeMessage::SaslResponse(SaslResponse {
                data: final_msg.as_bytes(),
              }),
            )
            .await?;
          }
          12 => {
            let text = from_utf8(&body[4..]).map_err(|err| Box::<str>::from(err.to_string()))?;
            exchange
              .as_mut()
              .ok_or_else(|| Box::<str>::from("missing SCRAM exchange"))?
              .verify_server_final(text)
              .map_err(|err| Box::<str>::from(err.to_string()))?;
          }
          0 => {}
          other => return Err(Box::from(format!("unexpected auth code {other}"))),
        }
      }
      b'E' => {
        return Err(Box::from(format!(
          "server error during startup: {}",
          String::from_utf8_lossy(&body)
        )));
      }
      b'Z' => break,
      _ => {}
    }
  }

  send_fe(&mut client, &FeMessage::Query { query: "SELECT 1" }).await?;
  let mut saw_row = false;
  loop {
    let (tag, body) = read_be_frame(&mut client).await?;
    match tag {
      b'D' => saw_row = true,
      b'E' => {
        return Err(Box::from(format!(
          "server error on SELECT 1: {}",
          String::from_utf8_lossy(&body)
        )));
      }
      b'Z' => break,
      _ => {}
    }
  }
  if !saw_row {
    return Err(Box::from("SELECT 1 produced no DataRow"));
  }

  send_fe(&mut client, &FeMessage::Terminate).await?;
  Ok(())
}

#[test]
fn pg_server_module_set_passes_proto_conformance() {
  let set = server_module_set();
  let expected_schemas = PgModule.static_schema_li().len();
  assert_eq!(expected_schemas, 1);
  check_server_module_set(&set, EngineId::PG, EngineId::VALKEY, 1, expected_schemas)
    .expect("pg server module set conformance");
  check_server_module_set(&set, EngineId::PG, EngineId::S3, 1, expected_schemas)
    .expect("pg server module set excludes s3");

  let desc_li = set.desc_li();
  let expected = module_desc::<PgModule>();
  assert_eq!(desc_li.len(), 1);
  assert_eq!(desc_li[0].engine, EngineId::PG);
  assert_eq!(desc_li[0].name, expected.keyspace_suffix);
  assert_eq!(desc_li[0].conf_key, "pg");
  assert_eq!(desc_li[0].default_port, expected.default_port);
  assert_eq!(PgServerModule.desc(), desc_li[0]);
}

#[hio::test]
async fn pg_protocol_server_spi_executes_check_and_listener_smoke() -> Result<(), Box<str>> {
  let core = current_net_core();
  let listener = hio_conn::NetListener::bind_tcp(
    core.clone(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(|err| Box::<str>::from(err.to_string()))?;
  let addr = listener
    .tcp_addr()
    .map_err(|err| Box::<str>::from(err.to_string()))?;
  let server = setup_real_pg_server().await?;

  let client_task = spawn_local(run_pg_client_roundtrip(core.clone(), addr));
  let accepted = timeout(Duration::from_secs(2), listener.accept_raw())
    .await
    .map_err(|_| Box::<str>::from("accept timed out"))?
    .map_err(|err| Box::<str>::from(err.to_string()))?;
  let raw = match accepted {
    hio_conn::RawConn::Tcp(stream, peer) => {
      SpiRawConn::Tcp(NetTcpStream::new(stream), peer)
    }
    hio_conn::RawConn::Uds(stream) => SpiRawConn::Uds(NetUdsStream::new(stream)),
  };

  check_protocol_server_spi(&server, raw, async move {
    client_task
      .await
      .map_err(|err| Box::<str>::from(err.to_string()))?
  })
  .await?;

  // Also smoke test live `SpiCoreServer` + `CoreHookAdapter` listener serving `SELECT 1`.
  let net_listener = NetListener::bind_tcp(
    core.clone(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(|err| Box::<str>::from(err.to_string()))?;
  let srv_addr = net_listener
    .tcp_addr()
    .map_err(|err| Box::<str>::from(err.to_string()))?;
  let stop = Shutdown::new();
  let hook = CoreHookAdapter::with_shutdown(0, stop.clone());
  let gate = Rc::clone(hook.gate());
  let drv = SpiCoreServer::build(0, net_listener, server, hook, CoreCfg::default(), stop.clone())
    .map_err(|err| Box::<str>::from(err.to_string()))?;
  let srv_task = spawn_local(async move { drv.run().await });

  run_pg_client_roundtrip(core, srv_addr).await?;
  for _ in 0..200 {
    if gate.active_cnt() == 0 {
      break;
    }
    hio_exec::sleep(Duration::from_millis(5)).await;
  }
  assert_eq!(gate.active_cnt(), 0);
  stop.trigger();
  timeout(Duration::from_secs(2), srv_task)
    .await
    .map_err(|_| Box::<str>::from("listener shutdown timed out"))?
    .map_err(|err| Box::<str>::from(err.to_string()))?
    .map_err(|err| Box::<str>::from(err.to_string()))?;
  Ok(())
}
