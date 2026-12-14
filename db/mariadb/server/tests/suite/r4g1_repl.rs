//! Replication base-sink regression tests of the r4g1 card.
//!
//! Covers the demand-driven applier pump lifecycle (an idle start holds no
//! task and wakes no timer, `START`/`STOP SLAVE` coordinate purely through the
//! durable slot row and the subscription lease) plus the `MSV2` slot row codec
//! and the shared lexical scanning of replication control statements.

use core::time::Duration;
use std::{
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Instant,
};

use anydb_base::{EngineKind, TimeoutBudget};
use anydb_catalog::{repl_slot_key, sub_lease_key};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_mariadb_proto::{AuthPlugin, ColumnDefinition41, ErrPacket};
use anydb_mariadb_server::{MariaDbAuthPlane, MariaDbServer, engine::MariaDbEngine};
use anydb_net::{ListenerCfg, NetListener, Shutdown};
use anydb_tenant::TiKvTenantStore;
use hio::{current_net_core, spawn_local, time::sleep};
use hio_sync::AbortSource;

use crate::support::{
  client::{Client, LoginOpt, result_row},
  harness,
  snapshot::{DATABASE, Identity, PASSWORD, USER},
};

/// Subscription slot of the server under test; mirrors `module::repl::SLOT_ID`.
const SLOT: u64 = 1;
/// Window that exceeds the legacy 200 ms idle poll of the removed applier loop.
const IDLE_PROBE: Duration = Duration::from_millis(450);
/// Upper bound for waiting until a failed pump has released its lease.
const FAILURE_WINDOW: Duration = Duration::from_secs(3);
/// Upper bound for waiting until a cancelled pump has released its lease.
///
/// The pump only observes `STOP SLAVE` at its next lease renewal boundary, so
/// the wait must cover one full renewal period of the subscription lease.
const CANCEL_WINDOW: Duration = Duration::from_secs(8);

/// One running listener sharing its mock storage with the test.
pub(crate) struct ReplFixture {
  /// Loopback address of the listener.
  pub(crate) addr: SocketAddr,
  /// Shutdown latch of the listener.
  pub(crate) stop: Shutdown,
  /// Login plane of the listener.
  pub(crate) auth: Rc<MariaDbAuthPlane<MockTiKvClient>>,
  /// Shared simulator cluster backing the engine.
  pub(crate) cluster: MockCluster,
  /// Codec turning logical keys into their physical storage form.
  pub(crate) codec: KeyspaceCodec,
}

impl ReplFixture {
  /// Latest committed value of one logical storage key.
  pub(crate) fn stored(&self, key: &[u8]) -> Option<Vec<u8>> {
    self
      .cluster
      .get_value(&self.codec.pack_key(key), self.cluster.tso_one())
  }

  /// Physical storage value of one durable slot row.
  pub(crate) fn slot_row(&self, tenant_id: u64, db_id: u64) -> Option<Vec<u8>> {
    self.stored(&repl_slot_key(tenant_id, db_id, SLOT))
  }

  /// Physical storage value of one subscription lease.
  pub(crate) fn lease_row(&self, tenant_id: u64, db_id: u64) -> Option<Vec<u8>> {
    self.stored(&sub_lease_key(tenant_id, db_id, SLOT))
  }

  /// Durable `log_pos` of the slot row at its fixed big-endian wire offset.
  pub(crate) fn slot_pos(&self, tenant_id: u64, db_id: u64) -> Option<u32> {
    let raw = self.slot_row(tenant_id, db_id)?;
    let raw = raw.get(11..15)?;
    Some(u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]))
  }

  /// Durable binlog file of the slot row, skipping host, user and password.
  pub(crate) fn slot_file(&self, tenant_id: u64, db_id: u64) -> Option<String> {
    let raw = self.slot_row(tenant_id, db_id)?;
    let mut at = 31_usize;
    for _ in 0..3 {
      let len = usize::try_from(u32::from_be_bytes(raw.get(at..at + 4)?.try_into().ok()?)).ok()?;
      at = at.checked_add(4)?.checked_add(len)?;
    }
    let len = usize::try_from(u32::from_be_bytes(raw.get(at..at + 4)?.try_into().ok()?)).ok()?;
    let start = at.checked_add(4)?;
    String::from_utf8(raw.get(start..start.checked_add(len)?)?.to_vec()).ok()
  }

  /// Tenant and database identifiers of the test account.
  pub(crate) async fn slot_owner(&self) -> (u64, u64) {
    let source = AbortSource::new();
    let req = EngineLoginReq {
      engine: EngineKind::MariaDb,
      role_name: USER,
      database_name: DATABASE,
      tenant_hint: Some("acme"),
      sni_host: None,
      is_tls: false,
      default_tenant: None,
    };
    let lookup = self
      .auth
      .resolve_auth(&req, TimeoutBudget::empty(), &source.token())
      .await
      .expect("account lookup");
    (
      lookup.auth.identity.tenant_id.get(),
      lookup.auth.identity.db_id.get(),
    )
  }
}

impl Drop for ReplFixture {
  fn drop(&mut self) {
    self.stop.trigger();
  }
}

/// Builds one plaintext login option.
pub(crate) fn opt() -> LoginOpt<'static> {
  LoginOpt {
    user: USER,
    db: DATABASE,
    password: PASSWORD,
    claim: None,
    claim_name: None,
    tenant_attr: Some("acme"),
    is_tls: false,
  }
}

/// Binds one listener that accepts connections and stalls them forever.
///
/// The stalled sockets keep a replication pump waiting for the master
/// greeting, which is the state a `STOP SLAVE` must cancel and release.
async fn stall_master() -> SocketAddr {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .expect("master listener");
  let addr = listener.tcp_addr().expect("master address");
  spawn_local(async move {
    let mut held = Vec::new();
    while let Ok(conn) = listener.accept_raw().await {
      held.push(conn);
    }
  });
  addr
}

/// Native errno of one error frame list.
fn errno(frame_li: &[Vec<u8>]) -> Option<u16> {
  frame_li
    .first()
    .filter(|frame| frame.first() == Some(&0xff))
    .map(|frame| ErrPacket::decode(frame).expect("error packet").code)
}

/// Renders `SHOW SLAVE STATUS` as column-name and value pairs of the first row.
///
/// An empty result means the server holds no subscriber slot row.
pub(crate) async fn slave_status(client: &mut Client) -> Vec<(String, Option<String>)> {
  let frame_li = client.query("SHOW SLAVE STATUS").await.expect("status");
  let row_li = result_row(frame_li.clone(), false);
  let Some(row) = row_li.into_iter().next() else {
    return Vec::new();
  };
  let column_cnt = usize::from(frame_li.first().expect("column count")[0]);
  let name_li: Vec<String> = frame_li[1..=column_cnt]
    .iter()
    .map(|frame| {
      String::from_utf8_lossy(ColumnDefinition41::decode(frame).expect("column def").name)
        .into_owned()
    })
    .collect();
  name_li
    .into_iter()
    .zip(row)
    .map(|(name, value)| {
      (
        name,
        value.map(|raw| String::from_utf8_lossy(&raw).into_owned()),
      )
    })
    .collect()
}

/// Cell of one rendered status row by column name.
pub(crate) fn cell(row: &[(String, Option<String>)], name: &str) -> String {
  row
    .iter()
    .find(|(column, _)| column == name)
    .and_then(|(_, value)| value.clone())
    .unwrap_or_default()
}

/// Polls `probe` until it returns `true` or `window` elapses.
pub(crate) async fn until(probe: impl Fn() -> bool, window: Duration) -> bool {
  let deadline = Instant::now() + window;
  while Instant::now() < deadline {
    if probe() {
      return true;
    }
    sleep(Duration::from_millis(50)).await;
  }
  probe()
}

/// Spawns one listener whose storage engine owns a fresh mock cluster.
pub(crate) async fn spawn_fixture(identity: &Identity) -> ReplFixture {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").expect("keyspace");
  let sys = TiKvTenantStore::new(MockTiKvClient::new(cluster.clone(), codec.clone()));
  let engine = Rc::new(
    MariaDbEngine::try_from_backend(
      MockTiKvClient::new(cluster.clone(), codec.clone()),
      MockTiKvClient::new(cluster.clone(), codec.clone()),
      sys,
    )
    .expect("storage engine"),
  );
  let auth = Rc::new(harness::auth(identity));
  let server = MariaDbServer::from_shared(Rc::clone(&auth)).with_engine(Rc::clone(&engine));
  // The listener start hook must stay demand driven and spawn nothing.
  MariaDbServer::spawn_replication_driver(Rc::clone(&engine));
  let handle = harness::spawn_server(server, harness::active_cfg()).expect("server");
  ReplFixture {
    addr: handle.addr,
    stop: handle.stop,
    auth,
    cluster,
    codec,
  }
}

#[hio::test]
async fn idle_driver_spawn_holds_no_task_and_wakes_no_timer() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let fixture = spawn_fixture(&identity).await;
  let (tenant_id, db_id) = fixture.slot_owner().await;

  sleep(IDLE_PROBE).await;
  let mut client = Client::dial(fixture.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");
  sleep(IDLE_PROBE).await;

  assert!(
    slave_status(&mut client).await.is_empty(),
    "an idle start must not create a subscriber slot row"
  );
  assert!(
    fixture.slot_row(tenant_id, db_id).is_none(),
    "an idle start must not touch the slot row"
  );
  assert!(
    fixture.lease_row(tenant_id, db_id).is_none(),
    "an idle start must not acquire the subscription lease"
  );
  client.quit().await.expect("quit");
}

#[hio::test]
async fn start_slave_without_master_reports_the_failure_and_releases_the_lease() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let fixture = spawn_fixture(&identity).await;
  let (tenant_id, db_id) = fixture.slot_owner().await;
  let mut client = Client::dial(fixture.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");

  assert_eq!(
    errno(&client.query("START SLAVE").await.expect("start")),
    Some(1064),
    "START SLAVE requires CHANGE MASTER TO first"
  );

  let change = "CHANGE MASTER TO MASTER_HOST='127.0.0.1', MASTER_PORT=3306, \
                MASTER_USER='repl', MASTER_PASSWORD='pw'";
  assert_eq!(
    client.query(change).await.expect("change")[0][0],
    0x00,
    "CHANGE MASTER TO must store the slot row"
  );
  let row_raw = fixture
    .slot_row(tenant_id, db_id)
    .expect("durable slot row");
  assert_eq!(
    &row_raw[..4],
    b"MSV2",
    "the slot row carries the MSV2 magic"
  );
  assert!(
    !row_raw.windows(2).any(|window| window == b"pw"),
    "the slot row never stores the plaintext password"
  );
  assert_eq!(
    errno(&client.query("START SLAVE").await.expect("start")),
    None
  );

  assert!(
    until(
      || fixture.lease_row(tenant_id, db_id).is_none(),
      FAILURE_WINDOW,
    )
    .await,
    "the failed pump must release its subscription lease"
  );
  let status = slave_status(&mut client).await;
  assert_eq!(cell(&status, "Slave_IO_Running"), "No");
  assert_eq!(cell(&status, "Slave_SQL_Running"), "No");
  assert!(
    cell(&status, "Last_Error").contains("binlog client"),
    "the pump records its connection failure, got {status:?}"
  );
  let failed_row = fixture
    .slot_row(tenant_id, db_id)
    .expect("durable slot row");
  assert!(
    !failed_row.windows(2).any(|window| window == b"pw"),
    "the failure path still never echoes the password"
  );
  client.quit().await.expect("quit");
}

#[hio::test]
async fn stop_slave_cancels_the_pump_and_releases_the_lease() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let fixture = spawn_fixture(&identity).await;
  let (tenant_id, db_id) = fixture.slot_owner().await;
  let master_addr = stall_master().await;
  let mut client = Client::dial(fixture.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");

  let change = format!(
    "CHANGE MASTER TO MASTER_HOST='127.0.0.1', MASTER_PORT={}, MASTER_USER='repl', \
     MASTER_PASSWORD='pw'",
    master_addr.port()
  );
  assert_eq!(
    client.query(&change).await.expect("change")[0][0],
    0x00,
    "CHANGE MASTER TO must store the slot row"
  );
  assert_eq!(
    client.query("START SLAVE").await.expect("start")[0][0],
    0x00
  );

  assert!(
    until(
      || fixture.lease_row(tenant_id, db_id).is_some(),
      FAILURE_WINDOW,
    )
    .await,
    "the started pump must hold the subscription lease"
  );

  assert_eq!(client.query("STOP SLAVE").await.expect("stop")[0][0], 0x00);
  assert!(
    until(
      || fixture.lease_row(tenant_id, db_id).is_none(),
      CANCEL_WINDOW,
    )
    .await,
    "STOP SLAVE must cancel the pump and release its lease"
  );
  let status = slave_status(&mut client).await;
  assert_eq!(cell(&status, "Slave_IO_Running"), "No");
  assert_eq!(
    cell(&status, "Last_Error"),
    "",
    "a cancelled pump exits cleanly without recording a failure"
  );
  client.quit().await.expect("quit");
}

#[hio::test]
async fn change_master_decodes_quoted_values_and_reset_clears_the_slot() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let fixture = spawn_fixture(&identity).await;
  let (tenant_id, db_id) = fixture.slot_owner().await;
  let mut client = Client::dial(fixture.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");

  let change = "CHANGE MASTER TO MASTER_HOST='a,b', MASTER_PORT=3307, \
                MASTER_USER='re''pl', MASTER_PASSWORD='p,a', \
                MASTER_LOG_FILE='bin''log.000001', MASTER_LOG_POS=4, \
                MASTER_CONNECT_RETRY=7, MASTER_USE_GTID=slave_pos";
  assert_eq!(client.query(change).await.expect("change")[0][0], 0x00);

  let status = slave_status(&mut client).await;
  assert_eq!(cell(&status, "Master_Host"), "a,b");
  assert_eq!(cell(&status, "Master_User"), "re'pl");
  assert_eq!(cell(&status, "Master_Port"), "3307");
  assert_eq!(cell(&status, "Connect_Retry"), "7");
  assert_eq!(cell(&status, "Master_Log_File"), "bin'log.000001");
  assert_eq!(cell(&status, "Read_Master_Log_Pos"), "4");
  assert_eq!(cell(&status, "Using_Gtid"), "Slave_Pos");
  assert_eq!(cell(&status, "Slave_IO_Running"), "No");
  assert!(
    !status
      .iter()
      .any(|(_, value)| { value.as_deref().is_some_and(|text| text.contains("p,a")) }),
    "the rendered status never echoes the password"
  );

  let row_raw = fixture
    .slot_row(tenant_id, db_id)
    .expect("durable slot row");
  assert_eq!(
    &row_raw[..4],
    b"MSV2",
    "the slot row carries the MSV2 magic"
  );
  assert!(
    !row_raw.windows(3).any(|window| window == b"p,a"),
    "the durable password stays obfuscated"
  );

  assert_eq!(
    client.query("RESET SLAVE").await.expect("reset")[0][0],
    0x00
  );
  assert!(
    slave_status(&mut client).await.is_empty(),
    "RESET SLAVE removes the subscriber slot row"
  );
  assert!(
    fixture.slot_row(tenant_id, db_id).is_none(),
    "RESET SLAVE deletes the durable row"
  );
  assert_eq!(
    errno(&client.query("START SLAVE").await.expect("start")),
    Some(1064),
    "a reset slot needs CHANGE MASTER TO before START SLAVE"
  );
  assert_eq!(client.query("STOP SLAVE").await.expect("stop")[0][0], 0x00);
  client.quit().await.expect("quit");
}
