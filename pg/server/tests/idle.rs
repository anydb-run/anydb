//! Idle parking, rehydration and deep-idle overlay serialization.

mod support;

use std::time::Duration;

use anydb_pg_net::Shutdown;
use anydb_pg_server::Server;
use hio::time::sleep;
use support::{
  Client, MockAuth, PASSWORD, USER, bind, cfg, expect_command, expect_ready, expect_tag,
  expect_value,
};

#[hio::test]
async fn idle_set_rehydrates_and_restores_guc() {
  let mut config = cfg(true);
  config.idle_sweep = Duration::from_millis(10);
  config.deep_idle = Duration::from_secs(30);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let mut server = Server::new(config, MockAuth::new(), None).expect("server");
  let server_task = async move {
    let mut open = support::MockOpen;
    server
      .run(listener, server_stop, &mut open)
      .await
      .expect("server run");
  };
  let client_stop = stop.clone();
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");
    client
      .query("SET anydb.on_conflict_defer_autoid = off")
      .await
      .expect("set");
    assert_eq!(expect_command(&mut client).await, "SET");
    assert_eq!(expect_ready(&mut client).await, b'I');

    // Let the core loop park the connection before touching it again.
    sleep(Duration::from_millis(40)).await;

    client.query("SELECT 1").await.expect("select after park");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client
      .query("SHOW anydb.on_conflict_defer_autoid")
      .await
      .expect("show");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "off");
    assert_eq!(expect_command(&mut client).await, "SHOW");
    assert_eq!(expect_ready(&mut client).await, b'I');
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
}

#[hio::test]
async fn deep_idle_serializes_the_overlay_into_a_page() {
  let mut config = cfg(true);
  config.idle_sweep = Duration::from_millis(10);
  config.deep_idle = Duration::from_millis(20);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let mut server = Server::new(config, MockAuth::new(), None).expect("server");
  let server_task = async move {
    let mut open = support::MockOpen;
    server
      .run(listener, server_stop, &mut open)
      .await
      .expect("server run");
  };
  let client_stop = stop.clone();
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");
    client
      .query("SET anydb.on_conflict_defer_autoid = off")
      .await
      .expect("set");
    assert_eq!(expect_command(&mut client).await, "SET");
    assert_eq!(expect_ready(&mut client).await, b'I');

    // Stay quiet long enough for the sweep to move the overlay to a cold page.
    sleep(Duration::from_millis(80)).await;

    client
      .query("SELECT 1")
      .await
      .expect("select after deep idle");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');

    client
      .query("SHOW anydb.on_conflict_defer_autoid")
      .await
      .expect("show");
    assert_eq!(expect_tag(&mut client, b'T').await.tag(), b'T');
    assert_eq!(expect_value(&mut client).await, "off");
    assert_eq!(expect_command(&mut client).await, "SHOW");
    assert_eq!(expect_ready(&mut client).await, b'I');
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
}

#[hio::test]
async fn parked_hangup_releases_the_connection_slot() {
  let mut config = cfg(true);
  config.idle_sweep = Duration::from_millis(10);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let mut server = Server::new(config, MockAuth::new(), None).expect("server");
  let stat = server.stat();
  let client_stat = stat.clone();
  let server_task = async move {
    let mut open = support::MockOpen;
    server
      .run(listener, server_stop, &mut open)
      .await
      .expect("server run");
  };
  let client_stop = stop.clone();
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");
    let mut try_cnt = 0;
    while client_stat.idle() != 1 && try_cnt < 400 {
      sleep(Duration::from_millis(5)).await;
      try_cnt += 1;
    }
    assert_eq!(client_stat.idle(), 1, "the session must park before hangup");

    drop(client);

    let mut try_cnt = 0;
    while client_stat.idle() != 0 && try_cnt < 400 {
      sleep(Duration::from_millis(5)).await;
      try_cnt += 1;
    }
    assert_eq!(client_stat.idle(), 0, "the hangup must release the slot");
    assert_eq!(client_stat.active(), 0, "the hung-up slot was released");
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
  assert_eq!(stat.active(), 0, "the hung-up slot was released");
  assert_eq!(stat.idle(), 0, "no connection stayed parked");
}

#[hio::test]
async fn prepared_stmt_survives_an_idle_cycle() {
  let mut config = cfg(true);
  config.idle_sweep = Duration::from_millis(10);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let mut server = Server::new(config, MockAuth::new(), None).expect("server");
  let server_task = async move {
    let mut open = support::MockOpen;
    server
      .run(listener, server_stop, &mut open)
      .await
      .expect("server run");
  };
  let client_stop = stop.clone();
  let client = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");

    let mut batch = Vec::new();
    batch.extend_from_slice(&support::parse_frame("s", "SELECT 1", &[]));
    batch.extend_from_slice(&support::sync_frame());
    client.write(&batch).await.expect("parse batch");
    assert_eq!(expect_tag(&mut client, b'1').await.tag(), b'1');
    assert_eq!(expect_ready(&mut client).await, b'I');

    sleep(Duration::from_millis(40)).await;

    // The named statement was re-parsed during rehydration.
    let mut batch = Vec::new();
    batch.extend_from_slice(&support::bind_frame("p", "s"));
    batch.extend_from_slice(&support::execute_frame("p", 0));
    batch.extend_from_slice(&support::sync_frame());
    client.write(&batch).await.expect("execute batch");
    assert_eq!(expect_tag(&mut client, b'2').await.tag(), b'2');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');

    // A second idle cycle must persist the table again, not drop it.
    sleep(Duration::from_millis(40)).await;
    let mut batch = Vec::new();
    batch.extend_from_slice(&support::bind_frame("q", "s"));
    batch.extend_from_slice(&support::execute_frame("q", 0));
    batch.extend_from_slice(&support::sync_frame());
    client.write(&batch).await.expect("second execute batch");
    assert_eq!(expect_tag(&mut client, b'2').await.tag(), b'2');
    assert_eq!(expect_value(&mut client).await, "1");
    assert_eq!(expect_command(&mut client).await, "SELECT 1");
    assert_eq!(expect_ready(&mut client).await, b'I');
    client_stop.trigger();
  };
  hio::join(server_task, client).await;
}
