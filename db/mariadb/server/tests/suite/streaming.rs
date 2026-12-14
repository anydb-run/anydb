//! Streaming `SELECT` scans and strict `*` expansion checks.

use std::str::from_utf8;

use anydb_mariadb_proto::{AuthPlugin, ErrPacket, OkPacket};

use crate::support::{
  client::{Client, LoginOpt},
  harness,
  snapshot::{DATABASE, Identity, PASSWORD, USER},
};

/// Builds one plaintext login option.
fn opt() -> LoginOpt<'static> {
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

/// Decodes the OK packet of one statement response.
fn ok(frame: &[u8]) -> OkPacket<'_> {
  if frame.first() == Some(&0xff) {
    let packet = ErrPacket::decode(frame).expect("error packet");
    panic!(
      "native errno {}: {}",
      packet.code,
      String::from_utf8_lossy(packet.message)
    );
  }
  OkPacket::decode(frame).expect("ok packet")
}

#[hio::test]
async fn streaming_select_scans_large_tables_in_order() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server =
    harness::spawn(harness::auth_admin(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");

  ok(
    &client
      .query("CREATE TABLE big (id INT PRIMARY KEY, v INT)")
      .await
      .expect("create table")[0],
  );
  let mut insert = String::from("INSERT INTO big VALUES ");
  for raw in 0..256 {
    if raw > 0 {
      insert.push(',');
    }
    insert.push_str(&format!("({raw}, {})", raw * 2));
  }
  ok(&client.query(&insert).await.expect("insert rows")[0]);

  let row_li = client
    .query_row("SELECT id, v FROM big WHERE id >= 250 ORDER BY id")
    .await
    .expect("streamed scan");
  assert_eq!(row_li.len(), 6);
  assert_eq!(
    row_li[0],
    vec![Some(b"250".to_vec()), Some(b"500".to_vec())]
  );
  assert_eq!(
    row_li[5],
    vec![Some(b"255".to_vec()), Some(b"510".to_vec())]
  );

  let row_li = client
    .query_row("SELECT id FROM big ORDER BY id LIMIT 3")
    .await
    .expect("limited scan");
  assert_eq!(
    row_li,
    vec![
      vec![Some(b"0".to_vec())],
      vec![Some(b"1".to_vec())],
      vec![Some(b"2".to_vec())],
    ]
  );
  server.stop.trigger();
}

#[hio::test]
async fn prepare_rejects_star_over_a_missing_table() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server =
    harness::spawn(harness::auth_admin(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");

  assert!(
    client.prepare("SELECT * FROM missing").await.is_err(),
    "prepare must surface the unresolved table instead of a one-column fallback"
  );
  server.stop.trigger();
}

#[hio::test]
async fn framed_channel_carries_multi_chunk_commands_and_results() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server =
    harness::spawn(harness::auth_admin(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");

  ok(
    &client
      .query("CREATE TABLE chunked (id INT PRIMARY KEY, pad VARCHAR(200))")
      .await
      .expect("create table")[0],
  );
  let pad = "x".repeat(160);
  let mut insert = String::from("INSERT INTO chunked VALUES ");
  for raw in 0..1200 {
    if raw > 0 {
      insert.push(',');
    }
    insert.push_str(&format!("({raw}, '{pad}')"));
  }
  // The statement is far wider than one 8 KiB read chunk, so the framed
  // channel has to grow its receive window and reassemble the packet.
  ok(&client.query(&insert).await.expect("insert rows")[0]);

  let row_li = client
    .query_row("SELECT id, pad FROM chunked ORDER BY id")
    .await
    .expect("large result");
  assert_eq!(row_li.len(), 1200);
  assert_eq!(row_li[0][0], Some(b"0".to_vec()));
  assert_eq!(row_li[1199][0], Some(b"1199".to_vec()));
  assert_eq!(row_li[1199][1].as_ref().map(Vec::len), Some(pad.len()));
  server.stop.trigger();
}

#[hio::test]
async fn information_schema_columns_streams_over_tenant_tables() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server =
    harness::spawn(harness::auth_admin(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");

  for name in ["alpha", "beta", "gamma"] {
    ok(
      &client
        .query(&format!(
          "CREATE TABLE {name} (id INT PRIMARY KEY, value INT)"
        ))
        .await
        .expect("create table")[0],
    );
  }
  let row_li = client
    .query_row(
      "SELECT table_name, column_name FROM information_schema.columns \
       WHERE table_schema = 'appdb' AND table_name IN ('alpha', 'beta', 'gamma') \
       ORDER BY table_name, ordinal_position",
    )
    .await
    .expect("chunked virtual scan");
  let joined: Vec<String> = row_li
    .iter()
    .map(|row| {
      let table = row[0]
        .as_deref()
        .map_or("", |raw| from_utf8(raw).unwrap_or(""));
      let column = row[1]
        .as_deref()
        .map_or("", |raw| from_utf8(raw).unwrap_or(""));
      format!("{table}.{column}")
    })
    .collect();
  assert_eq!(
    joined,
    vec![
      "alpha.id",
      "alpha.value",
      "beta.id",
      "beta.value",
      "gamma.id",
      "gamma.value",
    ]
  );
  server.stop.trigger();
}

#[hio::test]
async fn stored_view_streams_past_one_chunk() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server =
    harness::spawn(harness::auth_admin(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");

  ok(
    &client
      .query("CREATE TABLE base (id INT PRIMARY KEY)")
      .await
      .expect("create table")[0],
  );
  let mut insert = String::from("INSERT INTO base VALUES ");
  for raw in 0..1100 {
    if raw > 0 {
      insert.push(',');
    }
    insert.push_str(&format!("({raw})"));
  }
  ok(&client.query(&insert).await.expect("insert rows")[0]);
  ok(
    &client
      .query("CREATE VIEW v AS SELECT id FROM base")
      .await
      .expect("create view")[0],
  );

  let row_li = client
    .query_row("SELECT id FROM v ORDER BY id")
    .await
    .expect("streamed stored view");
  assert_eq!(row_li.len(), 1100);
  assert_eq!(row_li[1099], vec![Some(b"1099".to_vec())]);
  server.stop.trigger();
}

#[hio::test]
async fn catalog_point_lookup_tracks_create_drop_and_recreate() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server =
    harness::spawn(harness::auth_admin(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");

  ok(
    &client
      .query("CREATE TABLE rotate (id INT PRIMARY KEY, v INT)")
      .await
      .expect("create table")[0],
  );
  ok(
    &client
      .query("INSERT INTO rotate VALUES (1, 10)")
      .await
      .expect("insert")[0],
  );
  let row_li = client
    .query_row("SELECT v FROM rotate")
    .await
    .expect("first resolve");
  assert_eq!(row_li, vec![vec![Some(b"10".to_vec())]]);

  ok(&client.query("DROP TABLE rotate").await.expect("drop")[0]);
  let frames = client
    .query("SELECT v FROM rotate")
    .await
    .expect("dropped query");
  assert_eq!(
    frames.first().and_then(|frame| frame.first()),
    Some(&0xff),
    "the dropped name must not resolve from a cached entry"
  );

  ok(
    &client
      .query("CREATE TABLE rotate (id INT PRIMARY KEY, v TEXT)")
      .await
      .expect("recreate")[0],
  );
  ok(
    &client
      .query("INSERT INTO rotate VALUES (2, 'rebuilt')")
      .await
      .expect("insert rebuilt")[0],
  );
  let row_li = client
    .query_row("SELECT v FROM rotate")
    .await
    .expect("second resolve");
  assert_eq!(row_li, vec![vec![Some(b"rebuilt".to_vec())]]);
  server.stop.trigger();
}
