//! Two compute peers sharing one storage cluster, driven over real TCP.
//!
//! A rotation committed by one peer reaches the other as an ordered
//! `SYS_VALKEY_DB_MAP` change. The suite applies exactly those rows, so the
//! peer must drop its cached physical range and abort a concurrent `WATCH`.

use anydb_valkey_proto::RespFrame;
#[path = "support/peer.rs"]
mod peer;
mod support;

use std::time::Instant;

use anydb_base::{TenantId, TimeoutBudget, Tso};
use anydb_cdc::CdcChange;
use anydb_engine_spi::{CdcOrigin, ChangeOp};
use anydb_kv::{KvClient, ReadMode, ScanReq};
use anydb_kv_mock::MockCluster;
use anydb_valkey_server::meta_codec::db_map_range;
use hio::{net::current_net_core, tcp::TcpStream};
use peer::{call_tcp, decode_one, spawn_peer_node};
use support::cluster;

fn put_change(key: Vec<u8>, value: Vec<u8>) -> CdcChange {
  CdcChange {
    op: ChangeOp::Put,
    key,
    value: Some(value),
    old_value: None,
    start_ts: Tso::ZERO,
    commit_ts: Tso::ZERO,
    origin: CdcOrigin::Local,
  }
}

async fn scan_db_map(cluster: &MockCluster) -> Vec<(Vec<u8>, Vec<u8>)> {
  let client = cluster::data_client(cluster, "valkey");
  let ts = client.tso().await.expect("db map tso");
  let (begin, end) = db_map_range(TenantId::new(1));
  let mut cursor = begin;
  let mut out = Vec::new();
  loop {
    let page = client
      .scan(ScanReq {
        begin: cursor.clone(),
        end: end.clone(),
        limit: 64,
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: false,
        request_source: "test_db_map".into(),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await
      .expect("db map scan");
    let page_len = page.len();
    if let Some((last, _)) = page.last() {
      cursor = last.clone();
      cursor.push(0);
    }
    out.extend(page);
    if page_len < 64 {
      break;
    }
  }
  out
}

#[hio::test]
async fn swapdb_aborts_a_peer_watch_and_flushall_rotates_every_database() {
  let cluster = cluster::new_cluster();
  let (addr_a, stop_a, cdc_a) = spawn_peer_node(&cluster, 1);
  let (addr_b, stop_b, _cdc_b) = spawn_peer_node(&cluster, 2);

  let mut a = TcpStream::connect(current_net_core(), addr_a)
    .await
    .expect("dial a");
  let mut buf_a = Vec::new();
  let mut b = TcpStream::connect(current_net_core(), addr_b)
    .await
    .expect("dial b");
  let mut buf_b = Vec::new();

  assert_eq!(
    call_tcp(&mut a, &mut buf_a, &[b"SET", b"k", b"zero"])
      .await
      .expect("set zero"),
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut a, &mut buf_a, &[b"SELECT", b"1"])
      .await
      .expect("select 1"),
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut a, &mut buf_a, &[b"SET", b"k", b"one"])
      .await
      .expect("set one"),
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut a, &mut buf_a, &[b"SELECT", b"0"])
      .await
      .expect("select 0"),
    b"+OK\r\n"
  );

  assert_eq!(
    call_tcp(&mut a, &mut buf_a, &[b"WATCH", b"k"])
      .await
      .expect("watch"),
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut b, &mut buf_b, &[b"SWAPDB", b"0", b"1"])
      .await
      .expect("swapdb"),
    b"+OK\r\n"
  );
  let map_row_li = scan_db_map(&cluster).await;
  assert_eq!(map_row_li.len(), 2, "one row per swapped database");
  for (key, value) in map_row_li {
    assert_eq!(
      cdc_a
        .apply_cdc_change(&put_change(key, value))
        .expect("map row apply"),
      1
    );
  }

  assert_eq!(
    call_tcp(&mut a, &mut buf_a, &[b"MULTI"])
      .await
      .expect("multi"),
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut a, &mut buf_a, &[b"GET", b"k"])
      .await
      .expect("queued get"),
    b"+QUEUED\r\n"
  );
  assert_eq!(
    call_tcp(&mut a, &mut buf_a, &[b"EXEC"])
      .await
      .expect("exec"),
    b"*-1\r\n"
  );
  assert_eq!(
    decode_one(
      &call_tcp(&mut a, &mut buf_a, &[b"GET", b"k"])
        .await
        .expect("get after swap")
    ),
    RespFrame::Bulk(Some(b"one"))
  );

  assert_eq!(
    call_tcp(&mut b, &mut buf_b, &[b"FLUSHALL"])
      .await
      .expect("flushall"),
    b"+OK\r\n"
  );
  for (key, value) in scan_db_map(&cluster).await {
    cdc_a
      .apply_cdc_change(&put_change(key, value))
      .expect("flush map row apply");
  }
  for db in [b"0".as_slice(), b"1".as_slice()] {
    assert_eq!(
      call_tcp(&mut a, &mut buf_a, &[b"SELECT", db])
        .await
        .expect("select after flush"),
      b"+OK\r\n"
    );
    assert_eq!(
      decode_one(
        &call_tcp(&mut a, &mut buf_a, &[b"GET", b"k"])
          .await
          .expect("get after flush")
      ),
      RespFrame::Bulk(None)
    );
  }
  let info_raw = call_tcp(&mut a, &mut buf_a, &[b"INFO", b"keyspace"])
    .await
    .expect("info keyspace");
  let info = String::from_utf8_lossy(&info_raw);
  assert!(!info.contains("db0:keys="), "INFO keyspace {info}");

  stop_a.trigger();
  stop_b.trigger();
}
