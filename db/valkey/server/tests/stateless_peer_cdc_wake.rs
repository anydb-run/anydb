//! Cross-node CDC wake of a blocking list consumer.
//!
//! Node B appends to a list while node A is parked in `BLPOP`. The committed
//! metadata row reaches node A as a CDC event whose embedded logical-key hash
//! selects the exact waiter, so the consumer resumes without polling.

mod support;

use core::time::Duration;
use std::{
  io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_base::{TenantId, Tso};
use anydb_cdc::{WatchEvent, WatchKind, WatchPayload};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_net::{CoreServer, ListenerCfg, NetListener, Shutdown};
use anydb_valkey_proto::{Error as RespError, RespDecoder};
use anydb_valkey_server::{ActiveSessionTable, ValkeyCdcHandle, core_cfg};
use anydb_valkey_store::{PhysDb, meta_key};
use hio::{
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  current_net_core, spawn_local,
  tcp::TcpStream,
  time::sleep,
};
use support::{cluster, join2};

fn encode_command(arg_li: &[&[u8]]) -> Vec<u8> {
  let mut out = format!("*{}\r\n", arg_li.len()).into_bytes();
  for arg in arg_li {
    out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
    out.extend_from_slice(arg);
    out.extend_from_slice(b"\r\n");
  }
  out
}

async fn recv_frame(stream: &mut TcpStream, buf: &mut Vec<u8>) -> io::Result<Vec<u8>> {
  loop {
    let (decoded, pos) = {
      let mut decoder = RespDecoder::new(buf);
      let decoded = decoder.next_frame();
      (decoded, decoder.position())
    };
    match decoded {
      Ok(Some(_)) => {
        let out = buf[..pos].to_vec();
        buf.drain(..pos);
        return Ok(out);
      }
      Ok(None) | Err(RespError::Incomplete) => {}
      Err(err) => return Err(io::Error::new(io::ErrorKind::InvalidData, err.to_string())),
    }
    let (res, chunk) = stream.read(vec![0_u8; 4096]).await;
    let cnt = res?;
    if cnt == 0 {
      return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
    }
    buf.extend_from_slice(&chunk[..cnt]);
  }
}

async fn call_tcp(
  stream: &mut TcpStream,
  read_buf: &mut Vec<u8>,
  arg_li: &[&[u8]],
) -> io::Result<Vec<u8>> {
  stream.write_all(encode_command(arg_li)).await.0?;
  stream.flush().await?;
  recv_frame(stream, read_buf).await
}

fn spawn_peer(
  cluster: &MockCluster,
  node_id: u64,
) -> (
  SocketAddr,
  Shutdown,
  ValkeyCdcHandle<MockTiKvClient, MockCluster>,
) {
  let core = current_net_core();
  let listener = NetListener::bind_tcp(core, (Ipv4Addr::LOCALHOST, 0), ListenerCfg::default())
    .expect("bind loopback");
  let addr = listener.tcp_addr().expect("tcp addr");
  let stop = Shutdown::new();
  let auth = support::snapshot::seeded_auth(
    16,
    cluster::tenant_store(cluster, "valkey"),
    "default",
    None,
    u32::try_from(node_id).unwrap_or(1),
    0,
  );
  let server = cluster::attach(cluster, Rc::new(auth), "valkey")
    .with_shared_active_table(Rc::new(ActiveSessionTable::new()))
    .with_node_id(node_id);
  let cdc = server.cdc_handle();
  let hook = server.hook();
  let mut cfg = core_cfg();
  cfg.idle_park_delay = Duration::from_secs(5);
  let core_srv = CoreServer::build(listener, server, hook, cfg, stop.clone()).expect("core server");
  spawn_local(async move {
    let _ = core_srv.run().await;
  });
  (addr, stop, cdc)
}

#[hio::test]
async fn cdc_event_wakes_cross_peer_blpop() {
  let cluster = cluster::new_cluster();
  let (addr_a, stop_a, cdc_a) = spawn_peer(&cluster, 1);
  let (addr_b, stop_b, _cdc_b) = spawn_peer(&cluster, 2);

  let mut blocker = TcpStream::connect(current_net_core(), addr_a)
    .await
    .expect("dial blocker");
  let mut buf_block = Vec::new();
  let mut pusher = TcpStream::connect(current_net_core(), addr_b)
    .await
    .expect("dial pusher");
  let mut buf_push = Vec::new();
  call_tcp(&mut blocker, &mut buf_block, &[b"SELECT", b"5"])
    .await
    .expect("select a");
  call_tcp(&mut pusher, &mut buf_push, &[b"SELECT", b"5"])
    .await
    .expect("select b");

  let (blocked, pushed) = join2(
    async { call_tcp(&mut blocker, &mut buf_block, &[b"BLPOP", b"q", b"5"]).await },
    async {
      // Let the blocking execute park its waiter before the append lands.
      sleep(Duration::from_millis(20)).await;
      let push = call_tcp(&mut pusher, &mut buf_push, &[b"RPUSH", b"q", b"v"]).await;
      let event = WatchEvent {
        payload: WatchPayload::Key(meta_key(TenantId::new(1), PhysDb::identity(5), b"q")),
        resolved_ts: Tso::ZERO,
        kind: WatchKind::BlockingList,
      };
      assert_eq!(
        cdc_a
          .apply_watch_event(&event)
          .expect("cdc watch wake must reach the waiter"),
        1
      );
      push
    },
  )
  .await;

  assert_eq!(pushed.expect("rpush"), b":1\r\n");
  let out = blocked.expect("blpop resumes after the CDC wake");
  let text = String::from_utf8_lossy(&out);
  assert!(
    text.contains("$1\r\nq\r\n") && text.contains("$1\r\nv\r\n"),
    "unexpected BLPOP reply: {text}"
  );

  stop_a.trigger();
  stop_b.trigger();
}
