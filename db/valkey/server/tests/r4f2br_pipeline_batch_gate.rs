//! Mixed pipeline gating over the loopback transport.
//!
//! One socket write may carry `GET` frames followed by write frames. The read
//! batcher must stop absorbing at the first non-`GET` frame and the executor
//! must re-check the frame shape, so every write keeps its own semantics and
//! reply, and an ACL denial inside the run answers exactly once without
//! replaying the denied frame a second time.

mod support;

use std::{
  io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb_base::AuthCredential;
use anydb_net::{CoreCfg, CoreServer, ListenerCfg, NetListener, Shutdown};
use anydb_valkey_proto::{Error as RespError, RespDecoder};
use hio::{
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  current_net_core, spawn_local,
  tcp::TcpStream,
  time::timeout,
};
use support::snapshot::{DEFAULT_USER, MockAuthPlane, TENANT, snapshot};

/// Reply deadline of one frame read, so a broken reply stream fails the test
/// instead of parking it forever.
const REPLY_WAIT: Duration = Duration::from_secs(10);

struct ServerHandle {
  addr: SocketAddr,
  stop: Shutdown,
}

fn auth_default_nopass() -> MockAuthPlane {
  let auth = support::snapshot::auth_plane(8).with_default_tenant(TENANT);
  let mut snap = snapshot(&[]);
  if let Some(role) = snap
    .role_li
    .iter_mut()
    .find(|role| role.name.as_str() == DEFAULT_USER)
  {
    role.credential = AuthCredential::None;
  }
  auth.install_snapshot(snap).expect("valid ACL snapshot");
  auth
}

fn spawn_server(auth: Rc<MockAuthPlane>) -> io::Result<ServerHandle> {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;
  let stop = Shutdown::new();
  let server = support::snapshot::server_shared(auth);
  let hook = server.hook();
  let core = CoreServer::build(listener, server, hook, CoreCfg::default(), stop.clone())
    .map_err(io::Error::other)?;
  spawn_local(async move {
    let _ = core.run().await;
  });
  Ok(ServerHandle { addr, stop })
}

fn encode_command(arg_li: &[&str]) -> Vec<u8> {
  let mut out = format!("*{}\r\n", arg_li.len()).into_bytes();
  for arg in arg_li {
    out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
    out.extend_from_slice(arg.as_bytes());
    out.extend_from_slice(b"\r\n");
  }
  out
}

async fn send(io: &mut TcpStream, raw: &[u8]) -> io::Result<()> {
  io.write_all(raw.to_vec())
    .await
    .0
    .map_err(io::Error::from)?;
  io.flush().await.map_err(io::Error::from)
}

/// Reads one RESP frame, growing `buf` until a whole frame has arrived.
async fn read_frame(io: &mut TcpStream, buf: &mut Vec<u8>) -> io::Result<Vec<u8>> {
  loop {
    let decoded = {
      let mut decoder = RespDecoder::new(buf);
      let decoded = decoder.next_frame();
      (decoded, decoder.position())
    };
    match decoded {
      (Ok(Some(_)), pos) => {
        let raw = buf[..pos].to_vec();
        buf.drain(..pos);
        return Ok(raw);
      }
      (Ok(None), _) | (Err(RespError::Incomplete), _) => {}
      (Err(err), _) => {
        return Err(io::Error::new(io::ErrorKind::InvalidData, err.to_string()));
      }
    }
    let (res, chunk) = io.read(vec![0_u8; 8192]).await;
    let cnt = res.map_err(io::Error::from)?;
    if cnt == 0 {
      return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
    }
    buf.extend_from_slice(&chunk[..cnt]);
  }
}

/// Reads one RESP frame under the reply deadline.
///
/// # Panics
///
/// Panics when the reply fails or the deadline expires, which is how a broken
/// or truncated reply stream must surface.
async fn read_reply(io: &mut TcpStream, buf: &mut Vec<u8>) -> Vec<u8> {
  match timeout(REPLY_WAIT, read_frame(io, buf)).await {
    Ok(Ok(raw)) => raw,
    Ok(Err(err)) => panic!("reply read failed: {err}"),
    Err(_) => panic!("reply deadline exceeded; the batch broke the reply stream"),
  }
}

#[hio::test]
async fn mixed_pipeline_executes_each_write_frame_after_the_read_run() {
  let handle = spawn_server(Rc::new(auth_default_nopass())).expect("loopback server");
  {
    let mut io = TcpStream::connect(current_net_core(), handle.addr)
      .await
      .expect("connect");
    let mut buf = Vec::new();

    // Seed the read key, the delete victim and one list element so the
    // blocking pop answers at once instead of parking.
    send(&mut io, &encode_command(&["SET", "mix:k", "vk"]))
      .await
      .expect("seed");
    read_reply(&mut io, &mut buf).await;
    send(&mut io, &encode_command(&["SET", "mix:gone", "old"]))
      .await
      .expect("seed");
    read_reply(&mut io, &mut buf).await;
    send(&mut io, &encode_command(&["RPUSH", "mix:l", "a"]))
      .await
      .expect("seed");
    read_reply(&mut io, &mut buf).await;

    // One write carries a leading `GET`, then a `SET`, a `DEL` and a `BLPOP`.
    let mut pipeline = Vec::new();
    pipeline.extend_from_slice(encode_command(&["GET", "mix:k"]).as_slice());
    pipeline.extend_from_slice(encode_command(&["SET", "mix:k2", "v"]).as_slice());
    pipeline.extend_from_slice(encode_command(&["DEL", "mix:gone"]).as_slice());
    pipeline.extend_from_slice(encode_command(&["BLPOP", "mix:l", "1"]).as_slice());
    send(&mut io, &pipeline).await.expect("pipeline");

    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(raw, b"$2\r\nvk\r\n", "read run reply drifted: {:?}", raw);
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(
      raw, b"+OK\r\n",
      "the terminating SET must execute and answer as a SET: {:?}",
      raw
    );
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(raw, b":1\r\n", "DEL must delete its key: {:?}", raw);
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(
      raw, b"*2\r\n$5\r\nmix:l\r\n$1\r\na\r\n",
      "BLPOP must answer its own array: {:?}",
      raw
    );

    // The write of the same write batch took effect.
    send(&mut io, &encode_command(&["GET", "mix:k2"]))
      .await
      .expect("verify");
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(raw, b"$1\r\nv\r\n", "SET inside the pipeline must persist");

    // The reply stream stays aligned: no batch answer leaked into later frames.
    send(&mut io, &encode_command(&["PING"]))
      .await
      .expect("ping");
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(
      raw, b"+PONG\r\n",
      "reply stream must stay aligned: {:?}",
      raw
    );
  }
  handle.stop.trigger();
}

#[hio::test]
async fn acl_denial_inside_a_read_run_answers_once_and_logs_once() {
  let handle = spawn_server(Rc::new(auth_default_nopass())).expect("loopback server");
  {
    let mut io = TcpStream::connect(current_net_core(), handle.addr)
      .await
      .expect("connect");
    let mut buf = Vec::new();

    // Seed two readable keys and one key the limited user cannot touch.
    for (key, val) in [
      ("mix:open:1", "v1"),
      ("mix:open:2", "v2"),
      ("mix:secret", "s"),
    ] {
      send(&mut io, &encode_command(&["SET", key, val]))
        .await
        .expect("seed");
      read_reply(&mut io, &mut buf).await;
    }

    // A user that may run GET on `mix:open:*` only.
    send(
      &mut io,
      &encode_command(&[
        "ACL",
        "SETUSER",
        "batcher",
        "on",
        ">pw",
        "~mix:open:*",
        "+get",
      ]),
    )
    .await
    .expect("setuser");
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(raw, b"+OK\r\n", "setuser failed: {:?}", raw);
    send(&mut io, &encode_command(&["AUTH", "batcher", "pw"]))
      .await
      .expect("auth");
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(raw, b"+OK\r\n", "auth failed: {:?}", raw);

    // One write: allowed prefix, mid-run denial, allowed follower.
    let mut pipeline = Vec::new();
    pipeline.extend_from_slice(encode_command(&["GET", "mix:open:1"]).as_slice());
    pipeline.extend_from_slice(encode_command(&["GET", "mix:secret"]).as_slice());
    pipeline.extend_from_slice(encode_command(&["GET", "mix:open:2"]).as_slice());
    send(&mut io, &pipeline).await.expect("pipeline");

    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(
      raw, b"$2\r\nv1\r\n",
      "allowed prefix reply drifted: {:?}",
      raw
    );
    let raw = read_reply(&mut io, &mut buf).await;
    assert!(
      raw.starts_with(b"-NOPERM"),
      "the denied frame must answer NOPERM: {:?}",
      raw
    );
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(
      raw, b"$2\r\nv2\r\n",
      "the frame after the denial must answer its own GET exactly once: {:?}",
      raw
    );

    // The reply stream carries exactly one reply per frame: one more GET must
    // surface the next frame, not a replayed denial.
    send(&mut io, &encode_command(&["GET", "mix:open:1"]))
      .await
      .expect("alignment");
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(
      raw, b"$2\r\nv1\r\n",
      "reply stream must stay aligned: {:?}",
      raw
    );

    // Exactly one ACL LOG row: the batch path denied once, the replay path
    // added nothing.
    let mut admin = TcpStream::connect(current_net_core(), handle.addr)
      .await
      .expect("connect");
    let mut admin_buf = Vec::new();
    send(&mut admin, &encode_command(&["ACL", "LOG"]))
      .await
      .expect("acl log");
    let raw = read_reply(&mut admin, &mut admin_buf).await;
    assert_eq!(raw[0], b'*', "ACL LOG must answer an array: {:?}", raw);
    assert_eq!(raw[1], b'1', "the run must log the denial once: {:?}", raw);
    let text = String::from_utf8_lossy(&raw).into_owned();
    assert!(text.contains("batcher"), "log must name the user: {text}");
    assert!(text.contains("mix:secret"), "log must name the key: {text}");
  }
  handle.stop.trigger();
}

#[hio::test]
async fn a_run_denied_at_its_leading_frame_answers_every_frame() {
  let handle = spawn_server(Rc::new(auth_default_nopass())).expect("loopback server");
  {
    let mut io = TcpStream::connect(current_net_core(), handle.addr)
      .await
      .expect("connect");
    let mut buf = Vec::new();

    send(&mut io, &encode_command(&["SET", "mix:open:1", "v1"]))
      .await
      .expect("seed");
    read_reply(&mut io, &mut buf).await;
    // A user with no `+get` at all denies the leading frame of every run.
    send(
      &mut io,
      &encode_command(&[
        "ACL",
        "SETUSER",
        "blocked",
        "on",
        ">pw",
        "~mix:open:*",
        "+set",
      ]),
    )
    .await
    .expect("setuser");
    read_reply(&mut io, &mut buf).await;
    send(&mut io, &encode_command(&["AUTH", "blocked", "pw"]))
      .await
      .expect("auth");
    read_reply(&mut io, &mut buf).await;

    // One write carries three `GET` frames; every frame must answer exactly
    // once instead of the run rolling back and dropping its leading frame.
    let mut pipeline = Vec::new();
    for _ in 0..3 {
      pipeline.extend_from_slice(encode_command(&["GET", "mix:open:1"]).as_slice());
    }
    send(&mut io, &pipeline).await.expect("pipeline");
    for idx in 0..3 {
      let raw = read_reply(&mut io, &mut buf).await;
      assert!(
        raw.starts_with(b"-NOPERM"),
        "frame {idx} must answer NOPERM: {:?}",
        raw
      );
    }

    // The reply stream stays aligned and the key was never touched.
    send(&mut io, &encode_command(&["SET", "mix:open:1", "v2"]))
      .await
      .expect("alignment");
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(raw, b"+OK\r\n", "reply stream must stay aligned: {:?}", raw);

    let mut admin = TcpStream::connect(current_net_core(), handle.addr)
      .await
      .expect("connect");
    let mut admin_buf = Vec::new();
    send(&mut admin, &encode_command(&["ACL", "LOG"]))
      .await
      .expect("acl log");
    let raw = read_reply(&mut admin, &mut admin_buf).await;
    // The three denials share one context, so the log merges them into a
    // single row whose `count` field carries all three hits.
    assert_eq!(
      raw[1], b'1',
      "same-context denials merge into one row: {:?}",
      raw
    );
    let text = String::from_utf8_lossy(&raw).into_owned();
    assert!(
      text.contains("count\r\n:3\r\n"),
      "the row must count all three denials: {text}"
    );
  }
  handle.stop.trigger();
}
