//! Pipelined read batching over the loopback transport.
//!
//! A single socket write carrying 64 `GET` frames must answer every frame with
//! the standalone-`GET` contract: string values in bulk, a missing key as nil,
//! and a wrong-typed key as `WRONGTYPE` while the frames after it keep their
//! own replies.

mod support;

use std::{
  io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_base::AuthCredential;
use anydb_net::{CoreCfg, CoreServer, ListenerCfg, NetListener, Shutdown};
use anydb_valkey_proto::{Error as RespError, RespDecoder};
use hio::{
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  current_net_core, spawn_local,
  tcp::TcpStream,
};
use support::snapshot::{DEFAULT_USER, MockAuthPlane, TENANT, snapshot};

/// Pipelined frames one batch absorbs before flushing, per [`SQUASH_FRAME_MAX`].
const PIPELINE_CNT: usize = 64;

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

#[hio::test]
async fn sixty_four_pipelined_gets_answer_in_one_batch_window() {
  let handle = spawn_server(Rc::new(auth_default_nopass())).expect("loopback server");
  {
    let mut io = TcpStream::connect(current_net_core(), handle.addr)
      .await
      .expect("connect");
    let mut buf = Vec::new();

    // Seed one string, one hash and leave the third key missing.
    send(&mut io, &encode_command(&["SET", "pipe:k", "v"]))
      .await
      .expect("set");
    read_frame(&mut io, &mut buf).await.expect("hset ack");
    send(&mut io, &encode_command(&["HSET", "pipe:h", "f", "1"]))
      .await
      .expect("hset");
    read_frame(&mut io, &mut buf).await.expect("set ack");

    // One write carries every frame; the batch executes and flushes them
    // together through the read-batch fast path.
    let mut pipeline = Vec::new();
    for _ in 0..PIPELINE_CNT {
      pipeline.extend_from_slice(encode_command(&["GET", "pipe:k"]).as_slice());
    }
    pipeline.extend_from_slice(encode_command(&["GET", "pipe:missing"]).as_slice());
    pipeline.extend_from_slice(encode_command(&["GET", "pipe:h"]).as_slice());
    pipeline.extend_from_slice(encode_command(&["GET", "pipe:k"]).as_slice());
    send(&mut io, &pipeline).await.expect("pipeline");

    for _ in 0..PIPELINE_CNT {
      let raw = read_frame(&mut io, &mut buf).await.expect("reply");
      assert_eq!(raw, b"$1\r\nv\r\n", "string reply drifted: {:?}", raw);
    }
    let raw = read_frame(&mut io, &mut buf).await.expect("reply");
    assert_eq!(raw, b"$-1\r\n", "missing key must read as nil: {:?}", raw);
    let raw = read_frame(&mut io, &mut buf).await.expect("reply");
    assert!(
      raw.starts_with(b"-WRONGTYPE"),
      "wrong-typed GET must stay WRONGTYPE: {:?}",
      raw
    );
    let raw = read_frame(&mut io, &mut buf).await.expect("reply");
    assert_eq!(
      raw, b"$1\r\nv\r\n",
      "frames after the error keep their reply"
    );
  }
  handle.stop.trigger();
}
