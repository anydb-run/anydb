//! `smol` adapter of the runtime-neutral network scenes.
//!
//! `smol::net` wraps the async-io reactor, so the rows show the readiness loop
//! of that stack against the completion-based runtimes.

#[cfg(unix)]
use std::{fs::remove_file, path::Path};
use std::{future::Future, net::SocketAddr};

#[cfg(unix)]
use smol::net::unix::{UnixListener, UnixStream};
use smol::{
  io::{AsyncReadExt, AsyncWriteExt},
  net::{TcpListener, TcpStream, UdpSocket},
};

#[cfg(unix)]
use super::scene::NetUds;
use super::{
  BATCH_PKT, CHUNK, LOOPBACK, MSG, MULTI_CONN, PROXY_CHUNK, TOTAL,
  scene::{self, NetRt, net_case, net_scene},
};
use crate::{
  Registry,
  base::{Drive, SyncCase, Work},
  rt::smol_rt::{SmolRt, local_spawn},
};

/// `smol` local executor on the async-io reactor.
struct SmolNet;

impl NetRt for SmolNet {
  const NAME: &'static str = "smol";
  type Rt = SmolRt;
  type TcpListener = TcpListener;
  type TcpStream = TcpStream;
  type Udp = UdpSocket;
  type Join = smol::Task<()>;
  type JoinOut<T: 'static> = smol::Task<T>;

  fn rt() -> SmolRt {
    SmolRt::new()
  }

  fn drive<F: Future<Output = u64> + 'static>(rt: &mut SmolRt, fut: F) -> u64 {
    Drive::drive(rt, fut)
  }

  fn block<T: 'static, F: Future<Output = T> + 'static>(rt: &mut SmolRt, fut: F) -> T {
    Drive::drive(rt, fut)
  }

  fn spawn(fut: impl Future<Output = ()> + 'static) -> Self::Join {
    local_spawn(fut)
  }

  fn spawn_out<T: 'static, F: Future<Output = T> + 'static>(fut: F) -> Self::JoinOut<T> {
    local_spawn(fut)
  }

  async fn bind_tcp() -> TcpListener {
    TcpListener::bind(LOOPBACK).await.unwrap()
  }

  fn tcp_addr(listener: &TcpListener) -> SocketAddr {
    listener.local_addr().unwrap()
  }

  async fn accept_tcp(listener: &TcpListener) -> TcpStream {
    listener.accept().await.unwrap().0
  }

  async fn connect_tcp(addr: SocketAddr) -> TcpStream {
    TcpStream::connect(addr).await.unwrap()
  }

  fn nodelay(stream: &TcpStream, on: bool) {
    stream.set_nodelay(on).unwrap();
  }

  async fn read(stream: &mut TcpStream, mut buf: Vec<u8>) -> (usize, Vec<u8>) {
    let got = stream.read(&mut buf).await.unwrap();
    (got, buf)
  }

  async fn read_exact(stream: &mut TcpStream, mut buf: Vec<u8>) -> (usize, Vec<u8>) {
    stream.read_exact(&mut buf).await.unwrap();
    (buf.len(), buf)
  }

  async fn write_all(stream: &mut TcpStream, buf: Vec<u8>) -> (usize, Vec<u8>) {
    stream.write_all(&buf).await.unwrap();
    (buf.len(), buf)
  }

  async fn bind_udp() -> UdpSocket {
    UdpSocket::bind(LOOPBACK).await.unwrap()
  }

  fn udp_addr(sock: &UdpSocket) -> SocketAddr {
    sock.local_addr().unwrap()
  }

  async fn udp_send(
    sock: &UdpSocket,
    buf: Vec<u8>,
    len: usize,
    to: SocketAddr,
  ) -> (usize, Vec<u8>) {
    sock.send_to(&buf[..len], to).await.unwrap();
    (len, buf)
  }

  async fn udp_recv(sock: &UdpSocket, mut buf: Vec<u8>) -> (usize, SocketAddr, Vec<u8>) {
    let (got, from) = sock.recv_from(&mut buf).await.unwrap();
    (got, from, buf)
  }
}

#[cfg(unix)]
impl NetUds for SmolNet {
  type UnixListener = UnixListener;
  type UnixStream = UnixStream;

  async fn bind_uds(path: &Path) -> UnixListener {
    UnixListener::bind(path).unwrap()
  }

  async fn accept_uds(listener: &UnixListener) -> UnixStream {
    listener.accept().await.unwrap().0
  }

  async fn connect_uds(path: &Path) -> UnixStream {
    UnixStream::connect(path).await.unwrap()
  }

  async fn uds_read(stream: &mut UnixStream, mut buf: Vec<u8>) -> (usize, Vec<u8>) {
    let got = stream.read(&mut buf).await.unwrap();
    (got, buf)
  }

  async fn uds_write_all(stream: &mut UnixStream, buf: Vec<u8>) -> (usize, Vec<u8>) {
    stream.write_all(&buf).await.unwrap();
    (buf.len(), buf)
  }

  fn unlink_uds(path: &Path) {
    let _ = remove_file(path);
  }
}

net_scene!(
  SmolNet,
  Echo64 => Echo64,
  UdpPing => UdpPing,
  EchoMulti64 => EchoMulti64,
  TcpProxy4k => TcpProxy4k,
  UdpBatch64 => UdpBatch64,
);

net_case!(
  SmolNet,
  pipe64k => Pipe64k,
  conn_rate => ConnRate,
  #[cfg(unix)]
  uds64k => Uds64k,
);

/// Registers the `smol` network scenes.
pub fn reg(reg: &mut Registry) {
  let msg_unit = || vec![("msg_b", MSG as u64)];
  reg.sync("net/tcp_echo_64b", Work::Op, msg_unit(), Echo64::new);
  reg.sync_once(
    "net/tcp_pipe_64k",
    Work::Byte,
    vec![("chunk_b", CHUNK as u64), ("total_b", TOTAL)],
    Pipe64k::new,
  );
  reg.sync("net/tcp_conn_rate", Work::Op, Vec::new(), ConnRate::new);
  reg.sync("net/udp_pingpong", Work::Op, msg_unit(), UdpPing::new);
  reg.sync(
    "net/tcp_echo_multi_64",
    Work::Op,
    vec![("msg_b", MSG as u64), ("conn", MULTI_CONN as u64)],
    EchoMulti64::new,
  );
  reg.sync(
    "net/tcp_proxy_4k",
    Work::Op,
    vec![("msg_b", PROXY_CHUNK as u64)],
    TcpProxy4k::new,
  );
  reg.sync(
    "net/udp_batch_64",
    Work::Msg,
    vec![("msg_b", MSG as u64), ("batch", BATCH_PKT as u64)],
    UdpBatch64::new,
  );
  #[cfg(unix)]
  reg.sync_once(
    "net/uds_echo_64k",
    Work::Byte,
    vec![("chunk_b", CHUNK as u64), ("total_b", TOTAL)],
    Uds64k::new,
  );
  reg.skip(
    "net/tcp_echo_mesh",
    "smol",
    Work::Op,
    Vec::new(),
    "multi-core mesh row is implemented for hio only",
  );
}
