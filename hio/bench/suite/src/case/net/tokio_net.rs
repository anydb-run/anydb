//! `tokio` current-thread adapter of the runtime-neutral network scenes.

#[cfg(unix)]
use std::{fs::remove_file, path::Path};
use std::{future::Future, hint::black_box, mem::take, net::SocketAddr};

#[cfg(unix)]
use tokio::net::{UnixListener, UnixStream};
use tokio::{
  io::{AsyncReadExt, AsyncWriteExt},
  net::{TcpListener, TcpStream, UdpSocket},
  task::{JoinHandle, spawn_local},
};

#[cfg(unix)]
use super::scene::NetUds;
use super::{
  BATCH_PKT, CHUNK, LOOPBACK, MSG, MULTI_CONN, PROXY_CHUNK, TOTAL,
  scene::{self, JoinUnwrap, NetRt, net_case, net_scene},
};
use crate::{
  Registry,
  base::{Drive, SyncCase, Work},
  rt::tokio_rt::TokioCt,
};

/// `tokio` current-thread runtime.
struct TokioNet;

impl NetRt for TokioNet {
  const NAME: &'static str = "tokio";
  type Rt = TokioCt;
  type TcpListener = TcpListener;
  type TcpStream = TcpStream;
  type Udp = UdpSocket;
  type Join = JoinUnwrap<JoinHandle<()>>;
  type JoinOut<T: 'static> = JoinUnwrap<JoinHandle<T>>;

  fn rt() -> TokioCt {
    TokioCt::real()
  }

  fn drive<F: Future<Output = u64> + 'static>(rt: &mut TokioCt, fut: F) -> u64 {
    Drive::drive(rt, fut)
  }

  fn block<T: 'static, F: Future<Output = T> + 'static>(rt: &mut TokioCt, fut: F) -> T {
    Drive::drive(rt, fut)
  }

  fn spawn(fut: impl Future<Output = ()> + 'static) -> Self::Join {
    JoinUnwrap(spawn_local(fut))
  }

  fn spawn_out<T: 'static, F: Future<Output = T> + 'static>(fut: F) -> Self::JoinOut<T> {
    JoinUnwrap(spawn_local(fut))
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
impl NetUds for TokioNet {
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
  TokioNet,
  Echo64 => Echo64,
  UdpPing => UdpPing,
  EchoMulti64 => EchoMulti64,
  TcpProxy4k => TcpProxy4k,
  UdpBatch64 => UdpBatch64,
);

net_case!(
  TokioNet,
  pipe64k => Pipe64k,
  conn_rate => ConnRate,
  #[cfg(unix)]
  uds64k => Uds64k,
);

/// Registers the `tokio` network scenes.
pub fn reg(reg: &mut Registry) {
  reg.sync(
    "net/tcp_echo_64b",
    Work::Op,
    vec![("msg_b", MSG as u64)],
    Echo64::new,
  );
  reg.sync_once(
    "net/tcp_pipe_64k",
    Work::Byte,
    vec![("chunk_b", CHUNK as u64), ("total_b", TOTAL)],
    Pipe64k::new,
  );
  reg.sync("net/tcp_conn_rate", Work::Op, Vec::new(), ConnRate::new);
  reg.sync(
    "net/udp_pingpong",
    Work::Op,
    vec![("msg_b", MSG as u64)],
    UdpPing::new,
  );
  reg.sync(
    "net/tcp_echo_multi_64",
    Work::Op,
    vec![("msg_b", MSG as u64), ("conn", MULTI_CONN as u64)],
    EchoMulti64::new,
  );
  reg.sync(
    "net/idle_wake",
    Work::Op,
    vec![("msg_b", MSG as u64), ("conn", MULTI_CONN as u64)],
    IdleWake64::new,
  );
  // The scene binds its listeners with the native `tokio` API, so the
  // std-listener conversion that used to hang after the first iteration on
  // Windows (issue 197) is no longer on this path.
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
    "tokio",
    Work::Op,
    Vec::new(),
    "multi-core mesh row is implemented for hio only",
  );
}

/// Sixty-four idle connections each watched by a persistent `tokio` local task.
struct IdleWake64 {
  rt: TokioCt,
  client_li: Vec<TcpStream>,
}

impl IdleWake64 {
  fn new() -> Self {
    Self {
      rt: TokioCt::real(),
      client_li: Vec::new(),
    }
  }
}

impl SyncCase for IdleWake64 {
  const NAME: &'static str = "tokio";

  fn prep(&mut self) {
    if !self.client_li.is_empty() {
      return;
    }
    self.client_li = Drive::drive(&mut self.rt, async {
      let listener = TcpListener::bind(LOOPBACK).await.expect("bind tokio idle");
      let addr = listener.local_addr().expect("tokio idle addr");
      let mut client_li = Vec::with_capacity(MULTI_CONN);
      for _ in 0..MULTI_CONN {
        let client = TcpStream::connect(addr).await.expect("connect tokio idle");
        client.set_nodelay(true).expect("client nodelay");
        let (mut srv, _) = listener.accept().await.expect("accept tokio idle");
        srv.set_nodelay(true).expect("srv nodelay");
        spawn_local(async move {
          let mut buf = vec![0_u8; MSG];
          while srv.read_exact(&mut buf).await.is_ok() {
            if srv.write_all(&buf).await.is_err() {
              break;
            }
          }
        });
        client_li.push(client);
      }
      client_li
    });
  }

  fn run(&mut self, iter: u64) -> u64 {
    let mut client_li = take(&mut self.client_li);
    let (client_li, cbuf) = Drive::drive(&mut self.rt, async move {
      let mut cbuf = vec![0x42_u8; MSG];
      for step in 0..iter {
        let sock = &mut client_li[(step as usize) % MULTI_CONN];
        sock.write_all(&cbuf).await.expect("tokio idle write");
        sock.read_exact(&mut cbuf).await.expect("tokio idle read");
      }
      (client_li, cbuf)
    });
    black_box(&cbuf);
    self.client_li = client_li;
    iter
  }
}
