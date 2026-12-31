//! HTTP keep-alive scenes pitting `hio::req` against `reqwest` and `hyper`.
//!
//! One persistent loopback server answers every request with a fixed body on a
//! reused HTTP/1.1 connection, so the rows measure request framing, pooling and
//! the per-request client cost rather than connection setup. The server thread
//! starts once per case and stays outside every timed batch; the async
//! `reqwest` and `hyper` clients share the same plain and TLS transports.

mod server;

use std::{hint::black_box, rc::Rc, sync::Arc};

#[cfg(feature = "bench-hyper")]
use bytes::Bytes;
use hio::req::{AlpnPolicy, Client as HioClient};
#[cfg(feature = "bench-hyper")]
use http_body_util::{BodyExt, Empty};
#[cfg(feature = "bench-hyper")]
use hyper::{
  Request, Result as HyperResult,
  client::conn::http1::{self as hyper_http1, SendRequest},
  header::HOST as HOST_HEADER,
};
#[cfg(feature = "bench-hyper")]
use hyper_util::rt::TokioIo;
use reqwest::Client as RivalClient;
#[cfg(feature = "bench-hyper")]
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, RootCertStore};
use rustls_graviola_quic::default_provider;
#[cfg(feature = "bench-hyper")]
use tokio::net::TcpStream as TokioTcpStream;
#[cfg(feature = "bench-hyper")]
use tokio::task::JoinHandle as TokioJoinHandle;
use tokio::{
  runtime::{Builder as TokioBuilder, Runtime as TokioRuntime},
  task::{LocalSet, spawn_local},
};
#[cfg(feature = "bench-hyper")]
use tokio_rustls::TlsConnector;

#[cfg(feature = "bench-hyper")]
use self::server::HOST;
use self::server::{IO_TIMEOUT, Server, Wire};
#[cfg(feature = "bench-hyper")]
use crate::lib_meta::{META_HYPER_CT, META_HYPER_MT};
use crate::{
  ProfileMeta, Registry, RowMeta,
  base::{SyncCase, Work},
  lib_meta::{META_REQWEST, hio_req_meta},
  rt::hio_rt::HioRt,
};

/// Request target every scene asks for.
const PATH: &str = "/probe";
/// Body of the small-response scenes.
const BODY: &[u8] = b"ok";
/// Body of the large-response scene.
const BODY_LARGE_BYTE: usize = 64 * 1024;
/// Status every measured request must answer with.
const STATUS_OK: u16 = 200;
/// Connections driven concurrently by the concurrent scene.
const CONCURRENT: u64 = 16;

/// `hio::req` driver over one scene transport.
struct HioCase {
  /// Persistent client built on the first `prep` and reused across batches.
  client: Option<HioClient>,
  /// Cached request target URL, built on the first `prep`.
  url: Option<Rc<str>>,
  /// Real OS driver runtime the client runs on.
  rt: HioRt,
  /// Persistent request server, started on the first `prep`.
  srv: Option<Server>,
  /// Transport wire of the scene.
  wire: Wire,
  /// Requests fired concurrently by one batch.
  concurrent: u64,
  /// Body length every request must receive.
  body_byte: usize,
  /// Whether the row reports bytes rather than request count.
  byte_work: bool,
}

impl HioCase {
  /// Creates one case with its runtime and configuration.
  fn new(wire: Wire, body_byte: usize, concurrent: u64, byte_work: bool) -> Self {
    Self {
      client: None,
      url: None,
      rt: HioRt::new(),
      srv: None,
      wire,
      concurrent,
      body_byte,
      byte_work,
    }
  }

  /// Builds the request client of the scene transport.
  fn build(&self) -> HioClient {
    let srv = self.srv.as_ref().expect("request server built by prep");
    let mut builder = HioClient::builder(Rc::clone(self.rt.driver()));
    if let Some(tls) = &srv.tls {
      builder = builder
        .with_tls_cfg(tls.client.clone())
        .with_alpn(AlpnPolicy::Http1Only);
    }
    builder.build().expect("hio request client")
  }
}

impl SyncCase for HioCase {
  const NAME: &'static str = "hio-req";

  fn prep(&mut self) {
    if self.srv.is_none() {
      let srv = Server::new(self.wire, self.body_byte);
      self.url = Some(Rc::<str>::from(format!("{}{PATH}", srv.base)));
      self.srv = Some(srv);
    }
    if self.client.is_none() {
      self.client = Some(self.build());
    }
  }

  fn profile_meta(&self) -> Option<ProfileMeta> {
    Some(self.rt.profile_meta())
  }

  fn run(&mut self, iter: u64) -> u64 {
    let client = self.client.as_ref().expect("client built by prep").clone();
    let url = self.url.as_ref().expect("url built by prep");
    let concurrent = self.concurrent;
    let body_byte = self.body_byte;
    let byte_work = self.byte_work;
    let rt = &self.rt;
    rt.drive(async move {
      let share = (iter / concurrent).max(1);
      let total = share * concurrent;
      if concurrent == 1 {
        let got = hio_batch(client, url, total, body_byte).await;
        black_box(got);
        return if byte_work {
          total * body_byte as u64
        } else {
          total
        };
      }
      let mut handle_li = Vec::with_capacity(concurrent as usize);
      for _ in 0..concurrent {
        let client = client.clone();
        let url = Rc::clone(url);
        handle_li.push(hio::spawn_local(async move {
          hio_batch(client, &url, share, body_byte).await
        }));
      }
      let mut got = 0_usize;
      for handle in handle_li {
        got += handle.await.expect("hio concurrent request task");
      }
      black_box(got);
      if byte_work {
        total * body_byte as u64
      } else {
        total
      }
    })
  }
}

/// Sends `iter` keep-alive requests and returns the received body bytes.
///
/// The target is lent to the client as a `&str`, which it stores as
/// `Cow::Borrowed`, so the per-request loop copies no URL text. Only the
/// request head and buffer handling allocate inside the timed loop.
async fn hio_batch(client: HioClient, url: &str, iter: u64, body_byte: usize) -> usize {
  let mut got = 0_usize;
  for _ in 0..iter {
    let resp = client.get(url).send().await.expect("hio request send");
    assert_eq!(resp.status().as_u16(), STATUS_OK, "hio request status");
    let body = resp.into_buf().await.expect("hio request body");
    got += body.as_slice().len();
  }
  assert_eq!(got, iter as usize * body_byte, "hio request body");
  got
}

/// Asynchronous `reqwest` driver over one scene transport.
struct RivalCase {
  /// Persistent client built on the first `prep` and reused across batches.
  client: Option<RivalClient>,
  /// Cached request target URL, built on the first `prep`.
  url: Option<Rc<str>>,
  /// Local task set of the client runtime.
  local: Option<LocalSet>,
  /// Tokio runtime the async client needs.
  rt: Option<TokioRuntime>,
  /// Persistent request server, started on the first `prep`.
  srv: Option<Server>,
  /// Transport wire of the scene.
  wire: Wire,
  /// Requests fired concurrently by one batch.
  concurrent: u64,
  /// Body length every request must receive.
  body_byte: usize,
  /// Whether the row reports bytes rather than request count.
  byte_work: bool,
}

impl RivalCase {
  /// Creates one case with unbuilt server, runtime and client, filled by the first `prep`.
  fn new(wire: Wire, body_byte: usize, concurrent: u64, byte_work: bool) -> Self {
    Self {
      client: None,
      url: None,
      local: None,
      rt: None,
      srv: None,
      wire,
      concurrent,
      body_byte,
      byte_work,
    }
  }

  /// Builds the async client of the scene transport.
  fn build(&self) -> RivalClient {
    let srv = self.srv.as_ref().expect("request server built by prep");
    // Keep every persistent connection of the concurrent scene idle between
    // batches; a cap of one would force 15 of the 16 connections to reconnect
    // and time the handshake instead of pool reuse.
    let tls_cfg = match &srv.tls {
      Some(tls) => tls.client.clone(),
      None => ClientConfig::builder_with_provider(Arc::new(default_provider()))
        .with_safe_default_protocol_versions()
        .expect("safe tls versions")
        .with_root_certificates(RootCertStore::empty())
        .with_no_client_auth(),
    };
    RivalClient::builder()
      .timeout(IO_TIMEOUT)
      .pool_max_idle_per_host(self.concurrent as usize)
      .tls_backend_preconfigured(tls_cfg)
      .build()
      .expect("reqwest client")
  }
}

impl SyncCase for RivalCase {
  const NAME: &'static str = "reqwest";

  fn prep(&mut self) {
    if self.srv.is_none() {
      let srv = Server::new(self.wire, self.body_byte);
      self.url = Some(Rc::<str>::from(format!("{}{PATH}", srv.base)));
      self.srv = Some(srv);
    }
    if self.rt.is_none() {
      let mut builder = TokioBuilder::new_current_thread();
      builder.enable_all();
      self.rt = Some(builder.build().expect("reqwest runtime"));
    }
    if self.local.is_none() {
      self.local = Some(LocalSet::new());
    }
    if self.client.is_none() {
      self.client = Some(self.build());
    }
  }

  fn run(&mut self, iter: u64) -> u64 {
    let client = self.client.as_ref().expect("client built by prep").clone();
    let url = self.url.as_ref().expect("url built by prep");
    let concurrent = self.concurrent;
    let body_byte = self.body_byte;
    let byte_work = self.byte_work;
    let rt = self.rt.as_ref().expect("reqwest runtime built by prep");
    let local = self
      .local
      .as_ref()
      .expect("reqwest local set built by prep");
    local.block_on(rt, async move {
      let share = (iter / concurrent).max(1);
      let total = share * concurrent;
      if concurrent == 1 {
        let got = rival_batch(client, url, total, body_byte).await;
        black_box(got);
        return if byte_work {
          total * body_byte as u64
        } else {
          total
        };
      }
      let mut handle_li = Vec::with_capacity(concurrent as usize);
      for _ in 0..concurrent {
        let client = client.clone();
        let url = Rc::clone(url);
        handle_li.push(spawn_local(async move {
          rival_batch(client, &url, share, body_byte).await
        }));
      }
      let mut got = 0_usize;
      for handle in handle_li {
        got += handle.await.expect("reqwest concurrent task");
      }
      black_box(got);
      if byte_work {
        total * body_byte as u64
      } else {
        total
      }
    })
  }
}

/// Sends `iter` keep-alive requests through the async `reqwest` client.
///
/// `IntoUrl for &str` parses the text into an owned `Url` on every request, so
/// this arm allocates once per iteration for the target while the `hio` arm
/// only borrows it. That parse is part of the client's real per-request work
/// and is left in the timed window; it is not a benchmark artefact.
async fn rival_batch(client: RivalClient, url: &str, iter: u64, body_byte: usize) -> usize {
  let mut got = 0_usize;
  for _ in 0..iter {
    let resp = client.get(url).send().await.expect("reqwest request send");
    assert_eq!(resp.status().as_u16(), STATUS_OK, "reqwest request status");
    got += resp.bytes().await.expect("reqwest request body").len();
  }
  assert_eq!(got, iter as usize * body_byte, "reqwest request body");
  got
}

/// Opens one persistent hyper HTTP/1.1 connection and spawns its driver task.
#[cfg(feature = "bench-hyper")]
async fn hyper_connect(
  authority: &str,
  tls: Option<&TlsConnector>,
  server_name: &ServerName<'static>,
) -> (SendRequest<Empty<Bytes>>, TokioJoinHandle<HyperResult<()>>) {
  let tcp = TokioTcpStream::connect(authority)
    .await
    .expect("hyper tcp connect");
  let _ = tcp.set_nodelay(true);
  let (mut sender, conn_task) = match tls {
    Some(connector) => {
      let stream = connector
        .connect(server_name.clone(), tcp)
        .await
        .expect("hyper tls handshake");
      let (sender, conn) = hyper_http1::handshake(TokioIo::new(stream))
        .await
        .expect("hyper handshake");
      // The task carries the connection error out instead of discarding it, so
      // a broken keep-alive path fails cleanly when drained or awaited.
      (sender, tokio::spawn(conn))
    }
    None => {
      let (sender, conn) = hyper_http1::handshake(TokioIo::new(tcp))
        .await
        .expect("hyper handshake");
      (sender, tokio::spawn(conn))
    }
  };
  // A worker thread may not have polled the spawned connection. A request sent
  // before the first poll is rejected as "not ready".
  sender.ready().await.expect("hyper connection ready");
  (sender, conn_task)
}

/// Sends `iter` keep-alive requests over one persistent hyper HTTP/1.1 connection.
#[cfg(feature = "bench-hyper")]
async fn hyper_send_batch(
  sender: &mut SendRequest<Empty<Bytes>>,
  authority: &str,
  iter: u64,
  body_byte: usize,
) -> usize {
  let mut got = 0_usize;
  for _ in 0..iter {
    // Readiness is per request: the connection future publishes it again only
    // after it has drained the previous response.
    sender.ready().await.expect("hyper connection ready");
    let req = Request::builder()
      .method("GET")
      .uri(PATH)
      .header(HOST_HEADER, authority)
      .body(Empty::<Bytes>::new())
      .expect("hyper request");
    let resp = sender.send_request(req).await.expect("hyper request send");
    assert_eq!(resp.status().as_u16(), STATUS_OK, "hyper response status");
    let body = resp
      .into_body()
      .collect()
      .await
      .expect("hyper response body")
      .to_bytes();
    got += body.len();
  }
  assert_eq!(got, iter as usize * body_byte, "hyper request body");
  got
}

/// `hyper` 1.x low level client on a tokio runtime of `MT` worker width.
///
/// The runtime, server and persistent connections are built once on the first
/// `prep`; current-thread and four-worker variants keep the same protocol path
/// so only the scheduler differs.
#[cfg(feature = "bench-hyper")]
struct HyperCase<const MT: bool> {
  /// Persistent request senders reused across batches.
  sender_li: Vec<SendRequest<Empty<Bytes>>>,
  /// Background connection tasks matching `sender_li`.
  conn_li: Vec<TokioJoinHandle<HyperResult<()>>>,
  /// Cached request `Host` authority, built on the first `prep`.
  authority: Option<Arc<str>>,
  /// Tokio runtime the client and its connection tasks run on.
  rt: Option<TokioRuntime>,
  /// Persistent request server, started on the first `prep`.
  srv: Option<Server>,
  /// Transport wire of the scene.
  wire: Wire,
  /// Requests fired concurrently by one batch.
  concurrent: u64,
  /// Body length every request must receive.
  body_byte: usize,
  /// Whether the row reports bytes rather than request count.
  byte_work: bool,
}

#[cfg(feature = "bench-hyper")]
impl<const MT: bool> HyperCase<MT> {
  /// Creates one case with unbuilt server, runtime and connections.
  fn new(wire: Wire, body_byte: usize, concurrent: u64, byte_work: bool) -> Self {
    Self {
      sender_li: Vec::new(),
      conn_li: Vec::new(),
      authority: None,
      rt: None,
      srv: None,
      wire,
      concurrent,
      body_byte,
      byte_work,
    }
  }

  /// Lazily initializes the server and runtime and opens `self.concurrent`
  /// persistent connections once.
  fn prep_conn(&mut self) {
    if self.srv.is_none() {
      let srv = Server::new(self.wire, self.body_byte);
      let authority = srv
        .base
        .split_once("://")
        .expect("hyper server base scheme")
        .1;
      self.authority = Some(Arc::<str>::from(authority));
      self.srv = Some(srv);
    }
    if self.rt.is_none() {
      let mut builder = if MT {
        let mut builder = TokioBuilder::new_multi_thread();
        builder.worker_threads(4);
        builder
      } else {
        TokioBuilder::new_current_thread()
      };
      builder.enable_all();
      self.rt = Some(builder.build().expect("hyper tokio runtime"));
    }
    if self.sender_li.is_empty() {
      let target = self.concurrent as usize;
      let srv = self.srv.as_ref().expect("hyper server built by prep");
      let rt = self.rt.as_ref().expect("hyper runtime built by prep");
      let tls = srv
        .tls
        .as_ref()
        .map(|tls| TlsConnector::from(Arc::new(tls.client.clone())));
      let server_name = ServerName::try_from(HOST.to_string()).expect("hyper server name");
      let authority = self
        .authority
        .as_deref()
        .expect("hyper authority built by prep");
      let sender_li = &mut self.sender_li;
      let conn_li = &mut self.conn_li;
      sender_li.reserve(target);
      conn_li.reserve(target);
      rt.block_on(async {
        for _ in 0..target {
          let (sender, task) = hyper_connect(authority, tls.as_ref(), &server_name).await;
          sender_li.push(sender);
          conn_li.push(task);
        }
      });
    }
  }

  /// Runs one timed batch of `iter` keep-alive requests.
  fn batch(&mut self, iter: u64) -> u64 {
    let rt = self.rt.as_ref().expect("hyper runtime built by prep");
    let authority = self
      .authority
      .as_ref()
      .expect("hyper authority built by prep");
    let concurrent = self.concurrent;
    let body_byte = self.body_byte;
    let byte_work = self.byte_work;
    let share = (iter / concurrent).max(1);
    let total = share * concurrent;
    if concurrent == 1 {
      let sender = &mut self.sender_li[0];
      let got = rt.block_on(hyper_send_batch(sender, authority, total, body_byte));
      black_box(got);
    } else {
      let sender_li = &mut self.sender_li;
      let got = rt.block_on(async {
        let mut handle_li = Vec::with_capacity(concurrent as usize);
        for mut sender in sender_li.drain(..) {
          let authority = Arc::clone(authority);
          handle_li.push(tokio::spawn(async move {
            let got = hyper_send_batch(&mut sender, &authority, share, body_byte).await;
            (sender, got)
          }));
        }
        let mut got = 0_usize;
        for handle in handle_li {
          let (sender, part) = handle.await.expect("hyper concurrent task");
          sender_li.push(sender);
          got += part;
        }
        got
      });
      black_box(got);
    }
    if byte_work {
      total * body_byte as u64
    } else {
      total
    }
  }
}

#[cfg(feature = "bench-hyper")]
impl<const MT: bool> Drop for HyperCase<MT> {
  fn drop(&mut self) {
    // Drop every sender first so the background connection tasks observe EOF
    // and finish before the runtime and server drop.
    self.sender_li.clear();
    if let Some(rt) = &self.rt {
      let conn_li = &mut self.conn_li;
      rt.block_on(async {
        for task in conn_li.drain(..) {
          let _ = task.await;
        }
      });
    }
  }
}

#[cfg(feature = "bench-hyper")]
impl SyncCase for HyperCase<false> {
  const NAME: &'static str = "hyper-ct";

  fn prep(&mut self) {
    self.prep_conn();
  }

  fn run(&mut self, iter: u64) -> u64 {
    self.batch(iter)
  }
}

#[cfg(feature = "bench-hyper")]
impl SyncCase for HyperCase<true> {
  const NAME: &'static str = "hyper-mt";

  fn prep(&mut self) {
    self.prep_conn();
  }

  fn run(&mut self, iter: u64) -> u64 {
    self.batch(iter)
  }
}

/// Registers the request scenes over plain HTTP and TLS.
pub fn reg(reg: &mut Registry) {
  // The `hio` rows select `io_uring` or `epoll` inside the runtime, so they
  // stay available on any Linux kernel; the async `reqwest` baseline and the
  // hyper client never need the ring either.
  reg.set_available(true);
  let small = || vec![("body_b", BODY.len() as u64), ("keep_alive", 1)];
  let large = || vec![("body_b", BODY_LARGE_BYTE as u64), ("keep_alive", 1)];
  let conc = || {
    vec![
      ("body_b", BODY.len() as u64),
      ("keep_alive", 1),
      ("conn", CONCURRENT),
    ]
  };
  reg.set_meta(hio_req_meta());
  reg.sync("req/http_keepalive", Work::Op, small(), || {
    HioCase::new(Wire::Http, BODY.len(), 1, false)
  });
  reg.sync("req/https_keepalive", Work::Op, small(), || {
    HioCase::new(Wire::Https, BODY.len(), 1, false)
  });
  reg.sync("req/http_concurrent_16", Work::Op, conc(), || {
    HioCase::new(Wire::Http, BODY.len(), CONCURRENT, false)
  });
  reg.sync("req/http_body_64k", Work::Byte, large(), || {
    HioCase::new(Wire::Http, BODY_LARGE_BYTE, 1, true)
  });
  reg.set_meta(META_REQWEST);
  reg.sync("req/http_keepalive", Work::Op, small(), || {
    RivalCase::new(Wire::Http, BODY.len(), 1, false)
  });
  reg.sync("req/https_keepalive", Work::Op, small(), || {
    RivalCase::new(Wire::Https, BODY.len(), 1, false)
  });
  reg.sync("req/http_concurrent_16", Work::Op, conc(), || {
    RivalCase::new(Wire::Http, BODY.len(), CONCURRENT, false)
  });
  reg.sync("req/http_body_64k", Work::Byte, large(), || {
    RivalCase::new(Wire::Http, BODY_LARGE_BYTE, 1, true)
  });
  // The low level protocol stack is a separate comparison row per tokio
  // runtime width; neither merges with the high level `reqwest` client.
  #[cfg(feature = "bench-hyper")]
  {
    reg.set_meta(META_HYPER_CT);
    reg.sync("req/http_keepalive", Work::Op, small(), || {
      HyperCase::<false>::new(Wire::Http, BODY.len(), 1, false)
    });
    reg.sync("req/https_keepalive", Work::Op, small(), || {
      HyperCase::<false>::new(Wire::Https, BODY.len(), 1, false)
    });
    reg.sync("req/http_concurrent_16", Work::Op, conc(), || {
      HyperCase::<false>::new(Wire::Http, BODY.len(), CONCURRENT, false)
    });
    reg.sync("req/http_body_64k", Work::Byte, large(), || {
      HyperCase::<false>::new(Wire::Http, BODY_LARGE_BYTE, 1, true)
    });
    reg.set_meta(META_HYPER_MT);
    reg.sync("req/http_keepalive", Work::Op, small(), || {
      HyperCase::<true>::new(Wire::Http, BODY.len(), 1, false)
    });
    reg.sync("req/https_keepalive", Work::Op, small(), || {
      HyperCase::<true>::new(Wire::Https, BODY.len(), 1, false)
    });
    reg.sync("req/http_concurrent_16", Work::Op, conc(), || {
      HyperCase::<true>::new(Wire::Http, BODY.len(), CONCURRENT, false)
    });
    reg.sync("req/http_body_64k", Work::Byte, large(), || {
      HyperCase::<true>::new(Wire::Http, BODY_LARGE_BYTE, 1, true)
    });
  }
  reg.set_meta(RowMeta::default());
}
