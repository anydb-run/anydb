//! Full-stack end-to-end tests over the assembled `hio` facade.
//!
//! Every test drives the real platform kernel through the statically bound
//! driver: symmetric multi-core reuse listeners, cross-core mesh spawn, 64
//! datagram batches with coalesced segments, local stream frames, Direct I/O
//! plus zero-copy file transfer over plain and TLS transports, an HTTPS request
//! client with connection reuse, and the fifty-thousand-operation burst that
//! proves idle memory returns to the allocator.

#![cfg(all(
  feature = "fs",
  feature = "mesh",
  feature = "net",
  feature = "req",
  feature = "tcp",
  feature = "tls",
  feature = "udp",
  feature = "uds",
  not(miri)
))]
#![expect(
  clippy::disallowed_macros,
  reason = "the test binary reports skipped platform cases on stderr"
)]
#[cfg(unix)]
use std::process::Command;
#[expect(
  clippy::disallowed_types,
  reason = "rustls requires Arc for shared TLS configuration"
)]
use std::sync::Arc;
use std::{
  env, fs as std_fs,
  io::{self, ErrorKind},
  net::Ipv4Addr,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::Duration,
};

#[cfg(feature = "mock")]
use hio::MockRuntime;
use hio::{
  Backend, Cap, Runtime,
  buf::{AlignedBuf, AsyncReadRent, LocalBufMut, ReadRentExt, WriteRentExt},
  fs::{self, open_opt, send_file, send_file_fallback},
  net::NetCore,
  req::{AlpnPolicy, Client as ReqClient},
  tcp::{TcpListener, TcpStream},
  time::timeout,
  tls::{SecretExtract, TlsAcceptor, TlsConnector},
  r#trait::ReactorKind,
};
use hio_trait::IoDriver;

#[path = "e2e/mem_shrink.rs"]
mod mem_shrink;
#[path = "e2e/net_and_mesh.rs"]
mod net_and_mesh;

/// Bytes of the Direct I/O file and of both loopback transfers.
const BULK_LEN: usize = 256 * 1024;

/// Largest accepted HTTP request head.
const HTTP_HEAD_MAX: usize = 16 * 1024;

/// Bytes one HTTP head read offers.
const HTTP_READ_CHUNK: usize = 256;

/// One HTTP response the loopback TLS server repeats on a kept-alive stream.
const HTTP_RESPONSE: &[u8] =
  b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok";

/// Temporary directory removed when the test ends, whatever the outcome.
struct TempDir {
  /// Directory owned by the guard.
  path: PathBuf,
}

impl TempDir {
  /// Creates a fresh directory named for `tag`.
  fn new(tag: &str) -> Self {
    let path = env::temp_dir().join(format!("hio-e2e-{tag}-{}", process::id()));
    let _ = std_fs::remove_dir_all(&path);
    std_fs::create_dir_all(&path).expect("create the temporary directory");
    Self { path }
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = std_fs::remove_dir_all(&self.path);
  }
}

/// Local socket path kept below the macOS `SUN_LEN` bound.
fn sock_path(dir: &Path) -> PathBuf {
  let path = dir.join("agent.sock");
  if path.as_os_str().len() < 96 {
    return path;
  }
  #[cfg(unix)]
  let fallback = Path::new("/tmp").join(format!("hio-e2e-{}.sock", process::id()));
  #[cfg(not(unix))]
  let fallback = env::temp_dir().join(format!("hio-e2e-{}.sock", process::id()));
  assert!(fallback.as_os_str().len() < 96, "socket path is too long");
  fallback
}

/// Resident set size of this process in KiB, when the platform exposes it.
#[cfg(unix)]
#[expect(clippy::disallowed_methods, reason = "ps probes process RSS on Unix")]
fn rss_kb() -> Option<u64> {
  let pid = process::id().to_string();
  let out = Command::new("ps")
    .args(["-o", "rss=", "-p", &pid])
    .output()
    .ok()?;
  if !out.status.success() {
    return None;
  }
  String::from_utf8(out.stdout).ok()?.trim().parse().ok()
}

/// Resident set size of this process in KiB, when the platform exposes it.
#[cfg(not(unix))]
fn rss_kb() -> Option<u64> {
  None
}

/// The facade runtime exposes the probed capability of the driver it built.
#[test]
fn runtime_cap_matches_reactor_and_feature() -> io::Result<()> {
  let rt = Runtime::new()?;
  let cap: Cap = rt.cap();
  assert_eq!(cap, rt.driver().cap(), "the facade forwards the probed cap");
  assert_eq!(
    Runtime::CAP,
    <hio::PlatDriver as IoDriver>::CAP,
    "the const promise is the primary driver's"
  );

  // The reported reactor names the loop this runtime actually built.
  #[cfg(target_os = "linux")]
  {
    let want = match rt.backend() {
      Backend::IoUring => ReactorKind::IoUring,
      Backend::Epoll => ReactorKind::Epoll,
      other => panic!("a built runtime reports a resolved loop, not {other:?}"),
    };
    assert_eq!(cap.reactor, want, "reactor follows the built loop");
    assert_eq!(
      Runtime::CAP.reactor,
      ReactorKind::IoUring,
      "the primary Linux loop is io_uring"
    );
  }
  #[cfg(target_os = "macos")]
  {
    assert_eq!(rt.backend(), Backend::Kqueue);
    assert_eq!(cap.reactor, ReactorKind::Kqueue, "macOS reports kqueue");
    assert_eq!(Runtime::CAP.reactor, ReactorKind::Kqueue);
  }
  #[cfg(target_os = "windows")]
  {
    assert_eq!(rt.backend(), Backend::Iocp);
    assert_eq!(cap.reactor, ReactorKind::Iocp, "Windows reports IOCP");
    assert_eq!(Runtime::CAP.reactor, ReactorKind::Iocp);
  }

  // These flags follow exactly the feature that compiles the layer behind them
  // on every loop: a readiness backend reports its compile-time promise
  // unchanged, and the file and signal layers answer with constants, so
  // nothing can degrade them.
  assert_eq!(cap.direct_io, cfg!(feature = "fs"), "direct_io");
  assert_eq!(cap.uds_pass, cfg!(feature = "uds"), "uds_pass");
  assert_eq!(cap.shm, cfg!(feature = "shm"), "shm");
  assert_eq!(cap.watch, cfg!(feature = "watch"), "watch");
  assert_eq!(cap.mount_watch, cfg!(feature = "watch"), "mount_watch");
  assert_eq!(cap.proc_spawn, cfg!(feature = "proc"), "proc_spawn");
  assert_eq!(cap.tty, cfg!(feature = "tty"), "tty");
  assert_eq!(
    cap.signal.is_empty(),
    !cfg!(feature = "signal"),
    "signal follows the signal layer"
  );

  // `send_file` is the one flag a loop may withdraw after building: the Linux
  // `io_uring` driver probes `IORING_OP_SPLICE`, so a kernel without it reports
  // `false` even though the compiled layers promise the transfer. Every other
  // loop answers with the compile-time value.
  #[cfg(target_os = "linux")]
  let probed = rt.backend() == Backend::IoUring;
  #[cfg(not(target_os = "linux"))]
  let probed = false;
  if probed {
    assert!(
      !cap.send_file || Runtime::CAP.send_file,
      "the runtime probe never exceeds the compile-time promise"
    );
    if !cfg!(all(feature = "tcp", feature = "fs")) {
      assert!(!cap.send_file, "send_file needs the tcp and fs layers");
    }
  } else {
    assert_eq!(
      cap.send_file,
      cfg!(all(feature = "tcp", feature = "fs")),
      "send_file follows the compiled tcp and fs layers"
    );
  }

  // The mock loop mirrors every capability for in-memory tests.
  #[cfg(feature = "mock")]
  {
    use hio_mock::MockDriver;

    let mock = MockRuntime::new()?;
    assert_eq!(mock.cap(), mock.driver().cap());
    assert_eq!(MockRuntime::CAP, <MockDriver as IoDriver>::CAP);
    assert_eq!(mock.cap().reactor, ReactorKind::Mock);
  }
  Ok(())
}

/// Reads one HTTP request head, reporting `false` on a closed stream.
async fn read_http_head<S: AsyncReadRent>(src: &mut S) -> io::Result<bool> {
  let mut acc = Vec::with_capacity(HTTP_READ_CHUNK);
  loop {
    let (res, chunk) = src.read(LocalBufMut::with_cap(HTTP_READ_CHUNK)).await;
    let cnt = res?;
    if cnt == 0 {
      return Ok(false);
    }
    acc.extend_from_slice(&chunk.as_slice()[..cnt]);
    // The client writes one request and waits for its response, so the
    // terminator can only land at the end of the accumulated bytes.
    if acc.ends_with(b"\r\n\r\n") {
      return Ok(true);
    }
    if acc.len() > HTTP_HEAD_MAX {
      return Err(io::Error::new(
        ErrorKind::InvalidData,
        "request head too large",
      ));
    }
  }
}

/// Builds one trusting client configuration and one server configuration.
#[expect(
  clippy::disallowed_types,
  reason = "rustls requires Arc for shared server configuration"
)]
fn tls_pair() -> (rustls::ClientConfig, Arc<rustls::ServerConfig>) {
  use rustls::{
    ClientConfig, RootCertStore, ServerConfig,
    pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer},
  };
  use rustls_graviola_quic::default_provider;

  // The fixture carries the loopback IP SAN, so the URL needs no host table.
  let cert_der = CertificateDer::from(hio_fixture::LOCALHOST_CERT_DER);
  let key = PrivateKeyDer::from(PrivatePkcs8KeyDer::from(hio_fixture::KEY_DER));
  let mut root_li = RootCertStore::empty();
  root_li.add(cert_der.clone()).expect("trust anchor");
  let mut client = ClientConfig::builder_with_provider(Arc::new(default_provider()))
    .with_safe_default_protocol_versions()
    .expect("safe protocol versions")
    .with_root_certificates(root_li)
    .with_no_client_auth();
  client.enable_secret_extraction();
  let mut server = ServerConfig::builder_with_provider(Arc::new(default_provider()))
    .with_safe_default_protocol_versions()
    .expect("safe protocol versions")
    .with_no_client_auth()
    .with_single_cert(vec![cert_der], key)
    .expect("server configuration");
  server.enable_secret_extraction();
  server.send_tls13_tickets = 0;
  server.alpn_protocols = vec![b"http/1.1".to_vec()];
  (client, Arc::new(server))
}

/// Direct I/O writes a file, then zero-copy and TLS transfers move it to peers.
#[test]
#[expect(
  clippy::disallowed_types,
  reason = "rustls requires an Arc for the shared server configuration"
)]
fn direct_io_send_file_and_tls_bulk() -> io::Result<()> {
  let dir = TempDir::new("bulk");
  let payload: Vec<u8> = (0..BULK_LEN)
    .map(|idx| (idx as u8).wrapping_mul(7))
    .collect();
  let rt = Runtime::new()?;

  rt.block_on(async {
    let core = NetCore::new(Rc::clone(rt.driver()));
    let path = dir.path.join("bulk.bin");

    if rt.driver().cap().direct_io
      && let Ok(file) = open_opt()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .direct(true)
        .open(&path)
        .await
    {
      // `with_zeroed` already exposes the whole zero-initialized capacity, and
      // `BULK_LEN` is a whole number of 4 KB sectors.
      let mut abuf = AlignedBuf::with_zeroed(BULK_LEN);
      abuf.as_mut_slice().copy_from_slice(&payload);
      let (res, _buf) = file.write_all_at(abuf, 0).await;
      res.expect("aligned Direct I/O write");
      file.sync_data().await.expect("flush the aligned write");
      file.close().await.expect("close the Direct I/O file");
    } else {
      fs::write(&path, &payload).await.expect("buffered write");
    }

    let file = fs::open(&path).await.expect("open the bulk file");

    // Zero-copy transfer against a plain loopback stream.
    let listener = TcpListener::bind(core.clone(), (Ipv4Addr::LOCALHOST, 0))?;
    let addr = listener.local_addr()?;
    let receiver = hio::spawn_local(async move {
      let (mut stream, _peer) = listener.accept().await?;
      let (res, got) = stream.read_exact(vec![0u8; BULK_LEN]).await;
      res?;
      listener.close().await?;
      Ok::<_, io::Error>(got)
    });
    let stream = TcpStream::connect(core.clone(), addr).await?;
    let sent = send_file(&file, &stream, 0, BULK_LEN as u64).await?;
    assert_eq!(sent, BULK_LEN as u64);
    let got = receiver.await.expect("receiver task")?;
    assert_eq!(got, payload, "zero-copy bytes reach the plain peer");
    drop(stream);

    // Complete TLS handshake and a bulk transfer through the record layer.
    let (client_cfg, server_cfg) = tls_pair();
    let listener = TcpListener::bind(core.clone(), (Ipv4Addr::LOCALHOST, 0))?;
    let addr = listener.local_addr()?;
    let acceptor = TlsAcceptor::new(server_cfg, core.shared_pool());
    let receiver = hio::spawn_local(async move {
      let (tcp, _peer) = listener.accept().await?;
      let mut tls = acceptor.accept(tcp).await?;
      let (res, got) = tls.read_exact(vec![0u8; BULK_LEN]).await;
      res?;
      listener.close().await?;
      Ok::<_, io::Error>(got)
    });
    let tcp = TcpStream::connect(core.clone(), addr).await?;
    let connector = TlsConnector::new(Arc::new(client_cfg), core.shared_pool());
    let mut tls = connector
      .connect(&Ipv4Addr::LOCALHOST.to_string(), tcp)
      .await?;
    let sent = if tls.is_ktls_offloaded() {
      // The kernel protects the records, so the zero-copy call carries plaintext.
      eprintln!("e2e: TLS record protection is in the kernel");
      send_file(&file, &tls, 0, BULK_LEN as u64).await?
    } else {
      eprintln!("e2e: kernel TLS unavailable, using the userspace record layer");
      send_file_fallback::<hio::PlatDriver, _, _>(
        &file,
        &mut tls,
        0,
        BULK_LEN as u64,
        core.pool().local_pool(),
      )
      .await?
    };
    assert_eq!(sent, BULK_LEN as u64);
    let got = receiver.await.expect("TLS receiver task")?;
    assert_eq!(got, payload, "bulk bytes reach the TLS peer");
    file.close().await?;
    Ok::<_, io::Error>(())
  })
}

/// An HTTPS request client reuses one kept-alive pooled TLS connection.
#[test]
fn https_req_pool_reuse() -> io::Result<()> {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let core = NetCore::new(Rc::clone(rt.driver()));
    let (client_cfg, server_cfg) = tls_pair();
    let listener = TcpListener::bind(core.clone(), (Ipv4Addr::LOCALHOST, 0))?;
    let addr = listener.local_addr()?;
    let acceptor = TlsAcceptor::new(server_cfg, core.shared_pool());

    // One accepted TLS connection serves every kept-alive request, so a second
    // request proves the pool reused the first connection.
    let server = hio::spawn_local(async move {
      let (tcp, _peer) = listener.accept().await?;
      let mut tls = acceptor.accept(tcp).await?;
      // A pooled client closes the transport without a TLS close notification,
      // so a read failure after the last response is the expected end.
      loop {
        match read_http_head(&mut tls).await {
          Ok(true) => {
            if tls.write_all(HTTP_RESPONSE.to_vec()).await.0.is_err() {
              break;
            }
          }
          Ok(false) | Err(_) => break,
        }
      }
      Ok::<_, io::Error>(())
    });

    let client = ReqClient::builder(Rc::clone(rt.driver()))
      .with_tls_cfg(client_cfg)
      .with_alpn(AlpnPolicy::Http1Only)
      .with_timeout(Duration::from_secs(5))
      .build()
      .expect("HTTPS client");
    let base = format!("https://{addr}/");

    for _ in 0..2 {
      let body = client
        .get(format!("{base}probe"))
        .send()
        .await
        .expect("HTTPS request")
        .into_buf()
        .await
        .expect("response body");
      assert_eq!(body.as_slice(), b"ok");
      assert_eq!(
        client.idle_conn_cnt(),
        1,
        "the connection returns to the pool"
      );
    }

    #[cfg(target_os = "linux")]
    if client.ktls_conn_cnt() > 0 {
      eprintln!("e2e: the pooled HTTPS connection is kernel-offloaded");
    }

    drop(client);
    timeout(Duration::from_secs(2), server)
      .await
      .expect("server exits after the last connection")
      .expect("server task")?;
    Ok::<_, io::Error>(())
  })
}
