//! Client TLS connector construction, trust-store loading and live handshake
//! verification tests.

use std::{
  env,
  ffi::OsString,
  fs, io,
  net::Ipv4Addr,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use hio::{PlatDriver, current_net_core, tcp::TcpStream};
use hio_buf::BufPool;
use hio_cert::{
  CertError,
  client::{ClientVerifyMode, tls_connector},
};
use hio_conn::{Error, ListenerCfg, NetListener, Result as NetResult, TlsAcceptorSlot, TlsSource};
use hio_exec::timeout;
use rcgen::{
  BasicConstraints, CertificateParams, CertifiedIssuer, ExtendedKeyUsagePurpose, IsCa, KeyPair,
  KeyUsagePurpose,
};

/// DER-encoded server certificate and PKCS#8 private key.
type Leaf = (Vec<u8>, Vec<u8>);

/// Host name of the matching server certificate.
const HOST: &str = "server.anydb.test";
/// Host name the mismatching server certificate is valid for.
const OTHER_HOST: &str = "other.anydb.test";

#[test]
fn non_verifying_connector_builds() {
  let connector = tls_connector(ClientVerifyMode::NoVerify, Rc::new(BufPool::new()))
    .expect("non-verifying connector");
  drop(connector);
}

/// Restores the trust-store environment variables when the test unwinds.
struct EnvGuard {
  /// Previous `SSL_CERT_FILE`.
  file: Option<OsString>,
  /// Previous `SSL_CERT_DIR`.
  dir: Option<OsString>,
  /// Scratch directory holding the generated bundles.
  root: PathBuf,
}

impl EnvGuard {
  fn new() -> io::Result<Self> {
    let stamp = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .unwrap_or_default()
      .as_nanos();
    let root = env::temp_dir().join(format!("anydb_client_tls_{}_{stamp}", process::id()));
    fs::create_dir_all(root.join("ca_dir"))?;
    fs::create_dir_all(root.join("other_dir"))?;
    Ok(Self {
      file: env::var_os("SSL_CERT_FILE"),
      dir: env::var_os("SSL_CERT_DIR"),
      root,
    })
  }

  fn path(&self, name: &str) -> PathBuf {
    self.root.join(name)
  }

  fn set_file(&self, path: &Path) {
    // SAFETY: this is the only test in the binary that touches the trust-store
    // variables, and it runs its cases in order on one thread.
    unsafe {
      env::set_var("SSL_CERT_FILE", path);
      env::remove_var("SSL_CERT_DIR");
    }
  }

  fn set_dir(&self, value: &str) {
    // SAFETY: this is the only test in the binary that touches the trust-store
    // variables, and it runs its cases in order on one thread.
    unsafe {
      env::set_var("SSL_CERT_DIR", value);
      env::remove_var("SSL_CERT_FILE");
    }
  }

  fn clear(&self) {
    // SAFETY: this is the only test in the binary that touches the trust-store
    // variables, and it runs its cases in order on one thread.
    unsafe {
      env::remove_var("SSL_CERT_FILE");
      env::remove_var("SSL_CERT_DIR");
    }
  }
}

impl Drop for EnvGuard {
  fn drop(&mut self) {
    // SAFETY: no other thread reads these variables; the guard also runs while
    // the test thread is still unwinding alone.
    unsafe {
      match &self.file {
        Some(value) => env::set_var("SSL_CERT_FILE", value),
        None => env::remove_var("SSL_CERT_FILE"),
      }
      match &self.dir {
        Some(value) => env::set_var("SSL_CERT_DIR", value),
        None => env::remove_var("SSL_CERT_DIR"),
      }
    }
    let _ = fs::remove_dir_all(&self.root);
  }
}

fn cert_error(error: rcgen::Error) -> io::Error {
  io::Error::other(error.to_string())
}

/// Creates a self-signed CA able to issue server certificates.
fn ca_new() -> io::Result<CertifiedIssuer<'static, KeyPair>> {
  let mut params = CertificateParams::new(Vec::new()).map_err(cert_error)?;
  params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
  params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
  let key = KeyPair::generate().map_err(cert_error)?;
  CertifiedIssuer::self_signed(params, key).map_err(cert_error)
}

/// Issues one server certificate and returns its DER pair.
fn leaf_new(ca: &CertifiedIssuer<'static, KeyPair>, host: &str) -> io::Result<Leaf> {
  let mut params = CertificateParams::new(vec![host.to_owned()]).map_err(cert_error)?;
  params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
  params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
  let key = KeyPair::generate().map_err(cert_error)?;
  let cert = params.signed_by(&key, &**ca).map_err(cert_error)?;
  Ok((cert.der().to_vec(), key.serialize_der()))
}

/// Wraps DER bytes in a PEM `CERTIFICATE` block.
///
/// rcgen is built without its PEM feature, so the test encodes the trust
/// anchor itself instead of enabling a new dependency feature.
fn pem_encode(der: &[u8]) -> String {
  const ALPHA: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  let mut out = String::from("-----BEGIN CERTIFICATE-----\n");
  let mut column = 0_u8;
  for group in der.chunks(3) {
    let triple = (u32::from(group[0]) << 16)
      | (u32::from(group.get(1).copied().unwrap_or(0)) << 8)
      | u32::from(group.get(2).copied().unwrap_or(0));
    let mut block = [b'='; 4];
    block[0] = ALPHA[((triple >> 18) & 0x3f) as usize];
    block[1] = ALPHA[((triple >> 12) & 0x3f) as usize];
    if group.len() > 1 {
      block[2] = ALPHA[((triple >> 6) & 0x3f) as usize];
    }
    if group.len() > 2 {
      block[3] = ALPHA[(triple & 0x3f) as usize];
    }
    for byte in block {
      out.push(char::from(byte));
    }
    column += 4;
    if column == 64 {
      out.push('\n');
      column = 0;
    }
  }
  if column != 0 {
    out.push('\n');
  }
  out.push_str("-----END CERTIFICATE-----\n");
  out
}

/// Runs one handshake against a loopback server presenting `leaf`.
async fn handshake(mode: ClientVerifyMode, leaf: Leaf, host: &'static str) -> NetResult<()> {
  let slot = TlsAcceptorSlot::with_pool_alpn(
    TlsSource::der(leaf.0, leaf.1),
    current_net_core().shared_pool(),
    Vec::new(),
  )?;
  let listener = NetListener::<PlatDriver>::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )?;
  let addr = listener.tcp_addr()?;
  let server = async move {
    // A peer that rejects the certificate aborts the handshake, so the accept
    // error is the expected half of a negative case.
    let _ = listener.accept_tls(&slot).await;
  };
  let client = async move {
    let tcp = TcpStream::connect(current_net_core(), addr).await?;
    let _tls = tls_connector(mode, current_net_core().shared_pool())?
      .connect(host, tcp)
      .await?;
    Ok::<(), Error>(())
  };
  let ((), result) = timeout(Duration::from_secs(10), hio::join(server, client))
    .await
    .map_err(|_| Error::State("client TLS handshake timed out"))?;
  result
}

/// Expects the trust store to reject every verifying connector.
fn assert_trust_failure(label: &str) {
  for mode in [ClientVerifyMode::VerifyCa, ClientVerifyMode::VerifyFull] {
    match tls_connector(mode, Rc::new(BufPool::new())) {
      Err(CertError::TrustStore(message)) => {
        assert!(!message.is_empty(), "{label}: empty trust failure message");
      }
      Err(error) => panic!("{label}: unexpected error for {mode:?}: {error}"),
      Ok(_) => panic!("{label}: {mode:?} accepted an unusable trust store"),
    }
  }
}

#[hio::test]
async fn verifying_modes_enforce_chain_and_host_name() -> io::Result<()> {
  let guard = EnvGuard::new()?;
  let ca = ca_new()?;
  let other_ca = ca_new()?;
  let matching = leaf_new(&ca, HOST)?;
  let mismatching = leaf_new(&ca, OTHER_HOST)?;

  let ca_path = guard.path("ca.pem");
  let other_path = guard.path("other.pem");
  let bad_path = guard.path("bad.pem");
  let missing = guard.path("missing.pem");
  let ca_dir = guard.path("ca_dir");
  let other_dir = guard.path("other_dir");
  fs::write(&ca_path, pem_encode(ca.der()))?;
  fs::write(&other_path, pem_encode(other_ca.der()))?;
  fs::write(&bad_path, b"not a certificate")?;
  fs::write(ca_dir.join("ca.pem"), pem_encode(ca.der()))?;
  fs::write(other_dir.join("other.pem"), pem_encode(other_ca.der()))?;

  guard.set_file(&ca_path);
  handshake(ClientVerifyMode::VerifyCa, matching.clone(), HOST)
    .await
    .expect("VerifyCa accepts a trusted chain");
  // The chain is valid although the host name is not, and `VerifyCa` ignores
  // the host name by definition.
  handshake(ClientVerifyMode::VerifyCa, matching.clone(), OTHER_HOST)
    .await
    .expect("VerifyCa ignores the host name");
  handshake(ClientVerifyMode::VerifyFull, matching.clone(), HOST)
    .await
    .expect("VerifyFull accepts a trusted chain and matching host");
  let error = handshake(ClientVerifyMode::VerifyFull, mismatching, HOST)
    .await
    .expect_err("VerifyFull rejects a host name mismatch");
  assert!(matches!(error, Error::Tls(_)), "{error}");

  guard.set_file(&other_path);
  for mode in [ClientVerifyMode::VerifyCa, ClientVerifyMode::VerifyFull] {
    let error = handshake(mode, matching.clone(), HOST)
      .await
      .expect_err("an untrusted CA must be rejected");
    assert!(matches!(error, Error::Tls(_)), "{mode:?}: {error}");
  }

  // Every directory of the list contributes to one trust store: the unrelated
  // first entry must not shadow the entry holding the server CA.
  guard.set_dir(&format!("{}:{}", other_dir.display(), ca_dir.display()));
  handshake(ClientVerifyMode::VerifyFull, matching.clone(), HOST)
    .await
    .expect("SSL_CERT_DIR merges every directory");
  guard.set_dir(&format!("{}:{}", missing.display(), ca_dir.display()));
  handshake(ClientVerifyMode::VerifyCa, matching, HOST)
    .await
    .expect("an unusable SSL_CERT_DIR entry is skipped");

  guard.set_dir(&format!(
    "{}:{}",
    missing.display(),
    guard.path("absent_dir").display()
  ));
  assert_trust_failure("ssl_cert_dir_without_anchor");

  guard.set_file(&bad_path);
  assert_trust_failure("corrupt_ssl_cert_file");

  guard.set_file(&missing);
  assert_trust_failure("missing_ssl_cert_file");

  guard.clear();
  Ok(())
}
