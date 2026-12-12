//! Per-core TLS acceptor with ALPN negotiation, shared buffer pool and SIGHUP reload.
//!
//! rustls owns its configuration behind an `Arc`, so this module is the one
//! narrow boundary where that primitive appears. Every server-side value after
//! construction is an `Rc` on the owning core: a slot keeps the current
//! [`TlsAcceptor`] behind a `RefCell`, and a reload swaps it without touching
//! an in-flight handshake.

use core::{cell::RefCell, result::Result as CoreResult};
use std::{fs, io::BufReader, path::Path, rc::Rc};

use hio::{
  buf::BufPool,
  current_net_core,
  signal::{SignalError, SignalWatch, watch_reload_with},
  tls::{TlsAcceptor, TlsError},
  try_current_driver,
};
use hipstr::HipStr;
use rustls::{
  ConfigBuilder, ServerConfig, WantsVerifier,
  crypto::CryptoProvider,
  pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer},
};

use crate::{
  client_tls::ensure_crypto_provider,
  error::{Error, Result},
};

/// Transport security policy a listener enforces.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TlsMode {
  /// Accept both plaintext and TLS on one listener when certificates exist.
  #[default]
  Allow,
  /// Plaintext only; every TLS upgrade request is declined.
  Disabled,
  /// TLS only; plaintext sessions are rejected.
  Require,
}

/// Where the server certificate and key come from.
///
/// Paths are kept for reload, so a SIGHUP re-reads the same files. DER input is
/// kept in memory and supports a certificate generated at runtime.
#[derive(Debug, Clone)]
pub enum TlsSource {
  /// PEM certificate chain and private key files.
  Pem {
    /// Certificate chain path.
    cert: HipStr<'static>,
    /// Private key path.
    key: HipStr<'static>,
  },
  /// DER certificate and PKCS#8 private key bytes.
  Der {
    /// Leaf certificate, DER encoded.
    cert: Vec<u8>,
    /// Private key, PKCS#8 DER encoded.
    key: Vec<u8>,
  },
}

impl TlsSource {
  /// Builds a PEM source from a certificate chain and key path.
  pub fn pem(cert: impl Into<HipStr<'static>>, key: impl Into<HipStr<'static>>) -> Self {
    Self::Pem {
      cert: cert.into(),
      key: key.into(),
    }
  }

  /// Builds a DER source from a certificate and a PKCS#8 private key.
  pub fn der(cert: Vec<u8>, key: Vec<u8>) -> Self {
    Self::Der { cert, key }
  }
}

/// Current acceptor of one core.
///
/// Cloning shares the slot, so a reload is visible to every task on that core
/// while a handshake that already began keeps the acceptor it started with.
#[derive(Clone)]
pub struct TlsAcceptorSlot {
  inner: Rc<SlotInner>,
}

/// State shared by every clone of one slot.
struct SlotInner {
  /// Acceptor used by the next handshake.
  cur: RefCell<Rc<TlsAcceptor>>,
  /// Material every reload re-reads.
  source: RefCell<TlsSource>,
  /// Pool every TLS record window is leased from.
  pool: Rc<BufPool>,
  /// ALPN protocols offered in preference order.
  alpn_li: Vec<Vec<u8>>,
  /// Installed SIGHUP watch, cancelled when the slot is re-armed or dropped.
  watch: RefCell<Option<SignalWatch>>,
}

impl SlotInner {
  /// Re-reads the material and installs a fresh acceptor.
  fn reload(&self) -> Result<()> {
    let acceptor = {
      let source = self.source.borrow();
      build_acceptor(&source, &self.pool, &self.alpn_li)?
    };
    *self.cur.borrow_mut() = acceptor;
    Ok(())
  }

  /// Installs new material and makes it the source of later reloads.
  fn install(&self, source: TlsSource) -> Result<()> {
    let acceptor = build_acceptor(&source, &self.pool, &self.alpn_li)?;
    *self.source.borrow_mut() = source;
    *self.cur.borrow_mut() = acceptor;
    Ok(())
  }
}

impl Drop for SlotInner {
  fn drop(&mut self) {
    // The SIGHUP closure holds only a weak reference, so cancelling here is
    // what ends the signal task once the last slot clone disappears.
    if let Some(watch) = self.watch.get_mut().take() {
      watch.cancel();
    }
  }
}

impl TlsAcceptorSlot {
  /// Builds a slot on the active core and shares its buffer pool.
  ///
  /// # Errors
  ///
  /// Returns a material or rustls configuration failure.
  pub fn new(source: TlsSource) -> Result<Self> {
    Self::with_alpn(source, Vec::new())
  }

  /// Builds a slot with an explicit per-core buffer pool.
  ///
  /// # Errors
  ///
  /// Returns a material or rustls configuration failure.
  pub fn with_pool(source: TlsSource, pool: Rc<BufPool>) -> Result<Self> {
    Self::with_pool_alpn(source, pool, Vec::new())
  }

  /// Builds a slot on the active core with ALPN protocol negotiation.
  ///
  /// # Errors
  ///
  /// Returns a material or rustls configuration failure.
  pub fn with_alpn(source: TlsSource, alpn_li: Vec<Vec<u8>>) -> Result<Self> {
    let pool = current_net_core().shared_pool();
    Self::with_pool_alpn(source, pool, alpn_li)
  }

  /// Builds a slot with an explicit buffer pool and ALPN protocol list.
  ///
  /// # Errors
  ///
  /// Returns a material or rustls configuration failure.
  pub(crate) fn with_pool_alpn(
    source: TlsSource,
    pool: Rc<BufPool>,
    alpn_li: Vec<Vec<u8>>,
  ) -> Result<Self> {
    let acceptor = build_acceptor(&source, &pool, &alpn_li)?;
    Ok(Self {
      inner: Rc::new(SlotInner {
        cur: RefCell::new(acceptor),
        source: RefCell::new(source),
        pool,
        alpn_li,
        watch: RefCell::new(None),
      }),
    })
  }

  /// Configured ALPN protocol list in preference order.
  #[inline]
  pub fn alpn_li(&self) -> &[Vec<u8>] {
    &self.inner.alpn_li
  }

  /// Acceptor the next handshake must use.
  #[inline]
  pub fn get(&self) -> Rc<TlsAcceptor> {
    Rc::clone(&self.inner.cur.borrow())
  }

  /// Re-reads the material and installs a fresh acceptor.
  ///
  /// # Errors
  ///
  /// Returns a material or rustls configuration failure; the previous acceptor
  /// stays installed.
  pub fn reload(&self) -> Result<()> {
    self.inner.reload()
  }

  /// Installs new material and makes it the source of later reloads.
  ///
  /// # Errors
  ///
  /// Returns a material or rustls configuration failure; the previous acceptor
  /// and source stay installed.
  pub fn install(&self, source: TlsSource) -> Result<()> {
    self.inner.install(source)
  }

  /// Arms a SIGHUP watch that reloads this slot after every delivery.
  ///
  /// # Errors
  ///
  /// Returns the signal watch failure, including a missing runtime context.
  pub fn arm_reload(&self) -> Result<()> {
    let driver = try_current_driver().ok_or(Error::Signal(SignalError::NoRuntime))?;
    let weak = Rc::downgrade(&self.inner);
    let watch = watch_reload_with(driver, move || {
      // The closure holds only a weak reference: dropping the slot releases the
      // certificate material and the buffer pool instead of keeping them alive
      // through the runtime's signal task.
      let Some(inner) = weak.upgrade() else {
        return;
      };
      if let Err(err) = inner.reload() {
        log::error!("anydb_net: TLS certificate reload failed: {err}");
      }
    })?;
    // The slot owns the watch, so dropping or re-arming the acceptor cancels
    // the previous signal task instead of leaking it for the runtime's life.
    let previous = self.inner.watch.replace(Some(watch));
    if let Some(previous) = previous {
      previous.cancel();
    }
    Ok(())
  }

  /// Resolves the negotiated ALPN identifier reported by the TLS stream.
  ///
  /// The underlying stream keeps only the `h2`/`http/1.1` tag after a kTLS
  /// offload, so a database protocol is returned from the configured list. A
  /// single configured protocol is unambiguous; multiple protocols that the
  /// kernel cannot distinguish stay unknown rather than being misreported.
  #[inline]
  pub(crate) fn negotiated_alpn(
    &self,
    reported: Option<&[u8]>,
    offloaded: bool,
  ) -> Option<Box<[u8]>> {
    if let Some(protocol) = reported {
      return Some(Box::from(protocol));
    }
    // Only a kernel-offloaded stream lost the userspace protocol record; a
    // live userspace machine reporting `None` really negotiated nothing.
    if !offloaded {
      return None;
    }
    match self.inner.alpn_li.as_slice() {
      [only] => Some(Box::from(only.as_slice())),
      _ => None,
    }
  }
}

/// Builds an acceptor over one loaded key pair and ALPN protocol list.
fn build_acceptor(
  source: &TlsSource,
  pool: &Rc<BufPool>,
  alpn_li: &[Vec<u8>],
) -> Result<Rc<TlsAcceptor>> {
  let (cert_li, key) = load_material(source)?;
  let cfg = server_cfg(cert_li, key, alpn_li)?;
  // rustls shares a server configuration through its own reference-counted
  // handle; `into` performs that conversion without naming the handle type, so
  // this crate keeps its ban on cross-thread shared state in its own code.
  Ok(Rc::new(TlsAcceptor::new(cfg.into(), Rc::clone(pool))))
}

/// Starts a server configuration on the process TLS provider.
pub fn server_config_builder() -> ConfigBuilder<ServerConfig, WantsVerifier> {
  ensure_crypto_provider();
  ServerConfig::builder_with_provider(
    CryptoProvider::get_default()
      .expect("TLS provider installed above")
      .clone(),
  )
  .with_safe_default_protocol_versions()
  .expect("the ring provider supports the safe default protocol versions")
}

/// Builds the rustls server configuration.
fn server_cfg(
  cert_li: Vec<CertificateDer<'static>>,
  key: PrivateKeyDer<'static>,
  alpn_li: &[Vec<u8>],
) -> Result<ServerConfig> {
  let mut cfg = server_config_builder()
    .with_no_client_auth()
    .with_single_cert(cert_li, key)
    .map_err(TlsError::Rustls)?;
  // kTLS needs the traffic secrets, and a TLS 1.3 ticket is a post-handshake
  // record the kernel cannot hand back to userspace once it owns the socket.
  cfg.enable_secret_extraction = true;
  cfg.send_tls13_tickets = 0;
  cfg.alpn_protocols = alpn_li.to_vec();
  Ok(cfg)
}

/// Loads a certificate chain and private key from the configured source.
fn load_material(
  source: &TlsSource,
) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)> {
  match source {
    TlsSource::Der { cert, key } => {
      let cert_li = vec![CertificateDer::from(cert.clone())];
      let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.clone()));
      Ok((cert_li, key))
    }
    TlsSource::Pem { cert, key } => {
      let cert_li = read_cert_li(Path::new(cert.as_str()))?;
      let key = read_key(Path::new(key.as_str()))?;
      Ok((cert_li, key))
    }
  }
}

/// Reads every certificate of a PEM chain.
fn read_cert_li(path: &Path) -> Result<Vec<CertificateDer<'static>>> {
  let mut reader = BufReader::new(fs::File::open(path)?);
  let cert_li = rustls_pemfile::certs(&mut reader).collect::<CoreResult<Vec<_>, _>>()?;
  if cert_li.is_empty() {
    return Err(Error::TlsMaterial);
  }
  Ok(cert_li)
}

/// Reads the first private key of a PEM file.
fn read_key(path: &Path) -> Result<PrivateKeyDer<'static>> {
  let mut reader = BufReader::new(fs::File::open(path)?);
  rustls_pemfile::private_key(&mut reader)?.ok_or(Error::TlsMaterial)
}
