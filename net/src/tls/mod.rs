//! Per-core TLS acceptor with ALPN negotiation, shared buffer pool and SIGHUP reload.
//!
//! rustls owns its configuration behind an `Arc`, so this module is the one
//! narrow boundary where that primitive appears. Every server-side value after
//! construction is an `Rc` on the owning core: a slot keeps the current
//! [`TlsAcceptor`] behind a `RefCell`, and a reload swaps it without touching
//! an in-flight handshake.
//!
//! A slot either serves one certificate for every connection or resolves a
//! per-SNI configuration through a [`CertStore`]. The single-certificate path
//! stays the no-SNI fallback, while the store adds multi-tenant host matching,
//! wildcard bundles and negative-answer eviction. Its expiry sweep lives in a
//! submodule, which arms a timer only after the store cached a certificate.

mod sweep;

use core::{
  cell::{Cell, RefCell},
  future::{Future, ready},
  result::Result as CoreResult,
};
use std::{fs, io::BufReader, path::Path, rc::Rc};

use hio::{
  buf::BufPool,
  cert::{CertBundle, CertLoader, CertScope, CertStore, CertStoreCfg, EvictPolicy, ExpiredCert},
  current_net_core,
  signal::{SignalError, SignalWatch, watch_reload_with},
  sync::mpsc,
  tls::{TlsAcceptor, TlsError},
  try_current_driver,
};
use hipstr::HipStr;
use ihash::HashMap;
use rustls::{
  ConfigBuilder, ServerConfig, WantsVerifier,
  pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer},
};
use rustls_graviola_quic::default_provider;
use sweep::{NetClock, SweepTask};

use crate::error::{Error, Result};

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

/// Host-scoped certificate table behind a [`CertStore`].
///
/// A host registered as `*.example.com` answers every single-label child, an
/// exact host answers itself, and the optional default source answers a client
/// that presents no SNI or names an unknown host. The table is shared through
/// [`Clone`], so inserting a renewed certificate is visible to the running
/// store without rebuilding the listener.
#[derive(Clone, Default)]
pub struct TlsSourceTable {
  /// Shared table state.
  inner: Rc<TableInner>,
}

/// State shared by every clone of one source table.
#[derive(Default)]
struct TableInner {
  /// Exact host entries.
  exact: RefCell<HashMap<HipStr<'static>, TlsSource>>,
  /// Wildcard entries keyed by their suffix without the leading `*.`.
  wild: RefCell<HashMap<HipStr<'static>, TlsSource>>,
  /// Fallback source of a host-less or unknown request.
  default: RefCell<Option<TlsSource>>,
  /// Certificate loads served so far.
  load_cnt: Cell<u64>,
  /// Wakes the lazy sweep of the installed store after a load.
  sweep_wake: RefCell<Option<mpsc::Sender<()>>>,
}

impl TlsSourceTable {
  /// Builds an empty table.
  pub fn new() -> Self {
    Self::default()
  }

  /// Registers one host source.
  ///
  /// A host that starts with `*.` becomes a wildcard entry for its suffix.
  pub fn insert(&self, host: impl Into<HipStr<'static>>, source: TlsSource) {
    let host = host.into();
    match host.strip_prefix("*.") {
      Some(suffix) => {
        self
          .inner
          .wild
          .borrow_mut()
          .insert(HipStr::from(suffix), source);
      }
      None => {
        self.inner.exact.borrow_mut().insert(host, source);
      }
    }
  }

  /// Sets the source served without SNI or for an unknown host.
  pub fn set_default(&self, source: TlsSource) {
    *self.inner.default.borrow_mut() = Some(source);
  }

  /// Certificate loads served so far.
  #[inline]
  pub fn load_cnt(&self) -> u64 {
    self.inner.load_cnt.get()
  }

  /// Resolves the source and scope of one request without loading it.
  ///
  /// A client that sends no SNI extension, or names a host that matches neither
  /// an exact nor a wildcard entry, falls back to the default source instead of
  /// being rejected before the fallback can run.
  fn source_of(&self, host: Option<&str>) -> Option<(TlsSource, Option<CertScope>)> {
    if let Some(host) = host {
      if let Some(source) = self.inner.exact.borrow().get(host) {
        return Some((source.clone(), None));
      }
      if let Some(suffix) = host.split_once('.').map(|(_, suffix)| suffix)
        && suffix.contains('.')
        && let Some(source) = self.inner.wild.borrow().get(suffix)
      {
        return Some((source.clone(), Some(CertScope::Wildcard)));
      }
    }
    self
      .inner
      .default
      .borrow()
      .clone()
      .map(|source| (source, Some(CertScope::Default)))
  }

  /// Installs the wake channel of the lazy sweep task.
  fn set_wake(&self, wake: mpsc::Sender<()>) {
    *self.inner.sweep_wake.borrow_mut() = Some(wake);
  }

  /// Asks the lazy sweep to schedule a pass after the next load.
  fn wake_sweep(&self) {
    if let Some(wake) = self.inner.sweep_wake.borrow().as_ref() {
      // A full one-slot ring already carries a pending pass, so a rejected
      // wake loses no work.
      let _ = wake.try_send(());
    }
  }
}

impl CertLoader for TlsSourceTable {
  type Err = Error;

  fn load(
    &self,
    host: Option<&str>,
  ) -> impl Future<Output = CoreResult<Option<CertBundle>, Self::Err>> {
    self.inner.load_cnt.set(self.inner.load_cnt.get() + 1);
    // A load, including the negative answer of an unknown host, is what gives
    // the lazy sweep something that can expire, so it arms only from here.
    self.wake_sweep();
    ready(match self.source_of(host) {
      Some((source, scope)) => to_bundle(&source, scope).map(Some),
      None => Ok(None),
    })
  }

  fn remove(&self, _cert: &ExpiredCert<'_>) -> impl Future<Output = CoreResult<(), Self::Err>> {
    ready(Ok(()))
  }
}

/// Converts one source into the encoded bundle the store consumes.
fn to_bundle(source: &TlsSource, scope: Option<CertScope>) -> Result<CertBundle> {
  let bundle = match source {
    TlsSource::Der { cert, key } => CertBundle::der(
      vec![cert.clone().into_boxed_slice()],
      key.clone().into_boxed_slice(),
    ),
    TlsSource::Pem { cert, key } => CertBundle::pem(
      fs::read_to_string(cert.as_str())?,
      fs::read_to_string(key.as_str())?,
    ),
  };
  Ok(match scope {
    Some(scope) => bundle.with_scope(scope),
    None => bundle,
  })
}

/// Where a slot takes its certificate material from.
enum SlotSource {
  /// One certificate serves every connection.
  Single(TlsSource),
  /// The client SNI selects a certificate from the store.
  Sni {
    /// Host-scoped sources.
    table: TlsSourceTable,
    /// Store policy including the ALPN list.
    cfg: CertStoreCfg,
  },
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
  source: RefCell<SlotSource>,
  /// Installed SNI store and its sweep task.
  sni: RefCell<SniState>,
  /// Pool every TLS record window is leased from.
  pool: Rc<BufPool>,
  /// ALPN protocols offered in preference order.
  alpn_li: Vec<Vec<u8>>,
  /// Installed SIGHUP watch, cancelled when the slot is re-armed or dropped.
  watch: RefCell<Option<SignalWatch>>,
}

/// Installed SNI resolution state of one slot.
enum SniState {
  /// The slot serves a single certificate.
  Single,
  /// The client SNI selects a certificate from the shared store.
  Sni {
    /// Cache the acceptor resolves through.
    store: SniStore,
    /// Lazy sweep task of the store, held for its stop-on-drop contract.
    _sweep: SweepTask,
  },
}

/// Concrete store type of an SNI slot.
type SniStore = CertStore<TlsSourceTable, NetClock>;

impl SlotInner {
  /// Re-reads the material and installs a fresh acceptor.
  fn reload(&self) -> Result<()> {
    let acceptor = match &*self.source.borrow() {
      SlotSource::Single(source) => build_acceptor(source, &self.pool, &self.alpn_li)?,
      SlotSource::Sni { table, cfg } => self.install_store(table, cfg),
    };
    *self.cur.borrow_mut() = acceptor;
    Ok(())
  }

  /// Builds a fresh SNI acceptor and store, replacing the previous pair.
  fn install_store(&self, table: &TlsSourceTable, cfg: &CertStoreCfg) -> Rc<TlsAcceptor> {
    let build = build_store(table, cfg, &self.pool);
    // Replacing the state drops the previous sweep task, which stops it.
    *self.sni.borrow_mut() = build.sni;
    build.acceptor
  }

  /// Installs new material and makes it the source of later reloads.
  fn install(&self, source: TlsSource) -> Result<()> {
    let table = match &*self.source.borrow() {
      SlotSource::Single(_) => None,
      SlotSource::Sni { table, .. } => Some(table.clone()),
    };
    match table {
      Some(table) => {
        table.set_default(source);
        self.reload()?;
      }
      None => {
        let acceptor = build_acceptor(&source, &self.pool, &self.alpn_li)?;
        *self.source.borrow_mut() = SlotSource::Single(source);
        *self.cur.borrow_mut() = acceptor;
      }
    }
    Ok(())
  }
}

impl Drop for SlotInner {
  fn drop(&mut self) {
    // The SIGHUP closure holds only a weak reference, so cancelling here is
    // what ends the signal task once the last slot clone disappears. The SNI
    // state stops its own sweep task when it drops with this struct.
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
        source: RefCell::new(SlotSource::Single(source)),
        sni: RefCell::new(SniState::Single),
        pool,
        alpn_li,
        watch: RefCell::new(None),
      }),
    })
  }

  /// Builds an SNI slot from a shared source table and store policy.
  ///
  /// # Errors
  ///
  /// Returns a store or rustls configuration failure.
  pub fn with_table(
    table: TlsSourceTable,
    alpn_li: Vec<Vec<u8>>,
    cfg: CertStoreCfg,
  ) -> Result<Self> {
    let pool = current_net_core().shared_pool();
    Self::with_pool_table(table, pool, alpn_li, cfg)
  }

  /// Builds an SNI slot with an explicit pool, table and store policy.
  ///
  /// # Errors
  ///
  /// Returns a store or rustls configuration failure.
  pub fn with_pool_table(
    table: TlsSourceTable,
    pool: Rc<BufPool>,
    alpn_li: Vec<Vec<u8>>,
    cfg: CertStoreCfg,
  ) -> Result<Self> {
    let cfg = cfg.with_alpn_tcp(alpn_li.clone());
    let build = build_store(&table, &cfg, &pool);
    Ok(Self {
      inner: Rc::new(SlotInner {
        cur: RefCell::new(build.acceptor),
        source: RefCell::new(SlotSource::Sni { table, cfg }),
        sni: RefCell::new(build.sni),
        pool,
        alpn_li,
        watch: RefCell::new(None),
      }),
    })
  }

  /// Builds an SNI slot on the active core with the default store policy.
  ///
  /// # Errors
  ///
  /// Returns a store or rustls configuration failure.
  pub fn with_sni(
    source_li: Vec<(HipStr<'static>, TlsSource)>,
    alpn_li: Vec<Vec<u8>>,
  ) -> Result<Self> {
    Self::with_table(table_from(source_li), alpn_li, CertStoreCfg::new())
  }

  /// Builds an SNI slot with an explicit store policy on the active core.
  ///
  /// # Errors
  ///
  /// Returns a store or rustls configuration failure.
  pub fn with_sni_cfg(
    source_li: Vec<(HipStr<'static>, TlsSource)>,
    alpn_li: Vec<Vec<u8>>,
    cfg: CertStoreCfg,
  ) -> Result<Self> {
    Self::with_table(table_from(source_li), alpn_li, cfg)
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
  /// An SNI slot rebuilds its store, so every cached answer and negative
  /// answer is dropped before the next handshake.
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
  /// An SNI slot treats the source as the default fallback and drops the
  /// cached host answers.
  ///
  /// # Errors
  ///
  /// Returns a material or rustls configuration failure; the previous acceptor
  /// and source stay installed.
  pub fn install(&self, source: TlsSource) -> Result<()> {
    self.inner.install(source)
  }

  /// Replaces the host table of an SNI slot and drops every cached answer.
  ///
  /// # Errors
  ///
  /// Returns [`Error::State`] when the slot serves a single certificate.
  pub fn install_table(&self, table: TlsSourceTable) -> Result<()> {
    let (cfg, table) = {
      let source = self.inner.source.borrow();
      match &*source {
        SlotSource::Sni { cfg, .. } => (cfg.clone(), table),
        SlotSource::Single(_) => return Err(Error::State("slot is not SNI driven")),
      }
    };
    let acceptor = self.inner.install_store(&table, &cfg);
    *self.inner.source.borrow_mut() = SlotSource::Sni { table, cfg };
    *self.inner.cur.borrow_mut() = acceptor;
    Ok(())
  }

  /// Registers one host in an SNI slot and invalidates its cached answer.
  ///
  /// # Errors
  ///
  /// Returns [`Error::State`] when the slot serves a single certificate.
  pub fn insert(&self, host: impl Into<HipStr<'static>>, source: TlsSource) -> Result<()> {
    let source_ref = self.inner.source.borrow();
    let SlotSource::Sni { table, .. } = &*source_ref else {
      return Err(Error::State("slot is not SNI driven"));
    };
    let host = host.into();
    table.insert(host.clone(), source);
    if let SniState::Sni { store, .. } = &*self.inner.sni.borrow() {
      store.invalidate(&host);
    }
    Ok(())
  }

  /// Cached negative answers of an SNI slot, or `None` for a single slot.
  #[inline]
  pub fn neg_cnt(&self) -> Option<usize> {
    match &*self.inner.sni.borrow() {
      SniState::Single => None,
      SniState::Sni { store, .. } => Some(store.neg_cnt()),
    }
  }

  /// Certificate loads served by an SNI slot, or `None` for a single slot.
  #[inline]
  pub fn load_cnt(&self) -> Option<u64> {
    match &*self.inner.source.borrow() {
      SlotSource::Sni { table, .. } => Some(table.load_cnt()),
      SlotSource::Single(_) => None,
    }
  }

  /// Runs one immediate eviction pass of an SNI slot.
  ///
  /// # Errors
  ///
  /// Returns [`Error::State`] when the slot serves a single certificate.
  pub async fn sweep(&self) -> Result<()> {
    let store = match &*self.inner.sni.borrow() {
      SniState::Single => return Err(Error::State("slot is not SNI driven")),
      SniState::Sni { store, .. } => store.clone(),
    };
    store.sweep().await;
    Ok(())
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

  /// Resolves the ALPN identifier the transport actually observed.
  ///
  /// The configured protocol list is never used to fill a missing observation:
  /// a client that offered no ALPN, or a stream that cannot report the
  /// negotiated value, stays explicitly unknown instead of being reported as a
  /// protocol this connection never agreed to.
  #[inline]
  pub(crate) fn negotiated_alpn(reported: Option<&[u8]>) -> Option<Box<[u8]>> {
    reported.map(Box::from)
  }
}

/// Builds a table from an initial host list.
fn table_from(source_li: Vec<(HipStr<'static>, TlsSource)>) -> TlsSourceTable {
  let table = TlsSourceTable::new();
  for (host, source) in source_li {
    table.insert(host, source);
  }
  table
}

/// One freshly built SNI acceptor and its store state.
struct StoreBuild {
  /// Acceptor handed to the next handshake.
  acceptor: Rc<TlsAcceptor>,
  /// Store and lazy sweep installed beside the acceptor.
  sni: SniState,
}

/// Builds a store, its acceptor and a lazy sweep when a runtime exists.
fn build_store(table: &TlsSourceTable, cfg: &CertStoreCfg, pool: &Rc<BufPool>) -> StoreBuild {
  let store = CertStore::new(table.clone(), NetClock, cfg.clone());
  let acceptor = Rc::new(TlsAcceptor::with_resolver(store.clone(), Rc::clone(pool)));
  // A constructor may run before the core driver exists; the store still
  // expires entries lazily on access, so the sweep is an optimisation.
  let sweep = SweepTask::arm(store.clone(), table);
  StoreBuild {
    acceptor,
    sni: SniState::Sni {
      store,
      _sweep: sweep,
    },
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

/// Starts a server configuration on the workspace TLS provider.
///
/// # Errors
///
/// Returns [`Error::Tls`] when the provider cannot serve the safe default
/// protocol versions.
pub fn server_config_builder() -> Result<ConfigBuilder<ServerConfig, WantsVerifier>> {
  ServerConfig::builder_with_provider(default_provider().into())
    .with_safe_default_protocol_versions()
    .map_err(|error| Error::Tls(TlsError::Rustls(error)))
}

/// Builds the rustls server configuration.
fn server_cfg(
  cert_li: Vec<CertificateDer<'static>>,
  key: PrivateKeyDer<'static>,
  alpn_li: &[Vec<u8>],
) -> Result<ServerConfig> {
  let mut cfg = server_config_builder()?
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

/// Default eviction policy used by [`TlsSourceTable`] slots.
///
/// Exposed so callers can name the policy without importing the hio crate.
pub const DEFAULT_EVICT: EvictPolicy = EvictPolicy::S3Fifo;
