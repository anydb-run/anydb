//! Single-core TLS acceptors, material sources and SIGHUP hot-reload slots
//! backed by [`hio_conn`].

use core::time::Duration;
use std::rc::Rc;

use hio::{conn::arm_tls_reload, current_net_core, tls::TlsAcceptor};
use hio_buf::BufPool;
use hio_cert::CertStoreCfg;
use hio_conn::{TlsAcceptorSlot as HioTlsAcceptorSlot, TlsSource, TlsSourceTable};

use crate::error::Result;

/// Per-core TLS acceptor slot that swaps atomically across SIGHUP reloads.
#[derive(Clone)]
pub struct TlsAcceptorSlot {
  /// Underlying protocol-agnostic TLS acceptor slot.
  inner: HioTlsAcceptorSlot,
}

impl TlsAcceptorSlot {
  /// Exposes the underlying [`hio_conn::TlsAcceptorSlot`].
  #[inline]
  #[must_use]
  pub(crate) const fn inner(&self) -> &HioTlsAcceptorSlot {
    &self.inner
  }

  /// Builds a slot on the active core using its shared buffer pool.
  ///
  /// # Errors
  ///
  /// Returns a certificate parsing or rustls configuration failure.
  #[inline]
  pub fn new(source: TlsSource) -> Result<Self> {
    Self::with_pool(source, current_net_core().shared_pool())
  }

  /// Builds a slot bound to an explicit per-core buffer pool.
  ///
  /// # Errors
  ///
  /// Returns a certificate parsing or rustls configuration failure.
  #[inline]
  pub fn with_pool(source: TlsSource, pool: Rc<BufPool>) -> Result<Self> {
    Ok(Self {
      inner: HioTlsAcceptorSlot::with_pool(source, pool)?,
    })
  }

  /// Builds a slot on the active core advertising `alpn_li` in preference order.
  ///
  /// # Errors
  ///
  /// Returns a certificate parsing or rustls configuration failure.
  #[inline]
  pub fn with_alpn(source: TlsSource, alpn_li: Vec<Vec<u8>>) -> Result<Self> {
    let pool = current_net_core().shared_pool();
    Ok(Self {
      inner: HioTlsAcceptorSlot::with_pool_alpn(source, pool, alpn_li)?,
    })
  }

  /// Builds an SNI slot on the active core from an explicit table and store policy.
  ///
  /// # Errors
  ///
  /// Returns a store or rustls configuration failure.
  #[inline]
  pub fn with_table(
    table: TlsSourceTable,
    alpn_li: Vec<Vec<u8>>,
    cfg: CertStoreCfg,
  ) -> Result<Self> {
    Self::with_pool_table(table, current_net_core().shared_pool(), alpn_li, cfg)
  }

  /// Builds an SNI slot with an explicit pool, table and store policy.
  ///
  /// # Errors
  ///
  /// Returns a store or rustls configuration failure.
  #[inline]
  pub fn with_pool_table(
    table: TlsSourceTable,
    pool: Rc<BufPool>,
    alpn_li: Vec<Vec<u8>>,
    cfg: CertStoreCfg,
  ) -> Result<Self> {
    Ok(Self {
      inner: HioTlsAcceptorSlot::with_pool_table(table, pool, alpn_li, cfg)?,
    })
  }

  /// Builds an SNI slot on the active core with the default store policy.
  ///
  /// # Errors
  ///
  /// Returns a store or rustls configuration failure.
  #[inline]
  pub fn with_sni(source_li: Vec<(Box<str>, TlsSource)>, alpn_li: Vec<Vec<u8>>) -> Result<Self> {
    Self::with_sni_cfg(source_li, alpn_li, CertStoreCfg::new())
  }

  /// Builds an SNI slot with an explicit store policy on the active core.
  ///
  /// # Errors
  ///
  /// Returns a store or rustls configuration failure.
  #[inline]
  pub fn with_sni_cfg(
    source_li: Vec<(Box<str>, TlsSource)>,
    alpn_li: Vec<Vec<u8>>,
    cfg: CertStoreCfg,
  ) -> Result<Self> {
    let pool = current_net_core().shared_pool();
    Ok(Self {
      inner: HioTlsAcceptorSlot::with_pool_sni_cfg(source_li, pool, alpn_li, cfg)?,
    })
  }

  /// Configured ALPN protocol list in preference order.
  #[inline]
  #[must_use]
  pub fn alpn_li(&self) -> &[Vec<u8>] {
    self.inner.alpn_li()
  }

  /// Acceptor the next handshake must use.
  #[inline]
  #[must_use]
  pub fn get(&self) -> Rc<TlsAcceptor> {
    self.inner.get()
  }

  /// Re-reads the material and installs a fresh acceptor.
  ///
  /// # Errors
  ///
  /// Returns a material or rustls configuration failure.
  #[inline]
  pub fn reload(&self) -> Result<()> {
    Ok(self.inner.reload()?)
  }

  /// Installs new material and makes it the source of later reloads.
  ///
  /// # Errors
  ///
  /// Returns a material or rustls configuration failure.
  #[inline]
  pub fn install(&self, source: TlsSource) -> Result<()> {
    Ok(self.inner.install(source)?)
  }

  /// Replaces the host table of an SNI slot and drops every cached answer.
  ///
  /// # Errors
  ///
  /// Returns an error when the slot serves a single certificate.
  #[inline]
  pub fn install_table(&self, table: TlsSourceTable) -> Result<()> {
    Ok(self.inner.install_table(table)?)
  }

  /// Registers one host in an SNI slot and invalidates its cached answer.
  ///
  /// # Errors
  ///
  /// Returns an error when the slot serves a single certificate.
  #[inline]
  pub fn insert(&self, host: impl Into<Box<str>>, source: TlsSource) -> Result<()> {
    Ok(self.inner.insert(host, source)?)
  }

  /// Cached negative answers of an SNI slot, or `None` for a single slot.
  #[inline]
  #[must_use]
  pub fn neg_cnt(&self) -> Option<usize> {
    self.inner.neg_cnt()
  }

  /// Certificate loads served by an SNI slot, or `None` for a single slot.
  #[inline]
  #[must_use]
  pub fn load_cnt(&self) -> Option<u64> {
    self.inner.load_cnt()
  }

  /// Runs one immediate eviction pass of an SNI slot.
  ///
  /// # Errors
  ///
  /// Returns an error when the slot serves a single certificate.
  #[inline]
  pub async fn sweep(&self) -> Result<()> {
    Ok(self.inner.sweep().await?)
  }

  /// Arms a SIGHUP watch that reloads this slot after every delivery.
  ///
  /// # Errors
  ///
  /// Returns the signal watch failure, including a missing runtime context.
  #[inline]
  pub fn arm_reload(&self) -> Result<()> {
    Ok(arm_tls_reload(&self.inner)?)
  }
}

/// Keeps [`Duration`] referenced for doc-level symmetry when needed.
const _: Option<Duration> = None;
