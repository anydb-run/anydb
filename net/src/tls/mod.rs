//! Single-core TLS acceptors, material sources and SIGHUP hot-reload slots
//! backed by [`hio_conn`].

use core::ops::Deref;
use std::rc::Rc;

use hio_buf::BufPool;
use hio_cert::CertStoreCfg;
use hio_conn::{TlsAcceptorSlot as HioTlsAcceptorSlot, TlsSource, TlsSourceTable};
use hio_signal::SignalError;

use crate::{
  error::{Error, Result},
  rt::{try_current_driver, try_current_net_core},
};

/// Per-core TLS acceptor slot that swaps atomically across SIGHUP reloads.
#[derive(Clone)]
pub struct TlsAcceptorSlot {
  /// Underlying protocol-agnostic TLS acceptor slot.
  inner: HioTlsAcceptorSlot,
}

impl TlsAcceptorSlot {
  /// Builds a slot on the active core using its shared buffer pool.
  ///
  /// # Errors
  ///
  /// Returns a certificate parsing or rustls configuration failure.
  #[inline]
  pub fn new(source: TlsSource) -> Result<Self> {
    Self::with_pool(source, try_current_net_core()?.shared_pool())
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
    let pool = try_current_net_core()?.shared_pool();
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
    let pool = try_current_net_core()?.shared_pool();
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
    let pool = try_current_net_core()?.shared_pool();
    Ok(Self {
      inner: HioTlsAcceptorSlot::with_pool_sni_cfg(source_li, pool, alpn_li, CertStoreCfg::new())?,
    })
  }

  /// Re-reads the material asynchronously and installs a fresh acceptor.
  ///
  /// # Errors
  ///
  /// Returns a material, executor, or rustls configuration failure.
  #[inline]
  pub async fn reload(&self) -> Result<()> {
    self.inner.reload_async().await
  }

  /// Installs new material asynchronously and makes it the source of later reloads.
  ///
  /// # Errors
  ///
  /// Returns a material, executor, or rustls configuration failure.
  #[inline]
  pub async fn install(&self, source: TlsSource) -> Result<()> {
    self.inner.install_async(source).await
  }

  /// Arms a SIGHUP watch that reloads this slot after every delivery.
  ///
  /// # Errors
  ///
  /// Returns the signal watch failure, including a missing runtime context.
  #[inline]
  pub fn arm_reload(&self) -> Result<()> {
    let driver = try_current_driver().ok_or(Error::Signal(SignalError::NoRuntime))?;
    self.inner.arm_reload_on(driver)
  }
}

impl Deref for TlsAcceptorSlot {
  type Target = HioTlsAcceptorSlot;

  #[inline]
  fn deref(&self) -> &Self::Target {
    &self.inner
  }
}
