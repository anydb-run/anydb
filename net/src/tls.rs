//! Single-core TLS acceptors, material sources and SIGHUP hot-reload slots over `hio_conn`.

use core::ops::Deref;
use std::rc::Rc;

use hio_buf::BufPool;
use hio_cert::CertStoreCfg;
use hio_conn::{TlsAcceptorSlot as HioTlsAcceptorSlot, TlsSource, TlsSourceTable};
use hio_exec::try_current_driver;
use hio_net::try_current_net_core;
use hio_signal::SignalError;

use crate::{Error, PlatDriver, Result};

/// Per-core TLS acceptor slot that swaps atomically across SIGHUP reloads.
#[derive(Clone)]
pub struct TlsAcceptorSlot(HioTlsAcceptorSlot);

impl TlsAcceptorSlot {
  fn pool() -> Result<Rc<BufPool>> {
    Ok(
      try_current_net_core::<PlatDriver>()
        .ok_or(Error::State("no hio executor on this thread"))?
        .shared_pool(),
    )
  }

  /// Builds a slot on the active core using its shared buffer pool.
  #[inline]
  pub fn new(source: TlsSource) -> Result<Self> {
    Self::with_pool(source, Self::pool()?)
  }

  /// Builds a slot bound to an explicit per-core buffer pool.
  #[inline]
  pub fn with_pool(source: TlsSource, pool: Rc<BufPool>) -> Result<Self> {
    Ok(Self(HioTlsAcceptorSlot::with_pool(source, pool)?))
  }

  /// Builds a slot on the active core advertising `alpn_li` in preference order.
  #[inline]
  pub fn with_alpn(source: TlsSource, alpn_li: Vec<Vec<u8>>) -> Result<Self> {
    Ok(Self(HioTlsAcceptorSlot::with_pool_alpn(
      source,
      Self::pool()?,
      alpn_li,
    )?))
  }

  /// Builds an SNI slot on the active core from an explicit table and store policy.
  #[inline]
  pub fn with_table(
    table: TlsSourceTable,
    alpn_li: Vec<Vec<u8>>,
    cfg: CertStoreCfg,
  ) -> Result<Self> {
    Ok(Self(HioTlsAcceptorSlot::with_pool_table(
      table,
      Self::pool()?,
      alpn_li,
      cfg,
    )?))
  }

  /// Builds an SNI slot on the active core with the default store policy.
  #[inline]
  pub fn with_sni(source_li: Vec<(Box<str>, TlsSource)>, alpn_li: Vec<Vec<u8>>) -> Result<Self> {
    Ok(Self(HioTlsAcceptorSlot::with_pool_sni_cfg(
      source_li,
      Self::pool()?,
      alpn_li,
      CertStoreCfg::new(),
    )?))
  }

  /// Re-reads the material asynchronously and installs a fresh acceptor.
  #[inline]
  pub async fn reload(&self) -> Result<()> {
    self.0.reload_async().await
  }

  /// Installs new material asynchronously and makes it the source of later reloads.
  #[inline]
  pub async fn install(&self, source: TlsSource) -> Result<()> {
    self.0.install_async(source).await
  }

  /// Arms a SIGHUP watch that reloads this slot after every delivery.
  #[inline]
  pub fn arm_reload(&self) -> Result<()> {
    let driver = try_current_driver::<PlatDriver>().ok_or(Error::Signal(SignalError::NoRuntime))?;
    self.0.arm_reload_on(driver)
  }
}

impl Deref for TlsAcceptorSlot {
  type Target = HioTlsAcceptorSlot;

  #[inline]
  fn deref(&self) -> &Self::Target {
    &self.0
  }
}
