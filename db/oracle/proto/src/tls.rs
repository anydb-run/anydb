//! `TCPS` listener configuration and `<tenant>.domain` SNI routing.
//!
//! The codec layer never opens a socket: it validates the transport policy
//! `anydb_net` enforces and extracts the tenant label from the SNI hostname
//! captured during the TLS handshake.

use anydb_net::{NetConn, TlsMode, TlsSource};

/// Transport protocol token used by TLS connect descriptors.
pub const TCPS_PROTOCOL: &str = "TCPS";

/// TLS policy of one Oracle listener.
#[derive(Debug, Clone)]
pub struct TcpsCfg {
  /// Policy the listener enforces.
  pub mode: TlsMode,
  /// Certificate source, absent on a plaintext listener.
  pub source: Option<TlsSource>,
  /// Whether a TLS session must carry an SNI hostname.
  pub require_sni: bool,
}

impl Default for TcpsCfg {
  fn default() -> Self {
    Self::plain()
  }
}

impl TcpsCfg {
  /// Plaintext listener with TLS disabled.
  #[must_use]
  pub const fn plain() -> Self {
    Self {
      mode: TlsMode::Disabled,
      source: None,
      require_sni: false,
    }
  }

  /// TLS-only listener with mandatory SNI routing.
  #[must_use]
  pub fn tcps(source: TlsSource) -> Self {
    Self {
      mode: TlsMode::Require,
      source: Some(source),
      require_sni: true,
    }
  }

  /// Listener accepting both plaintext and TLS.
  #[must_use]
  pub fn permissive(source: TlsSource) -> Self {
    Self {
      mode: TlsMode::Allow,
      source: Some(source),
      require_sni: false,
    }
  }

  /// Effective policy after accounting for a missing certificate source.
  #[must_use]
  pub const fn effective_mode(&self) -> TlsMode {
    if self.source.is_none() {
      return TlsMode::Disabled;
    }
    match self.mode {
      TlsMode::Disabled => TlsMode::Disabled,
      other => other,
    }
  }

  /// Whether an incoming connection may negotiate TLS.
  #[inline]
  #[must_use]
  pub const fn accepts_tls(&self) -> bool {
    !matches!(self.effective_mode(), TlsMode::Disabled)
  }
}

/// Extracts the tenant label of a `<tenant>.<domain>` SNI hostname.
///
/// The comparison is ASCII case-insensitive and ignores one trailing dot on
/// either side, which is how Oracle clients spell the same service.
#[must_use]
pub fn tenant_of_sni<'a>(sni: &'a str, domain: &str) -> Option<&'a str> {
  let sni = sni.trim_end_matches('.');
  let domain = domain.trim_end_matches('.');
  if domain.is_empty() {
    return None;
  }
  let (tenant, rest) = sni.split_once('.')?;
  if tenant.is_empty() || !rest.eq_ignore_ascii_case(domain) {
    return None;
  }
  Some(tenant)
}

/// Extracts the tenant label of the SNI hostname captured on `conn`.
#[must_use]
pub fn tenant_of_conn<'a>(conn: &'a NetConn, domain: &str) -> Option<&'a str> {
  conn.sni_host().and_then(|host| tenant_of_sni(host, domain))
}
