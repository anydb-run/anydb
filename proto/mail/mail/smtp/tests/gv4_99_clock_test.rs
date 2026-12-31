//! GV4_99 clock-fail regression tests for outbound SMTP pool and cache APIs.

#![cfg(all(feature = "recv", feature = "send"))]

use core::net::{IpAddr, SocketAddr};

use hio_cert::{SharedCfg, client::client_config_builder};
use hio_conn::{DialContext, DialOutcome, SourceIpPickerSpi};
use hio_mock::MockDriver;
use hio_net::NetCore;
use hio_smtp::{DkimSignMaterial, SmtpClient, SmtpClientCfg, SmtpError, SmtpOutboundSpi};
use hio_trait::DriverCfg;
use rustls::{ClientConfig, RootCertStore};

struct NoopPicker;

impl SourceIpPickerSpi for NoopPicker {
  type Err = &'static str;

  async fn pick_source(&self, _ctx: &DialContext<'_>) -> Result<Option<IpAddr>, Self::Err> {
    Ok(None)
  }

  async fn report_outcome(
    &self,
    _ctx: &DialContext<'_>,
    _src: Option<IpAddr>,
    _outcome: DialOutcome,
  ) {
  }
}

struct SimpleOutbound;

impl SmtpOutboundSpi for SimpleOutbound {
  type Picker = NoopPicker;
  type Err = &'static str;

  fn picker(&self) -> &Self::Picker {
    &NoopPicker
  }

  async fn helo_host(&self, _src_ip: IpAddr, _sender_domain: &str) -> Result<String, Self::Err> {
    Ok("mta.sender.test".to_owned())
  }

  async fn dkim_key(&self, _sender_domain: &str) -> Result<Vec<DkimSignMaterial>, Self::Err> {
    Ok(Vec::new())
  }
}

fn test_client_tls_cfg() -> SharedCfg<ClientConfig> {
  let cfg = client_config_builder()
    .expect("client config builder")
    .with_root_certificates(RootCertStore::empty())
    .with_no_client_auth();
  SharedCfg::new(cfg)
}

#[test]
fn gv4_99_missing_executor_clock_returns_explicit_error() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let core = NetCore::new(driver);
  let cfg = SmtpClientCfg::new(SocketAddr::from(([127, 0, 0, 1], 53)));
  let client = SmtpClient::new(core, cfg, SimpleOutbound, test_client_tls_cfg());

  let evict_err = client
    .evict_idle()
    .expect_err("missing executor clock must fail idle eviction");
  assert!(
    matches!(evict_err, SmtpError::Clock(_)),
    "unexpected eviction error: {evict_err}"
  );

  let cache_err = client
    .cached_ehlo_caps("mx.example.test", 25, false)
    .expect_err("missing executor clock must fail cache lookup");
  assert!(
    matches!(cache_err, SmtpError::Clock(_)),
    "unexpected cache error: {cache_err}"
  );
}
