//! TLS ALPN/SNI capture, slot hot-reload and transport dehydration round-trip tests.

use std::{io, net::Ipv4Addr, sync::Arc, time::Duration};

use anydb_engine_spi::{IdleTls, IdleTlsMode};
use anydb_net::{ListenerCfg, NetConn, NetListener, TlsAcceptorSlot, TlsSource};
use hio::{
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  net::current_net_core,
  tcp::TcpStream,
  time::timeout,
  tls::TlsConnector,
};
use rcgen::{CertifiedKey, generate_simple_self_signed};
use rustls::{ClientConfig, RootCertStore, pki_types::CertificateDer};

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

struct CertMaterial {
  cert_der: Vec<u8>,
  key_der: Vec<u8>,
  cert: CertificateDer<'static>,
  host: String,
}

impl CertMaterial {
  fn new(host: &str) -> io::Result<Self> {
    let CertifiedKey { cert, signing_key } = generate_simple_self_signed(vec![host.to_owned()])
      .map_err(|_| io::Error::other("certificate generation"))?;
    let cert_der = cert.der().to_vec();
    Ok(Self {
      cert_der: cert_der.clone(),
      key_der: signing_key.serialize_der(),
      cert: CertificateDer::from(cert_der),
      host: host.to_owned(),
    })
  }

  fn source(&self) -> TlsSource {
    TlsSource::der(self.cert_der.clone(), self.key_der.clone())
  }
}

#[expect(
  clippy::disallowed_types,
  reason = "rustls requires Arc for shared TLS config"
)]
fn client_cfg(material: &CertMaterial, alpn_li: Vec<Vec<u8>>) -> Arc<ClientConfig> {
  let mut root = RootCertStore::empty();
  let _ = root.add(material.cert.clone());
  let mut cfg = ClientConfig::builder()
    .with_root_certificates(root)
    .with_no_client_auth();
  cfg.alpn_protocols = alpn_li;
  Arc::new(cfg)
}

#[hio::test]
async fn captures_alpn_sni_and_rehydrates_tls_transport() -> io::Result<()> {
  let mat = CertMaterial::new("db.tenant.local")?;
  let alpn_li = vec![b"valkey".to_vec()];
  let slot = TlsAcceptorSlot::with_alpn(mat.source(), alpn_li).map_err(io::Error::other)?;
  assert_eq!(slot.alpn_li(), &[b"valkey".to_vec()]);

  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;

  let server_slot = slot.clone();
  let server = async move {
    let mut conn = listener
      .accept_plain()
      .await
      .map_err(io::Error::other)?
      .upgrade_tls(&server_slot)
      .await
      .map_err(io::Error::other)?;
    assert!(conn.is_tls());
    assert_eq!(conn.sni_host(), Some("db.tenant.local"));
    // kTLS offload drops the rustls machine, so the negotiated database ALPN
    // must still survive through the configured protocol list.
    assert_eq!(conn.alpn(), Some(b"valkey".as_slice()));
    assert_eq!(conn.take_sni().as_deref(), Some("db.tenant.local"));
    assert_eq!(conn.sni_host(), None);

    let peer = conn.peer;
    let transport = conn.into_idle_transport().map_err(io::Error::other)?;
    if transport.tls.mode() == IdleTlsMode::UserTls {
      assert!(matches!(transport.tls, IdleTls::UserTls(_)));
    }
    let mut restored = NetConn::from_idle_transport(peer, transport);
    let (res, buf) = restored.io.read(vec![0u8; 4]).await;
    let n = res?;
    restored.io.write_all(buf[..n].to_vec()).await.0?;
    restored.io.flush().await?;
    Ok(())
  };

  let client_cfg = client_cfg(&mat, vec![b"valkey".to_vec()]);
  let host = mat.host.clone();
  let client = async move {
    let tcp = TcpStream::connect(current_net_core(), addr).await?;
    let connector = TlsConnector::new(client_cfg);
    let mut tls = connector
      .connect(&host, tcp)
      .await
      .map_err(io::Error::other)?;
    tls.write_all(b"ping".to_vec()).await.0?;
    tls.flush().await?;
    let (res, buf) = tls.read(vec![0u8; 4]).await;
    let n = res?;
    assert_eq!(&buf[..n], b"ping");
    Ok(())
  };

  timeout(Duration::from_secs(10), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}

#[hio::test]
async fn slot_reload_and_install_preserve_alpn() -> io::Result<()> {
  let mat_old = CertMaterial::new("old.tenant.local")?;
  let mat_new = CertMaterial::new("new.tenant.local")?;
  let slot = TlsAcceptorSlot::with_alpn(mat_old.source(), vec![b"postgresql".to_vec()])
    .map_err(io::Error::other)?;
  slot.reload().map_err(io::Error::other)?;
  slot.install(mat_new.source()).map_err(io::Error::other)?;

  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;

  let server_slot = slot.clone();
  let server = async move {
    let mut conn = listener
      .accept_tls(&server_slot)
      .await
      .map_err(io::Error::other)?;
    assert_eq!(conn.sni_host(), Some("new.tenant.local"));
    assert_eq!(conn.alpn(), Some(b"postgresql".as_slice()));
    let (res, buf) = conn.io.read(vec![0u8; 2]).await;
    let n = res?;
    conn.io.write_all(buf[..n].to_vec()).await.0?;
    conn.io.flush().await?;
    Ok(())
  };

  let client_cfg = client_cfg(&mat_new, vec![b"postgresql".to_vec()]);
  let host = mat_new.host.clone();
  let client = async move {
    let tcp = TcpStream::connect(current_net_core(), addr).await?;
    let connector = TlsConnector::new(client_cfg);
    let mut tls = connector
      .connect(&host, tcp)
      .await
      .map_err(io::Error::other)?;
    tls.write_all(b"ok".to_vec()).await.0?;
    tls.flush().await?;
    let (res, buf) = tls.read(vec![0u8; 2]).await;
    let n = res?;
    assert_eq!(&buf[..n], b"ok");
    Ok(())
  };

  timeout(Duration::from_secs(10), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}
