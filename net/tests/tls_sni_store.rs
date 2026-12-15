//! Multi-tenant SNI certificate store: exact hosts, wildcard reuse and
//! negative-answer eviction.

use std::{
  io,
  net::{Ipv4Addr, SocketAddr},
  time::Duration,
};

use anydb_net::{Error, ListenerCfg, NetListener, TlsAcceptorSlot, TlsSource, TlsSourceTable};
use hio::{
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  cert::{CertLoader, CertScope, CertStoreCfg, EvictPolicy},
  current_net_core,
  tcp::TcpStream,
  time::{sleep, timeout},
  tls::TlsConnector,
};
use hio_cert::client::client_config_builder;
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
    })
  }

  fn source(&self) -> TlsSource {
    TlsSource::der(self.cert_der.clone(), self.key_der.clone())
  }

  fn client_cfg(&self) -> ClientConfig {
    let mut root = RootCertStore::empty();
    let _ = root.add(self.cert.clone());
    client_config_builder()
      .expect("client TLS configuration")
      .with_root_certificates(root)
      .with_no_client_auth()
  }
}

fn listen() -> io::Result<(NetListener, SocketAddr)> {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;
  Ok((listener, addr))
}

#[hio::test]
async fn exact_host_selects_its_own_certificate() -> io::Result<()> {
  // Warm the fallback and wildcard before looking up either exact entry.
  let fallback = CertMaterial::new("unknown.example")?;
  let mat_a = CertMaterial::new("*.tenant.local")?;
  let mat_b = CertMaterial::new("b.tenant.local")?;
  let mat_c = CertMaterial::new("c.tenant.local")?;
  let table = TlsSourceTable::new();
  table.set_default(fallback.source());
  table.insert("*.TENANT.local", mat_a.source());
  table.insert("B.Tenant.Local", mat_b.source());
  table.insert("c.tenant.local", mat_c.source());
  let cfg = CertStoreCfg::new().with_idle_ttl(Duration::ZERO);
  let slot = TlsAcceptorSlot::with_table(table, Vec::new(), cfg).map_err(io::Error::other)?;
  let hosts = [
    "unknown.example",
    "a.tenant.local",
    "b.tenant.local",
    "c.tenant.local",
    "d.tenant.local",
    "unknown.example",
    "unknown.example",
  ];
  let (listener, addr) = listen()?;

  let server_slot = slot.clone();
  let server = async move {
    for (idx, host) in hosts.into_iter().enumerate() {
      if idx == hosts.len() - 1 {
        // The default and wildcard each occupied a single cache entry.
        assert_eq!(server_slot.load_cnt(), Some(4));
        server_slot.sweep().await.map_err(io::Error::other)?;
      }
      let mut conn = listener
        .accept_tls(&server_slot)
        .await
        .map_err(io::Error::other)?;
      assert_eq!(conn.sni_host(), Some(host));
      let (res, buf) = conn.io.read(vec![0u8; 2]).await;
      let n = res?;
      conn.io.write_all(buf[..n].to_vec()).await.0?;
      conn.io.flush().await?;
    }
    assert_eq!(server_slot.load_cnt(), Some(5));
    Ok::<(), io::Error>(())
  };

  let client = async move {
    for (mat, host) in [
      &fallback, &mat_a, &mat_b, &mat_c, &mat_a, &fallback, &fallback,
    ]
    .into_iter()
    .zip(hosts)
    {
      let tcp = TcpStream::connect(current_net_core(), addr).await?;
      let connector = TlsConnector::new(mat.client_cfg().into(), current_net_core().shared_pool());
      // Each client trusts only its own certificate, so a wrong SNI selection
      // fails the handshake instead of quietly serving another tenant.
      let mut tls = connector
        .connect(host, tcp)
        .await
        .map_err(io::Error::other)?;
      tls.write_all(b"ok".to_vec()).await.0?;
      tls.flush().await?;
      let (res, buf) = tls.read(vec![0u8; 2]).await;
      let n = res?;
      assert_eq!(&buf[..n], b"ok");
    }
    Ok::<(), io::Error>(())
  };

  timeout(Duration::from_secs(10), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}

#[hio::test]
async fn wildcard_bundle_answers_every_child_once() -> io::Result<()> {
  let mat = CertMaterial::new("*.tenant.local")?;
  let source_li = vec![("*.tenant.local".to_owned().into(), mat.source())];
  let slot = TlsAcceptorSlot::with_sni(source_li, Vec::new()).map_err(io::Error::other)?;
  let (listener, addr) = listen()?;

  let server_slot = slot.clone();
  let server = async move {
    for host in ["one.tenant.local", "two.tenant.local"] {
      let mut conn = listener
        .accept_tls(&server_slot)
        .await
        .map_err(io::Error::other)?;
      assert_eq!(conn.sni_host(), Some(host));
      let (res, buf) = conn.io.read(vec![0u8; 2]).await;
      let n = res?;
      conn.io.write_all(buf[..n].to_vec()).await.0?;
      conn.io.flush().await?;
    }
    assert_eq!(
      server_slot.load_cnt(),
      Some(1),
      "the wildcard bundle must be loaded once for both children"
    );
    Ok::<(), io::Error>(())
  };

  let client = async move {
    for host in ["one.tenant.local", "two.tenant.local"] {
      let tcp = TcpStream::connect(current_net_core(), addr).await?;
      let connector = TlsConnector::new(mat.client_cfg().into(), current_net_core().shared_pool());
      let mut tls = connector
        .connect(host, tcp)
        .await
        .map_err(io::Error::other)?;
      tls.write_all(b"ok".to_vec()).await.0?;
      tls.flush().await?;
      let (res, buf) = tls.read(vec![0u8; 2]).await;
      let n = res?;
      assert_eq!(&buf[..n], b"ok");
    }
    Ok::<(), io::Error>(())
  };

  timeout(Duration::from_secs(10), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}

#[hio::test]
async fn mixed_case_exact_precedes_a_single_label_wildcard() -> io::Result<()> {
  let table = TlsSourceTable::new();
  table.insert(
    "Api.Tenant.Local",
    CertMaterial::new("api.tenant.local")?.source(),
  );
  table.insert(
    "*.TENANT.local",
    CertMaterial::new("*.tenant.local")?.source(),
  );

  for (host, scope) in [
    ("API.tenant.LOCAL", None),
    ("Other.Tenant.Local", Some(CertScope::Wildcard)),
  ] {
    let bundle = table
      .load(Some(host))
      .await
      .map_err(io::Error::other)?
      .ok_or_else(|| io::Error::other("missing certificate"))?;
    assert_eq!(bundle.scope, scope, "{host}");
  }
  for host in ["tenant.local", "a.b.tenant.local"] {
    assert!(
      table
        .load(Some(host))
        .await
        .map_err(io::Error::other)?
        .is_none(),
      "{host}"
    );
  }
  Ok(())
}

#[hio::test]
async fn negative_answer_is_cached_then_evicted() -> io::Result<()> {
  check_negative(None).await
}

#[hio::test]
async fn slot_insert_invalidates_a_cached_miss_before_expiry() -> io::Result<()> {
  check_negative(Some("Late.TENANT.local")).await?;
  check_negative(Some("*.Tenant.LOCAL")).await
}

async fn check_negative(registration: Option<&'static str>) -> io::Result<()> {
  let host = "late.tenant.local";
  let mat = CertMaterial::new(host)?;
  // The insertion test must not pass by waiting out the TTL.
  let neg_ttl = if registration.is_some() {
    Duration::from_secs(60)
  } else {
    Duration::from_millis(20)
  };
  let cfg = CertStoreCfg::new()
    .with_evict_policy(EvictPolicy::Lru)
    .with_neg_ttl(neg_ttl);
  let table = TlsSourceTable::new();
  let slot =
    TlsAcceptorSlot::with_table(table.clone(), Vec::new(), cfg).map_err(io::Error::other)?;
  let (listener, addr) = listen()?;

  let server_slot = slot.clone();
  let server = async move {
    for idx in 0..3 {
      let res = listener.accept_tls(&server_slot).await;
      match idx {
        0 | 1 => {
          res
            .err()
            .ok_or_else(|| io::Error::other("unknown host must be rejected"))?;
        }
        _ => {
          let mut conn = res.map_err(io::Error::other)?;
          let (read, buf) = conn.io.read(vec![0u8; 2]).await;
          let n = read?;
          conn.io.write_all(buf[..n].to_vec()).await.0?;
          conn.io.flush().await?;
        }
      }
    }
    Ok::<(), io::Error>(())
  };

  let source = mat.source();
  let client_slot = slot.clone();
  let client_table = table;
  let client = async move {
    for _ in 0..2 {
      let tcp = TcpStream::connect(current_net_core(), addr).await?;
      let connector = TlsConnector::new(mat.client_cfg().into(), current_net_core().shared_pool());
      let res = connector.connect(host, tcp).await;
      res
        .err()
        .ok_or_else(|| io::Error::other("unknown host must be rejected"))?;
    }
    assert_eq!(
      client_slot.load_cnt(),
      Some(1),
      "the second attempt must hit the negative cache"
    );
    assert_eq!(client_slot.neg_cnt(), Some(1));
    if let Some(key) = registration {
      client_slot.insert(key, source).map_err(io::Error::other)?;
    } else {
      // Updating the loader alone leaves the cached negative answer in place.
      client_table.insert(host, source);
      assert_eq!(client_slot.neg_cnt(), Some(1));
      // A coarse timer may fire early, so retry until the entry expires.
      for _ in 0..50 {
        sleep(neg_ttl).await;
        client_slot.sweep().await.map_err(io::Error::other)?;
        if client_slot.neg_cnt() == Some(0) {
          break;
        }
      }
    }
    assert_eq!(client_slot.neg_cnt(), Some(0));

    let tcp = TcpStream::connect(current_net_core(), addr).await?;
    let connector = TlsConnector::new(mat.client_cfg().into(), current_net_core().shared_pool());
    let mut tls = connector
      .connect(host, tcp)
      .await
      .map_err(io::Error::other)?;
    tls.write_all(b"ok".to_vec()).await.0?;
    tls.flush().await?;
    let (read, buf) = tls.read(vec![0u8; 2]).await;
    let n = read?;
    assert_eq!(&buf[..n], b"ok");
    assert_eq!(client_slot.load_cnt(), Some(2));
    Ok::<(), io::Error>(())
  };

  timeout(Duration::from_secs(10), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}

#[hio::test]
async fn single_slot_reports_no_store_state() -> io::Result<()> {
  let mat = CertMaterial::new("solo.tenant.local")?;
  let slot = TlsAcceptorSlot::new(mat.source()).map_err(io::Error::other)?;
  assert_eq!(slot.neg_cnt(), None);
  assert_eq!(slot.load_cnt(), None);
  assert!(matches!(
    slot.sweep().await,
    Err(Error::State("slot is not SNI driven"))
  ));
  Ok(())
}

#[hio::test]
async fn default_source_answers_a_hostless_or_unknown_request() -> io::Result<()> {
  let mat = CertMaterial::new("default.tenant.local")?;
  let table = TlsSourceTable::new();
  table.set_default(mat.source());
  // A client that sends no SNI extension must reach the default certificate
  // instead of being rejected before the fallback runs.
  assert!(
    table.load(None).await.map_err(io::Error::other)?.is_some(),
    "a host-less request must fall back to the default certificate"
  );
  assert!(
    table
      .load(Some("unknown.tenant.local"))
      .await
      .map_err(io::Error::other)?
      .is_some(),
    "an unknown host must fall back to the default certificate"
  );
  Ok(())
}

#[hio::test]
async fn handshake_without_sni_serves_the_default_certificate() -> io::Result<()> {
  // An IP server name makes rustls omit the SNI extension, so the listener
  // resolves `None` through the table's default source.
  let mat = CertMaterial::new("127.0.0.1")?;
  let table = TlsSourceTable::new();
  table.set_default(mat.source());
  let slot = TlsAcceptorSlot::with_table(table, Vec::new(), CertStoreCfg::new())
    .map_err(io::Error::other)?;
  let (listener, addr) = listen()?;

  let server_slot = slot.clone();
  let server = async move {
    let mut conn = listener
      .accept_tls(&server_slot)
      .await
      .map_err(io::Error::other)?;
    assert_eq!(conn.sni_host(), None);
    let (res, buf) = conn.io.read(vec![0u8; 2]).await;
    let n = res?;
    conn.io.write_all(buf[..n].to_vec()).await.0?;
    conn.io.flush().await?;
    Ok::<(), io::Error>(())
  };

  let client = async move {
    let tcp = TcpStream::connect(current_net_core(), addr).await?;
    let connector = TlsConnector::new(mat.client_cfg().into(), current_net_core().shared_pool());
    let mut tls = connector
      .connect("127.0.0.1", tcp)
      .await
      .map_err(io::Error::other)?;
    tls.write_all(b"ok".to_vec()).await.0?;
    tls.flush().await?;
    let (res, buf) = tls.read(vec![0u8; 2]).await;
    let n = res?;
    assert_eq!(&buf[..n], b"ok");
    Ok::<(), io::Error>(())
  };

  timeout(Duration::from_secs(10), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}
