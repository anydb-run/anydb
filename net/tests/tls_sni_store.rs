//! Multi-org SNI certificate store: exact hosts, wildcard reuse and
//! negative-answer eviction.

use std::{
  io,
  net::{Ipv4Addr, SocketAddr},
  time::Duration,
};

use hio::{
  PlatDriver,
  cert::{CertChain, CertLoader, CertScope, CertStoreCfg, PrivateKey},
  current_net_core,
  tcp::TcpStream,
  tls::TlsConnector,
};
use hio_buf::WriteRentExt;
use hio_cert::client::client_config_builder;
use hio_conn::{Error, ListenerCfg, NetListener, TlsAcceptorSlot, TlsSource, TlsSourceTable};
use hio_exec::{sleep, timeout};
use hio_trait::{AsyncReadRent, AsyncWriteRent};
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

fn listen() -> io::Result<(NetListener<PlatDriver>, SocketAddr)> {
  let listener = NetListener::<PlatDriver>::bind_tcp(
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
  let mat_a = CertMaterial::new("*.org.local")?;
  let mat_b = CertMaterial::new("b.org.local")?;
  let mat_c = CertMaterial::new("c.org.local")?;
  let table = TlsSourceTable::new();
  table.set_default(fallback.source());
  table.insert("*.ORG.local", mat_a.source());
  table.insert("B.Org.Local", mat_b.source());
  table.insert("c.org.local", mat_c.source());
  let cfg = CertStoreCfg::new().with_idle_ttl(Duration::ZERO);
  let slot =
    TlsAcceptorSlot::with_pool_table(table, current_net_core().shared_pool(), Vec::new(), cfg)
      .map_err(io::Error::other)?;
  let hosts = [
    "unknown.example",
    "a.org.local",
    "b.org.local",
    "c.org.local",
    "d.org.local",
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
      // fails the handshake instead of quietly serving another org.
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
  let mat = CertMaterial::new("*.org.local")?;
  let source_li = vec![("*.org.local".to_owned().into(), mat.source())];
  let slot = TlsAcceptorSlot::with_pool_sni_cfg(
    source_li,
    current_net_core().shared_pool(),
    Vec::new(),
    CertStoreCfg::new(),
  )
  .map_err(io::Error::other)?;
  let (listener, addr) = listen()?;

  let server_slot = slot.clone();
  let server = async move {
    for host in ["one.org.local", "two.org.local"] {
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
    for host in ["one.org.local", "two.org.local"] {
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
async fn mixed_case_exact_precedes_a_single_label_wildcard() -> Result<(), Error> {
  let table = TlsSourceTable::new();
  table.insert(
    "Api.Org.Local",
    CertMaterial::new("api.org.local")?.source(),
  );
  table.insert("*.ORG.local", CertMaterial::new("*.org.local")?.source());

  for (host, scope) in [
    ("API.org.LOCAL", None),
    ("Other.Org.Local", Some(CertScope::Wildcard)),
  ] {
    let bundle = table
      .load(Some(host))
      .await?
      .ok_or_else(|| io::Error::other("missing certificate"))?;
    assert_eq!(bundle.scope, scope, "{host}");
  }
  for host in ["org.local", "a.b.org.local"] {
    assert!(table.load(Some(host)).await?.is_none(), "{host}");
  }
  Ok(())
}

#[hio::test]
async fn negative_answer_is_cached_then_evicted() -> io::Result<()> {
  check_negative(None).await
}

#[hio::test]
async fn slot_insert_invalidates_a_cached_miss_before_expiry() -> io::Result<()> {
  check_negative(Some("Late.ORG.local")).await?;
  check_negative(Some("*.Org.LOCAL")).await
}

async fn check_negative(registration: Option<&'static str>) -> io::Result<()> {
  let host = "late.org.local";
  let mat = CertMaterial::new(host)?;
  // The insertion test must not pass by waiting out the TTL.
  let neg_ttl = if registration.is_some() {
    Duration::from_secs(60)
  } else {
    Duration::from_millis(20)
  };
  let cfg = CertStoreCfg::new().with_neg_ttl(neg_ttl);
  let table = TlsSourceTable::new();
  let slot = TlsAcceptorSlot::with_pool_table(
    table.clone(),
    current_net_core().shared_pool(),
    Vec::new(),
    cfg,
  )
  .map_err(io::Error::other)?;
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
  let mat = CertMaterial::new("solo.org.local")?;
  let slot = TlsAcceptorSlot::with_pool(mat.source(), current_net_core().shared_pool())
    .map_err(io::Error::other)?;
  assert_eq!(slot.neg_cnt(), None);
  assert_eq!(slot.load_cnt(), None);
  assert!(matches!(
    slot.sweep().await,
    Err(Error::State("slot is not SNI driven"))
  ));
  Ok(())
}

#[hio::test]
async fn default_source_answers_a_hostless_or_unknown_request() -> Result<(), Error> {
  let mat = CertMaterial::new("default.org.local")?;
  let table = TlsSourceTable::new();
  table.set_default(mat.source());
  // A client that sends no SNI extension must reach the default certificate
  // instead of being rejected before the fallback runs.
  for (host, ctx) in [
    (None, "host-less request"),
    (Some("unknown.org.local"), "unknown host"),
  ] {
    let Some(bundle) = table.load(host).await? else {
      panic!("{ctx} must fall back to the default certificate");
    };
    assert_eq!(bundle.scope, Some(CertScope::Default), "{ctx}");
    match bundle.chain {
      CertChain::SharedDer(chain) => {
        assert_eq!(chain.len(), 1, "{ctx} chain length");
        assert_eq!(chain[0].as_ref(), mat.cert_der.as_slice(), "{ctx} cert");
      }
      other => panic!("{ctx} expected SharedDer chain, got {other:?}"),
    }
    match bundle.key {
      // PrivateKey implements Drop, so the payload must be borrowed instead of moved.
      PrivateKey::SharedDer(ref key) => {
        assert_eq!(key.as_ref(), mat.key_der.as_slice(), "{ctx} key");
      }
      other => panic!("{ctx} expected SharedDer key, got {other:?}"),
    }
  }
  Ok(())
}

#[hio::test]
async fn handshake_without_sni_serves_the_default_certificate() -> io::Result<()> {
  // An IP server name makes rustls omit the SNI extension, so the listener
  // resolves `None` through the table's default source.
  let mat = CertMaterial::new("127.0.0.1")?;
  let table = TlsSourceTable::new();
  table.set_default(mat.source());
  let slot = TlsAcceptorSlot::with_pool_table(
    table,
    current_net_core().shared_pool(),
    Vec::new(),
    CertStoreCfg::new(),
  )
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
