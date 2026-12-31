//! RL10_04 startup TLS rejection and dual-stack listener guard tests for SMTP assembly.

#[cfg(feature = "mail_send")]
mod mail_tls_guard {
  use std::{
    fs,
    net::{Ipv4Addr, SocketAddr, TcpListener as StdTcpListener},
    path::PathBuf,
  };

  use anydb_mail_core::DkimKeyring;
  use anydb_mail_server::{MailCertSnapshot, MailServerConfig};
  use anydb_mock_kv::MemKvStore;
  use anydb_mock_obj::MemObjStore;
  use anydb_net::Shutdown;
  use anydb_srv::{
    error::Error as SrvError,
    service::{MailPortOpt, spawn_mail_listener_for_role, spawn_mail_listeners_with_gate},
  };
  use hio::{
    Runtime,
    buf::{AsyncReadRent, LocalBufMut, WriteRentExt},
    cert::{
      SharedCfg,
      client::{client_config_builder, load_pem_root_store},
    },
    current_net_core,
    tcp::TcpStream,
    tls::{TlsConnector, TlsStream},
  };
  use hio_smtp::{ServerRole, parse_reply_code};

  fn probe_free_addr() -> Result<SocketAddr, String> {
    let listener = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0)).map_err(|e| e.to_string())?;
    listener.local_addr().map_err(|e| e.to_string())
  }

  #[test]
  fn submit_ports_465_587_reject_missing_or_partial_tls_before_bind() -> Result<(), String> {
    let rt = Runtime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let keyring = DkimKeyring::with_key(1, [0x22_u8; 32]);
      let stop = Shutdown::new();

      // Missing both cert and key on [465, 587] must fail with Error::Invalid.
      let missing_both = MailServerConfig {
        hostname: String::from("mx.missing.example"),
        port_li: vec![465, 587],
        bucket_resource_id: Some(1),
        ..MailServerConfig::default()
      };
      let err_both = match spawn_mail_listeners_with_gate(
        MemKvStore::new(),
        MemObjStore::new(),
        &stop,
        missing_both,
        None,
        keyring.clone(),
      ) {
        Ok(_) => return Err(String::from("465/587 without TLS must fail")),
        Err(err) => err,
      };
      assert!(matches!(err_both, SrvError::Invalid(_)));

      // Half-configured cert without key on [25, 465] must also fail before bind.
      let partial_cfg = MailServerConfig {
        hostname: String::from("mx.partial.example"),
        port_li: vec![25, 465],
        tls_cert_path: Some(String::from("/nonexistent/cert.pem")),
        bucket_resource_id: Some(1),
        ..MailServerConfig::default()
      };
      let err_partial = match spawn_mail_listeners_with_gate(
        MemKvStore::new(),
        MemObjStore::new(),
        &stop,
        partial_cfg,
        None,
        keyring.clone(),
      ) {
        Ok(_) => return Err(String::from("partial TLS config must fail")),
        Err(err) => err,
      };
      assert!(matches!(err_partial, SrvError::Invalid(_)));

      // Direct role-based submission port checks also reject missing TLS before TCP bind.
      let addr = probe_free_addr()?;
      for role in [ServerRole::Submit465, ServerRole::Submit587] {
        let role_cfg = MailServerConfig {
          hostname: String::from("mx.role.example"),
          bucket_resource_id: Some(1),
          ..MailServerConfig::default()
        };
        let err_role = match spawn_mail_listener_for_role(
          MemKvStore::new(),
          MemObjStore::new(),
          &stop,
          MailPortOpt {
            mail_cfg: &role_cfg,
            addr,
            role,
            gate: None,
            dkim_keyring: &keyring,
          },
        ) {
          Ok(_) => return Err(format!("{role:?} without TLS must fail")),
          Err(err) => err,
        };
        assert!(matches!(err_role, SrvError::Invalid(_)));
      }
      Ok(())
    }))
  }

  #[test]
  fn inbound_25_allows_explicit_plaintext_without_tls_and_binds_cleanly() -> Result<(), String> {
    let rt = Runtime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let addr = probe_free_addr()?;
      let stop = Shutdown::new();
      let mail_cfg = MailServerConfig {
        hostname: String::from("mx.inbound.example"),
        bucket_resource_id: Some(1),
        ..MailServerConfig::default()
      };
      let keyring = DkimKeyring::with_key(1, [0x33_u8; 32]);
      let handle = spawn_mail_listener_for_role(
        MemKvStore::new(),
        MemObjStore::new(),
        &stop,
        MailPortOpt {
          mail_cfg: &mail_cfg,
          addr,
          role: ServerRole::Inbound25,
          gate: None,
          dkim_keyring: &keyring,
        },
      )
      .map_err(|e| e.to_string())?;
      let mut cli = SmtpTlsClient::connect(addr).await?;
      let (greet_code, _) = cli.read_reply().await?;
      assert_eq!(greet_code, 220);
      let (ehlo_code, ehlo_body) = cli.cmd(b"EHLO plain.test\r\n").await?;
      assert_eq!(ehlo_code, 250);
      assert!(!ehlo_body.contains("STARTTLS"));
      let (quit_code, _) = cli.cmd(b"QUIT\r\n").await?;
      assert_eq!(quit_code, 221);
      drop(cli);
      stop.trigger();
      handle
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| e.to_string())?;
      Ok(())
    }))
  }

  fn tls_fixture_path(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
      .join("../cli/tests/data")
      .join(name)
  }

  fn build_verified_connector() -> Result<TlsConnector, String> {
    let ca_path = tls_fixture_path("tls_ca_cert.pem");
    let roots = load_pem_root_store(&ca_path).map_err(|e| e.to_string())?;
    let cfg = client_config_builder()
      .map_err(|e| e.to_string())?
      .with_root_certificates(roots)
      .with_no_client_auth();
    Ok(TlsConnector::new(
      SharedCfg::new(cfg),
      current_net_core().shared_pool(),
    ))
  }

  enum SmtpClientIo {
    Plain(TcpStream),
    Tls(TlsStream<TcpStream>),
  }

  struct SmtpTlsClient {
    io: Option<SmtpClientIo>,
    buf: Vec<u8>,
    pos: usize,
  }

  impl SmtpTlsClient {
    async fn connect(addr: SocketAddr) -> Result<Self, String> {
      let tcp = TcpStream::connect(current_net_core(), addr)
        .await
        .map_err(|e| e.to_string())?;
      Ok(Self {
        io: Some(SmtpClientIo::Plain(tcp)),
        buf: Vec::new(),
        pos: 0,
      })
    }

    async fn upgrade_tls(&mut self, connector: &TlsConnector, sni: &str) -> Result<(), String> {
      let Some(SmtpClientIo::Plain(tcp)) = self.io.take() else {
        return Err(String::from("expected plaintext stream before TLS upgrade"));
      };
      let tls = connector
        .connect(sni, tcp)
        .await
        .map_err(|e| e.to_string())?;
      self.buf.clear();
      self.pos = 0;
      self.io = Some(SmtpClientIo::Tls(tls));
      Ok(())
    }

    async fn write_raw(&mut self, data: &[u8]) -> Result<(), String> {
      let mut tx = LocalBufMut::with_cap(data.len());
      tx.put_slice(data);
      let frozen = tx.freeze();
      let res = match self.io.as_mut().ok_or("closed client io")? {
        SmtpClientIo::Plain(tcp) => tcp.write_all(frozen).await.0,
        SmtpClientIo::Tls(tls) => tls.write_all(frozen).await.0,
      };
      res.map_err(|e| e.to_string())
    }

    async fn read_line(&mut self) -> Result<String, String> {
      loop {
        if let Some(rel) = self.buf[self.pos..].iter().position(|&b| b == b'\n') {
          let len = rel + 1;
          let line = String::from_utf8(self.buf[self.pos..self.pos + len].to_vec())
            .map_err(|e| e.to_string())?;
          self.pos += len;
          if self.pos == self.buf.len() {
            self.buf.clear();
            self.pos = 0;
          }
          return Ok(line);
        }
        let rx = LocalBufMut::with_cap(4096);
        let (res, out) = match self.io.as_mut().ok_or("closed client io")? {
          SmtpClientIo::Plain(tcp) => tcp.read(rx).await,
          SmtpClientIo::Tls(tls) => tls.read(rx).await,
        };
        let n = res.map_err(|e| e.to_string())?;
        if n == 0 {
          return Err(String::from("unexpected EOF waiting for SMTP reply"));
        }
        self.buf.extend_from_slice(&out.as_slice()[..n]);
      }
    }

    async fn read_reply(&mut self) -> Result<(u16, String), String> {
      let mut body = String::new();
      loop {
        let line = self.read_line().await?;
        let (code, more, text) =
          parse_reply_code(&line).ok_or_else(|| format!("invalid reply line: {line}"))?;
        if !body.is_empty() {
          body.push('\n');
        }
        body.push_str(text);
        if !more {
          return Ok((code, body));
        }
      }
    }

    async fn cmd(&mut self, raw: &[u8]) -> Result<(u16, String), String> {
      self.write_raw(raw).await?;
      self.read_reply().await
    }
  }

  fn tls_mail_cfg(snapshot: Option<MailCertSnapshot>) -> MailServerConfig {
    let mut cfg = MailServerConfig {
      hostname: String::from("anydb.local"),
      bucket_resource_id: Some(1),
      ..MailServerConfig::default()
    };
    if let Some(snap) = snapshot {
      cfg.tls_cert_path = Some(
        tls_fixture_path("tls_server_cert.pem")
          .to_string_lossy()
          .into_owned(),
      );
      cfg.tls_key_path = Some(
        tls_fixture_path("tls_server_key.pem")
          .to_string_lossy()
          .into_owned(),
      );
      cfg.tls_cert_snapshot = Some(snap);
    }
    cfg
  }

  async fn run_starttls_case(
    role: ServerRole,
    expect_auth_post_tls: bool,
    snapshot: MailCertSnapshot,
    connector: &TlsConnector,
  ) -> Result<(), String> {
    let addr = probe_free_addr()?;
    let stop = Shutdown::new();
    let cfg = tls_mail_cfg(Some(snapshot));
    let keyring = DkimKeyring::with_key(1, [0x55_u8; 32]);
    let handle = spawn_mail_listener_for_role(
      MemKvStore::new(),
      MemObjStore::new(),
      &stop,
      MailPortOpt {
        mail_cfg: &cfg,
        addr,
        role,
        gate: None,
        dkim_keyring: &keyring,
      },
    )
    .map_err(|e| e.to_string())?;

    let mut cli = SmtpTlsClient::connect(addr).await?;
    let (greet_code, _) = cli.read_reply().await?;
    if greet_code != 220 {
      return Err(format!("{role:?} expected 220 greeting, got {greet_code}"));
    }
    let (ehlo_code, ehlo_pre) = cli.cmd(b"EHLO client.test\r\n").await?;
    if ehlo_code != 250 || !ehlo_pre.contains("STARTTLS") || ehlo_pre.contains("AUTH") {
      return Err(format!(
        "{role:?} pre-TLS EHLO mismatch: {ehlo_code} {ehlo_pre}"
      ));
    }
    let (tls_code, _) = cli.cmd(b"STARTTLS\r\n").await?;
    if tls_code != 220 {
      return Err(format!("{role:?} STARTTLS expected 220, got {tls_code}"));
    }
    cli.upgrade_tls(connector, "anydb.local").await?;

    let (ehlo2_code, ehlo_post) = cli.cmd(b"EHLO client.test\r\n").await?;
    if ehlo2_code != 250
      || ehlo_post.contains("STARTTLS")
      || ehlo_post.contains("AUTH") != expect_auth_post_tls
    {
      return Err(format!(
        "{role:?} post-TLS EHLO mismatch: {ehlo2_code} {ehlo_post}"
      ));
    }
    let (quit_code, _) = cli.cmd(b"QUIT\r\n").await?;
    if quit_code != 221 {
      return Err(format!("{role:?} QUIT expected 221, got {quit_code}"));
    }
    drop(cli);
    stop.trigger();
    handle
      .await
      .map_err(|e| e.to_string())?
      .map_err(|e| e.to_string())
  }

  #[test]
  fn snapshot_tls_wires_submit_465_587_and_inbound_25_handshakes() -> Result<(), String> {
    let rt = Runtime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cert_pem =
        fs::read_to_string(tls_fixture_path("tls_server_cert.pem")).map_err(|e| e.to_string())?;
      let key_pem =
        fs::read_to_string(tls_fixture_path("tls_server_key.pem")).map_err(|e| e.to_string())?;
      let snapshot = MailCertSnapshot::new(cert_pem, key_pem).map_err(|e| e.to_string())?;
      let connector = build_verified_connector()?;

      // Port 465 performs implicit TLS on accept before sending the SMTP banner.
      let addr465 = probe_free_addr()?;
      let stop465 = Shutdown::new();
      let cfg465 = tls_mail_cfg(Some(snapshot.clone()));
      let keyring = DkimKeyring::with_key(1, [0x44_u8; 32]);
      let handle465 = spawn_mail_listener_for_role(
        MemKvStore::new(),
        MemObjStore::new(),
        &stop465,
        MailPortOpt {
          mail_cfg: &cfg465,
          addr: addr465,
          role: ServerRole::Submit465,
          gate: None,
          dkim_keyring: &keyring,
        },
      )
      .map_err(|e| e.to_string())?;

      let mut cli465 = SmtpTlsClient::connect(addr465).await?;
      cli465.upgrade_tls(&connector, "anydb.local").await?;
      let (greet465, _) = cli465.read_reply().await?;
      if greet465 != 220 {
        return Err(format!("465 expected 220 greeting, got {greet465}"));
      }
      let (ehlo465, body465) = cli465.cmd(b"EHLO client.test\r\n").await?;
      if ehlo465 != 250 || body465.contains("STARTTLS") || !body465.contains("AUTH") {
        return Err(format!("465 EHLO mismatch: {ehlo465} {body465}"));
      }
      let (quit465, _) = cli465.cmd(b"QUIT\r\n").await?;
      if quit465 != 221 {
        return Err(format!("465 QUIT expected 221, got {quit465}"));
      }
      drop(cli465);
      stop465.trigger();
      handle465
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| e.to_string())?;

      // Port 587 and port 25 upgrade via verified STARTTLS using the preloaded snapshot.
      run_starttls_case(ServerRole::Submit587, true, snapshot.clone(), &connector).await?;
      run_starttls_case(ServerRole::Inbound25, false, snapshot, &connector).await?;

      // Unconfigured inbound port 25 remains plaintext with STARTTLS rejected (454).
      let addr25 = probe_free_addr()?;
      let stop25 = Shutdown::new();
      let cfg25 = tls_mail_cfg(None);
      let handle25 = spawn_mail_listener_for_role(
        MemKvStore::new(),
        MemObjStore::new(),
        &stop25,
        MailPortOpt {
          mail_cfg: &cfg25,
          addr: addr25,
          role: ServerRole::Inbound25,
          gate: None,
          dkim_keyring: &keyring,
        },
      )
      .map_err(|e| e.to_string())?;
      let mut cli25 = SmtpTlsClient::connect(addr25).await?;
      assert_eq!(cli25.read_reply().await?.0, 220);
      let (ehlo25, body25) = cli25.cmd(b"EHLO plain.test\r\n").await?;
      assert_eq!(ehlo25, 250);
      assert!(!body25.contains("STARTTLS"));
      assert_eq!(cli25.cmd(b"STARTTLS\r\n").await?.0, 454);
      assert_eq!(cli25.cmd(b"QUIT\r\n").await?.0, 221);
      drop(cli25);
      stop25.trigger();
      handle25
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| e.to_string())
    }))
  }
}
