//! End-to-end `EM1_04` tests for DB-backed `tls_cert_store` SMTP TLS assembly
//! (`Inbound25`, `Submit465`, `Submit587`), SNI resolution, CDC hot updates, and
//! fail-closed behavior when neither disk nor DB certificates are configured.

#[cfg(feature = "mail_send")]
mod em1_04_mail_tls_cfg {
  use core::{error::Error as CoreError, time::Duration};
  use std::{
    env, fs,
    net::{Ipv4Addr, SocketAddr, TcpListener as StdTcpListener},
    path::PathBuf,
    process,
    time::{Instant, SystemTime, UNIX_EPOCH},
  };

  use anydb_mail_core::DkimKeyring;
  use anydb_mail_server::{
    MailCertSnapshot, MailServerConfig,
    cert::{TlsCertUpsertInput, upsert_tls_cert_kv},
  };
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
  use hio_exec::sleep;
  use hio_fixture::{EXPIRING_2050_CERT_DER, KEY_PEM, LOCALHOST_CERT_PEM};
  use hio_smtp::{ServerRole, parse_reply_code};
  use x509_lite::extract_pem_validity_ms;

  type TestResult<T = ()> = Result<T, Box<dyn CoreError>>;

  const READY_DEADLINE: Duration = Duration::from_secs(5);
  const POLL_STEP: Duration = Duration::from_millis(15);

  fn free_addr() -> TestResult<SocketAddr> {
    let listener = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    Ok(listener.local_addr()?)
  }

  fn cli_fixture_path(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
      .join("../cli/tests/data")
      .join(name)
  }

  fn localhost_fixture_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
      .join("../../hio/core/test/fixture/certs/localhost.pem")
  }

  fn build_connector(ca_path: PathBuf) -> Result<TlsConnector, String> {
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

  fn now_ms() -> u64 {
    SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
  }

  async fn seed_db_cert(
    kv: &MemKvStore,
    keyring: &DkimKeyring,
    host: &str,
    cert_pem: &str,
    key_pem: &str,
  ) -> Result<(), String> {
    let (not_before_ms, not_after_ms) =
      extract_pem_validity_ms(cert_pem).ok_or_else(|| String::from("invalid cert validity"))?;
    upsert_tls_cert_kv(
      kv,
      keyring,
      TlsCertUpsertInput {
        tenant_id: 1,
        raw_host: host,
        cert_pem,
        key_pem,
        not_before_ms,
        not_after_ms,
        now_ms: now_ms(),
      },
    )
    .await
    .map(|_| ())
    .map_err(|e| e.to_string())
  }

  enum ClientIo {
    Plain(TcpStream),
    Tls(TlsStream<TcpStream>),
  }

  struct SmtpTlsClient {
    io: Option<ClientIo>,
    buf: Vec<u8>,
    pos: usize,
  }

  impl SmtpTlsClient {
    async fn connect(addr: SocketAddr) -> Result<Self, String> {
      let tcp = TcpStream::connect(current_net_core(), addr)
        .await
        .map_err(|e| e.to_string())?;
      Ok(Self {
        io: Some(ClientIo::Plain(tcp)),
        buf: Vec::new(),
        pos: 0,
      })
    }

    async fn upgrade_tls(&mut self, connector: &TlsConnector, sni: &str) -> Result<(), String> {
      let Some(ClientIo::Plain(tcp)) = self.io.take() else {
        return Err(String::from("expected plaintext stream before TLS upgrade"));
      };
      let tls = connector
        .connect(sni, tcp)
        .await
        .map_err(|e| e.to_string())?;
      self.buf.clear();
      self.pos = 0;
      self.io = Some(ClientIo::Tls(tls));
      Ok(())
    }

    async fn write_raw(&mut self, data: &[u8]) -> Result<(), String> {
      let mut tx = LocalBufMut::with_cap(data.len());
      tx.put_slice(data);
      let frozen = tx.freeze();
      let res = match self.io.as_mut().ok_or("closed client io")? {
        ClientIo::Plain(tcp) => tcp.write_all(frozen).await.0,
        ClientIo::Tls(tls) => tls.write_all(frozen).await.0,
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
          ClientIo::Plain(tcp) => tcp.read(rx).await,
          ClientIo::Tls(tls) => tls.read(rx).await,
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

  fn db_only_mail_cfg() -> MailServerConfig {
    MailServerConfig {
      hostname: String::from("anydb.local"),
      bucket_resource_id: Some(1),
      tls_cert_path: None,
      tls_key_path: None,
      tls_cert_snapshot: None,
      ..MailServerConfig::default()
    }
  }

  fn der_cert_pem(der: &[u8]) -> String {
    let b64 = byte_b64::encode(der);
    let mut out = String::from("-----BEGIN CERTIFICATE-----\n");
    for chunk in b64.as_bytes().chunks(64) {
      out.push_str(&String::from_utf8_lossy(chunk));
      out.push('\n');
    }
    out.push_str("-----END CERTIFICATE-----\n");
    out
  }

  fn temp_pem_path(tag: &str) -> PathBuf {
    let nonce = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| d.as_nanos());
    env::temp_dir().join(format!("anydb-em1-04-{tag}-{}-{nonce}.pem", process::id()))
  }

  async fn open_tls_session(
    addr: SocketAddr,
    connector: &TlsConnector,
    sni: &str,
    implicit: bool,
  ) -> Result<SmtpTlsClient, String> {
    let mut cli = SmtpTlsClient::connect(addr).await?;
    if implicit {
      cli.upgrade_tls(connector, sni).await?;
      let (greet, _) = cli.read_reply().await?;
      if greet != 220 {
        return Err(format!("implicit TLS expected 220 greeting, got {greet}"));
      }
    } else {
      let (greet, _) = cli.read_reply().await?;
      if greet != 220 {
        return Err(format!("STARTTLS expected 220 greeting, got {greet}"));
      }
      let (ehlo, body) = cli.cmd(b"EHLO client.test\r\n").await?;
      if ehlo != 250 || !body.contains("STARTTLS") {
        return Err(format!("pre-TLS EHLO mismatch: {ehlo} {body}"));
      }
      let (code, _) = cli.cmd(b"STARTTLS\r\n").await?;
      if code != 220 {
        return Err(format!("STARTTLS expected 220, got {code}"));
      }
      cli.upgrade_tls(connector, sni).await?;
    }
    let (ehlo, body) = cli.cmd(b"EHLO client.test\r\n").await?;
    if ehlo != 250 || body.contains("STARTTLS") {
      return Err(format!("post-TLS EHLO mismatch: {ehlo} {body}"));
    }
    Ok(cli)
  }

  async fn verify_starttls_sni(
    addr: SocketAddr,
    connector: &TlsConnector,
    sni: &str,
    expect_auth: bool,
  ) -> Result<(), String> {
    let mut cli = SmtpTlsClient::connect(addr).await?;
    let (greet, _) = cli.read_reply().await?;
    if greet != 220 {
      return Err(format!("expected 220 greeting, got {greet}"));
    }
    let (ehlo_pre, pre_body) = cli.cmd(b"EHLO client.test\r\n").await?;
    if ehlo_pre != 250 || !pre_body.contains("STARTTLS") || pre_body.contains("AUTH") {
      return Err(format!("pre-TLS EHLO mismatch: {ehlo_pre} {pre_body}"));
    }
    let (tls_code, _) = cli.cmd(b"STARTTLS\r\n").await?;
    if tls_code != 220 {
      return Err(format!("STARTTLS expected 220, got {tls_code}"));
    }
    cli.upgrade_tls(connector, sni).await?;
    let (ehlo_post, post_body) = cli.cmd(b"EHLO client.test\r\n").await?;
    if ehlo_post != 250
      || post_body.contains("STARTTLS")
      || post_body.contains("AUTH") != expect_auth
    {
      return Err(format!("post-TLS EHLO mismatch: {ehlo_post} {post_body}"));
    }
    let (quit_code, _) = cli.cmd(b"QUIT\r\n").await?;
    if quit_code != 221 {
      return Err(format!("QUIT expected 221, got {quit_code}"));
    }
    Ok(())
  }

  async fn verify_implicit_tls_sni(
    addr: SocketAddr,
    connector: &TlsConnector,
    sni: &str,
  ) -> Result<(), String> {
    let mut cli = SmtpTlsClient::connect(addr).await?;
    cli.upgrade_tls(connector, sni).await?;
    let (greet, _) = cli.read_reply().await?;
    if greet != 220 {
      return Err(format!("465 expected 220 greeting, got {greet}"));
    }
    let (ehlo, body) = cli.cmd(b"EHLO client.test\r\n").await?;
    if ehlo != 250 || body.contains("STARTTLS") || !body.contains("AUTH") {
      return Err(format!("465 EHLO mismatch: {ehlo} {body}"));
    }
    let (quit_code, _) = cli.cmd(b"QUIT\r\n").await?;
    if quit_code != 221 {
      return Err(format!("465 QUIT expected 221, got {quit_code}"));
    }
    Ok(())
  }

  #[test]
  fn neither_disk_nor_db_certs_disables_inbound_starttls_and_rejects_submit() -> TestResult {
    let rt = Runtime::new()?;
    rt.block_on(Box::pin(async {
      let keyring = DkimKeyring::with_key(1, [0x41_u8; 32]);
      let stop = Shutdown::new();

      // Multi-port submission assembly without disk or DB certs must fail before bind.
      let submit_multi = MailServerConfig {
        port_li: vec![465, 587],
        ..db_only_mail_cfg()
      };
      let err_multi = match spawn_mail_listeners_with_gate(
        MemKvStore::new(),
        MemObjStore::new(),
        &stop,
        submit_multi,
        None,
        keyring.clone(),
      ) {
        Ok(_) => return Err("465/587 without disk or DB certs must fail".into()),
        Err(err) => err,
      };
      assert!(matches!(err_multi, SrvError::Invalid(_)));

      // Role-specific Submit465 / Submit587 without disk or DB certs must also fail.
      let addr = free_addr()?;
      for role in [ServerRole::Submit465, ServerRole::Submit587] {
        let cfg = db_only_mail_cfg();
        let err = match spawn_mail_listener_for_role(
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
        ) {
          Ok(_) => return Err(format!("{role:?} without disk or DB certs must fail").into()),
          Err(err) => err,
        };
        assert!(matches!(err, SrvError::Invalid(_)));
      }

      // Inbound25 without disk or DB certs starts in plaintext-only mode (STARTTLS disabled).
      let addr25 = free_addr()?;
      let cfg25 = db_only_mail_cfg();
      let handle25 = spawn_mail_listener_for_role(
        MemKvStore::new(),
        MemObjStore::new(),
        &stop,
        MailPortOpt {
          mail_cfg: &cfg25,
          addr: addr25,
          role: ServerRole::Inbound25,
          gate: None,
          dkim_keyring: &keyring,
        },
      )?;
      let mut cli = SmtpTlsClient::connect(addr25).await?;
      assert_eq!(cli.read_reply().await?.0, 220);
      let (ehlo_code, ehlo_body) = cli.cmd(b"EHLO plain.test\r\n").await?;
      assert_eq!(ehlo_code, 250);
      assert!(!ehlo_body.contains("STARTTLS"));
      assert_eq!(cli.cmd(b"STARTTLS\r\n").await?.0, 454);
      assert_eq!(cli.cmd(b"QUIT\r\n").await?.0, 221);
      drop(cli);

      stop.trigger();
      handle25.await??;
      Ok(())
    }))
  }

  #[test]
  fn db_only_tls_cert_store_wires_inbound25_submit465_submit587_sni_and_cdc() -> TestResult {
    let rt = Runtime::new()?;
    rt.block_on(Box::pin(async {
      let ca_cert_pem = fs::read_to_string(cli_fixture_path("tls_server_cert.pem"))?;
      let ca_key_pem = fs::read_to_string(cli_fixture_path("tls_server_key.pem"))?;
      let conn_ca = build_connector(cli_fixture_path("tls_ca_cert.pem"))?;
      let conn_local = build_connector(localhost_fixture_path())?;
      let keyring = DkimKeyring::with_key(1, [0x42_u8; 32]);

      // 1. Submit465 without disk cert starts using DB `tls_cert_store`, serves SNI, and hot-updates via CDC.
      let kv465 = MemKvStore::new();
      seed_db_cert(&kv465, &keyring, "anydb.local", &ca_cert_pem, &ca_key_pem).await?;
      let stop465 = Shutdown::new();
      let addr465 = free_addr()?;
      let cfg465 = db_only_mail_cfg();
      let h465 = spawn_mail_listener_for_role(
        kv465.clone(),
        MemObjStore::new(),
        &stop465,
        MailPortOpt {
          mail_cfg: &cfg465,
          addr: addr465,
          role: ServerRole::Submit465,
          gate: None,
          dkim_keyring: &keyring,
        },
      )?;
      verify_implicit_tls_sni(addr465, &conn_ca, "anydb.local").await?;
      assert!(
        verify_implicit_tls_sni(addr465, &conn_local, "tenant-b.example.com")
          .await
          .is_err()
      );
      seed_db_cert(
        &kv465,
        &keyring,
        "*.example.com",
        LOCALHOST_CERT_PEM,
        KEY_PEM,
      )
      .await?;
      let deadline = Instant::now() + READY_DEADLINE;
      loop {
        if verify_implicit_tls_sni(addr465, &conn_local, "tenant-b.example.com")
          .await
          .is_ok()
        {
          break;
        }
        if Instant::now() >= deadline {
          return Err("timed out waiting for Submit465 DB CDC wildcard SNI update".into());
        }
        sleep(POLL_STEP).await;
      }
      stop465.trigger();
      h465.await??;

      // 2. Submit587 without disk cert starts using DB `tls_cert_store`, serves STARTTLS SNI, and CDC updates.
      let kv587 = MemKvStore::new();
      seed_db_cert(&kv587, &keyring, "anydb.local", &ca_cert_pem, &ca_key_pem).await?;
      let stop587 = Shutdown::new();
      let addr587 = free_addr()?;
      let cfg587 = db_only_mail_cfg();
      let h587 = spawn_mail_listener_for_role(
        kv587.clone(),
        MemObjStore::new(),
        &stop587,
        MailPortOpt {
          mail_cfg: &cfg587,
          addr: addr587,
          role: ServerRole::Submit587,
          gate: None,
          dkim_keyring: &keyring,
        },
      )?;
      verify_starttls_sni(addr587, &conn_ca, "anydb.local", true).await?;
      seed_db_cert(
        &kv587,
        &keyring,
        "tenant-c.example.com",
        LOCALHOST_CERT_PEM,
        KEY_PEM,
      )
      .await?;
      let deadline = Instant::now() + READY_DEADLINE;
      loop {
        if verify_starttls_sni(addr587, &conn_local, "tenant-c.example.com", true)
          .await
          .is_ok()
        {
          break;
        }
        if Instant::now() >= deadline {
          return Err("timed out waiting for Submit587 DB CDC SNI update".into());
        }
        sleep(POLL_STEP).await;
      }
      stop587.trigger();
      h587.await??;

      // 3. Inbound25 without disk cert starts with STARTTLS enabled from DB `tls_cert_store` + CDC updates.
      let kv25 = MemKvStore::new();
      seed_db_cert(&kv25, &keyring, "anydb.local", &ca_cert_pem, &ca_key_pem).await?;
      let stop25 = Shutdown::new();
      let addr25 = free_addr()?;
      let cfg25 = db_only_mail_cfg();
      let h25 = spawn_mail_listener_for_role(
        kv25.clone(),
        MemObjStore::new(),
        &stop25,
        MailPortOpt {
          mail_cfg: &cfg25,
          addr: addr25,
          role: ServerRole::Inbound25,
          gate: None,
          dkim_keyring: &keyring,
        },
      )?;
      verify_starttls_sni(addr25, &conn_ca, "anydb.local", false).await?;
      seed_db_cert(
        &kv25,
        &keyring,
        "tenant-a.example.com",
        LOCALHOST_CERT_PEM,
        KEY_PEM,
      )
      .await?;
      let deadline = Instant::now() + READY_DEADLINE;
      loop {
        if verify_starttls_sni(addr25, &conn_local, "tenant-a.example.com", false)
          .await
          .is_ok()
        {
          break;
        }
        if Instant::now() >= deadline {
          return Err("timed out waiting for Inbound25 DB CDC SNI update".into());
        }
        sleep(POLL_STEP).await;
      }
      stop25.trigger();
      h25.await??;

      // 4. Optional disk snapshot + path fallback continues to coexist with DB CDC updates.
      let kv_mix = MemKvStore::new();
      let snap = MailCertSnapshot::new(ca_cert_pem, ca_key_pem)?;
      let mix_cfg = MailServerConfig {
        hostname: String::from("anydb.local"),
        bucket_resource_id: Some(1),
        tls_cert_path: Some(
          cli_fixture_path("tls_server_cert.pem")
            .to_string_lossy()
            .into_owned(),
        ),
        tls_key_path: Some(
          cli_fixture_path("tls_server_key.pem")
            .to_string_lossy()
            .into_owned(),
        ),
        tls_cert_snapshot: Some(snap),
        ..MailServerConfig::default()
      };
      let stop_mix = Shutdown::new();
      let addr_mix = free_addr()?;
      let h_mix = spawn_mail_listener_for_role(
        kv_mix.clone(),
        MemObjStore::new(),
        &stop_mix,
        MailPortOpt {
          mail_cfg: &mix_cfg,
          addr: addr_mix,
          role: ServerRole::Inbound25,
          gate: None,
          dkim_keyring: &keyring,
        },
      )?;
      verify_starttls_sni(addr_mix, &conn_ca, "anydb.local", false).await?;
      seed_db_cert(&kv_mix, &keyring, "localhost", LOCALHOST_CERT_PEM, KEY_PEM).await?;
      let deadline = Instant::now() + READY_DEADLINE;
      loop {
        if verify_starttls_sni(addr_mix, &conn_local, "localhost", false)
          .await
          .is_ok()
        {
          break;
        }
        if Instant::now() >= deadline {
          return Err("timed out waiting for disk+DB mixed CDC SNI update".into());
        }
        sleep(POLL_STEP).await;
      }
      stop_mix.trigger();
      h_mix.await??;
      Ok(())
    }))
  }

  #[test]
  fn tls_cert_store_renewal_hot_swaps_465_587_and_keeps_existing_sessions() -> TestResult {
    let rt = Runtime::new()?;
    rt.block_on(Box::pin(async {
      // The initial certificate is self-signed with its own key; the renewed
      // fixture uses a different key so clients can tell the leaves apart.
      let old_cert = fs::read_to_string(cli_fixture_path("tls_localhost_cert.pem"))?;
      let old_key = fs::read_to_string(cli_fixture_path("tls_localhost_key.pem"))?;
      let new_cert = der_cert_pem(EXPIRING_2050_CERT_DER);
      assert_ne!(
        new_cert, old_cert,
        "renewal fixture must differ from initial cert"
      );
      let conn_old = build_connector(cli_fixture_path("tls_localhost_cert.pem"))?;
      let new_pem_path = temp_pem_path("renewed");
      fs::write(&new_pem_path, &new_cert)?;
      let conn_new = build_connector(new_pem_path.clone())?;
      let (nb_new, na_new) =
        extract_pem_validity_ms(&new_cert).ok_or("invalid renewed cert validity")?;
      let keyring = DkimKeyring::with_key(1, [0x43_u8; 32]);

      for (role, implicit) in [
        (ServerRole::Submit465, true),
        (ServerRole::Submit587, false),
      ] {
        let kv = MemKvStore::new();
        seed_db_cert(&kv, &keyring, "localhost", &old_cert, &old_key).await?;
        let stop = Shutdown::new();
        let addr = free_addr()?;
        let cfg = db_only_mail_cfg();
        let handle = spawn_mail_listener_for_role(
          kv.clone(),
          MemObjStore::new(),
          &stop,
          MailPortOpt {
            mail_cfg: &cfg,
            addr,
            role,
            gate: None,
            dkim_keyring: &keyring,
          },
        )?;

        // Keep one established TLS session open across the renewal.
        let mut existing = open_tls_session(addr, &conn_old, "localhost", implicit).await?;
        let mut pre = open_tls_session(addr, &conn_old, "localhost", implicit).await?;
        let (pre_quit, _) = pre.cmd(b"QUIT\r\n").await?;
        if pre_quit != 221 {
          return Err("pre-renewal QUIT failed".into());
        }

        upsert_tls_cert_kv(
          &kv,
          &keyring,
          TlsCertUpsertInput {
            tenant_id: 1,
            raw_host: "localhost",
            cert_pem: &new_cert,
            key_pem: KEY_PEM,
            not_before_ms: nb_new,
            not_after_ms: na_new,
            now_ms: now_ms(),
          },
        )
        .await
        .map_err(|err| err.to_string())?;

        let deadline = Instant::now() + READY_DEADLINE;
        loop {
          match open_tls_session(addr, &conn_new, "localhost", implicit).await {
            Ok(mut cli) => {
              let (quit, _) = cli.cmd(b"QUIT\r\n").await?;
              if quit != 221 {
                return Err("renewed QUIT failed".into());
              }
              break;
            }
            Err(err) => {
              if Instant::now() >= deadline {
                return Err(format!("timed out waiting for renewed cert handshake: {err}").into());
              }
              sleep(POLL_STEP).await;
            }
          }
        }
        if open_tls_session(addr, &conn_old, "localhost", implicit)
          .await
          .is_ok()
        {
          return Err("old certificate must not be served after CDC refresh".into());
        }
        let (noop, noop_body) = existing.cmd(b"NOOP\r\n").await?;
        if noop != 250 {
          return Err(
            format!("existing TLS session interrupted after renewal: {noop} {noop_body}").into(),
          );
        }
        let (quit, _) = existing.cmd(b"QUIT\r\n").await?;
        if quit != 221 {
          return Err("existing session QUIT failed".into());
        }
        stop.trigger();
        handle.await??;
      }

      let _ = fs::remove_file(&new_pem_path);
      Ok::<(), Box<dyn CoreError>>(())
    }))
  }
}
