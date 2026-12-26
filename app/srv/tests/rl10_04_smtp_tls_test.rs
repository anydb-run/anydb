//! RL10_04 startup TLS rejection and dual-stack listener guard tests for SMTP assembly.

#[cfg(feature = "mail_send")]
mod mail_tls_guard {
  use std::net::{Ipv4Addr, SocketAddr, TcpListener as StdTcpListener};

  use anydb_mail_core::DkimKeyring;
  use anydb_mail_server::MailServerConfig;
  use anydb_mock_kv::MemKvStore;
  use anydb_mock_obj::MemObjStore;
  use anydb_net::Shutdown;
  use anydb_srv::{
    error::Error as SrvError,
    service::{MailPortOpt, spawn_mail_listener_for_role, spawn_mail_listeners_with_gate},
  };
  use hio::Runtime;
  use hio_smtp::ServerRole;

  fn probe_free_addr() -> Result<SocketAddr, String> {
    let listener = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0)).map_err(|e| e.to_string())?;
    listener.local_addr().map_err(|e| e.to_string())
  }

  #[test]
  fn submit_ports_465_587_reject_missing_or_partial_tls_before_bind() -> Result<(), String> {
    let rt = Runtime::new().map_err(|e| e.to_string())?;
    rt.block_on(async {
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
    })
  }

  #[test]
  fn inbound_25_allows_explicit_plaintext_without_tls_and_binds_cleanly() -> Result<(), String> {
    let rt = Runtime::new().map_err(|e| e.to_string())?;
    rt.block_on(async {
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
      stop.trigger();
      handle
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| e.to_string())?;
      Ok(())
    })
  }
}
