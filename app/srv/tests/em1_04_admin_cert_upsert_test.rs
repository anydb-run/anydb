//! Integration tests for `EM1_04` TLS certificate upsert validation,
//! `tls_cert_store` (table 56) envelope encryption, and zero-restart `MailCertStore` hot refresh.

#[cfg(feature = "mail_send")]
mod admin_cert_upsert {
  use core::{error::Error as CoreError, time::Duration};
  use std::{
    fs,
    path::PathBuf,
    time::{Instant, SystemTime, UNIX_EPOCH},
  };

  use anydb_mail_server::cert::MailCertStore;
  use anydb_mock_kv::MemKvStore;
  use anydb_net::Shutdown;
  use anydb_spi_type::EngineMask;
  use anydb_srv::{
    admin::cert::{
      TlsCertUpsertCmd, TlsCertUpsertReq, TlsCertUpsertResp, execute_tls_cert_upsert,
      validate_upsert_request,
    },
    service::{
      DkimKeyring,
      mail_cert_cdc::{MailCertWatchOpt, install_rustls_pair_check, watch_mail_cert_cdc},
    },
  };
  use anydb_tenant::TenantPlane;
  use hio::{
    Runtime,
    cert::{CertChain, CertStore, CertStoreCfg, SharedCfg, SystemClock},
    spawn_local,
  };
  use hio_exec::sleep;
  use hio_fixture::{KEY_PEM, LOCALHOST_CERT_PEM};

  type TestResult<T = ()> = Result<T, Box<dyn CoreError>>;

  const READY_DEADLINE: Duration = Duration::from_secs(5);
  const POLL_STEP: Duration = Duration::from_millis(15);

  fn tls_fixture_path(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
      .join("../cli/tests/data")
      .join(name)
  }

  fn current_unix_ms() -> u64 {
    SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .ok()
      .and_then(|dur| u64::try_from(dur.as_millis()).ok())
      .unwrap_or(0)
  }

  async fn execute_upsert(
    kv: &MemKvStore,
    keyring: &DkimKeyring,
    tenant_id: u64,
    host_norm: &str,
    cert_pem: &str,
    key_pem: &str,
  ) -> Result<TlsCertUpsertResp, u16> {
    let now_ms = current_unix_ms();
    let req = TlsCertUpsertReq {
      tenant_id,
      host_norm: host_norm.to_owned(),
      cert_pem: cert_pem.to_owned(),
      key_pem: key_pem.to_owned(),
    };
    let (host_norm, not_before_ms, not_after_ms) = validate_upsert_request(&req, now_ms)
      .await
      .map_err(|err| err.status)?;
    let cmd = TlsCertUpsertCmd {
      tenant_id,
      host_norm,
      cert_pem: req.cert_pem,
      key_pem: req.key_pem,
      not_before_ms,
      not_after_ms,
      now_ms,
    };
    execute_tls_cert_upsert(kv, keyring, &cmd)
      .await
      .map_err(|err| err.status)
  }

  #[test]
  fn admin_tls_cert_upsert_auth_validation_and_cdc_hot_reload() -> TestResult {
    let rt = Runtime::new()?;
    rt.block_on(Box::pin(async {
      let alt_cert_pem = fs::read_to_string(tls_fixture_path("tls_server_cert.pem"))?;
      let alt_key_pem = fs::read_to_string(tls_fixture_path("tls_server_key.pem"))?;
      let kv = MemKvStore::new();
      let keyring = DkimKeyring::with_key(1, [0x61_u8; 32]);
      let stop = Shutdown::new();
      let auth_plane = TenantPlane::new(kv.clone())?;
      auth_plane.bootstrap_root(EngineMask::ALL).await?;

      let mail_store = MailCertStore::empty();
      install_rustls_pair_check(&mail_store);
      let tls_store = CertStore::new(mail_store.clone(), SystemClock, CertStoreCfg::default());
      let cdc_stop = stop.clone();
      let cdc_kv = kv.clone();
      let cdc_ring = keyring.clone();
      let cdc_store = mail_store.clone();
      let cdc_tls = tls_store.clone();
      let cdc_handle = spawn_local(async move {
        let _ = watch_mail_cert_cdc(MailCertWatchOpt {
          backend: cdc_kv,
          keyring: cdc_ring,
          mail_store: cdc_store,
          tls_store: cdc_tls,
          disk_watch: None,
          stop: cdc_stop,
          gate: None,
        })
        .await;
      });

      // 1. Mismatched private key against a valid cert must fail closed with 400.
      let mismatch = execute_upsert(
        &kv,
        &keyring,
        1,
        "localhost",
        LOCALHOST_CERT_PEM,
        &alt_key_pem,
      )
      .await;
      assert_eq!(mismatch, Err(400));
      assert!(tls_store.resolve_tcp(Some("localhost")).await.is_none());

      // 2. Matching initial cert returns 200 (v1) and hot-loads via CDC.
      let v1_resp = execute_upsert(&kv, &keyring, 1, "localhost.", &alt_cert_pem, &alt_key_pem)
        .await
        .map_err(|status| format!("v1 upsert failed with status {status}"))?;
      assert!(v1_resp.ok);
      assert_eq!(v1_resp.tenant_id, 1);
      assert_eq!(v1_resp.host_norm, "localhost");
      assert_eq!(v1_resp.version, 1);
      assert!(!v1_resp.unchanged);

      let deadline = Instant::now() + READY_DEADLINE;
      loop {
        if let Some(bundle) = mail_store.load_sync(Some("localhost"))? {
          let CertChain::Pem(pem) = bundle.chain else {
            return Err("expected PEM chain".into());
          };
          if *pem == alt_cert_pem {
            break;
          }
        }
        if Instant::now() >= deadline {
          return Err("timed out waiting for v1 CDC hot load".into());
        }
        sleep(POLL_STEP).await;
      }
      let cfg_v1 = tls_store
        .resolve_tcp(Some("localhost"))
        .await
        .ok_or("missing v1 tls config")?;

      // 3. Rotate to hio_fixture LOCALHOST_CERT_PEM + KEY_PEM (v2) with zero restart.
      let v2_resp = execute_upsert(&kv, &keyring, 1, "LOCALHOST", LOCALHOST_CERT_PEM, KEY_PEM)
        .await
        .map_err(|status| format!("v2 upsert failed with status {status}"))?;
      assert!(v2_resp.ok);
      assert_eq!(v2_resp.version, 2);
      assert!(!v2_resp.unchanged);

      let deadline = Instant::now() + READY_DEADLINE;
      let cfg_v2 = loop {
        if let Some(bundle) = mail_store.load_sync(Some("localhost"))? {
          let CertChain::Pem(pem) = bundle.chain else {
            return Err("expected PEM chain".into());
          };
          if &*pem == LOCALHOST_CERT_PEM
            && let Some(cfg) = tls_store.resolve_tcp(Some("localhost")).await
          {
            break cfg;
          }
        }
        if Instant::now() >= deadline {
          return Err("timed out waiting for v2 CDC hot rotation".into());
        }
        sleep(POLL_STEP).await;
      };
      assert!(!SharedCfg::ptr_eq(&cfg_v1, &cfg_v2));

      // 4. Subsequent mismatched upload returns 400 and keeps v2 LKG intact.
      let bad_rot = execute_upsert(
        &kv,
        &keyring,
        1,
        "localhost",
        LOCALHOST_CERT_PEM,
        &alt_key_pem,
      )
      .await;
      assert_eq!(bad_rot, Err(400));
      let lkg_bundle = mail_store
        .load_sync(Some("localhost"))?
        .ok_or("v2 LKG must remain active")?;
      let CertChain::Pem(lkg_pem) = lkg_bundle.chain else {
        return Err("expected PEM chain".into());
      };
      assert_eq!(&*lkg_pem, LOCALHOST_CERT_PEM);
      let cfg_after_bad = tls_store
        .resolve_tcp(Some("localhost"))
        .await
        .ok_or("v2 CertStore entry must remain active")?;
      assert!(SharedCfg::ptr_eq(&cfg_v2, &cfg_after_bad));

      stop.trigger();
      let _ = cdc_handle.await;
      Ok(())
    }))
  }
}
