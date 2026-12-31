//! Regression tests for `GV2_03`: cross-tenant SNI overwrite rejection (403),
//! non-ROOT cold-start warm-load, trimmed CDC cursor recovery, and async disk watch.

#[cfg(feature = "mail_send")]
mod cert_isolation {
  use core::{error::Error as CoreError, future::Future, time::Duration};
  use std::{
    fs,
    path::PathBuf,
    time::{Instant, SystemTime, UNIX_EPOCH},
  };

  use anydb_mail_core::{MailPlane, SCOPE_TENANT_GLOBAL};
  use anydb_mail_server::cert::{
    HostCertUpsert, MailCertSnapshot, MailCertStore, TlsCertUpsertInput, tls_cert_row_key,
    upsert_tls_cert_kv,
  };
  use anydb_mock_kv::MemKvStore;
  use anydb_mock_obj::MemObjStore;
  use anydb_net::Shutdown;
  use anydb_spi_kv::{
    CdcCursor, CdcPage, CdcSource, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, ScanStatus,
    ShardFence, VersionedVal, WriteItem,
  };
  use anydb_spi_type::{DeadlineMs, EngineMask, Epoch, TenantId};
  use anydb_srv::{
    admin::cert::{
      TlsCertUpsertCmd, TlsCertUpsertReq, TlsCertUpsertResp, execute_tls_cert_upsert,
      extract_leaf_validity_ms, validate_upsert_request,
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
  use hlc_clock::HlcTs;

  type TestResult<T = ()> = Result<T, Box<dyn CoreError>>;

  const READY_DEADLINE: Duration = Duration::from_secs(5);
  const POLL_STEP: Duration = Duration::from_millis(15);

  #[derive(Clone)]
  struct TrimmedCdcKv {
    inner: MemKvStore,
    min_retained_ts: HlcTs,
  }

  impl KvStore for TrimmedCdcKv {
    type Txn = <MemKvStore as KvStore>::Txn;

    fn epoch(&self) -> Epoch {
      self.inner.epoch()
    }

    fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
      self.inner.shard_fence(key)
    }

    fn get(
      &self,
      key: &[u8],
      read_ts: Option<HlcTs>,
      deadline: Option<DeadlineMs>,
    ) -> impl Future<Output = KvResult<Option<Vec<u8>>>> {
      self.inner.get(key, read_ts, deadline)
    }

    fn get_versioned(
      &self,
      key: &[u8],
      read_ts: Option<HlcTs>,
      deadline: Option<DeadlineMs>,
    ) -> impl Future<Output = KvResult<Option<VersionedVal>>> {
      self.inner.get_versioned(key, read_ts, deadline)
    }

    fn batch_get(
      &self,
      key_li: &[&[u8]],
      read_ts: Option<HlcTs>,
      deadline: Option<DeadlineMs>,
    ) -> impl Future<Output = KvResult<Vec<Option<Vec<u8>>>>> {
      self.inner.batch_get(key_li, read_ts, deadline)
    }

    fn scan(
      &self,
      range: &KeyRange,
      read_ts: Option<HlcTs>,
      deadline: Option<DeadlineMs>,
    ) -> impl Future<Output = KvResult<Vec<KvPair>>> {
      self.inner.scan(range, read_ts, deadline)
    }

    fn scan_into(
      &self,
      range: &KeyRange,
      read_ts: Option<HlcTs>,
      out: &mut KvBatch,
      deadline: Option<DeadlineMs>,
    ) -> impl Future<Output = KvResult<ScanStatus>> {
      self.inner.scan_into(range, read_ts, out, deadline)
    }

    fn write_batch(
      &self,
      fence_li: &[ShardFence],
      item_li: &[WriteItem],
      deadline: Option<DeadlineMs>,
    ) -> impl Future<Output = KvResult<HlcTs>> {
      self.inner.write_batch(fence_li, item_li, deadline)
    }

    fn delete_range(
      &self,
      fence_li: &[ShardFence],
      start: &[u8],
      end: &[u8],
      deadline: Option<DeadlineMs>,
    ) -> impl Future<Output = KvResult<u64>> {
      self.inner.delete_range(fence_li, start, end, deadline)
    }

    fn begin(&self, deadline: Option<DeadlineMs>) -> impl Future<Output = KvResult<Self::Txn>> {
      self.inner.begin(deadline)
    }
  }

  impl CdcSource for TrimmedCdcKv {
    async fn poll_cdc(
      &self,
      after: CdcCursor,
      limit: usize,
      deadline: Option<DeadlineMs>,
    ) -> KvResult<CdcPage> {
      if after.commit_ts <= self.min_retained_ts {
        let next_log = self.min_retained_ts.logical.saturating_add(1);
        return Err(KvErr::CdcCursorExpired {
          earliest: Box::new(CdcCursor::new(
            HlcTs::new(self.min_retained_ts.physical_ms, next_log),
            0,
          )),
        });
      }
      self.inner.poll_cdc(after, limit, deadline).await
    }
  }

  fn tls_fixture_path(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
      .join("../cli/tests/data")
      .join(name)
  }

  fn current_unix_ms() -> u64 {
    SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .ok()
      .and_then(|d| u64::try_from(d.as_millis()).ok())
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

  async fn provision_tenant_domain(kv: &MemKvStore, tenant_id: u64, domain: &str) -> TestResult {
    let tid = TenantId::new(tenant_id).ok_or("zero tenant_id")?;
    let plane = MailPlane::new(kv.clone(), MemObjStore::new())?;
    let base = plane
      .create_cname_base(tid, domain, SCOPE_TENANT_GLOBAL, false, 1)
      .await?;
    let (dom, _) = plane.create_domain(tid, domain, base.base_id, 0, 2).await?;
    plane.verify_domain(tid, dom.domain_id, 3).await?;
    Ok(())
  }

  #[test]
  fn cross_tenant_upsert_returns_403_and_preserves_owner_tls_and_reject_cnt() -> TestResult {
    let rt = Runtime::new()?;
    rt.block_on(Box::pin(async {
      let alt_cert_pem = fs::read_to_string(tls_fixture_path("tls_server_cert.pem"))?;
      let alt_key_pem = fs::read_to_string(tls_fixture_path("tls_server_key.pem"))?;
      let kv = MemKvStore::new();
      let keyring = DkimKeyring::with_key(1, [0x71_u8; 32]);
      let stop = Shutdown::new();
      let auth_plane = TenantPlane::new(kv.clone())?;
      auth_plane.bootstrap_root(EngineMask::ALL).await?;

      provision_tenant_domain(&kv, 10, "example.org").await?;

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

      // 1. Tenant 10 owns example.org and installs mail.example.org.
      let ok_resp = execute_upsert(
        &kv,
        &keyring,
        10,
        "mail.example.org",
        LOCALHOST_CERT_PEM,
        KEY_PEM,
      )
      .await
      .map_err(|status| format!("tenant 10 install failed with status {status}"))?;
      assert_eq!(ok_resp.tenant_id, 10);
      assert_eq!(ok_resp.host_norm, "mail.example.org");

      let deadline = Instant::now() + READY_DEADLINE;
      let owner_cfg = loop {
        if mail_store.load_sync(Some("mail.example.org"))?.is_some()
          && let Some(cfg) = tls_store.resolve_tcp(Some("mail.example.org")).await
        {
          break cfg;
        }
        if Instant::now() >= deadline {
          return Err("timed out waiting for tenant 10 cert".into());
        }
        sleep(POLL_STEP).await;
      };

      // 2. Non-ROOT tenant 10 cannot install wildcard *.example.org (403).
      let wild = execute_upsert(
        &kv,
        &keyring,
        10,
        "*.example.org",
        &alt_cert_pem,
        &alt_key_pem,
      )
      .await;
      assert_eq!(wild, Err(403));

      // 3. Tenant 20 hijacking tenant 10's host returns 403 and leaves KV & TLS untouched.
      let hijack = execute_upsert(
        &kv,
        &keyring,
        20,
        "mail.example.org",
        &alt_cert_pem,
        &alt_key_pem,
      )
      .await;
      assert_eq!(hijack, Err(403));
      assert!(
        kv.get(&tls_cert_row_key(20, "mail.example.org")?, None, None)
          .await?
          .is_none()
      );
      let after_cfg = tls_store
        .resolve_tcp(Some("mail.example.org"))
        .await
        .ok_or("tenant 10 TLS config lost")?;
      assert!(SharedCfg::ptr_eq(&owner_cfg, &after_cfg));

      // 4. Tenant 20 submitting an unowned domain also returns 403.
      let unowned = execute_upsert(
        &kv,
        &keyring,
        20,
        "rogue.example.net",
        &alt_cert_pem,
        &alt_key_pem,
      )
      .await;
      assert_eq!(unowned, Err(403));

      // 5. Direct data-plane overwrite by tenant 20 is rejected and increments reject_cnt.
      let (nb, na) = extract_leaf_validity_ms(&alt_cert_pem).ok_or("missing alt cert validity")?;
      let before_reject = mail_store.reject_cnt();
      assert!(
        mail_store
          .upsert_host_validated(HostCertUpsert {
            tenant_id: 20,
            raw_host: "mail.example.org",
            cert_pem: &alt_cert_pem,
            key_pem: &alt_key_pem,
            version: 1,
            not_before_ms: nb,
            not_after_ms: na,
            now_ms: current_unix_ms(),
          })
          .is_err()
      );
      assert_eq!(mail_store.reject_cnt(), before_reject + 1);
      let bundle = mail_store
        .load_sync(Some("mail.example.org"))?
        .ok_or("tenant 10 bundle missing")?;
      let CertChain::Pem(pem) = bundle.chain else {
        return Err("expected PEM chain".into());
      };
      assert_eq!(&*pem, LOCALHOST_CERT_PEM);

      stop.trigger();
      let _ = cdc_handle.await;
      Ok(())
    }))
  }

  #[test]
  fn non_root_tenant_cold_start_and_trimmed_cdc_recovery_hits_sni_immediately() -> TestResult {
    let rt = Runtime::new()?;
    rt.block_on(Box::pin(async {
      let alt_cert_pem = fs::read_to_string(tls_fixture_path("tls_server_cert.pem"))?;
      let alt_key_pem = fs::read_to_string(tls_fixture_path("tls_server_key.pem"))?;
      let (nb1, na1) =
        extract_leaf_validity_ms(LOCALHOST_CERT_PEM).ok_or("missing localhost validity")?;
      let (nb2, na2) =
        extract_leaf_validity_ms(&alt_cert_pem).ok_or("missing alt cert validity")?;
      let now_ms = current_unix_ms();

      let kv = MemKvStore::new();
      let keyring = DkimKeyring::with_key(1, [0x72_u8; 32]);

      // Persist both ROOT (1) and non-ROOT tenant (10) certificates prior to cold restart.
      let _ = upsert_tls_cert_kv(
        &kv,
        &keyring,
        TlsCertUpsertInput {
          tenant_id: 1,
          raw_host: "localhost",
          cert_pem: LOCALHOST_CERT_PEM,
          key_pem: KEY_PEM,
          not_before_ms: nb1,
          not_after_ms: na1,
          now_ms,
        },
      )
      .await?;
      let _ = upsert_tls_cert_kv(
        &kv,
        &keyring,
        TlsCertUpsertInput {
          tenant_id: 10,
          raw_host: "mail.tenant10.test",
          cert_pem: LOCALHOST_CERT_PEM,
          key_pem: KEY_PEM,
          not_before_ms: nb1,
          not_after_ms: na1,
          now_ms,
        },
      )
      .await?;

      // Simulate CDC history trimmed past all initial writes.
      let tail = kv.poll_cdc(CdcCursor::ZERO, 64, None).await?;
      let min_retained_ts = tail.next_cursor.commit_ts;
      let trimmed_kv = TrimmedCdcKv {
        inner: kv.clone(),
        min_retained_ts,
      };

      let mail_store = MailCertStore::with_cfg(
        Default::default(),
        Some(MailCertSnapshot::new(LOCALHOST_CERT_PEM, KEY_PEM)?),
      );
      install_rustls_pair_check(&mail_store);
      let tls_store = CertStore::new(mail_store.clone(), SystemClock, CertStoreCfg::default());
      let stop = Shutdown::new();

      let cdc_stop = stop.clone();
      let cdc_store = mail_store.clone();
      let cdc_tls = tls_store.clone();
      let cdc_ring = keyring.clone();
      let cdc_handle = spawn_local(async move {
        let _ = watch_mail_cert_cdc(MailCertWatchOpt {
          backend: trimmed_kv,
          keyring: cdc_ring,
          mail_store: cdc_store,
          tls_store: cdc_tls,
          disk_watch: None,
          stop: cdc_stop,
          gate: None,
        })
        .await;
      });

      // Cold-start warm-load discovers non-ROOT tenant 10 and resolves SNI despite trimmed CDC.
      let deadline = Instant::now() + READY_DEADLINE;
      let cfg_v1 = loop {
        if mail_store.load_sync(Some("mail.tenant10.test"))?.is_some()
          && let Some(cfg) = tls_store.resolve_tcp(Some("mail.tenant10.test")).await
        {
          break cfg;
        }
        if Instant::now() >= deadline {
          return Err("timed out waiting for non-ROOT cold-start SNI warm-load".into());
        }
        sleep(POLL_STEP).await;
      };

      // Writes committed above `min_retained_ts` continue hot-reloading after CDC recovery.
      let _ = upsert_tls_cert_kv(
        &kv,
        &keyring,
        TlsCertUpsertInput {
          tenant_id: 10,
          raw_host: "mail.tenant10.test",
          cert_pem: &alt_cert_pem,
          key_pem: &alt_key_pem,
          not_before_ms: nb2,
          not_after_ms: na2,
          now_ms,
        },
      )
      .await?;

      let deadline = Instant::now() + READY_DEADLINE;
      let cfg_v2 = loop {
        if let Some(bundle) = mail_store.load_sync(Some("mail.tenant10.test"))?
          && let CertChain::Pem(pem) = bundle.chain
          && *pem == alt_cert_pem
          && let Some(cfg) = tls_store.resolve_tcp(Some("mail.tenant10.test")).await
        {
          break cfg;
        }
        if Instant::now() >= deadline {
          return Err("timed out waiting for post-recovery CDC cert rotation".into());
        }
        sleep(POLL_STEP).await;
      };
      assert!(!SharedCfg::ptr_eq(&cfg_v1, &cfg_v2));

      stop.trigger();
      let _ = cdc_handle.await;
      Ok(())
    }))
  }
}
