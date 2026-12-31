//! Regression tests for `GV3_40`: indexed tenant warm-load and bounded cursor expiry probes.

#[cfg(feature = "mail_send")]
mod gv3_40_index {
  use core::{cell::Cell, error::Error as CoreError, future::Future, time::Duration};
  use std::{
    fs,
    path::PathBuf,
    rc::Rc,
    time::{Instant, SystemTime, UNIX_EPOCH},
  };

  use anydb_mail_server::cert::{MailCertStore, TlsCertUpsertInput, upsert_tls_cert_kv};
  use anydb_mock_kv::{MemKvStore, MockKvCluster};
  use anydb_net::Shutdown;
  use anydb_spi_kv::{
    CdcCursor, CdcPage, CdcSource, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, ScanStatus,
    ShardFence, VersionedVal, WriteCond, WriteItem, WriteOp,
  };
  use anydb_spi_type::{DeadlineMs, Epoch};
  use anydb_srv::{
    admin::cert::extract_leaf_validity_ms,
    service::{
      DkimKeyring,
      mail_cert_cdc::{MailCertWatchOpt, install_rustls_pair_check, watch_mail_cert_cdc},
    },
  };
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
  const TENANT_CNT: u64 = 10_000;
  const CERT_TENANT_LI: [u64; 5] = [100, 200, 300, 400, 500];

  #[derive(Clone)]
  struct CountingKv {
    inner: MemKvStore,
    get_cnt: Rc<Cell<usize>>,
    scan_cnt: Rc<Cell<usize>>,
    poll_cnt: Rc<Cell<usize>>,
    expired_poll_cnt: Rc<Cell<usize>>,
    min_retained: Rc<Cell<Option<HlcTs>>>,
  }

  impl CountingKv {
    fn new(inner: MemKvStore) -> Self {
      Self {
        inner,
        get_cnt: Rc::new(Cell::new(0)),
        scan_cnt: Rc::new(Cell::new(0)),
        poll_cnt: Rc::new(Cell::new(0)),
        expired_poll_cnt: Rc::new(Cell::new(0)),
        min_retained: Rc::new(Cell::new(None)),
      }
    }

    fn reset_counts(&self) {
      self.get_cnt.set(0);
      self.scan_cnt.set(0);
      self.poll_cnt.set(0);
      self.expired_poll_cnt.set(0);
    }

    fn rpc_cnt(&self) -> usize {
      self.get_cnt.get().saturating_add(self.scan_cnt.get())
    }
  }

  impl KvStore for CountingKv {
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
      self.get_cnt.set(self.get_cnt.get().saturating_add(1));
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
      self.scan_cnt.set(self.scan_cnt.get().saturating_add(1));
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

  impl CdcSource for CountingKv {
    fn is_keyspace_scoped(&self) -> bool {
      self.inner.is_keyspace_scoped()
    }

    async fn poll_cdc(
      &self,
      after: CdcCursor,
      limit: usize,
      deadline: Option<DeadlineMs>,
    ) -> KvResult<CdcPage> {
      self.poll_cnt.set(self.poll_cnt.get().saturating_add(1));
      if let Some(min_retained) = self.min_retained.get()
        && after.commit_ts <= min_retained
      {
        self
          .expired_poll_cnt
          .set(self.expired_poll_cnt.get().saturating_add(1));
        let next_log = min_retained.logical.saturating_add(1);
        return Err(KvErr::CdcCursorExpired {
          earliest: Box::new(CdcCursor::new(
            HlcTs::new(min_retained.physical_ms, next_log),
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

  async fn drain_tail_cursor(kv: &MemKvStore) -> TestResult<CdcCursor> {
    let mut cursor = CdcCursor::ZERO;
    loop {
      let page = kv.poll_cdc(cursor, 4096, None).await?;
      if page.next_cursor > cursor {
        cursor = page.next_cursor;
      }
      if !page.has_more {
        return Ok(cursor);
      }
    }
  }

  async fn seed_tenants_and_certs(kv: &MemKvStore, keyring: &DkimKeyring) -> TestResult {
    let mut item_li = Vec::with_capacity(usize::try_from(TENANT_CNT)?);
    for idx in 0..TENANT_CNT {
      let tenant_id = idx + 2;
      let mut key = vec![b's', 8];
      key.extend_from_slice(&tenant_id.to_be_bytes());
      item_li.push(WriteItem {
        key,
        op: WriteOp::Put(vec![1]),
        cond: WriteCond::None,
      });
    }
    let fence = kv.shard_fence(&item_li[0].key)?;
    let _ = kv.write_batch(&[fence], &item_li, None).await?;

    let (not_before_ms, not_after_ms) =
      extract_leaf_validity_ms(LOCALHOST_CERT_PEM).ok_or("missing localhost validity")?;
    let now_ms = current_unix_ms();
    for tenant_id in CERT_TENANT_LI {
      let host = format!("mail.t{tenant_id}.test");
      let _ = upsert_tls_cert_kv(
        kv,
        keyring,
        TlsCertUpsertInput {
          tenant_id,
          raw_host: &host,
          cert_pem: LOCALHOST_CERT_PEM,
          key_pem: KEY_PEM,
          not_before_ms,
          not_after_ms,
          now_ms,
        },
      )
      .await?;
    }
    Ok(())
  }

  #[test]
  fn indexed_warm_load_and_expiry_recovery_stay_bounded() -> TestResult {
    let rt = Runtime::new()?;
    rt.block_on(Box::pin(async {
      let kv = MemKvStore::new();
      let keyring = DkimKeyring::with_key(1, [0x77_u8; 32]);
      seed_tenants_and_certs(&kv, &keyring).await?;

      let tail_cursor = drain_tail_cursor(&kv).await?;
      let counted = CountingKv::new(kv.clone());
      let mail_store = MailCertStore::empty();
      install_rustls_pair_check(&mail_store);
      let tls_store = CertStore::new(mail_store.clone(), SystemClock, CertStoreCfg::default());
      let stop = Shutdown::new();

      let cdc_stop = stop.clone();
      let cdc_store = mail_store.clone();
      let cdc_tls = tls_store.clone();
      let cdc_backend = counted.clone();
      let cdc_ring = keyring.clone();
      let cdc_handle = spawn_local(async move {
        let _ = watch_mail_cert_cdc(MailCertWatchOpt {
          backend: cdc_backend,
          keyring: cdc_ring,
          mail_store: cdc_store,
          tls_store: cdc_tls,
          disk_watch: None,
          stop: cdc_stop,
          gate: None,
        })
        .await;
      });

      let target_host = format!("mail.t{}.test", CERT_TENANT_LI[4]);
      let deadline = Instant::now() + READY_DEADLINE;
      loop {
        if mail_store.load_sync(Some(&target_host))?.is_some() {
          break;
        }
        if Instant::now() >= deadline {
          return Err("timed out waiting for indexed cold-start warm-load".into());
        }
        sleep(POLL_STEP).await;
      }
      assert!(
        counted.rpc_cnt() <= 10,
        "cold-start KV RPC count {} exceeds 10",
        counted.rpc_cnt()
      );

      // Trim CDC history past the watch cursor and rotate one cert to force recovery.
      let alt_cert_pem = fs::read_to_string(tls_fixture_path("tls_server_cert.pem"))?;
      let alt_key_pem = fs::read_to_string(tls_fixture_path("tls_server_key.pem"))?;
      let (alt_nb, alt_na) =
        extract_leaf_validity_ms(&alt_cert_pem).ok_or("missing alt cert validity")?;
      counted.reset_counts();
      counted.min_retained.set(Some(tail_cursor.commit_ts));
      let _ = upsert_tls_cert_kv(
        &kv,
        &keyring,
        TlsCertUpsertInput {
          tenant_id: CERT_TENANT_LI[4],
          raw_host: &target_host,
          cert_pem: &alt_cert_pem,
          key_pem: &alt_key_pem,
          not_before_ms: alt_nb,
          not_after_ms: alt_na,
          now_ms: current_unix_ms(),
        },
      )
      .await?;

      let deadline = Instant::now() + READY_DEADLINE;
      loop {
        if let Some(bundle) = mail_store.load_sync(Some(&target_host))?
          && let CertChain::Pem(pem) = bundle.chain
          && *pem == alt_cert_pem
        {
          break;
        }
        if Instant::now() >= deadline {
          return Err("timed out waiting for indexed expiry recovery".into());
        }
        sleep(POLL_STEP).await;
      }
      assert!(
        counted.rpc_cnt() <= 10,
        "recovery KV RPC count {} exceeds 10",
        counted.rpc_cnt()
      );
      assert!(
        counted.expired_poll_cnt.get() <= 2,
        "expired poll_cdc RPC count {} exceeds 2",
        counted.expired_poll_cnt.get()
      );

      stop.trigger();
      let _ = cdc_handle.await;
      Ok(())
    }))
  }

  #[test]
  fn non_default_keyspace_cert_update_refreshes_sni_cache() -> TestResult {
    let rt = Runtime::new()?;
    rt.block_on(Box::pin(async {
      let alt_cert_pem = fs::read_to_string(tls_fixture_path("tls_server_cert.pem"))?;
      let alt_key_pem = fs::read_to_string(tls_fixture_path("tls_server_key.pem"))?;
      let (nb1, na1) =
        extract_leaf_validity_ms(LOCALHOST_CERT_PEM).ok_or("missing localhost validity")?;
      let (nb2, na2) =
        extract_leaf_validity_ms(&alt_cert_pem).ok_or("missing alt cert validity")?;
      let now_ms = current_unix_ms();

      // Non-default keyspace: the physical store prefixes every key with
      // `b'x' || keyspace_id`, while the scoped view hands logical R03 keys to the watcher.
      let cluster = MockKvCluster::new();
      let keyspace = cluster.register_keyspace("gv4_23_mail")?;
      assert_ne!(
        keyspace.id().get(),
        1,
        "test must run in a non-default keyspace"
      );
      let kv = cluster.scoped(keyspace);
      let writer_kv = kv.clone();
      let keyring = DkimKeyring::with_key(1, [0x7A_u8; 32]);
      let cdc_ring = keyring.clone();

      let _ = upsert_tls_cert_kv(
        &kv,
        &keyring,
        TlsCertUpsertInput {
          tenant_id: 10,
          raw_host: "mail.ks.test",
          cert_pem: LOCALHOST_CERT_PEM,
          key_pem: KEY_PEM,
          not_before_ms: nb1,
          not_after_ms: na1,
          now_ms,
        },
      )
      .await?;

      let mail_store = MailCertStore::empty();
      install_rustls_pair_check(&mail_store);
      let tls_store = CertStore::new(mail_store.clone(), SystemClock, CertStoreCfg::default());
      let stop = Shutdown::new();
      let cdc_stop = stop.clone();
      let cdc_store = mail_store.clone();
      let cdc_tls = tls_store.clone();
      let cdc_handle = spawn_local(async move {
        let _ = watch_mail_cert_cdc(MailCertWatchOpt {
          backend: kv,
          keyring: cdc_ring,
          mail_store: cdc_store,
          tls_store: cdc_tls,
          disk_watch: None,
          stop: cdc_stop,
          gate: None,
        })
        .await;
      });

      let deadline = Instant::now() + READY_DEADLINE;
      let cfg_v1 = loop {
        if mail_store.load_sync(Some("mail.ks.test"))?.is_some()
          && let Some(cfg) = tls_store.resolve_tcp(Some("mail.ks.test")).await
        {
          break cfg;
        }
        if Instant::now() >= deadline {
          return Err("timed out waiting for non-default keyspace SNI warm-load".into());
        }
        sleep(POLL_STEP).await;
      };

      let _ = upsert_tls_cert_kv(
        &writer_kv,
        &keyring,
        TlsCertUpsertInput {
          tenant_id: 10,
          raw_host: "mail.ks.test",
          cert_pem: &alt_cert_pem,
          key_pem: &alt_key_pem,
          not_before_ms: nb2,
          not_after_ms: na2,
          now_ms: current_unix_ms(),
        },
      )
      .await?;

      let deadline = Instant::now() + READY_DEADLINE;
      let cfg_v2 = loop {
        if let Some(bundle) = mail_store.load_sync(Some("mail.ks.test"))?
          && let CertChain::Pem(pem) = bundle.chain
          && *pem == alt_cert_pem
          && let Some(cfg) = tls_store.resolve_tcp(Some("mail.ks.test")).await
        {
          break cfg;
        }
        if Instant::now() >= deadline {
          return Err("timed out waiting for non-default keyspace CDC SNI refresh".into());
        }
        sleep(POLL_STEP).await;
      };
      assert!(
        !SharedCfg::ptr_eq(&cfg_v1, &cfg_v2),
        "CDC certificate update must invalidate the cached SNI config"
      );

      stop.trigger();
      let _ = cdc_handle.await;
      Ok(())
    }))
  }
}
