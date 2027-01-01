//! Regression tests for fail-closed `recover-root` without `role-sql` and
//! fail-closed / error-propagating `mail_cert_cdc` cursor persistence.

#[cfg(all(
  not(feature = "role-sql"),
  any(
    feature = "role-kv",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-cron",
    feature = "dns",
    feature = "mail_send"
  )
))]
mod non_sql_recover_root_tests {
  use core::{error::Error as CoreError, time::Duration};
  use std::{
    env, fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process,
    rc::Rc,
    time::{Instant, SystemTime, UNIX_EPOCH},
  };

  use anydb_admin_proto::{
    AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse, UDS_FRAME_LEN_PREFIX_BYTE,
    decode_uds_frame_len, decode_uds_payload, encode_uds_frame, sign_recover_request,
  };
  use anydb_mock_kv::MemKvStore;
  use anydb_net::Shutdown;
  use anydb_spi_type::{EngineId, EngineMask, TenantId};
  use anydb_srv::server::admin_uds::{BootGate, spawn_admin_uds_task};
  use anydb_tenant::TenantPlane;
  use hio::{Runtime, current_net_core, uds::UnixStream};
  use hio_buf::{ReadRentExt, WriteRentExt};
  use hio_exec::sleep;
  use hio_trait::AsyncWriteRent;

  type TestResult<T = ()> = Result<T, Box<dyn CoreError>>;

  fn temp_dir(tag: &str) -> TestResult<PathBuf> {
    let nonce = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| d.as_nanos());
    let name = format!("srv_fc_{tag}_{}_{nonce:x}", process::id());
    let mut dir = env::temp_dir().join(&name);
    if dir.join("admin.sock").as_os_str().len() > 96 {
      dir = PathBuf::from("/tmp").join(&name);
    }
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir)?;
    Ok(dir)
  }

  async fn read_uds_frame(stream: &mut UnixStream) -> TestResult<Vec<u8>> {
    let (res, hdr_buf) = stream
      .read_exact(vec![0u8; UDS_FRAME_LEN_PREFIX_BYTE])
      .await;
    res.map_err(|err| err.to_string())?;
    let hdr: [u8; UDS_FRAME_LEN_PREFIX_BYTE] = hdr_buf
      .try_into()
      .map_err(|_| "admin uds header length mismatch")?;
    let len = decode_uds_frame_len(hdr)?;
    let (res, payload) = stream.read_exact(vec![0u8; len]).await;
    res.map_err(|err| err.to_string())?;
    Ok(payload)
  }

  async fn send_uds_req(
    sock: &Path,
    build: impl FnOnce(AdminUdsChallenge) -> TestResult<AdminUdsRequest>,
  ) -> TestResult<AdminUdsResponse> {
    let mut stream = UnixStream::connect(current_net_core(), sock)
      .await
      .map_err(|err| err.to_string())?;
    let ch_buf = read_uds_frame(&mut stream).await?;
    let ch: AdminUdsChallenge = decode_uds_payload(&ch_buf)?;
    let req = build(ch)?;
    let frame = encode_uds_frame(&req)?;
    let (res, _) = stream.write_all(frame).await;
    res.map_err(|err| err.to_string())?;
    stream.flush().await.map_err(|err| err.to_string())?;
    let resp_buf = read_uds_frame(&mut stream).await?;
    Ok(decode_uds_payload(&resp_buf)?)
  }

  #[test]
  fn recover_root_rejects_fail_closed_without_role_sql_and_never_writes_plaintext() -> TestResult {
    let dir = temp_dir("nonsql_recover")?;
    let uds_path = dir.join("admin.sock");
    let key_path = dir.join("node.key");
    let node_key = b"node-key-material-for-non-sql-recover-test";
    fs::write(&key_path, node_key)?;
    fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600))?;

    let rt = Runtime::new()?;
    let res = rt.block_on(Box::pin(async {
      let kv = MemKvStore::new();
      let plane = Rc::new(TenantPlane::new(kv)?);
      plane
        .bootstrap_root_atomic("root", 1, b"initial-verifier", EngineMask::ALL)
        .await?;

      let stop = Shutdown::new();
      let gate = BootGate::new(true);
      spawn_admin_uds_task(
        Rc::clone(&plane),
        uds_path.clone(),
        Some(key_path.clone()),
        gate,
        &stop,
      )
      .await?;

      let resp = send_uds_req(&uds_path, |ch| {
        let sig = sign_recover_request(
          node_key,
          &ch.nonce,
          ch.ts_ms,
          "root",
          "plaintext-must-never-be-stored",
        )?;
        Ok(AdminUdsRequest::RecoverRoot {
          nonce: ch.nonce,
          ts_ms: ch.ts_ms,
          admin_user: String::from("root"),
          new_password: String::from("plaintext-must-never-be-stored"),
          signature: sig,
        })
      })
      .await?;
      assert!(!resp.ok, "recover-root without role-sql must fail closed");
      assert!(
        resp.message.contains("role-sql"),
        "unexpected error message: {}",
        resp.message
      );
      assert!(resp.api_token.is_none());

      let pg_cred = plane
        .credential_by_key(TenantId::ROOT, EngineId::PG, "root")
        .await?
        .ok_or("missing root PG credential")?;
      assert_eq!(
        pg_cred.secret, b"initial-verifier",
        "PG credential must remain untouched and never store raw plaintext"
      );

      stop.trigger();
      let dl = Instant::now() + Duration::from_secs(5);
      while uds_path.exists() && Instant::now() < dl {
        sleep(Duration::from_millis(10)).await;
      }
      Ok::<(), Box<dyn CoreError>>(())
    }));
    let _ = fs::remove_dir_all(&dir);
    res
  }
}

#[cfg(feature = "mail_send")]
mod mail_cert_cdc_fail_closed_tests {
  use core::{cell::Cell, error::Error as CoreError, future::Future, time::Duration};
  use std::{
    rc::Rc,
    time::{Instant, SystemTime, UNIX_EPOCH},
  };

  use anydb_mail_server::cert::{
    MailCertStore, TLS_CERT_STORE_TABLE_ID, TlsCertUpsertInput, upsert_tls_cert_kv,
  };
  use anydb_mock_kv::MemKvStore;
  use anydb_net::Shutdown;
  use anydb_spi_kv::{
    CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore,
    KvTxn, LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
    WriteOp,
  };
  use anydb_spi_rel::table_prefix;
  use anydb_spi_type::{DeadlineMs, Epoch, TenantId};
  use anydb_srv::{
    admin::cert::extract_leaf_validity_ms,
    error::Error,
    service::{
      DkimKeyring,
      mail_cert_cdc::{MailCertWatchOpt, install_rustls_pair_check, watch_mail_cert_cdc},
    },
  };
  use hio::{
    Runtime,
    cert::{CertStore, CertStoreCfg, SystemClock},
    spawn_local,
  };
  use hio_exec::sleep;
  use hio_fixture::{KEY_PEM, LOCALHOST_CERT_PEM};
  use hlc_clock::HlcTs;

  type TestResult<T = ()> = Result<T, Box<dyn CoreError>>;

  const READY_DEADLINE: Duration = Duration::from_secs(5);
  const POLL_STEP: Duration = Duration::from_millis(15);

  #[derive(Clone)]
  struct FaultyCursorKv {
    inner: MemKvStore,
    cursor_key: Vec<u8>,
    poll_cnt: Rc<Cell<usize>>,
    commit_fail_left: Rc<Cell<usize>>,
    commit_attempt_cnt: Rc<Cell<usize>>,
    corrupt_after_first_nonempty_poll: Rc<Cell<bool>>,
  }

  impl FaultyCursorKv {
    fn new(inner: MemKvStore, cursor_key: Vec<u8>) -> Self {
      Self {
        inner,
        cursor_key,
        poll_cnt: Rc::new(Cell::new(0)),
        commit_fail_left: Rc::new(Cell::new(0)),
        commit_attempt_cnt: Rc::new(Cell::new(0)),
        corrupt_after_first_nonempty_poll: Rc::new(Cell::new(false)),
      }
    }
  }

  struct FaultyCursorTxn {
    inner: <MemKvStore as KvStore>::Txn,
    cursor_key: Vec<u8>,
    touches_cursor: bool,
    commit_fail_left: Rc<Cell<usize>>,
    commit_attempt_cnt: Rc<Cell<usize>>,
  }

  impl KvTxn for FaultyCursorTxn {
    fn start_ts(&self) -> HlcTs {
      self.inner.start_ts()
    }

    async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
      self.inner.get(key, deadline).await
    }

    async fn batch_get(
      &self,
      keys: &[&[u8]],
      deadline: Option<DeadlineMs>,
    ) -> KvResult<Vec<Option<Vec<u8>>>> {
      self.inner.batch_get(keys, deadline).await
    }

    async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
      self.inner.scan(range, deadline).await
    }

    async fn scan_into(
      &self,
      range: &KeyRange,
      out: &mut KvBatch,
      deadline: Option<DeadlineMs>,
    ) -> KvResult<ScanStatus> {
      self.inner.scan_into(range, out, deadline).await
    }

    fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
      if key == self.cursor_key {
        self.touches_cursor = true;
      }
      self.inner.put(key, val)
    }

    fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
      if key == self.cursor_key {
        self.touches_cursor = true;
      }
      self.inner.put_cond(key, val, cond)
    }

    fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
      self.inner.delete(key)
    }

    fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
      self.inner.delete_cond(key, cond)
    }

    fn set_txn_source(&mut self, txn_source: u64) {
      self.inner.set_txn_source(txn_source);
    }

    async fn lock_keys(
      &mut self,
      key_li: &[&[u8]],
      mode: LockMode,
      wait: LockWaitPolicy,
      deadline: Option<DeadlineMs>,
    ) -> KvResult<()> {
      self.inner.lock_keys(key_li, mode, wait, deadline).await
    }

    async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
      self.inner.unlock_keys(key_li).await
    }

    async fn commit(self, fences: &[ShardFence], dl: Option<DeadlineMs>) -> KvResult<CommitRes> {
      if self.touches_cursor {
        self
          .commit_attempt_cnt
          .set(self.commit_attempt_cnt.get().saturating_add(1));
        let left = self.commit_fail_left.get();
        if left > 0 {
          self.commit_fail_left.set(left - 1);
          let _ = self.inner.rollback().await;
          return Err(KvErr::LockTimeout);
        }
      }
      self.inner.commit(fences, dl).await
    }

    async fn rollback(self) -> KvResult<()> {
      self.inner.rollback().await
    }
  }

  impl KvStore for FaultyCursorKv {
    type Txn = FaultyCursorTxn;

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

    async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
      let inner = self.inner.begin(deadline).await?;
      Ok(FaultyCursorTxn {
        inner,
        cursor_key: self.cursor_key.clone(),
        touches_cursor: false,
        commit_fail_left: Rc::clone(&self.commit_fail_left),
        commit_attempt_cnt: Rc::clone(&self.commit_attempt_cnt),
      })
    }
  }

  impl CdcSource for FaultyCursorKv {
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
      let page = self.inner.poll_cdc(after, limit, deadline).await?;
      if self.corrupt_after_first_nonempty_poll.get() && !page.event_li.is_empty() {
        self.corrupt_after_first_nonempty_poll.set(false);
        let fence = self.inner.shard_fence(&self.cursor_key)?;
        let _ = self
          .inner
          .write_batch(
            &[fence],
            &[WriteItem {
              key: self.cursor_key.clone(),
              op: WriteOp::Put(b"corrupt-mid-run".to_vec()),
              cond: WriteCond::None,
            }],
            None,
          )
          .await?;
      }
      Ok(page)
    }
  }

  fn cert_cdc_cursor_key() -> TestResult<Vec<u8>> {
    let mut key = table_prefix(
      true,
      &TenantId::ROOT.get().to_be_bytes(),
      TLS_CERT_STORE_TABLE_ID,
    )?;
    key.push(b'c');
    key.extend_from_slice(b"mail_cert_cdc_cursor");
    Ok(key)
  }

  fn current_unix_ms() -> u64 {
    SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .ok()
      .and_then(|d| u64::try_from(d.as_millis()).ok())
      .unwrap_or(0)
  }

  #[test]
  fn corrupt_persisted_cdc_cursor_halts_watch_without_polling_from_zero() -> TestResult {
    let rt = Runtime::new()?;
    rt.block_on(Box::pin(async {
      let cursor_key = cert_cdc_cursor_key()?;
      let mut bad_magic = [0_u8; 20];
      bad_magic[0..4].copy_from_slice(&99_u32.to_be_bytes());

      for bad_raw in [b"short-corrupt".to_vec(), bad_magic.to_vec()] {
        let kv = MemKvStore::new();
        let fence = kv.shard_fence(&cursor_key)?;
        let _ = kv
          .write_batch(
            &[fence],
            &[WriteItem {
              key: cursor_key.clone(),
              op: WriteOp::Put(bad_raw),
              cond: WriteCond::None,
            }],
            None,
          )
          .await?;

        let spy = FaultyCursorKv::new(kv, cursor_key.clone());
        let mail_store = MailCertStore::empty();
        install_rustls_pair_check(&mail_store);
        let tls_store = CertStore::new(mail_store.clone(), SystemClock, CertStoreCfg::default());
        let res = watch_mail_cert_cdc(MailCertWatchOpt {
          backend: spy.clone(),
          keyring: DkimKeyring::with_key(1, [0x42_u8; 32]),
          mail_store,
          tls_store,
          disk_watch: None,
          stop: Shutdown::new(),
          gate: None,
        })
        .await;
        assert!(
          matches!(res, Err(Error::Server(ref msg)) if msg.contains("corrupt mail cert cdc cursor")),
          "expected explicit corrupt cursor halt error, got {res:?}"
        );
        assert_eq!(
          spy.poll_cnt.get(),
          0,
          "corrupt cursor must halt before polling CDC from ZERO"
        );
      }
      Ok(())
    }))
  }

  #[test]
  fn save_cert_cdc_cursor_commit_failure_propagates_and_retries_until_persisted() -> TestResult {
    let rt = Runtime::new()?;
    rt.block_on(Box::pin(async {
      let kv = MemKvStore::new();
      let keyring = DkimKeyring::with_key(1, [0x55_u8; 32]);
      let (nb, na) =
        extract_leaf_validity_ms(LOCALHOST_CERT_PEM).ok_or("missing localhost validity")?;
      let _ = upsert_tls_cert_kv(
        &kv,
        &keyring,
        TlsCertUpsertInput {
          tenant_id: 1,
          raw_host: "mail.retry.test",
          cert_pem: LOCALHOST_CERT_PEM,
          key_pem: KEY_PEM,
          not_before_ms: nb,
          not_after_ms: na,
          now_ms: current_unix_ms(),
        },
      )
      .await?;

      let cursor_key = cert_cdc_cursor_key()?;
      let spy = FaultyCursorKv::new(kv.clone(), cursor_key.clone());
      spy.commit_fail_left.set(2);

      let mail_store = MailCertStore::empty();
      install_rustls_pair_check(&mail_store);
      let tls_store = CertStore::new(mail_store.clone(), SystemClock, CertStoreCfg::default());
      let stop = Shutdown::new();

      let cdc_stop = stop.clone();
      let cdc_spy = spy.clone();
      let cdc_handle = spawn_local(async move {
        watch_mail_cert_cdc(MailCertWatchOpt {
          backend: cdc_spy,
          keyring,
          mail_store,
          tls_store,
          disk_watch: None,
          stop: cdc_stop,
          gate: None,
        })
        .await
      });

      let deadline = Instant::now() + READY_DEADLINE;
      loop {
        if spy.commit_attempt_cnt.get() >= 3
          && let Some(raw) = kv.get(&cursor_key, None, None).await?
        {
          assert_eq!(raw.len(), 20);
          break;
        }
        if Instant::now() >= deadline {
          return Err("timed out waiting for cursor commit retry to succeed".into());
        }
        sleep(POLL_STEP).await;
      }

      stop.trigger();
      let res = cdc_handle.await?;
      assert!(res.is_ok(), "clean shutdown expected, got {res:?}");
      Ok(())
    }))
  }

  #[test]
  fn corrupt_existing_cursor_during_save_halts_watch() -> TestResult {
    let rt = Runtime::new()?;
    rt.block_on(Box::pin(async {
      let kv = MemKvStore::new();
      let keyring = DkimKeyring::with_key(1, [0x66_u8; 32]);
      let (nb, na) =
        extract_leaf_validity_ms(LOCALHOST_CERT_PEM).ok_or("missing localhost validity")?;
      let _ = upsert_tls_cert_kv(
        &kv,
        &keyring,
        TlsCertUpsertInput {
          tenant_id: 1,
          raw_host: "mail.corrupt-save.test",
          cert_pem: LOCALHOST_CERT_PEM,
          key_pem: KEY_PEM,
          not_before_ms: nb,
          not_after_ms: na,
          now_ms: current_unix_ms(),
        },
      )
      .await?;

      let cursor_key = cert_cdc_cursor_key()?;
      let spy = FaultyCursorKv::new(kv, cursor_key);
      spy.corrupt_after_first_nonempty_poll.set(true);

      let mail_store = MailCertStore::empty();
      install_rustls_pair_check(&mail_store);
      let tls_store = CertStore::new(mail_store.clone(), SystemClock, CertStoreCfg::default());
      let res = watch_mail_cert_cdc(MailCertWatchOpt {
        backend: spy,
        keyring,
        mail_store,
        tls_store,
        disk_watch: None,
        stop: Shutdown::new(),
        gate: None,
      })
      .await;
      assert!(
        matches!(res, Err(Error::Server(ref msg)) if msg.contains("corrupt mail cert cdc cursor")),
        "expected corrupt cursor halt during save, got {res:?}"
      );
      Ok(())
    }))
  }
}
