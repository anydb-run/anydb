//! Integration tests for `anydb.mail_dkim_ensure` core validation, idempotency, and secret-free payload (`EM1_12`).

#[cfg(feature = "mail_send")]
mod admin_dkim_ensure {
  use core::error::Error as CoreError;

  use anydb_mail_core::{DKIM_ACTIVE, MailPlane};
  use anydb_mock_kv::MemKvStore;
  use anydb_mock_obj::MemObjStore;
  use anydb_spi_type::TenantId;
  use anydb_srv::{
    admin::mail_dkim::{MailDkimEnsureCmd, MailDkimEnsureResp, execute_mail_dkim_ensure},
    service::DkimKeyring,
  };
  use hio::Runtime;
  use hio_chan::mpmc;

  type TestResult<T = ()> = Result<T, Box<dyn CoreError>>;

  const NOW_MS: u64 = 1_750_000_000_000;

  async fn ensure(
    plane: &MailPlane<MemKvStore, MemObjStore>,
    domain: &str,
    tenant_id: Option<u64>,
    include_warmup: bool,
  ) -> Result<MailDkimEnsureResp, u16> {
    let (reply, _reply_rx) = mpmc::bounded_async(1);
    let cmd = MailDkimEnsureCmd {
      domain: domain.to_owned(),
      tenant_id,
      include_warmup,
      now_ms: NOW_MS,
      reply,
    };
    execute_mail_dkim_ensure(plane, &cmd)
      .await
      .map_err(|err| err.status)
  }

  #[test]
  fn admin_mail_dkim_ensure_not_found_idempotency_and_secret_free() -> TestResult {
    let rt = Runtime::new()?;
    rt.block_on(Box::pin(async {
      let kv = MemKvStore::new();
      let obj = MemObjStore::new();
      let keyring = DkimKeyring::with_key(1, [0x55_u8; 32]);
      let plane = MailPlane::new(kv, obj)?.with_dkim_keyring(keyring);

      let tid = TenantId::new(11).ok_or("valid tenant id")?;
      plane
        .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
        .await?;
      let (dom, _) = plane.create_domain(tid, "dkim.example", 0, 1, 1).await?;
      plane.verify_domain(tid, dom.domain_id, 2).await?;
      let (pending_dom, _) = plane
        .create_domain(tid, "pending-dkim.example", 0, 1, 3)
        .await?;

      // 1. Invalid or empty domain fails validation with 400.
      assert_eq!(ensure(&plane, "   ", None, false).await, Err(400));

      // 2. Unbound domain returns 404.
      assert_eq!(
        ensure(&plane, "unknown.example", None, false).await,
        Err(404)
      );

      // 3. First ensure on verified domain activates s1 with created=true and zero secrets.
      let first_resp = ensure(&plane, "DKIM.EXAMPLE.", None, false)
        .await
        .map_err(|status| format!("first ensure failed with status {status}"))?;
      let first_raw = sonic_rs::to_string(&first_resp)?;
      assert!(!first_raw.contains("enc_secret"));
      assert!(!first_raw.contains("private_key"));
      assert!(!first_raw.contains("BEGIN"));

      assert!(first_resp.ok);
      assert_eq!(first_resp.domain, "dkim.example");
      assert_eq!(first_resp.tenant_id, tid.get());
      assert_eq!(first_resp.domain_id, dom.domain_id);
      assert!(first_resp.created);
      assert_eq!(first_resp.slots.len(), 1);
      assert_eq!(first_resp.slots[0].slot, 0);
      assert_eq!(first_resp.slots[0].selector, "s1");
      assert_eq!(first_resp.slots[0].state, DKIM_ACTIVE);
      assert_eq!(first_resp.slots[0].generation, 1);
      assert_eq!(first_resp.slots[0].host, "s1._domainkey.dkim.example");
      assert!(first_resp.slots[0].txt.starts_with("v=DKIM1;"));

      // 4. Second ensure is strictly idempotent: created=false and identical slot material.
      let second_resp = ensure(&plane, "dkim.example", None, false)
        .await
        .map_err(|status| format!("second ensure failed with status {status}"))?;
      assert!(second_resp.ok);
      assert!(!second_resp.created);
      assert_eq!(second_resp.slots, first_resp.slots);

      // 5. Explicit tenant_id resolves pending domain cleanly and rejects mismatched tenant with 404.
      assert_eq!(
        ensure(&plane, "pending-dkim.example", Some(999), false).await,
        Err(404)
      );

      let pending_resp = ensure(&plane, "pending-dkim.example", Some(tid.get()), false)
        .await
        .map_err(|status| format!("pending ensure failed with status {status}"))?;
      assert!(pending_resp.created);
      assert_eq!(pending_resp.domain_id, pending_dom.domain_id);
      assert_eq!(
        pending_resp.slots[0].host,
        "s1._domainkey.pending-dkim.example"
      );

      Ok::<(), Box<dyn CoreError>>(())
    }))?;
    Ok(())
  }
}
