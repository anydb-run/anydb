//! Integration tests for the mail control plane.

use core::{
  future::Future,
  hint::spin_loop,
  task::{Context, Poll, Waker},
};
use std::net::Ipv6Addr;

use anydb_mail_core::{
  AttachmentInput, DKIM_ACTIVE, DKIM_EMPTY, DKIM_RETIRING, DKIM_REVOKED, DKIM_WARMUP, DkimKeyring,
  DnsRecordCols, Error, FOLDER_INBOX, FOLDER_SENT, HostIpRecord, InboundMessageInput,
  MAIL_SCHEMA_LI, MailEmailBinding, MailEngineAdapter, MailPlane, ObjBlobRef, ParsedInboundReq,
  Placement, RSA_PQ_SECRET_LEN, SCOPE_PLATFORM_DEFAULT, SCOPE_TENANT_GLOBAL, SECRET_OVERHEAD_LEN,
  V6LeaseRecord, VERIFY_PENDING, VERIFY_VERIFIED, decrypt_rsa_secret, decrypt_secret, dkim_aad,
  encrypt_secret, placement_for_size, raw_object_key, read_dns_records_for_owner,
  schema_to_table_meta,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_rel_sys::TriggerErrorRecord;
use anydb_spi_obj::{ObjKey, ObjStore};
use anydb_spi_rel::{
  Handle, PutMode, RelCatalog, RelRow, RelStaticTable, RelTxn, RowBuilder, RowBytes, ShardKey,
  StaticTable, TableSchema,
};
use anydb_spi_tenant::{EngineAdapterSpi, EngineHub, TriggerCtx, sys_table_id};
use anydb_spi_type::{DatabaseId, Datum, EngineId, SchemaId, TableId, TenantId};
use anydb_spi_worker::{EmailBinding, EmailBindingSpec, OutboundEmailReq, WorkerErr};
use anydb_worker_host::EmailHostAdapter;
use rel_derive::RelTable;

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = core::pin::pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

fn tenant(raw: u64) -> anydb_spi_type::TenantId {
  anydb_spi_type::TenantId::new(raw).expect("non-zero tenant")
}

fn plane() -> MailPlane<MemKvStore, MemObjStore> {
  MailPlane::new(MemKvStore::new(), MemObjStore::new())
    .expect("mail plane")
    .with_dkim_keyring(DkimKeyring::with_key(1, [0x5a_u8; 32]))
}

fn raw_mail(subject: &str, body: &[u8]) -> Vec<u8> {
  let mut out = format!(
    "From: sender@example.com\r\nTo: user@example.com\r\nSubject: {subject}\r\nMessage-ID: <{subject}@example.com>\r\nMIME-Version: 1.0\r\nContent-Type: text/plain\r\n\r\n"
  )
  .into_bytes();
  out.extend_from_slice(body);
  out
}

#[test]
fn pending_domain_coexist_and_verified_cas_exclusive() {
  block_on(async {
    let plane = plane();
    let tenant_a = tenant(10);
    let tenant_b = tenant(20);
    let (domain_a, check_a) = plane
      .create_domain(tenant_a, "Example.COM.", 1, 7, 100)
      .await
      .expect("domain a");
    let (domain_b, check_b) = plane
      .create_domain(tenant_b, "example.com", 2, 7, 101)
      .await
      .expect("domain b");
    assert_eq!(domain_a.domain_norm, "example.com");
    assert_eq!(check_a.verify_state, VERIFY_PENDING);
    assert_eq!(check_b.verify_state, VERIFY_PENDING);
    let dup = plane
      .create_domain(tenant_a, "example.com", 1, 7, 102)
      .await
      .expect_err("same tenant duplicate");
    assert!(matches!(dup, Error::Conflict));
    let verified = plane
      .verify_domain(tenant_a, domain_a.domain_id, 200)
      .await
      .expect("verify a");
    assert_eq!(verified.verify_state, VERIFY_VERIFIED);
    assert!(verified.ownership_ok);
    assert!(verified.send_gate_ok);
    let conflict = plane
      .verify_domain(tenant_b, domain_b.domain_id, 201)
      .await
      .expect_err("second tenant cannot claim");
    assert!(matches!(conflict, Error::Conflict));
    let still_pending = plane
      .get_domain_check(tenant_b, domain_b.domain_id)
      .await
      .expect("load check")
      .expect("check exists");
    assert_eq!(still_pending.verify_state, VERIFY_PENDING);
  });
}

#[test]
fn account_inserts_fixed_drs_hash_and_verifies_password() {
  block_on(async {
    let plane = plane();
    let tenant_id = tenant(1);
    let (domain, _) = plane
      .create_domain(tenant_id, "example.com", 1, 1, 1)
      .await
      .expect("domain");
    let account = plane
      .create_account(&anydb_mail_core::CreateAccountReq {
        tenant_id,
        domain_id: domain.domain_id,
        local_part: "User.Name",
        password: b"correct horse",
        principal_id: Some(42),
        storage_quota_byte: 1024 * 1024,
        now_ms: 10,
      })
      .await
      .expect("account");
    assert_eq!(account.pw_hash.len(), 49);
    assert_eq!(account.local_part_norm, "user.name");
    assert!(account.verify_password(b"correct horse"));
    assert!(!account.verify_password(b"wrong horse"));
    let pw_arr: [u8; 49] = account.pw_hash.as_slice().try_into().expect("49 bytes");
    assert!(drs_kdf::verify(b"correct horse", &pw_arr));
    let by_local = plane
      .account_by_local(tenant_id, domain.domain_id, "user.name")
      .await
      .expect("lookup")
      .expect("account");
    assert_eq!(by_local.account_id, account.account_id);
    let dup = plane
      .create_account(&anydb_mail_core::CreateAccountReq {
        tenant_id,
        domain_id: domain.domain_id,
        local_part: "user.name",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 0,
        now_ms: 11,
      })
      .await;
    assert!(matches!(dup, Err(Error::Conflict)));
  });
}

#[test]
fn dkim_compact_rsa_rotation_purge_and_revoke() {
  block_on(async {
    let plane = plane();
    let tenant_id = tenant(1);
    let (domain, _) = plane
      .create_domain(tenant_id, "dkim.example", 1, 1, 1)
      .await
      .expect("domain");
    let warm0 = plane
      .dkim_begin_rotation(tenant_id, domain.domain_id, 1_000)
      .await
      .expect("warm slot 0");
    assert_eq!(warm0.slot, 0);
    assert_eq!(warm0.state, DKIM_WARMUP);
    assert_eq!(warm0.generation, 1);
    assert_eq!(
      warm0.enc_secret.len(),
      RSA_PQ_SECRET_LEN + SECRET_OVERHEAD_LEN
    );
    assert_eq!(warm0.enc_secret.len(), 320);
    assert_eq!(warm0.enc_key_ver, 1);
    let plain = plane
      .dkim_export_rsa_secret(tenant_id, domain.domain_id, 0)
      .await
      .expect("decrypt");
    assert_eq!(plain.len(), 256);
    let _pq0 = mail_auth_core::rsa_pq_from_bytes(&plain).expect("valid rsa pq bytes");
    let active0 = plane
      .dkim_promote(tenant_id, domain.domain_id, 0, 2_000)
      .await
      .expect("promote slot 0");
    assert_eq!(active0.state, DKIM_ACTIVE);
    let mut rotated_plane = plane.clone();
    let mut rotated_ring = rotated_plane.dkim_keyring().clone();
    rotated_ring.insert(2, [0xa5_u8; 32]);
    rotated_plane.set_dkim_keyring(rotated_ring);
    let warm1 = rotated_plane
      .dkim_begin_rotation(tenant_id, domain.domain_id, 3_000)
      .await
      .expect("warm slot 1");
    assert_eq!(warm1.slot, 1);
    assert_eq!(warm1.generation, 2);
    assert_eq!(warm1.enc_key_ver, 2);
    // Old slot encrypted with key v1 remains readable after rotating keyring to v2.
    assert_eq!(
      rotated_plane
        .dkim_export_rsa_secret(tenant_id, domain.domain_id, 0)
        .await
        .expect("v1 readable after rotation"),
      plain
    );
    assert_eq!(
      rotated_plane
        .dkim_export_rsa_secret(tenant_id, domain.domain_id, 1)
        .await
        .expect("v2 readable")
        .len(),
      RSA_PQ_SECRET_LEN
    );
    let active1 = rotated_plane
      .dkim_promote(tenant_id, domain.domain_id, 1, 4_000)
      .await
      .expect("promote slot 1");
    assert_eq!(active1.state, DKIM_ACTIVE);
    let old0 = plane
      .get_dkim_key(tenant_id, domain.domain_id, 0)
      .await
      .expect("load")
      .expect("slot 0");
    assert_eq!(old0.state, DKIM_RETIRING);
    assert_eq!(old0.retire_until_ms, 4_000 + 48 * 3600 * 1000);
    let purged_early = plane
      .dkim_purge(tenant_id, domain.domain_id, 4_000 + 47 * 3600 * 1000)
      .await
      .expect("early purge");
    assert_eq!(purged_early, 0);
    let purged = plane
      .dkim_purge(tenant_id, domain.domain_id, 4_000 + 48 * 3600 * 1000)
      .await
      .expect("purge");
    assert_eq!(purged, 1);
    let empty0 = plane
      .get_dkim_key(tenant_id, domain.domain_id, 0)
      .await
      .expect("load")
      .expect("slot 0");
    assert_eq!(empty0.state, DKIM_EMPTY);
    assert!(empty0.enc_secret.is_empty());
    let revolved = plane
      .dkim_rotate_immediate(tenant_id, domain.domain_id, 9_000)
      .await
      .expect("revoke immediate");
    assert_eq!(revolved.state, DKIM_ACTIVE);
    assert_eq!(revolved.slot, 0);
    assert_eq!(revolved.generation, 3);
    let revoked_old = plane
      .get_dkim_key(tenant_id, domain.domain_id, 1)
      .await
      .expect("load")
      .expect("slot 1");
    assert_eq!(revoked_old.state, DKIM_REVOKED);
    assert!(revoked_old.enc_secret.is_empty());
    let export = plane
      .dkim_export_rsa_secret(tenant_id, domain.domain_id, 0)
      .await
      .expect("new active decrypts");
    assert_eq!(export.len(), 256);
    assert_ne!(export, plain);
    let _pq1 = mail_auth_core::rsa_pq_from_bytes(&export).expect("valid rotated rsa pq bytes");
  });
}

#[test]
fn dkim_secret_tag_and_aad_are_verified() {
  let empty_ring = DkimKeyring::new();
  let ring = DkimKeyring::with_key(1, [7u8; 32]);
  let aad = dkim_aad(1, 2, 0, 3, 1);
  assert!(matches!(
    encrypt_secret(&empty_ring, 1, &aad, b"secret material"),
    Err(Error::Crypto)
  ));
  let encrypted = encrypt_secret(&ring, 1, &aad, b"secret material").expect("encrypt");
  assert_eq!(
    encrypted.len(),
    b"secret material".len() + SECRET_OVERHEAD_LEN
  );
  let plain = decrypt_secret(&ring, 1, &aad, &encrypted).expect("decrypt");
  assert_eq!(plain, b"secret material");

  // Missing keyring or wrong enc_key_ver must fail closed with Error::Crypto.
  assert!(matches!(
    decrypt_secret(&empty_ring, 1, &aad, &encrypted),
    Err(Error::Crypto)
  ));
  let wrong_ver_ring = DkimKeyring::with_key(2, [7u8; 32]);
  assert!(matches!(
    decrypt_secret(&wrong_ver_ring, 1, &aad, &encrypted),
    Err(Error::Crypto)
  ));
  assert!(matches!(
    decrypt_secret(&wrong_ver_ring, 2, &aad, &encrypted),
    Err(Error::Crypto)
  ));

  // Any 1-bit tamper in header/nonce, ciphertext, tag, or AAD must fail AEAD check.
  for offset in [
    0,
    8,
    encrypted.len() - SECRET_OVERHEAD_LEN / 2,
    encrypted.len() - 1,
  ] {
    let mut tampered = encrypted.clone();
    tampered[offset] ^= 0x01;
    assert!(matches!(
      decrypt_secret(&ring, 1, &aad, &tampered),
      Err(Error::Crypto)
    ));
  }
  let wrong_aad = dkim_aad(1, 2, 1, 3, 1);
  assert!(matches!(
    decrypt_rsa_secret(&ring, 1, &wrong_aad, &encrypted),
    Err(Error::Crypto)
  ));

  // Unconfigured MailPlane without keyring refuses rotation rather than falling back.
  block_on(async {
    let unkeyed = MailPlane::new(MemKvStore::new(), MemObjStore::new()).expect("unkeyed");
    let tid = tenant(1);
    let (dom, _) = unkeyed
      .create_domain(tid, "unkeyed.example", 1, 1, 1)
      .await
      .expect("domain");
    assert!(matches!(
      unkeyed.dkim_begin_rotation(tid, dom.domain_id, 10).await,
      Err(Error::Crypto)
    ));
  });
}

#[test]
fn ancestor_management_and_cascade_release_global_domain_index() {
  block_on(async {
    let plane = plane();
    let root = tenant(1);
    let parent = tenant(2);
    let child = tenant(3);
    let sibling = tenant(4);
    let path = [root, parent, child];
    let (domain, _) = plane
      .create_domain(child, "managed.example", 1, 1, 1)
      .await
      .expect("domain");
    plane
      .verify_domain(child, domain.domain_id, 2)
      .await
      .expect("verify");
    let denied = plane
      .delete_domain_managed(sibling, &path, child, domain.domain_id)
      .await
      .expect_err("sibling cannot manage");
    assert!(matches!(denied, Error::PermissionDenied));
    let deleted = plane
      .delete_domain_managed(parent, &path, child, domain.domain_id)
      .await
      .expect("parent manages child");
    assert!(deleted);
    let other = tenant(30);
    let (domain2, _) = plane
      .create_domain(other, "managed.example", 1, 1, 3)
      .await
      .expect("domain reclaimed");
    plane
      .verify_domain(other, domain2.domain_id, 4)
      .await
      .expect("verify after release");
    let retiring = tenant(5);
    let (domain3, _) = plane
      .create_domain(retiring, "retire.example", 1, 1, 5)
      .await
      .expect("domain");
    plane
      .verify_domain(retiring, domain3.domain_id, 6)
      .await
      .expect("verify retire");
    let removed = plane
      .cascade_purge_tenant(retiring)
      .await
      .expect("cascade purge");
    assert!(removed >= 3);
    assert!(
      plane
        .get_domain(retiring, domain3.domain_id)
        .await
        .expect("get")
        .is_none()
    );
    let next = tenant(6);
    let (domain4, _) = plane
      .create_domain(next, "retire.example", 1, 1, 7)
      .await
      .expect("domain after cascade");
    plane
      .verify_domain(next, domain4.domain_id, 8)
      .await
      .expect("verify after cascade");
  });
}

#[test]
fn messages_and_attachments_land_in_object_store_with_exact_storage() {
  block_on(async {
    let plane = plane();
    let tenant_id = tenant(1);
    let (domain, _) = plane
      .create_domain(tenant_id, "mail.example", 1, 1, 1)
      .await
      .expect("domain");
    let account = plane
      .create_account(&anydb_mail_core::CreateAccountReq {
        tenant_id,
        domain_id: domain.domain_id,
        local_part: "alice",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 4 * 1024 * 1024,
        now_ms: 2,
      })
      .await
      .expect("account");
    let raw = raw_mail("small", b"hello body");
    let attachment_data = vec![9u8; 8192];
    let recipient_li = vec!["alice@mail.example".to_owned()];
    let input = InboundMessageInput {
      bucket_resource_id: 42,
      envelope_from: "sender@example.com",
      envelope_to_li: &recipient_li,
      rfc_message_id: "<small@example.com>",
      subject: "small",
      snippet: "hello body",
      auth_result_mask: 3,
      raw_eml: &raw,
      now_ms: 10,
    };
    let attachment_li = [AttachmentInput {
      file_name: "a.bin",
      content_type_code: 99,
      content_type_raw: Some("application/octet-stream"),
      disposition: 1,
      data: &attachment_data,
    }];
    let message = plane
      .store_inbound_message(tenant_id, account.account_id, &input, &attachment_li)
      .await
      .expect("store message");
    let expected_size = (raw.len() + attachment_data.len()) as u64;
    assert_eq!(message.raw_size_byte, raw.len() as u64);
    assert_eq!(message.storage_size_byte, expected_size);
    assert_eq!(message.attachment_cnt, 1);
    assert_eq!(
      message.raw_blob_ref().expect("blob").placement,
      Placement::Inline
    );
    let stored_raw = plane
      .read_message_raw(tenant_id, account.account_id, message.message_id)
      .await
      .expect("read raw");
    assert_eq!(stored_raw, raw);
    let stored_attachment = plane
      .read_attachment(tenant_id, account.account_id, message.message_id, 0)
      .await
      .expect("read attachment");
    assert_eq!(stored_attachment, attachment_data);
    let raw_key = ObjKey::parse(&raw_object_key(
      tenant_id.get(),
      account.account_id,
      message.message_id,
    ))
    .expect("raw key");
    assert_eq!(
      plane.obj().head(&raw_key).await.expect("head").size_byte,
      raw.len() as u64
    );
    let updated = plane
      .get_account(tenant_id, account.account_id)
      .await
      .expect("load")
      .expect("account");
    assert_eq!(updated.storage_used_byte, expected_size);
    let inbox = plane
      .get_folder(tenant_id, account.account_id, FOLDER_INBOX)
      .await
      .expect("inbox")
      .expect("exists");
    assert_eq!(inbox.next_uid, 2);
    let big_body = vec![5u8; 64 * 1024];
    let big_raw = raw_mail("big", &big_body);
    let input2 = InboundMessageInput {
      bucket_resource_id: 42,
      envelope_from: "sender@example.com",
      envelope_to_li: &recipient_li,
      rfc_message_id: "<big@example.com>",
      subject: "big",
      snippet: "big",
      auth_result_mask: 0,
      raw_eml: &big_raw,
      now_ms: 20,
    };
    let message2 = plane
      .store_inbound_message(tenant_id, account.account_id, &input2, &[])
      .await
      .expect("store big");
    assert_eq!(
      message2.raw_blob_ref().expect("blob2").placement,
      Placement::Pack
    );
    let updated2 = plane
      .get_account(tenant_id, account.account_id)
      .await
      .expect("load")
      .expect("account");
    assert_eq!(
      updated2.storage_used_byte,
      expected_size + big_raw.len() as u64
    );
    assert_eq!(placement_for_size(16 * 1024), Placement::Inline);
    assert_eq!(placement_for_size(16 * 1024 + 1), Placement::Pack);
    assert_eq!(placement_for_size(1024 * 1024), Placement::Pack);
    assert_eq!(placement_for_size(1024 * 1024 + 1), Placement::Erase);
  });
}

#[test]
fn routes_outbox_infra_and_system_table_projection() {
  block_on(async {
    let plane = plane();
    let tenant_id = tenant(1);
    let (domain, _) = plane
      .create_domain(tenant_id, "ops.example", 1, 1, 1)
      .await
      .expect("domain");
    let account = plane
      .create_account(&anydb_mail_core::CreateAccountReq {
        tenant_id,
        domain_id: domain.domain_id,
        local_part: "bob",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 0,
        now_ms: 2,
      })
      .await
      .expect("account");
    let rule = plane
      .add_mailbox_route(tenant_id, domain.domain_id, 10, "bob", account.account_id)
      .await
      .expect("route");
    let rules = plane
      .route_rules_of(tenant_id, domain.domain_id)
      .await
      .expect("rules");
    assert_eq!(rules.len(), 1);
    assert_eq!(rules[0].rule_id, rule.rule_id);
    let raw = raw_mail("out", b"body");
    let blob = ObjBlobRef {
      bucket_resource_id: 1,
      obj_key_hash: 2,
      size_byte: raw.len() as u64,
      content_hash: ihash::hash256(&raw),
      placement: Placement::Inline,
    };
    let rcpt_li = vec!["other@example.net".to_owned()];
    let outbox = plane
      .create_outbox(&anydb_mail_core::OutboxReq {
        tenant_id,
        domain_id: domain.domain_id,
        account_id: Some(account.account_id),
        message_id: 1,
        envelope_from: "bob@ops.example",
        rcpt_domain: "example.net",
        rcpt_to_li: &rcpt_li,
        raw_blob_ref: blob,
        trace_id: 77,
        hop_depth: 1,
        now_ms: 30,
      })
      .await
      .expect("outbox");
    assert_eq!(outbox.trace_id, 77);
    let loaded_outbox = plane
      .get_outbox(tenant_id, outbox.outbox_id)
      .await
      .expect("get outbox")
      .expect("exists");
    assert_eq!(loaded_outbox.shard_bucket, outbox.shard_bucket);
    let host = HostIpRecord {
      host_id: 1,
      tenant_id: tenant_id.get(),
      host_name: "c-us-01".to_owned(),
      role_mask: 3,
      ipv4_raw: HostIpRecord::encode_ipv4_li(&[[198, 51, 100, 10]]),
      v6_prefix: Some(vec![0x20, 0x01, 0x0d, 0xb8, 0, 1, 0, 0]),
      v6_ptr_delegated: true,
      weight: 100,
      warmup_started_ms: None,
      reported_ms: 40,
    };
    plane
      .report_host_ip(tenant_id, &host)
      .await
      .expect("host ip");
    let by_name = plane
      .host_ip_by_name(tenant_id, "c-us-01")
      .await
      .expect("by name")
      .expect("host");
    assert_eq!(by_name.host_id, 1);
    let health = anydb_mail_core::HostHealthRecord {
      host_id: 1,
      tenant_id: tenant_id.get(),
      health_state: anydb_mail_core::HEALTH_ONLINE,
      v6_egress_ok: true,
      v6_ptr_ready: true,
      last_heartbeat_ms: 40,
      last_self_check_ms: 40,
      last_ptr_check_ms: 40,
    };
    plane
      .put_host_health(tenant_id, &health)
      .await
      .expect("health");
    assert_eq!(
      plane
        .get_host_health(tenant_id, 1)
        .await
        .expect("get health")
        .expect("health")
        .health_state,
      anydb_mail_core::HEALTH_ONLINE
    );
    let pool = plane
      .create_ip_pool(tenant_id, "default", true, true, 41)
      .await
      .expect("pool");
    let dup_pool = plane
      .create_ip_pool(tenant_id, "default", true, true, 42)
      .await;
    assert!(matches!(dup_pool, Err(Error::Conflict)));
    let member = anydb_mail_core::IpPoolMemberRecord {
      pool_id: pool.pool_id,
      host_id: 1,
      family_u8: 4,
      addr_key: vec![198, 51, 100, 10],
      tenant_id: tenant_id.get(),
      addr_v4_raw: Some(vec![198, 51, 100, 10]),
      v6_prefix: None,
      weight: 100,
      warmup_started_ms: None,
      enabled: true,
    };
    plane
      .add_pool_member(tenant_id, &member)
      .await
      .expect("member");
    assert!(
      plane
        .get_pool_member(tenant_id, pool.pool_id, 1, 4, &[198, 51, 100, 10])
        .await
        .expect("get member")
        .is_some()
    );
    let prefix = v6pool::Prefix64::from_octets([0x20, 0x01, 0x0d, 0xb8, 0, 1, 0, 0]);
    let lease = plane
      .allocate_v6_lease(tenant_id, domain.domain_id, 1, prefix, 43)
      .await
      .expect("lease");
    assert_eq!(lease.iid, v6pool::derive_iid(domain.domain_id, 1));
    let lease_addr = lease.ipv6_addr_arr().expect("ipv6 arr");
    assert!(prefix.contains(Ipv6Addr::from(lease_addr)));
    let loaded_lease: V6LeaseRecord = plane
      .get_v6_lease(tenant_id, domain.domain_id, 1)
      .await
      .expect("get lease")
      .expect("lease");
    assert_eq!(loaded_lease.ipv6_addr, lease.ipv6_addr);
    assert_eq!(MAIL_SCHEMA_LI.len(), 23);
    assert!(
      plane
        .rel()
        .static_schema(sys_table_id::MAIL_CNAME_BASE)
        .is_some()
    );
    for table_raw in 32u64..=52 {
      let table = TableId::new(table_raw);
      assert!(plane.rel().static_schema(table).is_some());
    }
    assert!(
      plane
        .rel()
        .static_schema(sys_table_id::MAIL_ALLOC)
        .is_some()
    );
    assert!(plane.rel().static_schema(sys_table_id::PRINCIPAL).is_none());
  });
}

#[test]
fn cname_base_dns_read_and_email_binding_work() {
  #[derive(Debug, Clone, RelTable)]
  #[rel_table(
    id = 17,
    name = "dns_record",
    shard_by = "tenant_id",
    pk = "record_id",
    cdc = "row"
  )]
  struct TestDnsRecordRow {
    record_id: u64,
    tenant_id: u64,
    zone_id: u64,
    owner_norm: String,
    rtype: u16,
    ttl: u32,
    rdata_wire: Vec<u8>,
    created_ms: u64,
    updated_ms: u64,
  }
  const DNS_RECORD_SCHEMA: TableSchema = TestDnsRecordRow::SCHEMA;

  block_on(async {
    use anydb_spi_tenant::Error as SpiError;

    assert_eq!(EngineId::MAIL.get(), 9);
    assert_eq!(
      <MailEngineAdapter as EngineAdapterSpi>::validate_resource_name("mail.example"),
      Ok(())
    );
    assert!(matches!(
      <MailEngineAdapter as EngineAdapterSpi>::validate_resource_name("bad_name"),
      Err(SpiError::InvalidResourceName(_))
    ));
    assert!(matches!(
      <MailEngineAdapter as EngineAdapterSpi>::parse_config(b""),
      Err(SpiError::InvalidConfig(_))
    ));
    assert_eq!(
      <MailEngineAdapter as EngineAdapterSpi>::parse_config(b"v1"),
      Ok(b"v1".to_vec())
    );
    let hub = EngineHub::new(MailEngineAdapter);
    assert!(hub.is_registered(EngineId::MAIL));

    let p = plane();
    let t_root = tenant(1);
    let t2 = tenant(2);

    assert!(matches!(
      p.create_cname_base(t2, "platform.cname", SCOPE_PLATFORM_DEFAULT, false, 1)
        .await,
      Err(Error::PermissionDenied)
    ));
    let base = p
      .create_cname_base(
        t_root,
        "cname.example.com",
        SCOPE_PLATFORM_DEFAULT,
        true,
        10,
      )
      .await
      .expect("cname base");
    assert!(!base.ns_verified);
    let verified_base = p
      .set_cname_base_verified(t_root, base.base_id, true, 11)
      .await
      .expect("verify base");
    assert!(verified_base.ns_verified);
    let tenant_base = p
      .create_cname_base(t2, "mail-cname.tenant2.com", SCOPE_TENANT_GLOBAL, false, 12)
      .await
      .expect("tenant cname base");
    assert_eq!(
      p.cname_base_by_name(t2, "mail-cname.tenant2.com")
        .await
        .expect("lookup")
        .expect("exists")
        .base_id,
      tenant_base.base_id
    );
    assert!(
      p.delete_cname_base(t2, tenant_base.base_id)
        .await
        .expect("delete base")
    );

    p.rel().register_static_table(&DNS_RECORD_SCHEMA);
    p.rel()
      .register_table(schema_to_table_meta(&DNS_RECORD_SCHEMA));
    let cols = DnsRecordCols::from_catalog(p.rel()).expect("dns cols");
    let mut txn = p
      .rel()
      .begin(
        t2,
        DatabaseId::new(1),
        SchemaId::new(1),
        sys_table_id::DNS_RECORD,
      )
      .await
      .expect("begin dns");
    let handle = Handle::from_i64(55);
    let mut val = Vec::new();
    let mut b = RowBuilder::new(&mut val);
    b.start_row(7);
    b.push_col(cols.record_id, Datum::Uint8(55)).expect("col");
    b.push_col(cols.tenant_id, Datum::Uint8(t2.get()))
      .expect("col");
    b.push_col(cols.zone_id, Datum::Uint8(10)).expect("col");
    b.push_col(cols.owner_norm, Datum::Text("_spf.example.com"))
      .expect("col");
    b.push_col(cols.rtype, Datum::Uint2(16)).expect("col");
    b.push_col(cols.ttl, Datum::Uint4(300)).expect("col");
    b.push_col(cols.rdata_wire, Datum::Bytea(b"v=spf1 -all"))
      .expect("col");
    txn
      .put(
        sys_table_id::DNS_RECORD,
        &ShardKey::from_u64(t2.get()),
        RowBytes::new(handle.as_slice(), &val),
        PutMode::Insert,
      )
      .await
      .expect("insert dns");
    txn.commit().await.expect("commit dns");

    let recs = read_dns_records_for_owner(p.rel(), &cols, t2, "_spf.example.com", Some(16))
      .await
      .expect("read dns");
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].rdata_wire, b"v=spf1 -all");

    let pool = p
      .create_ip_pool(t_root, "default", true, true, 1)
      .await
      .expect("pool");
    p.create_domain(t2, "example.com", base.base_id, pool.pool_id, 2)
      .await
      .expect("domain");
    let inner = MailEmailBinding::new(p.clone(), t2, 42);
    let account_id = inner
      .create_account(t2, "bot@example.com")
      .await
      .expect("create account");
    assert!(account_id > 0);
    let spec = EmailBindingSpec {
      binding: "MAIL".into(),
      allow_domain_li: vec!["example.com".into()],
      max_send_per_call: 2,
    };
    let adapter = EmailHostAdapter::new(inner, p.store().clone(), t2, vec![spec]).with_max_depth(3);
    let res = adapter
      .send_email(
        "MAIL",
        OutboundEmailReq {
          from: "bot@example.com".into(),
          to: "rcpt@other.com".into(),
          subject: "hello".into(),
          body: b"body bytes".to_vec(),
          header_li: Vec::new(),
        },
        TriggerCtx::new(9),
      )
      .await
      .expect("send");
    assert_eq!(res.accepted, 1);
    assert_eq!(adapter.sent_count("MAIL"), 1);

    let mut loop_ctx = TriggerCtx::new(99);
    loop_ctx.hop_depth = 3;
    let err = adapter
      .send_email(
        "MAIL",
        OutboundEmailReq {
          from: "bot@example.com".into(),
          to: "rcpt@other.com".into(),
          subject: "loop".into(),
          body: b"loop".to_vec(),
          header_li: Vec::new(),
        },
        loop_ctx,
      )
      .await;
    assert!(matches!(err, Err(WorkerErr::LoopDepthExceeded)));
    let _ = TriggerErrorRecord::TABLE;

    // IF74: Both MailEmailBinding and EmailHostAdapter enforce tenant & allowlist on create_account.
    use core::cell::Cell;
    use std::rc::Rc;
    struct CountingEmailBackend {
      calls: Rc<Cell<usize>>,
    }
    impl EmailBinding for CountingEmailBackend {
      async fn send_email(
        &self,
        _binding: &str,
        _req: OutboundEmailReq,
        _ctx: TriggerCtx,
      ) -> anydb_spi_worker::WorkerResult<anydb_spi_worker::OutboundEmailRes> {
        Err(WorkerErr::EmailDenied(Box::from("unused")))
      }
      async fn read_email_raw(
        &self,
        _blob: &anydb_spi_worker::EmailBlobRef,
        _offset: u64,
        _len: usize,
      ) -> anydb_spi_worker::WorkerResult<Vec<u8>> {
        Err(WorkerErr::EmailDenied(Box::from("unused")))
      }
      async fn create_account(
        &self,
        _tenant_id: TenantId,
        _address: &str,
      ) -> anydb_spi_worker::WorkerResult<u64> {
        let next = self.calls.get().saturating_add(1);
        self.calls.set(next);
        Ok(900 + next as u64)
      }
    }

    let other_tenant = TenantId::new(99).expect("other");
    let inner2 = MailEmailBinding::new(p.clone(), t2, 42);
    assert!(matches!(
      inner2.create_account(other_tenant, "x@example.com").await,
      Err(WorkerErr::EmailDenied(_))
    ));

    let calls = Rc::new(Cell::new(0));
    let counting = CountingEmailBackend {
      calls: Rc::clone(&calls),
    };
    let host_adapter = EmailHostAdapter::new(
      counting,
      p.store().clone(),
      t2,
      vec![EmailBindingSpec {
        binding: "MAIL".into(),
        allow_domain_li: vec!["example.com".into()],
        max_send_per_call: 2,
      }],
    );
    assert!(matches!(
      host_adapter
        .create_account(other_tenant, "bot2@example.com")
        .await,
      Err(WorkerErr::EmailDenied(_))
    ));
    assert!(matches!(
      host_adapter.create_account(t2, "bot2@evil.com").await,
      Err(WorkerErr::EmailDenied(_))
    ));
    assert_eq!(calls.get(), 0);
    let created = host_adapter
      .create_account(t2, "bot2@example.com")
      .await
      .expect("allowed create_account");
    assert_eq!(created, 901);
    assert_eq!(calls.get(), 1);
  });
}

#[test]
fn if113_concurrent_quota_uid_atomic_delete_and_narrow_attachment_scan() {
  use core::{cell::Cell, future::poll_fn};
  use std::rc::Rc;

  use anydb_mail_core::{AccountRecord, AttachmentRecord, OutboundMessageInput};
  use anydb_spi_kv::{KvTxn, LockMode, LockWaitPolicy, WriteCond, WriteItem, WriteOp};
  use anydb_spi_obj::{ListPage, ListPageReq, ObjData, ObjMeta, ObjResult, PutCond, RangeSpec};
  use anydb_spi_rel::{RelKey, RelRow, RelTable};
  use anydb_spi_type::Epoch;

  #[derive(Clone)]
  struct SyncObjStore {
    inner: MemObjStore,
    barrier_cnt: Rc<Cell<usize>>,
  }

  impl ObjStore for SyncObjStore {
    async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
      let meta = self.inner.put(key, data, cond).await?;
      let rem = self.barrier_cnt.get();
      if rem > 0 {
        self.barrier_cnt.set(rem - 1);
        let barrier = Rc::clone(&self.barrier_cnt);
        poll_fn(move |cx| {
          if barrier.get() == 0 {
            Poll::Ready(())
          } else {
            cx.waker().wake_by_ref();
            Poll::Pending
          }
        })
        .await;
      }
      Ok(meta)
    }

    async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
      self.inner.get(key).await
    }

    async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
      self.inner.range_read(key, range).await
    }

    async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
      self.inner.head(key).await
    }

    async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
      self.inner.delete(key).await
    }

    async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
      self.inner.list_page(req).await
    }

    async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
      self.inner.fence_epoch(scope, epoch).await
    }
  }

  async fn join2<A, B, F1: Future<Output = A>, F2: Future<Output = B>>(f1: F1, f2: F2) -> (A, B) {
    let mut f1 = Box::pin(f1);
    let mut f2 = Box::pin(f2);
    let mut r1: Option<A> = None;
    let mut r2: Option<B> = None;
    poll_fn(move |cx| {
      if r1.is_none()
        && let Poll::Ready(v) = f1.as_mut().poll(cx)
      {
        r1 = Some(v);
      }
      if r2.is_none()
        && let Poll::Ready(v) = f2.as_mut().poll(cx)
      {
        r2 = Some(v);
      }
      if r1.is_some() && r2.is_some() {
        Poll::Ready((r1.take().expect("r1"), r2.take().expect("r2")))
      } else {
        Poll::Pending
      }
    })
    .await
  }

  block_on(async {
    let kv = MemKvStore::new();
    let barrier_cnt = Rc::new(Cell::new(0));
    let obj = SyncObjStore {
      inner: MemObjStore::new(),
      barrier_cnt: Rc::clone(&barrier_cnt),
    };
    let plane = MailPlane::new(kv.clone(), obj).expect("plane");
    let tid = tenant(1);
    let (domain, _) = plane
      .create_domain(tid, "concurrent.example", 1, 1, 1)
      .await
      .expect("domain");

    // 1. Concurrent inbound with quota enough for only 1 message -> at most 1 succeeds.
    let raw1 = raw_mail("m1", b"body-one");
    let raw2 = raw_mail("m2", b"body-two");
    let one_quota = raw1.len().max(raw2.len()) as u64 + 10;
    let acct_tight = plane
      .create_account(&anydb_mail_core::CreateAccountReq {
        tenant_id: tid,
        domain_id: domain.domain_id,
        local_part: "tight",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: one_quota,
        now_ms: 1,
      })
      .await
      .expect("tight account");
    let rcpt = vec!["tight@concurrent.example".to_owned()];
    let in1 = InboundMessageInput {
      bucket_resource_id: 1,
      envelope_from: "s@remote.example",
      envelope_to_li: &rcpt,
      rfc_message_id: "<m1@remote>",
      subject: "m1",
      snippet: "b1",
      auth_result_mask: 0,
      raw_eml: &raw1,
      now_ms: 10,
    };
    let in2 = InboundMessageInput {
      bucket_resource_id: 1,
      envelope_from: "s@remote.example",
      envelope_to_li: &rcpt,
      rfc_message_id: "<m2@remote>",
      subject: "m2",
      snippet: "b2",
      auth_result_mask: 0,
      raw_eml: &raw2,
      now_ms: 10,
    };
    barrier_cnt.set(2);
    let (res1, res2) = join2(
      plane.store_inbound_message(tid, acct_tight.account_id, &in1, &[]),
      plane.store_inbound_message(tid, acct_tight.account_id, &in2, &[]),
    )
    .await;
    let (winner, loser) = match (res1, res2) {
      (Ok(w), Err(e)) | (Err(e), Ok(w)) => (w, e),
      other => panic!("expected exactly one winner and one QuotaExceeded, got {other:?}"),
    };
    assert!(matches!(loser, Error::QuotaExceeded));
    let acct_after_tight = plane
      .get_account(tid, acct_tight.account_id)
      .await
      .expect("get")
      .expect("exists");
    assert_eq!(acct_after_tight.storage_used_byte, winner.storage_size_byte);
    assert_eq!(
      plane
        .get_folder(tid, acct_tight.account_id, FOLDER_INBOX)
        .await
        .expect("inbox")
        .expect("exists")
        .next_uid,
      2
    );

    // 2. Concurrent outbound when quota is sufficient -> distinct UIDs and exact sum usage.
    let acct_wide = plane
      .create_account(&anydb_mail_core::CreateAccountReq {
        tenant_id: tid,
        domain_id: domain.domain_id,
        local_part: "wide",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 1024 * 1024,
        now_ms: 2,
      })
      .await
      .expect("wide account");
    let out1_req = OutboundMessageInput {
      envelope_from: "wide@concurrent.example",
      envelope_to_li: &rcpt,
      rcpt_domain: "concurrent.example",
      raw_eml: &raw1,
      rfc_message_id: Some("<o1@c>"),
      subject: Some("o1"),
      bucket_resource_id: 1,
      trace_id: 11,
      hop_depth: 1,
      now_ms: 20,
    };
    let out2_req = OutboundMessageInput {
      envelope_from: "wide@concurrent.example",
      envelope_to_li: &rcpt,
      rcpt_domain: "concurrent.example",
      raw_eml: &raw2,
      rfc_message_id: Some("<o2@c>"),
      subject: Some("o2"),
      bucket_resource_id: 1,
      trace_id: 12,
      hop_depth: 1,
      now_ms: 20,
    };
    barrier_cnt.set(2);
    let (o_res1, o_res2) = join2(
      plane.store_outbound_message(tid, acct_wide.account_id, &out1_req),
      plane.store_outbound_message(tid, acct_wide.account_id, &out2_req),
    )
    .await;
    let (m1, _) = o_res1.expect("outbound 1");
    let (m2, _) = o_res2.expect("outbound 2");
    assert_ne!(m1.mailbox_uid, m2.mailbox_uid);
    assert_eq!(m1.mailbox_uid.min(m2.mailbox_uid), 1);
    assert_eq!(m1.mailbox_uid.max(m2.mailbox_uid), 2);
    let acct_after_wide = plane
      .get_account(tid, acct_wide.account_id)
      .await
      .expect("get")
      .expect("exists");
    assert_eq!(
      acct_after_wide.storage_used_byte,
      (raw1.len() + raw2.len()) as u64
    );
    assert_eq!(
      plane
        .get_folder(tid, acct_wide.account_id, FOLDER_SENT)
        .await
        .expect("sent")
        .expect("exists")
        .next_uid,
      3
    );

    // 3. Delete commit failure preserves message + quota; retry deducts once; attachment scan is narrow.
    let att_data1 = vec![0x11u8; 512];
    let att_data2 = vec![0x22u8; 768];
    let msg_a = plane
      .store_inbound_message(
        tid,
        acct_wide.account_id,
        &in1,
        &[AttachmentInput {
          file_name: "a1.bin",
          content_type_code: 3,
          content_type_raw: None,
          disposition: 2,
          data: &att_data1,
        }],
      )
      .await
      .expect("msg_a");
    let msg_b = plane
      .store_inbound_message(
        tid,
        acct_wide.account_id,
        &in2,
        &[AttachmentInput {
          file_name: "a2.bin",
          content_type_code: 3,
          content_type_raw: None,
          disposition: 2,
          data: &att_data2,
        }],
      )
      .await
      .expect("msg_b");
    let before_del_used = plane
      .get_account(tid, acct_wide.account_id)
      .await
      .expect("get")
      .expect("exists")
      .storage_used_byte;

    // Lock AccountRecord key in another txn so delete_message commit fails with KeyLocked.
    let acct_table = plane
      .rel()
      .table_handle(AccountRecord::TABLE)
      .expect("acct table");
    let acct_pk = acct_after_wide.key();
    let acct_kv_key = acct_table
      .row_key(&acct_pk.shard_key(), &acct_pk.to_handle())
      .expect("acct kv key")
      .into_vec();
    let mut lock_txn = anydb_spi_kv::KvStore::begin(&kv, None)
      .await
      .expect("begin");
    lock_txn
      .lock_keys(
        &[acct_kv_key.as_slice()],
        LockMode::Exclusive,
        LockWaitPolicy::NoWait,
        None,
      )
      .await
      .expect("lock acct");
    assert!(matches!(
      plane
        .delete_message(tid, acct_wide.account_id, msg_a.message_id)
        .await,
      Err(Error::Kv(_) | Error::Rel(_))
    ));
    lock_txn.rollback().await.expect("unlock");
    assert!(
      plane
        .get_message(tid, acct_wide.account_id, msg_a.message_id)
        .await
        .expect("get")
        .is_some()
    );
    assert_eq!(
      plane
        .get_account(tid, acct_wide.account_id)
        .await
        .expect("get")
        .expect("exists")
        .storage_used_byte,
      before_del_used
    );

    // Corrupt msg_b's attachment row bytes temporarily; deleting msg_a must NOT scan msg_b's row.
    let att_b = plane
      .get_attachment(tid, acct_wide.account_id, msg_b.message_id, 0)
      .await
      .expect("get att_b")
      .expect("att_b exists");
    let att_table = plane
      .rel()
      .table_handle(AttachmentRecord::TABLE)
      .expect("att table");
    let att_b_pk = att_b.key();
    let att_b_kv_key = att_table
      .row_key(&att_b_pk.shard_key(), &att_b_pk.to_handle())
      .expect("att_b kv key")
      .into_vec();
    let orig_att_b_raw = anydb_spi_kv::KvStore::get(&kv, &att_b_kv_key, None, None)
      .await
      .expect("get raw")
      .expect("raw exists");
    let fence = anydb_spi_kv::KvStore::shard_fence(&kv, &att_b_kv_key).expect("fence");
    anydb_spi_kv::KvStore::write_batch(
      &kv,
      &[fence],
      &[WriteItem {
        key: att_b_kv_key.clone(),
        op: WriteOp::Put(b"corrupt-other-msg".to_vec()),
        cond: WriteCond::None,
      }],
      None,
    )
    .await
    .expect("corrupt att_b");

    assert!(
      plane
        .delete_message(tid, acct_wide.account_id, msg_a.message_id)
        .await
        .expect("retry delete must succeed without touching msg_b attachment")
    );
    assert!(
      !plane
        .delete_message(tid, acct_wide.account_id, msg_a.message_id)
        .await
        .expect("second delete is no-op")
    );
    assert_eq!(
      plane
        .get_account(tid, acct_wide.account_id)
        .await
        .expect("get")
        .expect("exists")
        .storage_used_byte,
      before_del_used - msg_a.storage_size_byte
    );

    // Restore att_b and verify msg_b's attachment is intact.
    anydb_spi_kv::KvStore::write_batch(
      &kv,
      &[fence],
      &[WriteItem {
        key: att_b_kv_key,
        op: WriteOp::Put(orig_att_b_raw),
        cond: WriteCond::None,
      }],
      None,
    )
    .await
    .expect("restore att_b");
    assert!(
      plane
        .get_attachment(tid, acct_wide.account_id, msg_b.message_id, 0)
        .await
        .expect("other attachment")
        .is_some()
    );
  });
}

#[test]
fn ml19_daily_account_and_domain_quota_enforcement_day_rollover_and_tx_rollback() {
  block_on(async {
    use anydb_mail_core::{
      AccountRecord, CreateAccountReq, MS_PER_UTC_DAY, MailDomainRecord, OutboundMessageInput,
      OutboxReq, QUOTA_SCOPE_ACCOUNT, QUOTA_SCOPE_DOMAIN, blob_ref, raw_object_key,
    };

    let plane = plane();
    let tid = tenant(77);
    let (mut domain, _) = plane
      .create_domain(tid, "quota.example", 1, 1, 1)
      .await
      .expect("domain");
    domain.daily_send_quota = 3;
    {
      let mut txn = plane
        .rel()
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          MailDomainRecord::TABLE,
        )
        .await
        .expect("begin dom");
      MailDomainRecord::put(&mut txn, &domain)
        .await
        .expect("put dom");
      txn.commit().await.expect("commit dom");
    }

    let mut alice = plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: domain.domain_id,
        local_part: "alice",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 10 * 1024 * 1024,
        now_ms: 10,
      })
      .await
      .expect("alice");
    alice.daily_send_limit = 2;
    let mut bob = plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: domain.domain_id,
        local_part: "bob",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 10 * 1024 * 1024,
        now_ms: 10,
      })
      .await
      .expect("bob");
    bob.daily_send_limit = 5;
    {
      let mut txn = plane
        .rel()
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          AccountRecord::TABLE,
        )
        .await
        .expect("begin accts");
      AccountRecord::put(&mut txn, &alice)
        .await
        .expect("put alice");
      AccountRecord::put(&mut txn, &bob).await.expect("put bob");
      txn.commit().await.expect("commit accts");
    }

    let day0 = 100 * MS_PER_UTC_DAY + 5_000;
    let day1 = 101 * MS_PER_UTC_DAY + 1_000;
    let raw = raw_mail("quota", b"body");

    // 1. Alice sends 1 message to 2 recipients -> consumes 2 of alice(2) and 2 of domain(3).
    let two_rcpts = vec!["r1@ext.example".to_owned(), "r2@ext.example".to_owned()];
    plane
      .store_outbound_message(
        tid,
        alice.account_id,
        &OutboundMessageInput {
          envelope_from: "alice@quota.example",
          envelope_to_li: &two_rcpts,
          rcpt_domain: "ext.example",
          raw_eml: &raw,
          rfc_message_id: Some("<q1@quota.example>"),
          subject: Some("q1"),
          bucket_resource_id: 1,
          trace_id: 1,
          hop_depth: 0,
          now_ms: day0,
        },
      )
      .await
      .expect("alice 2 rcpts");
    assert_eq!(
      plane
        .daily_quota_usage(tid, QUOTA_SCOPE_ACCOUNT, alice.account_id, day0)
        .await
        .expect("usage"),
      2
    );
    assert_eq!(
      plane
        .daily_quota_usage(tid, QUOTA_SCOPE_DOMAIN, domain.domain_id, day0)
        .await
        .expect("dom usage"),
      2
    );

    // 2. Alice's 3rd recipient on day0 hits account daily_send_limit=2.
    let one_rcpt = vec!["r3@ext.example".to_owned()];
    let err_acct = plane
      .store_outbound_message(
        tid,
        alice.account_id,
        &OutboundMessageInput {
          envelope_from: "alice@quota.example",
          envelope_to_li: &one_rcpt,
          rcpt_domain: "ext.example",
          raw_eml: &raw,
          rfc_message_id: Some("<q2@quota.example>"),
          subject: Some("q2"),
          bucket_resource_id: 1,
          trace_id: 2,
          hop_depth: 0,
          now_ms: day0 + 10,
        },
      )
      .await;
    assert!(matches!(err_acct, Err(Error::QuotaExceeded)));
    assert_eq!(
      plane
        .daily_quota_usage(tid, QUOTA_SCOPE_DOMAIN, domain.domain_id, day0)
        .await
        .expect("dom usage untouched"),
      2
    );

    // 3. Bob tries 2 recipients -> domain only has 1 slot left, fails and rolls back Bob's counter too.
    let err_dom = plane
      .store_outbound_message(
        tid,
        bob.account_id,
        &OutboundMessageInput {
          envelope_from: "bob@quota.example",
          envelope_to_li: &two_rcpts,
          rcpt_domain: "ext.example",
          raw_eml: &raw,
          rfc_message_id: Some("<q3@quota.example>"),
          subject: Some("q3"),
          bucket_resource_id: 1,
          trace_id: 3,
          hop_depth: 0,
          now_ms: day0 + 20,
        },
      )
      .await;
    assert!(matches!(err_dom, Err(Error::QuotaExceeded)));
    assert_eq!(
      plane
        .daily_quota_usage(tid, QUOTA_SCOPE_ACCOUNT, bob.account_id, day0)
        .await
        .expect("bob untouched after rollback"),
      0
    );

    // 4. Bob sends 1 recipient -> succeeds, reaching domain quota 3/3.
    plane
      .store_outbound_message(
        tid,
        bob.account_id,
        &OutboundMessageInput {
          envelope_from: "bob@quota.example",
          envelope_to_li: &one_rcpt,
          rcpt_domain: "ext.example",
          raw_eml: &raw,
          rfc_message_id: Some("<q4@quota.example>"),
          subject: Some("q4"),
          bucket_resource_id: 1,
          trace_id: 4,
          hop_depth: 0,
          now_ms: day0 + 30,
        },
      )
      .await
      .expect("bob 1 rcpt");
    assert_eq!(
      plane
        .daily_quota_usage(tid, QUOTA_SCOPE_DOMAIN, domain.domain_id, day0)
        .await
        .expect("dom full"),
      3
    );

    // 5. Forward quota (`account_id = None`) is rejected when domain daily quota is exhausted.
    let fwd_ref = blob_ref(
      1,
      &raw_object_key(tid.get(), bob.account_id, 1),
      &raw,
      Placement::Inline,
    );
    let err_fwd = plane
      .create_outbox(&OutboxReq {
        tenant_id: tid,
        domain_id: domain.domain_id,
        account_id: None,
        message_id: 0,
        envelope_from: "bounce@quota.example",
        rcpt_domain: "ext.example",
        rcpt_to_li: &one_rcpt,
        raw_blob_ref: fwd_ref,
        trace_id: 5,
        hop_depth: 1,
        now_ms: day0 + 40,
      })
      .await;
    assert!(matches!(err_fwd, Err(Error::QuotaExceeded)));

    // 6. UTC day rollover resets counters to 0 automatically.
    assert_eq!(
      plane
        .daily_quota_usage(tid, QUOTA_SCOPE_ACCOUNT, alice.account_id, day1)
        .await
        .expect("day1 alice"),
      0
    );
    plane
      .create_outbox(&OutboxReq {
        tenant_id: tid,
        domain_id: domain.domain_id,
        account_id: None,
        message_id: 0,
        envelope_from: "bounce@quota.example",
        rcpt_domain: "ext.example",
        rcpt_to_li: &one_rcpt,
        raw_blob_ref: fwd_ref,
        trace_id: 6,
        hop_depth: 1,
        now_ms: day1,
      })
      .await
      .expect("day1 forward succeeds");
    assert_eq!(
      plane
        .daily_quota_usage(tid, QUOTA_SCOPE_DOMAIN, domain.domain_id, day1)
        .await
        .expect("day1 dom"),
      1
    );

    // 7. Caller stage failure rolls back quota deductions inside KvRelTxn cleanly.
    let err_stage = plane
      .store_outbound_message_with(
        tid,
        alice.account_id,
        &OutboundMessageInput {
          envelope_from: "alice@quota.example",
          envelope_to_li: &one_rcpt,
          rcpt_domain: "ext.example",
          raw_eml: &raw,
          rfc_message_id: Some("<q5@quota.example>"),
          subject: Some("q5"),
          bucket_resource_id: 1,
          trace_id: 7,
          hop_depth: 0,
          now_ms: day1 + 10,
        },
        |_w, _m, _o| Err::<(), Error>(Error::Conflict),
      )
      .await;
    assert!(matches!(err_stage, Err(Error::Conflict)));
    assert_eq!(
      plane
        .daily_quota_usage(tid, QUOTA_SCOPE_ACCOUNT, alice.account_id, day1)
        .await
        .expect("alice still 0 after txn rollback"),
      0
    );
    assert_eq!(
      plane
        .daily_quota_usage(tid, QUOTA_SCOPE_DOMAIN, domain.domain_id, day1)
        .await
        .expect("dom still 1 after txn rollback"),
      1
    );
  });
}

#[test]
fn ml18_loop_depth_circuit_breaker_and_email_binding_increment() {
  block_on(async {
    use anydb_mail_core::{
      CreateAccountReq, MAX_MAIL_HOP_DEPTH, OutboundMessageInput, OutboxReq, blob_ref,
      raw_object_key,
    };

    let plane = plane();
    let tid = tenant(88);
    let (domain, _) = plane
      .create_domain(tid, "loop.example", 1, 1, 1)
      .await
      .expect("domain");
    let acct = plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: domain.domain_id,
        local_part: "bot",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 4 * 1024 * 1024,
        now_ms: 1,
      })
      .await
      .expect("account");
    let raw = raw_mail("loop", b"payload");
    let rcpt = vec!["sink@ext.example".to_owned()];

    // 1. alloc_outbox_record & store_outbound_message reject hop_depth >= MAX_MAIL_HOP_DEPTH.
    let dummy_ref = blob_ref(
      1,
      &raw_object_key(tid.get(), acct.account_id, 1),
      &raw,
      Placement::Inline,
    );
    let err_alloc = plane
      .alloc_outbox_record(&OutboxReq {
        tenant_id: tid,
        domain_id: domain.domain_id,
        account_id: Some(acct.account_id),
        message_id: 1,
        envelope_from: "bot@loop.example",
        rcpt_domain: "ext.example",
        rcpt_to_li: &rcpt,
        raw_blob_ref: dummy_ref,
        trace_id: 1,
        hop_depth: MAX_MAIL_HOP_DEPTH,
        now_ms: 5,
      })
      .await;
    assert!(matches!(err_alloc, Err(Error::LoopDepthExceeded)));

    let err_store = plane
      .store_outbound_message(
        tid,
        acct.account_id,
        &OutboundMessageInput {
          envelope_from: "bot@loop.example",
          envelope_to_li: &rcpt,
          rcpt_domain: "ext.example",
          raw_eml: &raw,
          rfc_message_id: Some("<loop@loop.example>"),
          subject: Some("loop"),
          bucket_resource_id: 1,
          trace_id: 2,
          hop_depth: MAX_MAIL_HOP_DEPTH,
          now_ms: 6,
        },
      )
      .await;
    assert!(matches!(err_store, Err(Error::LoopDepthExceeded)));

    // 2. Direct MailEmailBinding::send_email propagates ctx.hop_depth + 1 and breaks at limit.
    let binding = MailEmailBinding::new(plane.clone(), tid, 1);
    let mut near_ctx = TriggerCtx::new(90);
    near_ctx.hop_depth = MAX_MAIL_HOP_DEPTH - 2;
    let ok = binding
      .send_email(
        "MAIL",
        OutboundEmailReq {
          from: "bot@loop.example".into(),
          to: "sink@ext.example".into(),
          subject: "hop".into(),
          body: b"hop-body".to_vec(),
          header_li: Vec::new(),
        },
        near_ctx,
      )
      .await
      .expect("near-limit send succeeds");
    assert_eq!(ok.accepted, 1);
    let outbox_li = plane.list_outbox(tid).await.expect("list outbox");
    assert_eq!(outbox_li.len(), 1);
    assert_eq!(outbox_li[0].hop_depth, MAX_MAIL_HOP_DEPTH - 1);

    let mut over_ctx = TriggerCtx::new(91);
    over_ctx.hop_depth = MAX_MAIL_HOP_DEPTH - 1;
    let err_bind = binding
      .send_email(
        "MAIL",
        OutboundEmailReq {
          from: "bot@loop.example".into(),
          to: "sink@ext.example".into(),
          subject: "hop2".into(),
          body: b"hop2-body".to_vec(),
          header_li: Vec::new(),
        },
        over_ctx,
      )
      .await;
    assert!(matches!(err_bind, Err(WorkerErr::LoopDepthExceeded)));
  });
}

#[test]
fn ml26_suppression_normalization_enforcement_and_unsuppress() {
  block_on(async {
    use anydb_mail_core::{
      CreateAccountReq, OutboundMessageInput, QUOTA_SCOPE_ACCOUNT, SUPPRESS_COMPLAINT,
      SUPPRESS_HARD_BOUNCE, SuppressRecipientReq, normalize_suppression_rcpt,
    };

    assert_eq!(
      normalize_suppression_rcpt("  <Alice.Smith+Promo2026@Example.COM.> ").expect("norm"),
      "alice.smith@example.com"
    );

    let plane = plane();
    let tid = tenant(99);
    let (domain, _) = plane
      .create_domain(tid, "sup.example", 1, 1, 1)
      .await
      .expect("domain");
    let mut acct1 = plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: domain.domain_id,
        local_part: "a1",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 4 * 1024 * 1024,
        now_ms: 1,
      })
      .await
      .expect("a1");
    acct1.daily_send_limit = 5;
    let acct2 = plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: domain.domain_id,
        local_part: "a2",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 4 * 1024 * 1024,
        now_ms: 1,
      })
      .await
      .expect("a2");
    {
      let mut txn = plane
        .rel()
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          anydb_mail_core::AccountRecord::TABLE,
        )
        .await
        .expect("begin a1");
      anydb_mail_core::AccountRecord::put(&mut txn, &acct1)
        .await
        .expect("put a1");
      txn.commit().await.expect("commit a1");
    }

    // Account-scoped suppression matches normalized +tag variant only for acct1.
    let saved = plane
      .suppress_recipient(&SuppressRecipientReq {
        tenant_id: tid,
        account_id: acct1.account_id,
        rcpt: "Bounce+Tag@Remote.ORG",
        reason: SUPPRESS_HARD_BOUNCE,
        detail: "550 5.1.1 user unknown",
        now_ms: 100,
      })
      .await
      .expect("suppress");
    assert_eq!(saved.rcpt_norm, "bounce@remote.org");
    assert!(
      plane
        .is_recipient_suppressed(tid, acct1.account_id, "<BOUNCE+other@remote.org>")
        .await
        .expect("suppressed")
    );
    assert!(
      !plane
        .is_recipient_suppressed(tid, acct2.account_id, "bounce@remote.org")
        .await
        .expect("other acct unaffected")
    );

    let raw = raw_mail("sup", b"body");
    let blocked_rcpt = vec!["Bounce+Newsletter@remote.org".to_owned()];
    let err1 = plane
      .store_outbound_message(
        tid,
        acct1.account_id,
        &OutboundMessageInput {
          envelope_from: "a1@sup.example",
          envelope_to_li: &blocked_rcpt,
          rcpt_domain: "remote.org",
          raw_eml: &raw,
          rfc_message_id: Some("<s1@sup.example>"),
          subject: Some("s1"),
          bucket_resource_id: 1,
          trace_id: 1,
          hop_depth: 0,
          now_ms: 110,
        },
      )
      .await;
    assert!(matches!(err1, Err(Error::Suppressed)));
    assert_eq!(
      plane
        .daily_quota_usage(tid, QUOTA_SCOPE_ACCOUNT, acct1.account_id, 110)
        .await
        .expect("suppressed send does not consume daily quota"),
      0
    );

    // Tenant-wide suppression (account_id = 0) blocks EmailBinding too.
    plane
      .suppress_recipient(&SuppressRecipientReq {
        tenant_id: tid,
        account_id: 0,
        rcpt: "complainer@isp.example",
        reason: SUPPRESS_COMPLAINT,
        detail: "arf feedback",
        now_ms: 120,
      })
      .await
      .expect("tenant-wide suppress");
    let binding = MailEmailBinding::new(plane.clone(), tid, 1);
    let err_bind = binding
      .send_email(
        "MAIL",
        OutboundEmailReq {
          from: "a2@sup.example".into(),
          to: "Complainer+Alert@isp.example".into(),
          subject: "alert".into(),
          body: b"msg".to_vec(),
          header_li: Vec::new(),
        },
        TriggerCtx::new(2),
      )
      .await;
    assert!(matches!(err_bind, Err(WorkerErr::EmailDenied(_))));

    // Unsuppress restores delivery cleanly.
    assert!(
      plane
        .unsuppress_recipient(tid, acct1.account_id, "bounce@remote.org")
        .await
        .expect("unsuppress 1")
    );
    assert!(
      !plane
        .unsuppress_recipient(tid, acct1.account_id, "bounce@remote.org")
        .await
        .expect("unsuppress 2")
    );
    plane
      .store_outbound_message(
        tid,
        acct1.account_id,
        &OutboundMessageInput {
          envelope_from: "a1@sup.example",
          envelope_to_li: &blocked_rcpt,
          rcpt_domain: "remote.org",
          raw_eml: &raw,
          rfc_message_id: Some("<s2@sup.example>"),
          subject: Some("s2"),
          bucket_resource_id: 1,
          trace_id: 2,
          hop_depth: 0,
          now_ms: 130,
        },
      )
      .await
      .expect("send succeeds after unsuppress");

    // ML13 single-pass parsed reuse stores multiple local recipients cleanly without re-parsing.
    let parsed_once = anydb_mail_core::parse_mail_raw(&raw).expect("parse once");
    let rcpt_pair = vec!["a1@sup.example".to_owned(), "a2@sup.example".to_owned()];
    let inbound_input = InboundMessageInput {
      bucket_resource_id: 1,
      envelope_from: "ext@remote.org",
      envelope_to_li: &rcpt_pair,
      rfc_message_id: "<s2@sup.example>",
      subject: "s2",
      snippet: "body",
      auth_result_mask: 0,
      raw_eml: &raw,
      now_ms: 140,
    };
    let stored1 = plane
      .store_inbound_message_parsed_with(
        tid,
        acct1.account_id,
        &ParsedInboundReq::inbox(&inbound_input, &parsed_once, &[]),
        |_, _| Ok::<(), Error>(()),
      )
      .await
      .expect("parsed reuse 1");
    let stored2 = plane
      .store_inbound_message_parsed_with(
        tid,
        acct2.account_id,
        &ParsedInboundReq::inbox(&inbound_input, &parsed_once, &[]),
        |_, _| Ok::<(), Error>(()),
      )
      .await
      .expect("parsed reuse 2");
    assert_ne!(stored1.message_id, stored2.message_id);
  });
}
