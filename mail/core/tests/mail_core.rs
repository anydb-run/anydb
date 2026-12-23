//! Integration tests for the mail control plane.

use core::{
  future::Future,
  hint::spin_loop,
  task::{Context, Poll, Waker},
};
use std::net::Ipv6Addr;

use anydb_mail_core::{
  AttachmentInput, DKIM_ACTIVE, DKIM_EMPTY, DKIM_RETIRING, DKIM_REVOKED, DKIM_WARMUP,
  DnsRecordCols, EmailHostAdapter, Error, HostIpRecord, InboundMessageInput, MAIL_SCHEMA_LI,
  MailEmailBinding, MailEngineAdapter, MailPlane, ObjBlobRef, Placement, RSA_PQ_SECRET_LEN,
  SCOPE_PLATFORM_DEFAULT, SCOPE_TENANT_GLOBAL, SECRET_OVERHEAD_LEN, V6LeaseRecord,
  VERIFY_PENDING, VERIFY_VERIFIED, decrypt_rsa_secret, decrypt_secret, dkim_aad, dkim_key_seed,
  encrypt_secret, placement_for_size, raw_object_key, read_dns_records_for_owner,
  schema_to_table_meta,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_rel_sys::TriggerErrorRecord;
use anydb_spi_obj::{ObjKey, ObjStore};
use anydb_spi_rel::{
  Handle, RelCatalog, RelRow, RelTxn, RowBuilder, RowBytes, ShardKey, StaticTable, TableSchema,
};
use anydb_spi_tenant::{EngineAdapterSpi, EngineHub, TriggerCtx, sys_table_id};
use anydb_spi_type::{DatabaseId, Datum, EngineId, SchemaId, TableId};
use anydb_spi_worker::{EmailBinding, EmailBindingSpec, OutboundEmailReq, WorkerErr};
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
  MailPlane::new(MemKvStore::new(), MemObjStore::new()).expect("mail plane")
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
    assert_eq!(warm0.enc_secret.len(), 284);
    let plain = plane
      .dkim_export_rsa_secret(tenant_id, domain.domain_id, 0)
      .await
      .expect("decrypt");
    assert_eq!(plain.len(), RSA_PQ_SECRET_LEN);
    let active0 = plane
      .dkim_promote(tenant_id, domain.domain_id, 0, 2_000)
      .await
      .expect("promote slot 0");
    assert_eq!(active0.state, DKIM_ACTIVE);
    let warm1 = plane
      .dkim_begin_rotation(tenant_id, domain.domain_id, 3_000)
      .await
      .expect("warm slot 1");
    assert_eq!(warm1.slot, 1);
    assert_eq!(warm1.generation, 2);
    let active1 = plane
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
    assert_eq!(export.len(), RSA_PQ_SECRET_LEN);
  });
}

#[test]
fn dkim_secret_tag_and_aad_are_verified() {
  let seed = [7u8; 32];
  let aad = dkim_aad(1, 2, 0, 3, 1);
  let encrypted = encrypt_secret(&seed, &aad, b"secret material").expect("encrypt");
  assert_eq!(
    encrypted.len(),
    b"secret material".len() + SECRET_OVERHEAD_LEN
  );
  let plain = decrypt_secret(&seed, &aad, &encrypted).expect("decrypt");
  assert_eq!(plain, b"secret material");
  let mut tampered = encrypted.clone();
  let last = tampered.len() - 1;
  tampered[last] ^= 0x80;
  assert!(matches!(
    decrypt_secret(&seed, &aad, &tampered),
    Err(Error::Crypto)
  ));
  let wrong_aad = dkim_aad(1, 2, 1, 3, 1);
  assert!(decrypt_rsa_secret(&seed, &wrong_aad, &encrypted).is_err());
  let _ = dkim_key_seed(&aad);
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
    assert_eq!(message.total_size_byte, expected_size);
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
    assert_eq!(updated.next_uid, 2);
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
    assert_eq!(MAIL_SCHEMA_LI.len(), 15);
    assert!(plane.rel().static_schema(sys_table_id::MAIL_CNAME_BASE).is_some());
    for table_raw in 32u64..=44 {
      let table = TableId::new(table_raw);
      assert!(plane.rel().static_schema(table).is_some());
    }
    assert!(plane.rel().static_schema(sys_table_id::MAIL_ALLOC).is_some());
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
    assert_eq!(EngineId::MAIL.get(), 9);
    assert!(
      <MailEngineAdapter as EngineAdapterSpi>::validate_resource_name("mail.example").is_ok()
    );
    assert!(<MailEngineAdapter as EngineAdapterSpi>::validate_resource_name("bad_name").is_err());
    assert!(<MailEngineAdapter as EngineAdapterSpi>::parse_config(b"").is_err());
    assert!(<MailEngineAdapter as EngineAdapterSpi>::parse_config(b"v1").is_ok());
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
      .create_cname_base(t_root, "cname.example.com", SCOPE_PLATFORM_DEFAULT, true, 10)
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
    p.rel().register_table(schema_to_table_meta(&DNS_RECORD_SCHEMA));
    let cols = DnsRecordCols::from_catalog(p.rel()).expect("dns cols");
    let mut txn = p
      .rel()
      .begin(t2, DatabaseId::new(1), SchemaId::new(1), sys_table_id::DNS_RECORD)
      .await
      .expect("begin dns");
    let handle = Handle::from_i64(55);
    let mut val = Vec::new();
    let mut b = RowBuilder::new(&mut val);
    b.start_row(7);
    b.push_col(cols.record_id, Datum::Uint8(55));
    b.push_col(cols.tenant_id, Datum::Uint8(t2.get()));
    b.push_col(cols.zone_id, Datum::Uint8(10));
    b.push_col(cols.owner_norm, Datum::Text("_spf.example.com"));
    b.push_col(cols.rtype, Datum::Uint2(16));
    b.push_col(cols.ttl, Datum::Uint4(300));
    b.push_col(cols.rdata_wire, Datum::Bytea(b"v=spf1 -all"));
    txn
      .insert(
        sys_table_id::DNS_RECORD,
        &ShardKey::from_u64(t2.get()),
        RowBytes::new(handle.as_slice(), &val),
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
  });
}
