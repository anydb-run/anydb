//! Regression tests for GV6_40 (MailBlobCoord), GV7_71 (strict icode decode),
//! and FD2_26 (u32 DkimKeyRecord.enc_key_ver > u8::MAX).

use core::{
  future::Future,
  hint::spin_loop,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_mail_core::{
  DkimKeyring, Error, MAIL_EVENT_PAYLOAD_MAGIC, MAIL_EVENT_PAYLOAD_VERSION, MailAllocCategory,
  MailBlobCoord, MailEventPayload, MailPlane, ObjBlobRef, Placement, SECRET_OVERHEAD_LEN,
  attachment_object_key, blob_ref, coord_blob_ref, decrypt_secret, dkim_aad, encrypt_secret,
  forward_object_key, placement_for_size, raw_object_key, worker_object_key,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_rel_sys::{OutboxEntry, OutboxEnvelope};
use anydb_spi_kv::{KeyRange, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn, StaticTable, TableSchema};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, EngineId, SchemaId, TenantId};
use anydb_store::KvRelEngine;
use anyframe::{
  ANYFRAME_HDR_LEN, FrameSpec, INCOMPAT_CANONICAL_STRICT, decode_header, encode_frame,
};
use chunk_aead::{CENV_V2_FORMAT_VER, CENV_V2_MAGIC};

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

fn tenant(raw: u64) -> TenantId {
  TenantId::new(raw).expect("non-zero tenant")
}

#[test]
fn gv6_40_mail_blob_coord_roundtrips_and_isolates_distinct_coordinates() {
  let raw_k = raw_object_key(2, 10, 20);
  assert_eq!(
    MailBlobCoord::parse_object_key(&raw_k),
    Some(MailBlobCoord::Raw {
      tenant_id: 2,
      account_id: 10,
      message_id: 20
    })
  );
  let att_k = attachment_object_key(2, 10, 20, 3);
  assert_eq!(
    MailBlobCoord::parse_object_key(&att_k),
    Some(MailBlobCoord::Part {
      tenant_id: 2,
      account_id: 10,
      message_id: 20,
      part_idx: 3
    })
  );
  let fwd_k = forward_object_key(2, 99);
  assert_eq!(
    MailBlobCoord::parse_object_key(&fwd_k),
    Some(MailBlobCoord::Forward {
      tenant_id: 2,
      outbox_id: 99
    })
  );
  let wrk_k = worker_object_key(2, 99);
  assert_eq!(
    MailBlobCoord::parse_object_key(&wrk_k),
    Some(MailBlobCoord::Worker {
      tenant_id: 2,
      message_id: 99
    })
  );
  assert_eq!(MailBlobCoord::parse_object_key("invalid/key"), None);
  assert_eq!(MailBlobCoord::parse_object_key("mail/0/forward/99"), None);

  let b_fwd = blob_ref(1, &fwd_k, b"body", Placement::Inline);
  let b_wrk = coord_blob_ref(
    1,
    MailBlobCoord::Worker {
      tenant_id: 2,
      message_id: 99,
    },
    b"body",
    Placement::Inline,
  );
  assert_ne!(b_fwd.coord, b_wrk.coord);
  assert_eq!(
    b_fwd.coord,
    MailBlobCoord::Forward {
      tenant_id: 2,
      outbox_id: 99
    }
  );

  block_on(async {
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let plane = MailPlane::new(kv.clone(), obj.clone()).expect("plane");
    let tid = tenant(40);
    let rel = KvRelEngine::new(kv);
    const OUTBOX_SCHEMA: TableSchema = OutboxEntry::SCHEMA;
    rel.register_static_table(&OUTBOX_SCHEMA);
    rel.register_table(
      OUTBOX_SCHEMA
        .to_table_meta()
        .with_db_schema(DatabaseId::new(1), SchemaId::new(1)),
    );

    // Stage an active Table 99 event referencing Worker { message_id: 99 },
    // while Forward { outbox_id: 99 } is an unreferenced orphan awaiting reclaim.
    let wrk_obj_key = ObjKey::parse(&worker_object_key(tid.get(), 99)).expect("wrk obj key");
    obj
      .put(&wrk_obj_key, b"worker-live", PutCond::if_absent())
      .await
      .expect("put wrk");
    let fwd_obj_key = ObjKey::parse(&forward_object_key(tid.get(), 99)).expect("fwd obj key");
    obj
      .put(&fwd_obj_key, b"fwd-orphan", PutCond::if_absent())
      .await
      .expect("put fwd");
    plane
      .register_forward_reclaim(tid, 99, 10)
      .await
      .expect("register fwd reclaim");

    let ev_payload = MailEventPayload {
      message_id: 99,
      outbox_id: 0,
      account_id: 0,
      raw_blob_ref: coord_blob_ref(
        1,
        MailBlobCoord::Worker {
          tenant_id: tid.get(),
          message_id: 99,
        },
        b"worker-live",
        placement_for_size(11),
      ),
      total_size_byte: 11,
      trace_id: 1,
      hop_depth: 1,
      auth_result_mask: 0x07,
      arc_status: 1,
    };
    let ev_entry = OutboxEntry {
      next_attempt_ms: 10,
      event_id: 4001,
      tenant_id: tid.get(),
      rule_id: 1,
      hop_depth: 1,
      attempt: 1,
      payload: Vec::new(),
      truncated: false,
      enqueued_ms: 10,
      claim_owner: 0,
      claim_gen: 0,
    }
    .with_envelope(&OutboxEnvelope {
      runner_tenant_id: tid.get(),
      engine_id: EngineId::MAIL.get(),
      source_path: String::from("mail/coord.example"),
      event_kind: String::from("receive"),
      trace_id: 1,
      inline_payload: ev_payload.encode().expect("encode event payload"),
      locator: Vec::new(),
      target_module: String::from("ops"),
      target_sub_path: String::from("/"),
      target_version: None,
      max_depth: 3,
      max_attempts: 3,
      base_backoff_ms: 100,
      is_alert_rule: false,
    });
    let mut txn = rel
      .begin(
        tid,
        DatabaseId::new(1),
        SchemaId::new(1),
        sys_table_id::OUTBOX,
      )
      .await
      .expect("begin outbox");
    OutboxEntry::put(&mut txn, &ev_entry)
      .await
      .expect("put outbox");
    txn.commit().await.expect("commit");

    let rep = plane
      .reclaim_unreferenced_objects(tid)
      .await
      .expect("reclaim");
    assert_eq!(rep.deleted_obj_cnt, 1);
    assert!(matches!(obj.get(&fwd_obj_key).await, Err(ObjErr::NotFound)));
    assert_eq!(
      obj.get(&wrk_obj_key).await.expect("wrk kept").data,
      b"worker-live"
    );

    // `read_referenced_raw` resolves the tenant-scoped Worker ref and isolates cross-tenant lookups.
    assert_eq!(
      plane
        .read_referenced_raw(tid, 0, 99)
        .await
        .expect("read referenced raw"),
      b"worker-live"
    );
    let other_tid = tenant(41);
    assert!(matches!(
      plane.read_referenced_raw(other_tid, 0, 99).await,
      Err(Error::NotFound)
    ));
  });
}

#[test]
fn gv7_71_rejects_truncated_auth_bits_and_truncated_reclaim_entry() {
  let payload = MailEventPayload {
    message_id: 7,
    outbox_id: 8,
    account_id: 9,
    raw_blob_ref: ObjBlobRef {
      bucket_resource_id: 1,
      coord: MailBlobCoord::Raw {
        tenant_id: 1,
        account_id: 9,
        message_id: 7,
      },
      size_byte: 42,
      content_hash: [0x11; 32],
      placement: Placement::Inline,
    },
    total_size_byte: 42,
    trace_id: 12,
    hop_depth: 1,
    auth_result_mask: 0x0F,
    arc_status: 2,
  };
  let encoded = payload.encode().expect("encode payload");
  assert_eq!(&encoded[..4], &MAIL_EVENT_PAYLOAD_MAGIC);
  assert_eq!(encoded[4], MAIL_EVENT_PAYLOAD_VERSION);
  assert!(encoded.len() > ANYFRAME_HDR_LEN);
  let hdr = decode_header(&encoded, INCOMPAT_CANONICAL_STRICT).expect("valid AnyFrame header");
  assert_eq!(hdr.format_ver, u16::from(MAIL_EVENT_PAYLOAD_VERSION));
  assert_eq!(hdr.incompat_flags, INCOMPAT_CANONICAL_STRICT);
  assert_eq!(
    MailEventPayload::decode(&encoded).expect("full payload"),
    payload
  );

  // Unknown AnyFrame incompat_flags bit or corrupt hdr_crc / payload_crc must fail closed.
  let mut unknown_incompat = encoded.clone();
  unknown_incompat[11] |= 0x80;
  let re_crc = crc32c_of_20(&unknown_incompat[..20]);
  unknown_incompat[20..24].copy_from_slice(&re_crc.to_le_bytes());
  assert!(matches!(
    MailEventPayload::decode(&unknown_incompat),
    Err(Error::InvalidRow(_))
  ));

  let mut bad_payload_crc = encoded.clone();
  bad_payload_crc[ANYFRAME_HDR_LEN] ^= 0x01;
  assert!(matches!(
    MailEventPayload::decode(&bad_payload_crc),
    Err(Error::InvalidRow(_))
  ));

  let mut with_trailing = encoded.clone();
  with_trailing.push(0xAA);
  assert!(matches!(
    MailEventPayload::decode(&with_trailing),
    Err(Error::InvalidRow(_))
  ));

  // Even when re-wrapped in a valid AnyFrame v1 header, removing the last 3 bytes
  // (auth_result_mask + arc_status) or appending trailing icode bytes must fail decode_exact.
  let body = &encoded[ANYFRAME_HDR_LEN..];
  let spec = FrameSpec {
    magic: MAIL_EVENT_PAYLOAD_MAGIC,
    format_ver: u16::from(MAIL_EVENT_PAYLOAD_VERSION),
    checksum_alg: anyframe::ChecksumAlg::Crc32c,
    comp_alg: anyframe::CompAlg::Raw,
    enc_alg: anyframe::EncAlg::None,
    ext_hdr_words: 0,
    compat_flags: 0,
    incompat_flags: INCOMPAT_CANONICAL_STRICT,
  };
  let framed_truncated_body = encode_frame(spec, &body[..body.len() - 3]).expect("reframe trunc");
  assert!(matches!(
    MailEventPayload::decode(&framed_truncated_body),
    Err(Error::InvalidRow(_))
  ));
  let mut body_plus_extra = body.to_vec();
  body_plus_extra.push(0x00);
  let framed_extra_body = encode_frame(spec, &body_plus_extra).expect("reframe extra");
  assert!(matches!(
    MailEventPayload::decode(&framed_extra_body),
    Err(Error::InvalidRow(_))
  ));

  // Removing trailing raw bytes also fails closed.
  let without_auth_fields = &encoded[..encoded.len() - 3];
  assert!(matches!(
    MailEventPayload::decode(without_auth_fields),
    Err(Error::InvalidRow(_))
  ));

  // Verify truncated MailObjReclaimEntry (missing publish_token + lease_until_ms)
  // fails closed during reclaim instead of zeroing token/lease, even with a repaired AnyFrame CRC.
  block_on(async {
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let plane = MailPlane::new(kv.clone(), obj).expect("plane");
    let tid = tenant(71);
    plane
      .register_worker_reclaim(tid, 55, 10)
      .await
      .expect("register");

    let start = anydb_spi_rel::colocated_tenant_tag_key(
      tid.get(),
      anydb_mail_core::MessageRecord::TABLE,
      b'g',
    );
    let end = ordkey::prefix_end(&start).expect("end");
    let pairs = kv
      .scan(&KeyRange::forward(start, end, 10), None, None)
      .await
      .expect("scan");
    assert_eq!(pairs.len(), 1);
    let kv_key = pairs[0].key.clone();
    let full_val = pairs[0].val.clone();
    let reclaim_body = &full_val[ANYFRAME_HDR_LEN..];
    let reclaim_spec = FrameSpec {
      magic: *b"MLRC",
      format_ver: 1,
      checksum_alg: anyframe::ChecksumAlg::Crc32c,
      comp_alg: anyframe::CompAlg::Raw,
      enc_alg: anyframe::EncAlg::None,
      ext_hdr_words: 0,
      compat_flags: 0,
      incompat_flags: INCOMPAT_CANONICAL_STRICT,
    };
    let reframed_truncated = encode_frame(reclaim_spec, &reclaim_body[..reclaim_body.len() - 16])
      .expect("reframe truncated reclaim entry");
    let fence = kv.shard_fence(&kv_key).expect("fence");
    kv.write_batch(
      &[fence],
      &[WriteItem {
        key: kv_key.clone(),
        op: WriteOp::Put(reframed_truncated),
        cond: WriteCond::None,
      }],
      None,
    )
    .await
    .expect("overwrite truncated");

    assert!(matches!(
      plane.reclaim_unreferenced_objects(tid).await,
      Err(Error::InvalidRow(_))
    ));

    // A valid AnyFrame v1 reclaim entry carrying a mismatched tenant_id under tenant `tid` must fail closed.
    #[derive(icode::Encode)]
    struct RawReclaimEntry {
      kind: u8,
      body_kind: u8,
      tenant_id: u64,
      account_id: u64,
      message_id: u64,
      attachment_cnt: u16,
      part_idx_li: Vec<u16>,
      raw_pending: bool,
      created_ms: u64,
      publish_token: u64,
      lease_until_ms: u64,
    }
    let cross_tenant_body = icode::encode(&RawReclaimEntry {
      kind: 2,
      body_kind: 2,
      tenant_id: tid.get() + 1,
      account_id: 0,
      message_id: 55,
      attachment_cnt: 0,
      part_idx_li: Vec::new(),
      raw_pending: true,
      created_ms: 10,
      publish_token: 0,
      lease_until_ms: 0,
    });
    let cross_tenant_frame =
      encode_frame(reclaim_spec, &cross_tenant_body).expect("reframe cross tenant");
    kv.write_batch(
      &[fence],
      &[WriteItem {
        key: kv_key,
        op: WriteOp::Put(cross_tenant_frame),
        cond: WriteCond::None,
      }],
      None,
    )
    .await
    .expect("overwrite cross tenant");

    assert!(matches!(
      plane.reclaim_unreferenced_objects(tid).await,
      Err(Error::InvalidRow("mail reclaim entry tenant mismatch"))
    ));
  });
}

fn crc32c_of_20(hdr_prefix: &[u8]) -> u32 {
  let mut tmp = [0_u8; ANYFRAME_HDR_LEN];
  tmp[..20].copy_from_slice(hdr_prefix);
  let frame = encode_frame(
    FrameSpec {
      magic: [tmp[0], tmp[1], tmp[2], tmp[3]],
      format_ver: u16::from_le_bytes([tmp[4], tmp[5]]),
      checksum_alg: anyframe::ChecksumAlg::Crc32c,
      comp_alg: anyframe::CompAlg::Raw,
      enc_alg: anyframe::EncAlg::None,
      ext_hdr_words: 0,
      compat_flags: u16::from_le_bytes([tmp[8], tmp[9]]),
      incompat_flags: u16::from_le_bytes([tmp[10], tmp[11]]),
    },
    &[],
  );
  if let Ok(bytes) = frame {
    u32::from_le_bytes([bytes[20], bytes[21], bytes[22], bytes[23]])
  } else {
    0
  }
}

#[test]
fn fd2_26_dkim_key_record_supports_u32_enc_key_ver_above_u8_max() {
  block_on(async {
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let high_ver = 300_u32;
    let keyring = DkimKeyring::with_key(high_ver, [0x77_u8; 32]);
    let plane = MailPlane::new(kv, obj)
      .expect("plane")
      .with_dkim_keyring(keyring);
    let tid = tenant(26);
    let pool = plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await
      .expect("pool");
    let (domain, _) = plane
      .create_domain(tid, "fd2-26.example", 0, pool.pool_id, 1)
      .await
      .expect("domain");

    let rotated = plane
      .dkim_rotate_immediate(tid, domain.domain_id, 10)
      .await
      .expect("rotate with enc_key_ver=300");
    assert_eq!(rotated.enc_key_ver, high_ver);
    assert_eq!(&rotated.enc_secret[..4], CENV_V2_MAGIC);
    assert_eq!(rotated.enc_secret[4], CENV_V2_FORMAT_VER);
    assert_eq!(rotated.enc_secret.len(), 256 + SECRET_OVERHEAD_LEN);
    let exported = plane
      .dkim_export_rsa_secret(tid, domain.domain_id, rotated.slot)
      .await
      .expect("export rsa secret");
    assert_eq!(exported.len(), 256);

    let ensured = plane
      .dkim_ensure_public_slots(tid, domain.domain_id, &domain.domain_norm, false, 20)
      .await
      .expect("ensure public slots");
    assert!(!ensured.created);
    assert_eq!(ensured.slots.len(), 1);
    assert!(ensured.slots[0].txt.starts_with("v=DKIM1; k=rsa; p="));

    let msg_id = plane
      .alloc_id(MailAllocCategory::Message)
      .await
      .expect("alloc");
    assert!(msg_id > 0);
  });

  // Verify CENV v2 roundtrip at u32::MAX key version and tamper rejection across header/KWP/tag.
  let max_ver = u32::MAX;
  let ring = DkimKeyring::with_key(max_ver, [0x9A_u8; 32]);
  let aad = dkim_aad(7, 8, 1, 9, max_ver);
  let sealed = encrypt_secret(&ring, 7, 3, max_ver, &aad, b"cenv-v2-dkim-secret").expect("seal");
  assert_eq!(&sealed[..4], CENV_V2_MAGIC);
  assert_eq!(sealed[4], CENV_V2_FORMAT_VER);
  assert_eq!(
    sealed.len(),
    b"cenv-v2-dkim-secret".len() + SECRET_OVERHEAD_LEN
  );
  assert_eq!(
    decrypt_secret(&ring, 7, 3, max_ver, &aad, &sealed)
      .expect("open")
      .as_slice(),
    b"cenv-v2-dkim-secret"
  );
  assert!(matches!(
    decrypt_secret(&ring, 8, 3, max_ver, &aad, &sealed),
    Err(Error::Crypto)
  ));
  assert!(matches!(
    decrypt_secret(&ring, 7, 4, max_ver, &aad, &sealed),
    Err(Error::Crypto)
  ));
  for pos in [0, 4, 8, 20, 30, sealed.len() - 1] {
    let mut bad = sealed.clone();
    bad[pos] ^= 0x80;
    assert!(matches!(
      decrypt_secret(&ring, 7, 3, max_ver, &aad, &bad),
      Err(Error::Crypto)
    ));
  }
}

#[test]
fn gv9_06_truncated_mail_event_uses_locator_and_ignores_other_engine_magic() {
  block_on(async {
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let plane = MailPlane::new(kv.clone(), obj.clone()).expect("plane");
    let tid = tenant(42);

    let msg_keep = plane
      .alloc_id(MailAllocCategory::Message)
      .await
      .expect("alloc keep");
    let msg_free = plane
      .alloc_id(MailAllocCategory::Message)
      .await
      .expect("alloc free");
    let keep_key = ObjKey::parse(&worker_object_key(tid.get(), msg_keep)).expect("keep key");
    let free_key = ObjKey::parse(&worker_object_key(tid.get(), msg_free)).expect("free key");
    obj
      .put(&keep_key, b"truncated-event-keep", PutCond::if_absent())
      .await
      .expect("put keep");
    obj
      .put(&free_key, b"unreferenced-free", PutCond::if_absent())
      .await
      .expect("put free");
    plane
      .register_worker_reclaim(tid, msg_keep, 10)
      .await
      .expect("register keep");
    plane
      .register_worker_reclaim(tid, msg_free, 10)
      .await
      .expect("register free");

    let rel = KvRelEngine::new(kv);
    rel.register_static_table(&OutboxEntry::SCHEMA);
    rel.register_table(
      OutboxEntry::SCHEMA
        .to_table_meta()
        .with_db_schema(DatabaseId::new(1), SchemaId::new(1)),
    );

    // Non-MAIL engine row carrying `MLEP` bytes in inline_payload must be ignored, not sniffed.
    let s3_magic_collision = OutboxEntry {
      next_attempt_ms: 10,
      event_id: 9101,
      tenant_id: tid.get(),
      rule_id: 1,
      hop_depth: 1,
      attempt: 1,
      payload: Vec::new(),
      truncated: false,
      enqueued_ms: 10,
      claim_owner: 0,
      claim_gen: 0,
    }
    .with_envelope(&OutboxEnvelope {
      runner_tenant_id: tid.get(),
      engine_id: EngineId::S3.get(),
      source_path: String::from("s3/bucket/key"),
      event_kind: String::from("put"),
      trace_id: 1,
      inline_payload: b"MLEP\x01\xFFcorrupt-if-mail".to_vec(),
      locator: Vec::new(),
      target_module: String::from("ops"),
      target_sub_path: String::from("/"),
      target_version: None,
      max_depth: 3,
      max_attempts: 3,
      base_backoff_ms: 100,
      is_alert_rule: false,
    });

    // Truncated MAIL OutboxEntry carrying coordinate locator must keep `msg_keep` alive without
    // blocking reclamation of `msg_free`.
    let keep_coord = MailBlobCoord::Worker {
      tenant_id: tid.get(),
      message_id: msg_keep,
    };
    let truncated_mail_entry = OutboxEntry {
      next_attempt_ms: 10,
      event_id: 9102,
      tenant_id: tid.get(),
      rule_id: 1,
      hop_depth: 1,
      attempt: 1,
      payload: Vec::new(),
      truncated: true,
      enqueued_ms: 10,
      claim_owner: 0,
      claim_gen: 0,
    }
    .with_envelope(&OutboxEnvelope {
      runner_tenant_id: tid.get(),
      engine_id: EngineId::MAIL.get(),
      source_path: String::from("mail/truncated.example"),
      event_kind: String::from("receive"),
      trace_id: 2,
      inline_payload: Vec::new(),
      locator: icode::encode(&keep_coord),
      target_module: String::from("ops"),
      target_sub_path: String::from("/"),
      target_version: None,
      max_depth: 3,
      max_attempts: 3,
      base_backoff_ms: 100,
      is_alert_rule: false,
    });

    let mut txn = rel
      .begin(
        tid,
        DatabaseId::new(1),
        SchemaId::new(1),
        sys_table_id::OUTBOX,
      )
      .await
      .expect("begin outbox");
    OutboxEntry::put(&mut txn, &s3_magic_collision)
      .await
      .expect("put s3 row");
    OutboxEntry::put(&mut txn, &truncated_mail_entry)
      .await
      .expect("put mail truncated row");
    txn.commit().await.expect("commit");

    let rep = plane
      .reclaim_unreferenced_objects(tid)
      .await
      .expect("reclaim with truncated locator");
    assert_eq!(rep.deleted_obj_cnt, 1);
    assert!(matches!(obj.get(&free_key).await, Err(ObjErr::NotFound)));
    assert_eq!(
      obj.get(&keep_key).await.expect("keep retained").data,
      b"truncated-event-keep"
    );

    // Truncated MAIL OutboxEntry with empty locator must still fail closed.
    let missing_loc_entry = OutboxEntry {
      next_attempt_ms: 11,
      event_id: 9103,
      tenant_id: tid.get(),
      rule_id: 1,
      hop_depth: 1,
      attempt: 1,
      payload: Vec::new(),
      truncated: true,
      enqueued_ms: 11,
      claim_owner: 0,
      claim_gen: 0,
    }
    .with_envelope(&OutboxEnvelope {
      runner_tenant_id: tid.get(),
      engine_id: EngineId::MAIL.get(),
      source_path: String::from("mail/missing-locator.example"),
      event_kind: String::from("receive"),
      trace_id: 3,
      inline_payload: Vec::new(),
      locator: Vec::new(),
      target_module: String::from("ops"),
      target_sub_path: String::from("/"),
      target_version: None,
      max_depth: 3,
      max_attempts: 3,
      base_backoff_ms: 100,
      is_alert_rule: false,
    });
    let mut txn2 = rel
      .begin(
        tid,
        DatabaseId::new(1),
        SchemaId::new(1),
        sys_table_id::OUTBOX,
      )
      .await
      .expect("begin outbox 2");
    OutboxEntry::put(&mut txn2, &missing_loc_entry)
      .await
      .expect("put missing loc");
    txn2.commit().await.expect("commit 2");

    assert!(matches!(
      plane.reclaim_unreferenced_objects(tid).await,
      Err(Error::InvalidRow(_))
    ));
  });
}
