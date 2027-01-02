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
  MailBlobCoord, MailEventPayload, MailPlane, ObjBlobRef, Placement, attachment_object_key,
  blob_ref, coord_blob_ref, forward_object_key, placement_for_size, raw_object_key,
  worker_object_key,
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
      inline_payload: ev_payload.encode(),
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
  let encoded = payload.encode();
  assert_eq!(&encoded[..4], &MAIL_EVENT_PAYLOAD_MAGIC);
  assert_eq!(encoded[4], MAIL_EVENT_PAYLOAD_VERSION);
  assert_eq!(
    MailEventPayload::decode(&encoded).expect("full payload"),
    payload
  );

  // Removing exactly the last 3 bytes (auth_result_mask: u16 + arc_status: u8)
  // must fail closed rather than silently zeroing authentication results.
  let without_auth_fields = &encoded[..encoded.len() - 3];
  assert!(matches!(
    MailEventPayload::decode(without_auth_fields),
    Err(Error::InvalidRow(_))
  ));

  // Verify truncated MailObjReclaimEntry (missing publish_token + lease_until_ms)
  // fails closed during reclaim instead of zeroing token/lease.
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
    // Truncate the trailing 16 bytes (publish_token: u64 + lease_until_ms: u64).
    let truncated_val = full_val[..full_val.len() - 16].to_vec();
    let fence = kv.shard_fence(&kv_key).expect("fence");
    kv.write_batch(
      &[fence],
      &[WriteItem {
        key: kv_key,
        op: WriteOp::Put(truncated_val),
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
  });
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
}
