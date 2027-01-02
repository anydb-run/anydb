//! Regression tests for `GV11_23` (positive allowlist in `DkimKeyRecord::has_secret` and
//! `dkim_ensure_public_slots`) and `GV11_24` (positive allowlist in `apply_transfer_outbox_in_txn`).

use core::{
  error::Error,
  future::Future,
  hint::spin_loop,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};

use anydb_mail_core::{
  DKIM_ACTIVE, DKIM_ALG_ED25519, DKIM_EMPTY, DKIM_RETIRING, DKIM_REVOKED, DKIM_WARMUP,
  DkimKeyRecord, DkimKeyring, Error as CoreErr, MailBlobCoord, MailForwardDestRecord, MailPlane,
  OUTBOX_DELIVERED, OUTBOX_FAILED, OUTBOX_LEASED, OUTBOX_PENDING, OutboxRecord, OutboxReq,
  Placement, TransferOutboxReq, coord_blob_ref, dkim_aad, forward_outbox_dest_key,
  generate_ed25519_secret, register_mail_schemas,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_rel::{
  RelKey, RelRow, RelStaticTable, RelTxn, RowBuilder, colocated_tenant_tag_key, static_row_aad_key,
};
use anydb_spi_type::{DatabaseId, KeyspaceId, RowKeyAad, SchemaId, TenantId};
use anydb_store::KvRelEngine;

type TestResult = Result<(), Box<dyn Error>>;

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut cx = Context::from_waker(Waker::noop());
  let mut fut = pin!(fut);
  loop {
    match Pin::as_mut(&mut fut).poll(&mut cx) {
      Poll::Ready(val) => return val,
      Poll::Pending => spin_loop(),
    }
  }
}

#[test]
fn gv11_23_dkim_key_record_has_secret_uses_positive_allowlist() {
  let mut rec = DkimKeyRecord {
    domain_id: 1,
    slot: 0,
    tenant_id: 1,
    alg: DKIM_ALG_ED25519,
    generation: 1,
    state: DKIM_EMPTY,
    enc_key_ver: 1,
    enc_secret: vec![1, 2, 3],
    promoted_ms: 0,
    retire_until_ms: 0,
  };
  assert!(!rec.has_secret());

  rec.state = DKIM_REVOKED;
  assert!(!rec.has_secret());

  for unknown in [5_u8, 9, 42, u8::MAX] {
    rec.state = unknown;
    assert!(
      !rec.has_secret(),
      "unknown state {unknown} must not expose has_secret"
    );
  }

  for allowed in [DKIM_WARMUP, DKIM_ACTIVE, DKIM_RETIRING] {
    rec.state = allowed;
    assert!(
      rec.has_secret(),
      "allowed state {allowed} must return true when enc_secret is non-empty"
    );
  }

  rec.enc_secret.clear();
  rec.state = DKIM_ACTIVE;
  assert!(!rec.has_secret());
}

#[test]
fn gv11_23_dkim_ensure_public_slots_rejects_unknown_slot_state() -> TestResult {
  block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let keyring = DkimKeyring::with_key(1, [0x42_u8; 32]);
    let plane = MailPlane::new(kv.clone(), MemObjStore::new())?.with_dkim_keyring(keyring.clone());
    let tid = TenantId::new(7).ok_or("valid tenant id")?;
    let pool = plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await?;
    let (dom, _) = plane
      .create_domain(tid, "allowlist-dkim.example.", 1, pool.pool_id, 100)
      .await?;

    // Provision a valid active slot 0 first.
    let init = plane
      .dkim_ensure_public_slots(tid, dom.domain_id, &dom.domain_norm, false, 1_000)
      .await?;
    assert_eq!(init.slots.len(), 1);

    // Inject an unknown state (9) with valid encrypted material into slot 1.
    let aad = dkim_aad(tid.get(), dom.domain_id, 1, 2, 1);
    let (_seed, enc_secret) = generate_ed25519_secret(&keyring, tid.get(), 0, 1, &aad)?;
    let corrupt_slot = DkimKeyRecord {
      domain_id: dom.domain_id,
      slot: 1,
      tenant_id: tid.get(),
      alg: DKIM_ALG_ED25519,
      generation: 2,
      state: 9,
      enc_key_ver: 1,
      enc_secret,
      promoted_ms: 1_500,
      retire_until_ms: 0,
    };
    let rel = KvRelEngine::new(kv);
    register_mail_schemas(&rel);
    let mut txn = rel
      .begin(
        tid,
        DatabaseId::new(1),
        SchemaId::new(1),
        DkimKeyRecord::TABLE,
      )
      .await?;
    DkimKeyRecord::put(&mut txn, &corrupt_slot).await?;
    txn.commit().await?;

    let err = plane
      .dkim_ensure_public_slots(tid, dom.domain_id, &dom.domain_norm, true, 2_000)
      .await
      .expect_err("unknown DKIM slot state=9 must fail closed");
    assert!(matches!(err, CoreErr::InvalidRow(_)));
    Ok(())
  }))
}

#[test]
fn gv11_24_transfer_outbox_rejects_unknown_and_terminal_states() -> TestResult {
  block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let plane = MailPlane::new(kv.clone(), MemObjStore::new())?;
    let tid = TenantId::new(11).ok_or("valid tenant id")?;
    let rel = KvRelEngine::new(kv);
    register_mail_schemas(&rel);

    let rcpt = [String::from("rcpt@remote.example")];
    let blob = coord_blob_ref(
      1,
      MailBlobCoord::Forward {
        tenant_id: tid.get(),
        outbox_id: 9001,
      },
      b"raw-mail",
      Placement::Inline,
    );
    let req = OutboxReq {
      tenant_id: tid,
      domain_id: 55,
      account_id: None,
      message_id: 0,
      envelope_from: "sender@local.example",
      rcpt_domain: "remote.example",
      rcpt_to_li: &rcpt,
      raw_blob_ref: blob,
      trace_id: 123,
      hop_depth: 0,
      now_ms: 1_000,
    };
    let created = plane.create_outbox(&req).await?;

    // Valid transfer from OUTBOX_PENDING -> remains OUTBOX_PENDING on new host.
    let transferred = plane
      .transfer_outbox_in_txn(&TransferOutboxReq {
        tenant_id: tid,
        outbox_id: created.outbox_id,
        new_host_id: 22,
        now_ms: 1_100,
      })
      .await?;
    assert_eq!(transferred.state, OUTBOX_PENDING);
    assert_eq!(transferred.lease_owner_host_id, 22);

    // Valid transfer from OUTBOX_LEASED -> resets to OUTBOX_PENDING.
    let mut leased = transferred.clone();
    leased.state = OUTBOX_LEASED;
    leased.lease_until_ms = 5_000;
    {
      let mut txn = rel
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          OutboxRecord::TABLE,
        )
        .await?;
      OutboxRecord::put(&mut txn, &leased).await?;
      txn.commit().await?;
    }
    let from_leased = plane
      .transfer_outbox_in_txn(&TransferOutboxReq {
        tenant_id: tid,
        outbox_id: created.outbox_id,
        new_host_id: 33,
        now_ms: 1_200,
      })
      .await?;
    assert_eq!(from_leased.state, OUTBOX_PENDING);
    assert_eq!(from_leased.lease_owner_host_id, 33);

    // Terminal states must fail with Conflict.
    for terminal in [OUTBOX_DELIVERED, OUTBOX_FAILED] {
      let mut row = from_leased.clone();
      row.state = terminal;
      let mut txn = rel
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          OutboxRecord::TABLE,
        )
        .await?;
      OutboxRecord::put(&mut txn, &row).await?;
      txn.commit().await?;

      let err = plane
        .transfer_outbox_in_txn(&TransferOutboxReq {
          tenant_id: tid,
          outbox_id: created.outbox_id,
          new_host_id: 44,
          now_ms: 1_300,
        })
        .await
        .expect_err("terminal outbox state must reject transfer");
      assert!(matches!(err, CoreErr::Conflict));
    }

    // Corrupt/unknown state (e.g. state = 6) must fail closed and never be reset to OUTBOX_PENDING.
    let mut corrupt = from_leased.clone();
    corrupt.state = 6;
    {
      let mut txn = rel
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          OutboxRecord::TABLE,
        )
        .await?;
      OutboxRecord::put(&mut txn, &corrupt).await?;
      txn.commit().await?;
    }
    let err = plane
      .transfer_outbox_in_txn(&TransferOutboxReq {
        tenant_id: tid,
        outbox_id: created.outbox_id,
        new_host_id: 55,
        now_ms: 1_400,
      })
      .await
      .expect_err("unknown outbox state=6 must fail closed");
    assert!(matches!(err, CoreErr::InvalidRow(_)));
    let after = plane
      .get_outbox(tid, created.outbox_id)
      .await?
      .ok_or("outbox row exists")?;
    assert_eq!(after.state, 6);
    assert_eq!(after.lease_owner_host_id, 33);

    // Verify FD2_47 forward outbox dest key uses the canonical FD2_04 colocated tag layout.
    let key = forward_outbox_dest_key(tid, 777);
    let mut expected = colocated_tenant_tag_key(tid.get(), MailForwardDestRecord::TABLE, b'x');
    expected.extend_from_slice(&777_u64.to_be_bytes());
    assert_eq!(key, expected);

    // Silence unused-import warning when checking static row key helper parity.
    let rk = after.key();
    let aad_key = static_row_aad_key(
      OutboxRecord::TABLE,
      rk.shard_key().as_slice(),
      rk.to_handle().as_slice(),
    )?;
    let mut buf = Vec::new();
    after.encode(&mut RowBuilder::new_with_aad(
      &mut buf,
      RowKeyAad::new(KeyspaceId::default(), &aad_key),
    ))?;
    assert!(!buf.is_empty());
    Ok(())
  }))
}
