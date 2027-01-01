//! Unit tests for `WorkerSecretKeyring`, AEAD scope binding, `WorkerSecretCache` KV/CDC refresh,
//! multi-version rotation, deletion invalidation, and secret-free diagnostics (`SO1_05`).

use core::{
  future::Future,
  hint::spin_loop,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::error::Error as StdError;

use anydb_mock_kv::MemKvStore;
use anydb_rel_sys::{WorkerSecretRow, WorkerSecretRowKey};
use anydb_spi_kv::{CdcCursor, KvStore, KvTxn, WriteCond};
use anydb_spi_rel::{RelKey, RelRow, RowBuilder, RowKeyAad, row_key};
use anydb_spi_type::{KeyspaceId, TenantId};
use anydb_spi_worker::{FnPath, WorkerBundle, WorkerChunk, WorkerChunkKind, WorkerQuota};
use anydb_worker_host::{
  WorkerSecretCache, WorkerSecretKeyring, open_worker_secret, seal_worker_secret,
};

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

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

fn sample_bundle(tid: u64, module: &str) -> TestResult<WorkerBundle> {
  let tenant_id = TenantId::new(tid).ok_or("tenant id must be non-zero")?;
  let path = FnPath::parse_single(tenant_id, module, Some("ver1"))?;
  Ok(WorkerBundle {
    path,
    compat_date: Box::from("2026-01-01"),
    compat_flag_li: Vec::new(),
    entry: Box::from("index.js"),
    chunk_li: vec![WorkerChunk {
      path: Box::from("index.js"),
      kind: WorkerChunkKind::Esm,
      data: b"export default {};".to_vec(),
    }],
    db_binding_li: Vec::new(),
    bucket_binding_li: Vec::new(),
    email_binding_li: Vec::new(),
    valkey_binding_li: Vec::new(),
    env_var_li: vec![(Box::from("PUBLIC_VAR"), Box::from("public-val"))],
    quota: WorkerQuota::default(),
  })
}

async fn put_secret_row(kv: &MemKvStore, row: &WorkerSecretRow) -> TestResult {
  let key = row.key();
  let kv_key = row_key(
    true,
    &row.tenant_id.to_be_bytes(),
    WorkerSecretRow::TABLE,
    key.to_handle().as_slice(),
  )?
  .into_vec();
  let fence = kv.shard_fence(&kv_key)?;
  let mut val = Vec::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
  row.encode(&mut RowBuilder::new_with_aad(&mut val, aad))?;
  let mut txn = kv.begin(None).await?;
  txn.put_cond(kv_key, val, WriteCond::None)?;
  txn.commit(&[fence], None).await?;
  Ok(())
}

async fn delete_secret_row(kv: &MemKvStore, key: &WorkerSecretRowKey) -> TestResult {
  let kv_key = row_key(
    true,
    &key.tenant_id.to_be_bytes(),
    WorkerSecretRow::TABLE,
    key.to_handle().as_slice(),
  )?
  .into_vec();
  let fence = kv.shard_fence(&kv_key)?;
  let mut txn = kv.begin(None).await?;
  txn.delete(kv_key)?;
  txn.commit(&[fence], None).await?;
  Ok(())
}

#[test]
fn secret_envelope_rotation_aad_binding_and_redacted_debug() -> TestResult {
  let mut ring = WorkerSecretKeyring::from_single(1, [0x11_u8; 32])?;
  let (kv1, ct1) = seal_worker_secret(&ring, 7, "ops", "CF_TOKEN", b"plain-v1-secret")?;
  assert_eq!(kv1, 1);

  ring.insert(2, [0x22_u8; 32])?;
  let (kv2, ct2) = seal_worker_secret(&ring, 7, "ops", "ALIYUN_SECRET", b"plain-v2-secret")?;
  assert_eq!(kv2, 2);

  let row1 = WorkerSecretRow {
    tenant_id: 7,
    worker_name: String::from("ops"),
    secret_key: String::from("CF_TOKEN"),
    ciphertext: ct1.clone(),
    key_ver: 1,
    updated_ms: 100,
  };
  let row2 = WorkerSecretRow {
    tenant_id: 7,
    worker_name: String::from("ops"),
    secret_key: String::from("ALIYUN_SECRET"),
    ciphertext: ct2,
    key_ver: 2,
    updated_ms: 200,
  };
  assert_eq!(&*open_worker_secret(&ring, &row1)?, "plain-v1-secret");
  assert_eq!(&*open_worker_secret(&ring, &row2)?, "plain-v2-secret");

  // Debug formatting never prints key material or plaintext secrets.
  let ring_dbg = format!("{ring:?}");
  assert!(!ring_dbg.contains("11"));
  assert!(!ring_dbg.contains("22"));

  // Cross-tenant, cross-worker, cross-key, or tampered key_ver must fail closed without leakage.
  for tampered in [
    WorkerSecretRow {
      tenant_id: 8,
      ..row1.clone()
    },
    WorkerSecretRow {
      worker_name: String::from("other"),
      ..row1.clone()
    },
    WorkerSecretRow {
      secret_key: String::from("OTHER_KEY"),
      ..row1.clone()
    },
    WorkerSecretRow { key_ver: 2, ..row1 },
  ] {
    let Err(err) = open_worker_secret(&ring, &tampered) else {
      return Err("tampered scope must fail".into());
    };
    let err = err.to_string();
    assert!(!err.contains("plain-v1-secret"));
  }
  Ok(())
}

#[test]
fn secret_cache_kv_and_cdc_rotation_isolation_and_deletion() -> TestResult {
  block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let t7 = TenantId::new(7).ok_or("tenant id must be non-zero")?;
    let _t8 = TenantId::new(8).ok_or("tenant id must be non-zero")?;
    let mut ring = WorkerSecretKeyring::from_single(1, [0x44_u8; 32])?;

    let (_, ct_t7_v1) = seal_worker_secret(&ring, 7, "ops", "CF_TOKEN", b"cf-secret-1")?;
    let (_, ct_t8) = seal_worker_secret(&ring, 8, "ops", "CF_TOKEN", b"t8-secret")?;

    put_secret_row(
      &kv,
      &WorkerSecretRow {
        tenant_id: 7,
        worker_name: String::from("ops"),
        secret_key: String::from("CF_TOKEN"),
        ciphertext: ct_t7_v1,
        key_ver: 1,
        updated_ms: 10,
      },
    )
    .await?;
    put_secret_row(
      &kv,
      &WorkerSecretRow {
        tenant_id: 8,
        worker_name: String::from("ops"),
        secret_key: String::from("CF_TOKEN"),
        ciphertext: ct_t8,
        key_ver: 1,
        updated_ms: 11,
      },
    )
    .await?;

    let mut cache = WorkerSecretCache::new();
    assert!(cache.refresh_worker_from_kv(&kv, t7, "ops", &ring).await?);
    assert!(cache.is_loaded(t7, "ops"));
    // Second unchanged refresh must not report spurious changes.
    assert!(!cache.refresh_worker_from_kv(&kv, t7, "ops", &ring).await?);

    // Tenant 8 secrets remain isolated and unseen in tenant 7 bundle.
    let mut b7 = sample_bundle(7, "ops")?;
    cache.inject_into_bundle(&mut b7)?;
    assert_eq!(
      b7.env_var_li,
      vec![
        (Box::from("PUBLIC_VAR"), Box::from("public-val")),
        (Box::from("CF_TOKEN"), Box::from("cf-secret-1")),
      ]
    );
    let mut b8 = sample_bundle(8, "ops")?;
    cache.inject_into_bundle(&mut b8)?;
    assert_eq!(
      b8.env_var_li,
      vec![(Box::from("PUBLIC_VAR"), Box::from("public-val"))]
    );

    // Plaintext env_var_li colliding with a secret fails closed.
    let mut clash = sample_bundle(7, "ops")?;
    clash
      .env_var_li
      .push((Box::from("CF_TOKEN"), Box::from("plaintext-override")));
    assert!(cache.inject_into_bundle(&mut clash).is_err());

    // Advance CDC cursor past initial writes, then rotate master key + secret and push via CDC.
    let _ = cache.poll_cdc_once(&kv, &ring).await?;
    assert_ne!(cache.cdc_cursor(), CdcCursor::ZERO);

    ring.insert(2, [0x55_u8; 32])?;
    let (_, ct_t7_v2) = seal_worker_secret(&ring, 7, "ops", "CF_TOKEN", b"cf-secret-2")?;
    put_secret_row(
      &kv,
      &WorkerSecretRow {
        tenant_id: 7,
        worker_name: String::from("ops"),
        secret_key: String::from("CF_TOKEN"),
        ciphertext: ct_t7_v2,
        key_ver: 2,
        updated_ms: 20,
      },
    )
    .await?;

    let changed = cache.poll_cdc_once(&kv, &ring).await?;
    assert_eq!(changed, vec![(t7, Box::from("ops"))]);

    let mut b7_rot = sample_bundle(7, "ops")?;
    cache.inject_into_bundle(&mut b7_rot)?;
    assert_eq!(
      b7_rot.env_var_li,
      vec![
        (Box::from("PUBLIC_VAR"), Box::from("public-val")),
        (Box::from("CF_TOKEN"), Box::from("cf-secret-2")),
      ]
    );

    // Delete secret and observe immediate CDC invalidation.
    delete_secret_row(
      &kv,
      &WorkerSecretRowKey {
        tenant_id: 7,
        worker_name: String::from("ops"),
        secret_key: String::from("CF_TOKEN"),
      },
    )
    .await?;
    let deleted = cache.poll_cdc_once(&kv, &ring).await?;
    assert_eq!(deleted, vec![(t7, Box::from("ops"))]);

    let mut b7_del = sample_bundle(7, "ops")?;
    cache.inject_into_bundle(&mut b7_del)?;
    assert_eq!(
      b7_del.env_var_li,
      vec![(Box::from("PUBLIC_VAR"), Box::from("public-val"))]
    );
    Ok::<(), Box<dyn StdError>>(())
  }))
}
