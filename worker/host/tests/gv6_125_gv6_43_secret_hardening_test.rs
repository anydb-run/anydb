//! Regression tests for `GV6_43` (length-prefixed secret AAD and exact ciphertext comparison)
//! and `GV6_125` (poison CDC row quarantine, cursor advance, and isolate eviction).

use core::{
  future::Future,
  hint::spin_loop,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::error::Error as StdError;

use anydb_mock_kv::MemKvStore;
use anydb_rel_sys::WorkerSecretRow;
use anydb_spi_kv::{CdcCursor, KvStore, KvTxn, WriteCond};
use anydb_spi_rel::{RelKey, RelRow, RowBuilder, RowKeyAad, row_key};
use anydb_spi_type::{KeyspaceId, TenantId};
use anydb_spi_worker::{FnPath, WorkerBundle, WorkerChunk, WorkerChunkKind, WorkerQuota};
use anydb_worker_host::{
  WorkerSecretCache, WorkerSecretKeyring, open_worker_secret, seal_worker_secret,
  worker_secret_scope_key,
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
    env_var_li: Vec::new(),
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

#[test]
fn gv6_43_length_prefixed_scope_key_prevents_nul_boundary_ambiguity() -> TestResult {
  let scope_a = worker_secret_scope_key("a\0b", "c")?;
  let scope_b = worker_secret_scope_key("a", "b\0c")?;
  assert_ne!(scope_a, scope_b);

  let ring = WorkerSecretKeyring::from_single(1, [0x33_u8; 32])?;
  let (_, ct) = seal_worker_secret(&ring, 7, "a\0b", "c", b"top-secret")?;
  let mismatched = WorkerSecretRow {
    tenant_id: 7,
    worker_name: String::from("a"),
    secret_key: String::from("b\0c"),
    ciphertext: ct,
    key_ver: 1,
    updated_ms: 100,
  };
  assert!(open_worker_secret(&ring, &mismatched).is_err());
  Ok(())
}

#[test]
fn gv6_43_exact_ciphertext_comparison_detects_rotation_with_same_ver_and_ts() -> TestResult {
  block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let t7 = TenantId::new(7).ok_or("tenant id must be non-zero")?;
    let ring = WorkerSecretKeyring::from_single(1, [0x21_u8; 32])?;

    let (_, ct1) = seal_worker_secret(&ring, 7, "ops", "API_KEY", b"secret-one")?;
    put_secret_row(
      &kv,
      &WorkerSecretRow {
        tenant_id: 7,
        worker_name: String::from("ops"),
        secret_key: String::from("API_KEY"),
        ciphertext: ct1,
        key_ver: 1,
        updated_ms: 100,
      },
    )
    .await?;

    let mut cache = WorkerSecretCache::new();
    assert!(cache.refresh_worker_from_kv(&kv, t7, "ops", &ring).await?);
    assert!(!cache.refresh_worker_from_kv(&kv, t7, "ops", &ring).await?);

    // Re-seal a different secret with identical key_ver and updated_ms.
    let (_, ct2) = seal_worker_secret(&ring, 7, "ops", "API_KEY", b"secret-two")?;
    put_secret_row(
      &kv,
      &WorkerSecretRow {
        tenant_id: 7,
        worker_name: String::from("ops"),
        secret_key: String::from("API_KEY"),
        ciphertext: ct2,
        key_ver: 1,
        updated_ms: 100,
      },
    )
    .await?;

    assert!(cache.refresh_worker_from_kv(&kv, t7, "ops", &ring).await?);
    let mut bundle = sample_bundle(7, "ops")?;
    cache.inject_into_bundle(&mut bundle)?;
    assert_eq!(
      bundle.env_var_li,
      vec![(Box::from("API_KEY"), Box::from("secret-two"))]
    );
    Ok::<(), Box<dyn StdError>>(())
  }))
}

#[test]
fn gv6_125_poison_cdc_row_quarantines_only_affected_worker_and_advances_cursor() -> TestResult {
  block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let t7 = TenantId::new(7).ok_or("tenant id must be non-zero")?;
    let t8 = TenantId::new(8).ok_or("tenant id must be non-zero")?;

    let mut writer_ring = WorkerSecretKeyring::from_single(1, [0x44_u8; 32])?;
    writer_ring.insert(2, [0x55_u8; 32])?;
    let reader_ring_v1 = WorkerSecretKeyring::from_single(1, [0x44_u8; 32])?;

    let (_, ct_t7_v1) = seal_worker_secret(&reader_ring_v1, 7, "ops", "K", b"t7-old")?;
    let (_, ct_t8_v1) = seal_worker_secret(&reader_ring_v1, 8, "api", "K", b"t8-old")?;
    put_secret_row(
      &kv,
      &WorkerSecretRow {
        tenant_id: 7,
        worker_name: String::from("ops"),
        secret_key: String::from("K"),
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
        worker_name: String::from("api"),
        secret_key: String::from("K"),
        ciphertext: ct_t8_v1,
        key_ver: 1,
        updated_ms: 11,
      },
    )
    .await?;

    let mut cache = WorkerSecretCache::new();
    assert!(
      cache
        .refresh_worker_from_kv(&kv, t7, "ops", &reader_ring_v1)
        .await?
    );
    assert!(
      cache
        .refresh_worker_from_kv(&kv, t8, "api", &reader_ring_v1)
        .await?
    );
    let _ = cache.poll_cdc_once(&kv, &reader_ring_v1).await?;
    let cursor_before = cache.cdc_cursor();
    assert_ne!(cursor_before, CdcCursor::ZERO);

    // Tenant 7 writes a secret sealed with key_ver=2 (unknown to reader_ring_v1),
    // followed by a valid update for Tenant 8 in the same CDC batch.
    let (_, ct_t7_v2) = seal_worker_secret(&writer_ring, 7, "ops", "K", b"t7-new-v2")?;
    let (_, ct_t8_v2) = seal_worker_secret(&reader_ring_v1, 8, "api", "K", b"t8-new-v1")?;
    put_secret_row(
      &kv,
      &WorkerSecretRow {
        tenant_id: 7,
        worker_name: String::from("ops"),
        secret_key: String::from("K"),
        ciphertext: ct_t7_v2,
        key_ver: 2,
        updated_ms: 20,
      },
    )
    .await?;
    put_secret_row(
      &kv,
      &WorkerSecretRow {
        tenant_id: 8,
        worker_name: String::from("api"),
        secret_key: String::from("K"),
        ciphertext: ct_t8_v2,
        key_ver: 1,
        updated_ms: 21,
      },
    )
    .await?;

    let changed = cache.poll_cdc_once(&kv, &reader_ring_v1).await?;
    // Both t7 (for isolate eviction!) and t8 (valid update) must be reported.
    assert!(changed.contains(&(t7, Box::from("ops"))));
    assert!(changed.contains(&(t8, Box::from("api"))));
    // Cursor advanced past the poison row without stalling Tenant 8.
    assert_ne!(cache.cdc_cursor(), cursor_before);

    // Tenant 7 is quarantined and fails closed (never serves stale `t7-old` or empty secrets).
    assert!(cache.is_quarantined(t7, "ops"));
    assert!(!cache.is_loaded(t7, "ops"));
    let mut b7 = sample_bundle(7, "ops")?;
    assert!(cache.inject_into_bundle(&mut b7).is_err());

    // Tenant 8 received its rotated secret cleanly.
    assert!(!cache.is_quarantined(t8, "api"));
    let mut b8 = sample_bundle(8, "api")?;
    cache.inject_into_bundle(&mut b8)?;
    assert_eq!(
      b8.env_var_li,
      vec![(Box::from("K"), Box::from("t8-new-v1"))]
    );

    // Once the reader keyring catches up to key_ver=2, refresh clears quarantine.
    assert!(
      cache
        .refresh_worker_from_kv(&kv, t7, "ops", &writer_ring)
        .await?
    );
    assert!(!cache.is_quarantined(t7, "ops"));
    assert!(cache.is_loaded(t7, "ops"));
    let mut b7_ok = sample_bundle(7, "ops")?;
    cache.inject_into_bundle(&mut b7_ok)?;
    assert_eq!(
      b7_ok.env_var_li,
      vec![(Box::from("K"), Box::from("t7-new-v2"))]
    );
    Ok::<(), Box<dyn StdError>>(())
  }))
}

#[test]
fn gv6_125_corrupt_cdc_key_handle_quarantines_without_head_of_line_blocking() -> TestResult {
  block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let t7 = TenantId::new(7).ok_or("tenant id must be non-zero")?;
    let t8 = TenantId::new(8).ok_or("tenant id must be non-zero")?;
    let ring = WorkerSecretKeyring::from_single(1, [0x66_u8; 32])?;

    let (_, ct_t7) = seal_worker_secret(&ring, 7, "ops", "K", b"t7-initial")?;
    let (_, ct_t8) = seal_worker_secret(&ring, 8, "api", "K", b"t8-initial")?;
    put_secret_row(
      &kv,
      &WorkerSecretRow {
        tenant_id: 7,
        worker_name: String::from("ops"),
        secret_key: String::from("K"),
        ciphertext: ct_t7,
        key_ver: 1,
        updated_ms: 10,
      },
    )
    .await?;
    put_secret_row(
      &kv,
      &WorkerSecretRow {
        tenant_id: 8,
        worker_name: String::from("api"),
        secret_key: String::from("K"),
        ciphertext: ct_t8,
        key_ver: 1,
        updated_ms: 11,
      },
    )
    .await?;

    let mut cache = WorkerSecretCache::new();
    assert!(cache.refresh_worker_from_kv(&kv, t7, "ops", &ring).await?);
    assert!(cache.refresh_worker_from_kv(&kv, t8, "api", &ring).await?);
    let _ = cache.poll_cdc_once(&kv, &ring).await?;
    let cursor_before = cache.cdc_cursor();

    // Inject a corrupt `worker_secret` row key whose `worker_name` prefix is intact (`ops`)
    // but whose `secret_key` tail is truncated/corrupt, plus a valid update for tenant 8.
    let mut bad_handle = anydb_rel_sys::WorkerSecretRowKey::worker_prefix(7, "ops");
    bad_handle.extend_from_slice(&[0xff, 0xff]);
    let bad_kv_key = row_key(
      true,
      &7_u64.to_be_bytes(),
      WorkerSecretRow::TABLE,
      &bad_handle,
    )?
    .into_vec();
    let fence = kv.shard_fence(&bad_kv_key)?;
    let mut txn = kv.begin(None).await?;
    txn.put_cond(bad_kv_key, b"corrupt-val".to_vec(), WriteCond::None)?;
    txn.commit(&[fence], None).await?;

    let (_, ct_t8_next) = seal_worker_secret(&ring, 8, "api", "K", b"t8-updated")?;
    put_secret_row(
      &kv,
      &WorkerSecretRow {
        tenant_id: 8,
        worker_name: String::from("api"),
        secret_key: String::from("K"),
        ciphertext: ct_t8_next,
        key_ver: 1,
        updated_ms: 20,
      },
    )
    .await?;

    let changed = cache.poll_cdc_once(&kv, &ring).await?;
    assert!(changed.contains(&(t7, Box::from("ops"))));
    assert!(changed.contains(&(t8, Box::from("api"))));
    assert_ne!(cache.cdc_cursor(), cursor_before);
    assert!(cache.is_quarantined(t7, "ops"));
    let mut b7 = sample_bundle(7, "ops")?;
    assert!(cache.inject_into_bundle(&mut b7).is_err());

    let mut b8 = sample_bundle(8, "api")?;
    cache.inject_into_bundle(&mut b8)?;
    assert_eq!(
      b8.env_var_li,
      vec![(Box::from("K"), Box::from("t8-updated"))]
    );
    Ok::<(), Box<dyn StdError>>(())
  }))
}
