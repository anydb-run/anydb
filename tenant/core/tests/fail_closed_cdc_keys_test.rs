//! Fail-closed CDC key decoding and watermark gating regression tests.

use core::{
  future::Future,
  hint::spin_loop,
  pin::Pin,
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::{error::Error as StdError, thread::sleep};

use anydb_mock_kv::MemKvStore;
use anydb_rel_sys::{TenantRow, TenantRowKey};
use anydb_spi_kv::{CdcEvent, CdcOp, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_rel::{RelKey, RelRow, RelTable};
use anydb_spi_type::{EngineMask, TenantId};
use anydb_tenant::{Error, TenantPlane};
use hlc_clock::HlcTs;

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

fn block_on<F: Future>(mut fut: Pin<Box<F>>) -> F::Output {
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

fn tenant_row_key(plane: &TenantPlane<MemKvStore>, tenant_id: TenantId) -> TestResult<Vec<u8>> {
  let table = plane.rel().table_handle(TenantRow::TABLE)?;
  let pk = TenantRowKey {
    tenant_id: tenant_id.get(),
  };
  Ok(table.row_key(&pk.shard_key(), &pk.to_handle())?.into_vec())
}

fn colocated_key_with_shard(shard: &[u8], table_id: u64, tag: u8, handle: &[u8]) -> Vec<u8> {
  let mut key = Vec::with_capacity(11 + shard.len() + handle.len());
  key.push(b's');
  key.push(shard.len() as u8);
  key.extend_from_slice(shard);
  key.extend_from_slice(&table_id.to_be_bytes());
  key.push(tag);
  key.extend_from_slice(handle);
  key
}

fn cdc_put(key: Vec<u8>, seq: u32) -> CdcEvent {
  CdcEvent {
    start_ts: HlcTs::new(100, 0),
    commit_ts: HlcTs::new(100, 0),
    seq,
    txn_source: 0,
    op: CdcOp::Put,
    key,
    val: None,
  }
}

#[test]
fn apply_cdc_and_keys_fail_closed_on_corrupt_or_bad_tenant_shard_without_confirm() -> TestResult {
  block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let hot = TenantPlane::new(kv.clone())?;
    hot.bootstrap_root(EngineMask::ALL).await?;
    let created = hot
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "cdc-fc", None)
      .await?;
    let tid = TenantId::new(created.tenant_id).ok_or("zero tenant id")?;

    let remote = TenantPlane::new(kv.clone())?;
    remote.set_stale_limit(Duration::from_millis(10));
    let _ = remote.load_gate(tid).await?;
    sleep(Duration::from_millis(20));
    assert!(remote.gate_is_stale());

    // Foreign domain keys and non-tenant non-colocated keys remain harmlessly ignored.
    let mut non_colocated = Vec::new();
    non_colocated.push(b't');
    non_colocated.extend_from_slice(&251_u64.to_be_bytes());
    non_colocated.push(b'r');
    non_colocated.extend_from_slice(b"route");
    assert_eq!(
      remote
        .apply_cdc_keys(&[b"autoid_key", non_colocated.as_slice()])
        .await?,
      0
    );
    assert!(remote.gate_is_stale());

    let valid_key = tenant_row_key(&remote, tid)?;

    // Truncated colocated R03 key triggers a decode_kv_key error and leaves gate stale.
    let truncated = b"s\x08\x01\x02".to_vec();
    let err = remote
      .apply_cdc(&[cdc_put(valid_key.clone(), 1), cdc_put(truncated.clone(), 2)])
      .await
      .expect_err("truncated cdc key must fail closed");
    assert!(matches!(err, Error::Rel(_)));
    assert!(remote.gate_is_stale());
    assert!(matches!(
      remote.check_gate_fresh(tid),
      Err(Error::GateBlocked)
    ));
    assert!(matches!(
      remote.apply_cdc_keys(&[truncated.as_slice()]).await,
      Err(Error::Rel(_))
    ));

    // Invalid non-8-byte shard length on TENANT table must fail closed without confirming sync.
    let bad_shard = colocated_key_with_shard(&[1, 2, 3, 4], TenantRow::TABLE.get(), b'r', &[]);
    let err = remote
      .apply_cdc(&[cdc_put(valid_key.clone(), 1), cdc_put(bad_shard.clone(), 2)])
      .await
      .expect_err("non-8-byte tenant shard must fail closed");
    assert!(matches!(err, Error::InvalidRow(_)));
    assert!(remote.gate_is_stale());
    assert!(matches!(
      remote.apply_cdc_keys(&[bad_shard.as_slice()]).await,
      Err(Error::InvalidRow(_))
    ));

    // Zero tenant id shard on TENANT table must also fail closed without confirming sync.
    let zero_shard = colocated_key_with_shard(&[0; 8], TenantRow::TABLE.get(), b'r', &[]);
    let err = remote
      .apply_cdc(&[cdc_put(zero_shard.clone(), 1)])
      .await
      .expect_err("zero tenant shard must fail closed");
    assert!(matches!(err, Error::InvalidRow(_)));
    assert!(remote.gate_is_stale());

    // A clean batch after errors still recovers and certifies freshness.
    assert_eq!(remote.apply_cdc(&[cdc_put(valid_key, 1)]).await?, 1);
    assert!(!remote.gate_is_stale());
    assert!(!remote.check_gate_fresh(tid)?.suspended);
    Ok(())
  }))
}

#[test]
fn sync_gate_cdc_fails_closed_on_invalid_tenant_shard_without_confirm() -> TestResult {
  block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let hot = TenantPlane::new(kv.clone())?;
    hot.bootstrap_root(EngineMask::ALL).await?;

    let remote = TenantPlane::new(kv.clone())?;
    remote.set_stale_limit(Duration::from_millis(10));
    let _ = remote.sync_gate_cdc().await?;
    sleep(Duration::from_millis(20));
    assert!(remote.gate_is_stale());

    // Inject a TENANT row with a non-8-byte shard directly into KV.
    let bad_shard = colocated_key_with_shard(&[1, 2, 3, 4], TenantRow::TABLE.get(), b'r', &[1]);
    let fence = kv.shard_fence(&bad_shard)?;
    kv.write_batch(
      &[fence],
      &[WriteItem {
        key: bad_shard,
        op: WriteOp::Put(vec![1, 2, 3]),
        cond: WriteCond::None,
      }],
      None,
    )
    .await?;

    let err = remote
      .sync_gate_cdc()
      .await
      .expect_err("sync_gate_cdc must fail closed on non-8-byte tenant shard");
    assert!(matches!(err, Error::InvalidRow(_)));
    assert!(remote.gate_is_stale());

    // Retrying must still fail because cursor was not advanced past the corrupt event.
    let retry_err = remote
      .sync_gate_cdc()
      .await
      .expect_err("corrupt event must keep blocking cursor advancement");
    assert!(matches!(retry_err, Error::InvalidRow(_)));
    assert!(remote.gate_is_stale());
    Ok(())
  }))
}

#[test]
fn sync_gate_cdc_fails_closed_on_decode_kv_key_error_without_confirm() -> TestResult {
  block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let hot = TenantPlane::new(kv.clone())?;
    hot.bootstrap_root(EngineMask::ALL).await?;

    let remote = TenantPlane::new(kv.clone())?;
    remote.set_stale_limit(Duration::from_millis(10));
    let _ = remote.sync_gate_cdc().await?;
    sleep(Duration::from_millis(20));
    assert!(remote.gate_is_stale());

    // Inject a TENANT key with an unknown record kind tag (`b'z'`) so decode_kv_key errors.
    let bad_tag = colocated_key_with_shard(
      &TenantId::ROOT.get().to_be_bytes(),
      TenantRow::TABLE.get(),
      b'z',
      &[1],
    );
    let fence = kv.shard_fence(&bad_tag)?;
    kv.write_batch(
      &[fence],
      &[WriteItem {
        key: bad_tag,
        op: WriteOp::Put(vec![1]),
        cond: WriteCond::None,
      }],
      None,
    )
    .await?;

    let err = remote
      .sync_gate_cdc()
      .await
      .expect_err("sync_gate_cdc must fail closed on decode_kv_key error");
    assert!(matches!(err, Error::Rel(_)));
    assert!(remote.gate_is_stale());
    Ok(())
  }))
}
