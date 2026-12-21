//! Sidecar scalar accounting and commit-path bounds without `b'u'` keys.

use std::error;

use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{SqlTxn, SqlTxnCfg, sidecar_object_byte};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

const LEGACY_ROW_N: u64 = 1_000_000;
const SEED_CHUNK_N: usize = 8_192;

async fn begin(
  cluster: &MockCluster,
  owner: u64,
) -> Result<SqlTxn<MockTiKvClient>, Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  Ok(
    SqlTxn::begin(
      MockTiKvClient::new(cluster.clone(), codec),
      SqlTxnCfg::new().with_owner(Some(owner)),
    )
    .await?,
  )
}

fn sidecar_key(prefix: &[u8], index: u64) -> Vec<u8> {
  let mut key = prefix.to_vec();
  key.extend_from_slice(&index.to_be_bytes());
  key
}

fn seed_legacy_sidecar(cluster: &MockCluster, codec: &KeyspaceCodec, prefix: &[u8], count: u64) {
  let mut index = 0_u64;
  while index < count {
    let end = (index + SEED_CHUNK_N as u64).min(count);
    let mut write_li = Vec::with_capacity((end - index) as usize);
    while index < end {
      write_li.push((codec.pack_key(&sidecar_key(prefix, index)), Some(vec![1])));
      index += 1;
    }
    let start_ts = cluster.tso_one();
    let commit_ts = cluster.tso_one();
    cluster.commit_write(write_li, start_ts, commit_ts, 0);
  }
}

#[test]
fn commit_path_never_scans_million_legacy_sidecar_rows() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let prefix = b"S".to_vec();
    seed_legacy_sidecar(&cluster, &codec, &prefix, LEGACY_ROW_N);
    let scans_before = cluster.scan_call_cnt();
    let limits_before = cluster.scan_limit_li().len();

    let mut txn = begin(&cluster, 77).await?;
    txn.track_sidecar_prefix(&prefix);
    let touched = prefix.clone();
    txn.put(&touched, b"new")?;
    txn.record_sidecar_object(&touched, None, Some(b"new"));
    let outcome = txn.commit().await?;

    assert_eq!(cluster.scan_call_cnt(), scans_before);
    assert_eq!(cluster.scan_limit_li().len(), limits_before);
    let expected = i64::try_from(sidecar_object_byte(&touched, b"new"))?;
    assert_eq!(outcome.usage.storage_byte_delta, expected);
    assert_eq!(outcome.usage.write_row_cnt, 0);
    let owner_start = codec.pack_key(b"u");
    let owner_end = codec.pack_key(b"v");
    assert!(
      cluster
        .scan_range(&owner_start, &owner_end, cluster.tso_one(), 1)
        .is_empty(),
      "sidecar commit must write zero b'u' owner keys"
    );
    Ok(())
  }))
}

#[test]
fn concurrent_transactions_charge_exact_delta_for_touched_keys() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let prefix = b"C".to_vec();
    seed_legacy_sidecar(&cluster, &codec, &prefix, 2_048);
    let scans_before = cluster.scan_call_cnt();

    let key_a = prefix.clone();
    let key_b = {
      let mut key = prefix.clone();
      key.push(0xff);
      key
    };
    let mut txn_a = begin(&cluster, 101).await?;
    let mut txn_b = begin(&cluster, 102).await?;
    txn_a.track_sidecar_prefix(&prefix);
    txn_b.track_sidecar_prefix(&prefix);
    txn_a.put(&key_a, b"a")?;
    txn_a.record_sidecar_object(&key_a, None, Some(b"a"));
    let commit_a = txn_a.commit().await?;
    txn_b.put(&key_b, b"bb")?;
    txn_b.record_sidecar_object(&key_b, None, Some(b"bb"));
    let commit_b = txn_b.commit().await?;

    assert_eq!(cluster.scan_call_cnt(), scans_before);
    assert_eq!(
      commit_a.usage.storage_byte_delta,
      i64::try_from(sidecar_object_byte(&key_a, b"a"))?
    );
    assert_eq!(
      commit_b.usage.storage_byte_delta,
      i64::try_from(sidecar_object_byte(&key_b, b"bb"))?
    );

    // Updating key_a charges only the physical before/after difference.
    let mut txn_u = begin(&cluster, 103).await?;
    txn_u.track_sidecar_prefix(&prefix);
    txn_u.put(&key_a, b"aaaa")?;
    txn_u.record_sidecar_object(&key_a, Some(b"a"), Some(b"aaaa"));
    let commit_u = txn_u.commit().await?;
    let before = i64::try_from(sidecar_object_byte(&key_a, b"a"))?;
    let after = i64::try_from(sidecar_object_byte(&key_a, b"aaaa"))?;
    assert_eq!(commit_u.usage.storage_byte_delta, after - before);

    // Deleting key_a charges the exact negative previous width.
    let mut txn_d = begin(&cluster, 104).await?;
    txn_d.track_sidecar_prefix(&prefix);
    txn_d.delete(&key_a)?;
    txn_d.record_sidecar_object(&key_a, Some(b"aaaa"), None);
    let commit_d = txn_d.commit().await?;
    assert_eq!(commit_d.usage.storage_byte_delta, -after);
    Ok(())
  }))
}

#[test]
fn flushed_sidecar_writes_report_delta_at_commit() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockCluster::new();
    let prefix = b"G".to_vec();
    let key = sidecar_key(&prefix, 1);

    let mut txn = begin(&cluster, 9).await?;
    txn.track_sidecar_prefix(&prefix);
    txn.put(&key, b"row")?;
    txn.flush_chunk().await?;
    txn.record_sidecar_object(&key, None, Some(b"row"));
    let outcome = txn.commit().await?;

    assert_eq!(
      outcome.usage.storage_byte_delta,
      i64::try_from(sidecar_object_byte(&key, b"row"))?
    );
    Ok(())
  }))
}
