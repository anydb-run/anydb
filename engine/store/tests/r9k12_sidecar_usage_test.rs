//! Sidecar commit-path bounds, calibration timestamp binding and concurrency.

use std::error;

use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{
  SqlTxn, SqlTxnCfg, USAGE_SIDECAR_MARKER_VALUE, decode_usage_owner, usage_owner_key,
  usage_sidecar_marker_key,
};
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

fn owner_of(cluster: &MockCluster, codec: &KeyspaceCodec, key: &[u8]) -> Option<u64> {
  cluster
    .get_value(&codec.pack_key(&usage_owner_key(key)), cluster.tso_one())
    .and_then(|raw| decode_usage_owner(&raw))
    .and_then(|holder| holder.owner)
}

fn marker_present(cluster: &MockCluster, codec: &KeyspaceCodec, prefix: &[u8]) -> bool {
  cluster
    .get_value(
      &codec.pack_key(&usage_sidecar_marker_key(prefix)),
      cluster.tso_one(),
    )
    .is_some_and(|raw| raw == USAGE_SIDECAR_MARKER_VALUE)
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
    let outcome = txn.commit().await?;

    assert_eq!(cluster.scan_call_cnt(), scans_before);
    assert_eq!(cluster.scan_limit_li().len(), limits_before);
    assert_eq!(outcome.usage.object_li.len(), 1);
    let object = &outcome.usage.object_li[0];
    assert_eq!(object.key, touched);
    assert!(object.before.is_none());
    let holder = object.after.ok_or("touched sidecar has no holder")?;
    assert_eq!(holder.owner, Some(77));
    assert_eq!(owner_of(&cluster, &codec, &touched), Some(77));
    assert_eq!(owner_of(&cluster, &codec, &sidecar_key(&prefix, 0)), None);
    assert!(!marker_present(&cluster, &codec, &prefix));
    Ok(())
  }))
}

#[test]
fn missing_marker_concurrent_transactions_charge_only_their_own_keys() -> TestResult {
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
    let commit_a = txn_a.commit().await?;
    txn_b.put(&key_b, b"b")?;
    let commit_b = txn_b.commit().await?;

    assert_eq!(cluster.scan_call_cnt(), scans_before);
    assert_eq!(commit_a.usage.object_li.len(), 1);
    assert_eq!(commit_b.usage.object_li.len(), 1);
    assert_eq!(owner_of(&cluster, &codec, &key_a), Some(101));
    assert_eq!(owner_of(&cluster, &codec, &key_b), Some(102));
    assert_eq!(owner_of(&cluster, &codec, &sidecar_key(&prefix, 7)), None);
    Ok(())
  }))
}

#[test]
fn creation_marker_keeps_first_dml_incremental() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let prefix = b"G".to_vec();
    let mut create = begin(&cluster, 1).await?;
    create.mark_sidecar_prefix(&prefix)?;
    create.commit().await?;
    assert!(marker_present(&cluster, &codec, &prefix));

    let scans_before = cluster.scan_call_cnt();
    let mut txn = begin(&cluster, 9).await?;
    txn.track_sidecar_prefix(&prefix);
    let key = sidecar_key(&prefix, 1);
    txn.put(&key, b"row")?;
    let outcome = txn.commit().await?;
    assert_eq!(cluster.scan_call_cnt(), scans_before);
    assert_eq!(outcome.usage.object_li.len(), 1);
    assert_eq!(owner_of(&cluster, &codec, &key), Some(9));
    Ok(())
  }))
}

#[test]
fn background_shards_calibrate_legacy_rows_with_bounded_scans() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let prefix = b"L".to_vec();
    seed_legacy_sidecar(&cluster, &codec, &prefix, 2_050);
    let limits_before = cluster.scan_limit_li().len();

    let mut cursor = None;
    let mut shard_n = 0_usize;
    loop {
      let mut txn = begin(&cluster, 55).await?;
      let next = txn
        .calibrate_sidecar_prefix_shard(&prefix, cursor.as_deref())
        .await?;
      txn.commit().await?;
      shard_n += 1;
      if next.is_none() {
        assert!(marker_present(&cluster, &codec, &prefix));
        break;
      }
      assert!(!marker_present(&cluster, &codec, &prefix));
      cursor = next;
    }
    assert_eq!(shard_n, 3);
    let limits: Vec<u32> = cluster
      .scan_limit_li()
      .into_iter()
      .skip(limits_before)
      .collect();
    assert_eq!(limits, vec![1_024, 1_024, 1_024]);
    assert!(marker_present(&cluster, &codec, &prefix));
    for index in [0_u64, 1_023, 1_024, 2_049] {
      assert_eq!(
        owner_of(&cluster, &codec, &sidecar_key(&prefix, index)),
        Some(55)
      );
    }
    Ok(())
  }))
}

#[test]
fn background_gin_shard_ignores_regular_secondary_entries() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let prefix = b"I".to_vec();
    let mut doc = prefix.clone();
    doc.push(0x02);
    doc.extend_from_slice(&7_u64.to_be_bytes());
    let mut regular = prefix.clone();
    regular.push(0x01);
    regular.extend_from_slice(&7_u64.to_be_bytes());
    let start_ts = cluster.tso_one();
    let commit_ts = cluster.tso_one();
    cluster.commit_write(
      vec![
        (codec.pack_key(&doc), Some(b"doc".to_vec())),
        (codec.pack_key(&regular), Some(b"idx".to_vec())),
      ],
      start_ts,
      commit_ts,
      0,
    );

    let mut txn = begin(&cluster, 88).await?;
    assert_eq!(
      txn
        .calibrate_gin_sidecar_prefix_shard(&prefix, None)
        .await?,
      None
    );
    txn.commit().await?;
    assert_eq!(owner_of(&cluster, &codec, &doc), Some(88));
    assert_eq!(owner_of(&cluster, &codec, &regular), None);
    assert!(marker_present(&cluster, &codec, &prefix));
    Ok(())
  }))
}
