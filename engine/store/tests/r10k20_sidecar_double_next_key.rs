//! Sidecar shard cursor handoff and unbounded prefix upper bounds.

use std::error;

use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{
  SqlTxn, SqlTxnCfg, USAGE_SIDECAR_MARKER_VALUE, decode_usage_owner, usage_owner_key,
  usage_sidecar_marker_key,
};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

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

fn seed_keys(cluster: &MockCluster, codec: &KeyspaceCodec, key_li: &[Vec<u8>]) {
  for chunk in key_li.chunks(SEED_CHUNK_N) {
    let write_li = chunk
      .iter()
      .map(|key| (codec.pack_key(key), Some(vec![1])))
      .collect();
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
fn shard_handoff_keeps_page_last_key_that_is_a_prefix_of_the_next_key() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let prefix = b"P".to_vec();
    let mut key_li = Vec::with_capacity(1_025);
    for idx in 0..1_023_u32 {
      let mut key = prefix.clone();
      key.push(0x01);
      key.extend_from_slice(&idx.to_be_bytes());
      key_li.push(key);
    }
    let boundary = {
      let mut key = prefix.clone();
      key.push(0x02);
      key
    };
    let next_after_boundary = {
      let mut key = boundary.clone();
      key.push(0x00);
      key
    };
    key_li.push(boundary.clone());
    key_li.push(next_after_boundary.clone());
    seed_keys(&cluster, &codec, &key_li);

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
        break;
      }
      cursor = next;
    }
    assert_eq!(shard_n, 2);
    assert_eq!(owner_of(&cluster, &codec, &boundary), Some(55));
    assert_eq!(
      owner_of(&cluster, &codec, &next_after_boundary),
      Some(55)
    );
    assert!(marker_present(&cluster, &codec, &prefix));
    Ok(())
  }))
}

#[test]
fn all_ff_prefix_pages_through_the_unbounded_upper_edge() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let prefix = vec![0xff];
    let mut key_li = Vec::with_capacity(1_025);
    for idx in 0..1_025_u32 {
      let mut key = prefix.clone();
      key.push(0x00);
      key.extend_from_slice(&idx.to_be_bytes());
      key_li.push(key);
    }
    seed_keys(&cluster, &codec, &key_li);
    let first_key = key_li[0].clone();
    let last_key = key_li[1_024].clone();

    let mut cursor = None;
    let mut shard_n = 0_usize;
    loop {
      let mut txn = begin(&cluster, 66).await?;
      let next = txn
        .calibrate_sidecar_prefix_shard(&prefix, cursor.as_deref())
        .await?;
      txn.commit().await?;
      shard_n += 1;
      if next.is_none() {
        break;
      }
      cursor = next;
    }
    assert_eq!(shard_n, 2);
    assert_eq!(owner_of(&cluster, &codec, &first_key), Some(66));
    assert_eq!(owner_of(&cluster, &codec, &last_key), Some(66));
    assert!(marker_present(&cluster, &codec, &prefix));
    Ok(())
  }))
}
