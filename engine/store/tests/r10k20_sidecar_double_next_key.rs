//! Sidecar delta accounting over boundary keys and `0xff`-prefixed keys.

use std::error;

use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{SqlTxn, SqlTxnCfg, sidecar_object_byte};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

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

#[test]
fn sidecar_tracks_boundary_and_prefixed_keys_independently() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockCluster::new();
    let prefix = b"P".to_vec();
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

    let mut txn = begin(&cluster, 55).await?;
    txn.track_sidecar_prefix(&prefix);
    txn.put(&boundary, b"ab")?;
    txn.put(&next_after_boundary, b"cde")?;
    let outcome = txn.commit().await?;

    let mut net = 0_i128;
    for obj in &outcome.usage.object_li {
      assert_eq!(obj.after.and_then(|h| h.owner), None);
      net += i128::from(obj.after.map_or(0, |h| h.byte));
      net -= i128::from(obj.before.map_or(0, |h| h.byte));
    }
    let expected = i128::from(sidecar_object_byte(&boundary, b"ab"))
      + i128::from(sidecar_object_byte(&next_after_boundary, b"cde"));
    assert_eq!(net, expected);
    Ok(())
  }))
}

#[test]
fn all_ff_prefix_sidecar_delta_closes_to_zero_on_delete() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockCluster::new();
    let prefix = vec![0xff];
    let first_key = vec![0xff, 0x00, 0x01];
    let last_key = vec![0xff, 0xff, 0x02];

    let mut net = 0_i128;
    let mut put_txn = begin(&cluster, 66).await?;
    put_txn.track_sidecar_prefix(&prefix);
    put_txn.put(&first_key, b"first")?;
    put_txn.put(&last_key, b"last-value")?;
    for obj in &put_txn.commit().await?.usage.object_li {
      net += i128::from(obj.after.map_or(0, |h| h.byte));
      net -= i128::from(obj.before.map_or(0, |h| h.byte));
    }
    assert_eq!(
      net,
      i128::from(sidecar_object_byte(&first_key, b"first"))
        + i128::from(sidecar_object_byte(&last_key, b"last-value"))
    );

    let mut del_txn = begin(&cluster, 67).await?;
    del_txn.track_sidecar_prefix(&prefix);
    del_txn.delete(&first_key)?;
    del_txn.delete(&last_key)?;
    for obj in &del_txn.commit().await?.usage.object_li {
      net += i128::from(obj.after.map_or(0, |h| h.byte));
      net -= i128::from(obj.before.map_or(0, |h| h.byte));
    }
    assert_eq!(net, 0);
    Ok(())
  }))
}
