//! r8k8: the mock server records the key-only flag, strips projected values,
//! and keeps ordinary reads able to distinguish a missing key from an empty one.

use std::{error, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_kv::{GetReq, KvClient, ReadMode, ScanReq};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn scan_req(begin: &[u8], end: &[u8], limit: u32) -> ScanReq {
  ScanReq {
    begin: begin.to_vec(),
    end: end.to_vec(),
    limit,
    ts: u64::MAX,
    mode: ReadMode::Leader,
    busy_threshold_ms: 0,
    not_fill_cache: false,
    request_source: "r8k8".into(),
    budget: TimeoutBudget::empty(),
    now: Instant::now(),
  }
}

#[test]
fn r8k8_key_only_projection_keeps_missing_and_empty_distinct() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let keys = [b"k0".as_slice(), b"k1", b"k2"];
    let values = [Vec::new(), b"sm".to_vec(), vec![b'L'; 1_024]];
    let write_li: Vec<_> = keys
      .iter()
      .zip(values.clone())
      .map(|(key, value)| (codec.pack_key(key), Some(value)))
      .collect();
    let ts = cluster.tso_one();
    cluster.commit_write(write_li, ts, ts, 0);

    let get_li = client
      .get(GetReq {
        key_li: vec![b"k0".to_vec(), b"missing".to_vec(), b"k2".to_vec()],
        ts: u64::MAX,
        mode: ReadMode::Leader,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await?;
    assert_eq!(get_li[0], Some(Vec::new()));
    assert_eq!(get_li[1], None);
    assert_eq!(get_li[2], Some(vec![b'L'; 1_024]));

    let full = client.scan(scan_req(&[], &[], 10)).await?;
    assert_eq!(full.len(), 3);
    assert_eq!(full[0], (b"k0".to_vec(), Vec::new()));
    assert_eq!(full[1], (b"k1".to_vec(), b"sm".to_vec()));
    assert_eq!(full[2], (b"k2".to_vec(), vec![b'L'; 1_024]));

    let flag_before = cluster.scan_key_only_li().len();
    let key_li = client.scan_key(scan_req(&[], &[], 10)).await?;
    assert_eq!(
      key_li,
      keys.iter().map(|key| key.to_vec()).collect::<Vec<_>>()
    );
    let flag_li = cluster.scan_key_only_li();
    assert_eq!(flag_li.len(), flag_before + 1);
    assert!(flag_li[flag_before], "scan_key must request key_only");

    let reverse = client.scan_key_reverse(scan_req(&[], &[], 10)).await?;
    assert_eq!(
      reverse,
      keys
        .iter()
        .rev()
        .map(|key| key.to_vec())
        .collect::<Vec<_>>()
    );
    assert!(
      *cluster
        .scan_key_only_li()
        .last()
        .ok_or("missing scan flag")?
    );

    // Key-only byte bounds count key bytes only, while value scans include the
    // large stored value and stop after the first row.
    let byte_max = 256;
    let key_byte: usize = keys.iter().map(|key| codec.pack_key(key).len()).sum();
    assert!(key_byte <= byte_max);
    let page = client
      .scan_key_byte(scan_req(&[], &[], 10), byte_max)
      .await?;
    assert_eq!(page.key_li.len(), 3);
    assert!(!page.has_more);
    assert!(
      *cluster
        .scan_key_only_li()
        .last()
        .ok_or("missing scan flag")?
    );
    let full_byte = client.scan_byte(scan_req(&[], &[], 10), byte_max).await?;
    assert!(
      full_byte.len() < full.len(),
      "value scans must charge stored values against the byte budget"
    );

    let mut short = client.scan_key_byte(scan_req(&[], &[], 2), 0).await?;
    assert_eq!(short.key_li.len(), 2);
    assert!(short.has_more);
    short.key_li.clear();
    assert!(
      *cluster
        .scan_key_only_li()
        .last()
        .ok_or("missing scan flag")?
    );
    Ok(())
  })
}
