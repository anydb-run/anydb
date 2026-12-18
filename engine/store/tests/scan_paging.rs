//! Multi-page range scans must merge the overlay exactly once per key.
//!
//! One statement page holds at most `SCAN_PAGE_MAX` storage pairs, so these
//! cases cross a page boundary with a buffered write, a buffered delete and a
//! buffered insert that sorts between the last key of one page and the first
//! key of the next.

use std::error;

use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{SqlTxn, SqlTxnCfg};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;
type Pair = (Vec<u8>, Vec<u8>);

/// Starts a mock transaction against `cluster`.
async fn begin(
  cluster: &MockCluster,
  cfg: SqlTxnCfg,
) -> Result<SqlTxn<MockTiKvClient>, Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  Ok(SqlTxn::begin(MockTiKvClient::new(cluster.clone(), codec), cfg).await?)
}

/// Committed base rows of one scan.
const ROW_N: usize = 1_100;

fn base_key(index: usize) -> Vec<u8> {
  format!("k{index:04}").into_bytes()
}

#[test]
fn overlay_survives_page_boundaries_in_both_directions() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut writer = begin(&cluster, SqlTxnCfg::new()).await?;
    for index in 0..ROW_N {
      writer.put(&base_key(index), b"v")?;
    }
    writer.commit().await?;

    let mut reader = begin(&cluster, SqlTxnCfg::new()).await?;
    reader.put(&base_key(500), b"changed")?;
    reader.delete(&base_key(600))?;
    // Sorts after `k1023` and before `k1024`, exactly across the page seam.
    reader.put(b"k1023x", b"seam")?;
    reader.put(b"k1024y", b"seam-2")?;

    let forward = reader.scan(b"k0000", b"k9999", 0).await?;
    assert_eq!(forward.len(), ROW_N + 1, "one delete plus two inserts");
    assert_strictly_ascending(&forward);
    assert_eq!(
      value_of(&forward, &base_key(500)),
      Some(b"changed".as_slice())
    );
    assert_eq!(value_of(&forward, &base_key(600)), None);
    assert_eq!(value_of(&forward, b"k1023x"), Some(b"seam".as_slice()));
    assert_eq!(value_of(&forward, b"k1024y"), Some(b"seam-2".as_slice()));

    let reverse = reader.scan_reverse(b"k0000", b"k9999", 0).await?;
    assert_eq!(reverse.len(), ROW_N + 1);
    assert_strictly_descending(&reverse);
    assert_eq!(
      value_of(&reverse, &base_key(500)),
      Some(b"changed".as_slice())
    );
    assert_eq!(value_of(&reverse, &base_key(600)), None);
    assert_eq!(value_of(&reverse, b"k1023x"), Some(b"seam".as_slice()));
    assert_eq!(value_of(&reverse, b"k1024y"), Some(b"seam-2".as_slice()));
    reader.rollback().await?;
    Ok(())
  })
}

fn assert_strictly_ascending(pair_li: &[Pair]) {
  for pair in pair_li.windows(2) {
    assert!(pair[0].0 < pair[1].0, "keys must increase");
  }
}

fn assert_strictly_descending(pair_li: &[Pair]) {
  for pair in pair_li.windows(2) {
    assert!(pair[0].0 > pair[1].0, "keys must decrease");
  }
}

fn value_of<'a>(pair_li: &'a [Pair], key: &[u8]) -> Option<&'a [u8]> {
  pair_li
    .iter()
    .find(|(candidate, _)| candidate.as_slice() == key)
    .map(|(_, value)| value.as_slice())
}
