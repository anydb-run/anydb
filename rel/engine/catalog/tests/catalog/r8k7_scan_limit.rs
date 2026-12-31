//! r8k7: catalog streaming pages bound rows and bytes at one fixed snapshot.

use std::error::Error;

use anydb_base::{TimeoutBudget, Tso};
use anydb_catalog::{CATALOG_SCAN_PAGE_BYTE_MAX, CATALOG_SCAN_PAGE_ROW_MAX, Catalog, RawPair};
use anydb_spi_kv::{KvStore, KvTxn};
use hio::MockRuntime;
use ordkey::prefix_end;

use super::support::{TestCluster, TestStore};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

fn catalog(cluster: &TestCluster) -> TestResult<Catalog<TestStore>> {
  Ok(Catalog::new(cluster.store()?)?)
}

async fn next_ts(catalog: &Catalog<TestStore>) -> TestResult<u64> {
  let ts = catalog.backend().begin(None).await?.start_ts();
  Ok(Tso::compose(ts.physical_ms, u64::from(ts.logical))?.get())
}

fn row(idx: usize, val_byte: usize) -> RawPair {
  (format!("r8k7/{idx:06}").into_bytes(), vec![b'v'; val_byte])
}

async fn seed_rows(catalog: &Catalog<TestStore>, cnt: usize, val_byte: usize) -> TestResult<()> {
  let mut pos = 0_usize;
  while pos < cnt {
    let end = (pos + 100).min(cnt);
    let pair_li: Vec<RawPair> = (pos..end).map(|idx| row(idx, val_byte)).collect();
    catalog.put_raw_li(&pair_li, TimeoutBudget::empty()).await?;
    pos = end;
  }
  Ok(())
}

async fn collect_all(catalog: &Catalog<TestStore>, ts: u64) -> TestResult<Vec<RawPair>> {
  let begin = b"r8k7/".to_vec();
  let end = prefix_end(&begin).ok_or("prefix end")?;
  let mut cursor = begin;
  let mut out = Vec::new();
  loop {
    let (pair_li, next) = catalog
      .scan_page_at(cursor, end.clone(), ts, 10_000, TimeoutBudget::empty())
      .await?;
    assert!(pair_li.len() <= CATALOG_SCAN_PAGE_ROW_MAX as usize);
    let page_byte: usize = pair_li
      .iter()
      .map(|(key, value)| key.len().saturating_add(value.len()))
      .sum();
    assert!(page_byte <= CATALOG_SCAN_PAGE_BYTE_MAX);
    out.extend(pair_li);
    let Some(next) = next else {
      break;
    };
    cursor = next;
  }
  Ok(out)
}

#[test]
fn r8k7_catalog_pages_bound_rows_bytes_and_keep_fixed_snapshot() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let catalog = catalog(&cluster)?;
    seed_rows(&catalog, 600, 1_024).await?;
    let ts = next_ts(&catalog).await?;
    let full = collect_all(&catalog, ts).await?;
    assert_eq!(full.len(), 600);
    let limit_li = cluster.scan_limit_li();
    assert!(
      limit_li
        .iter()
        .all(|limit| *limit > 0 && *limit <= CATALOG_SCAN_PAGE_ROW_MAX as usize),
      "every page request must stay within the row cap: {limit_li:?}"
    );
    assert!(
      limit_li.len() >= 3,
      "byte and row caps must split the directory into multiple pages: {limit_li:?}"
    );

    let begin = b"r8k7/".to_vec();
    let end = prefix_end(&begin).ok_or("prefix end")?;
    let snapshot_ts = next_ts(&catalog).await?;
    let (first_page, next) = catalog
      .scan_page_at(
        begin,
        end.clone(),
        snapshot_ts,
        CATALOG_SCAN_PAGE_ROW_MAX,
        TimeoutBudget::empty(),
      )
      .await?;
    assert!(!first_page.is_empty());
    let next = next.ok_or("non-empty page must carry a cursor")?;

    // Mutate rows that the remaining pages still have to read.
    let updated = row(400, 2_048);
    catalog
      .put_raw_li(&[updated], TimeoutBudget::empty())
      .await?;
    let deleted = row(450, 1_024).0;
    catalog
      .delete_raw_li(&[deleted], TimeoutBudget::empty())
      .await?;
    let inserted = row(999, 1_024);
    catalog
      .put_raw_li(&[inserted], TimeoutBudget::empty())
      .await?;

    let mut rest = collect_from(&catalog, next, end, snapshot_ts).await?;
    let mut all = first_page;
    all.append(&mut rest);
    assert_eq!(
      all.len(),
      600,
      "fixed snapshot must keep every original row"
    );
    let keys: Vec<Vec<u8>> = all.into_iter().map(|(key, _)| key).collect();
    let expected: Vec<Vec<u8>> = (0..600).map(|idx| row(idx, 1_024).0).collect();
    assert_eq!(keys, expected);
    Ok(())
  }))
}

async fn collect_from(
  catalog: &Catalog<TestStore>,
  mut cursor: Vec<u8>,
  end: Vec<u8>,
  ts: u64,
) -> TestResult<Vec<RawPair>> {
  let mut out = Vec::new();
  loop {
    let (pair_li, next) = catalog
      .scan_page_at(
        cursor,
        end.clone(),
        ts,
        CATALOG_SCAN_PAGE_ROW_MAX,
        TimeoutBudget::empty(),
      )
      .await?;
    out.extend(pair_li);
    let Some(next) = next else {
      break;
    };
    cursor = next;
  }
  Ok(out)
}

#[test]
fn r8k7_catalog_empty_range_issues_one_bounded_page() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let catalog = catalog(&cluster)?;
    let ts = next_ts(&catalog).await?;
    let begin = b"r8k7/empty".to_vec();
    let end = prefix_end(&begin).ok_or("prefix end")?;
    let (pair_li, next) = catalog
      .scan_page_at(begin, end, ts, u32::MAX, TimeoutBudget::empty())
      .await?;
    assert!(pair_li.is_empty());
    assert!(next.is_none());
    let limit_li = cluster.scan_limit_li();
    assert_eq!(limit_li.len(), 1);
    assert!(limit_li[0] <= CATALOG_SCAN_PAGE_ROW_MAX as usize);
    Ok(())
  }))
}
