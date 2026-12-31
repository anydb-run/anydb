#![cfg(all(target_os = "linux", feature = "fs"))]
#![cfg(not(miri))]
#![expect(
  clippy::disallowed_methods,
  reason = "the stress case races one remover thread against the scanner"
)]

//! Integration tests for the paged Linux bulk directory scan.

use std::{
  env, fs,
  path::{Path, PathBuf},
  process, thread,
  time::{SystemTime, UNIX_EPOCH},
};

use hio_linux_sys::fs_bulk::{BulkDirReader, read_dir_bulk};

/// Temporary tree removed when the test that created it ends.
struct TempDir {
  /// Root of the tree this guard owns.
  path: PathBuf,
}

impl TempDir {
  /// Creates one empty tree named after the test that owns it.
  fn new(tag: &str) -> Self {
    let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map(|d| d.as_nanos())
      .unwrap_or_default();
    let path = env::temp_dir().join(format!(
      "hio_linux_sys_bulk_{tag}_{}_{nanos}",
      process::id()
    ));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).expect("temporary directory creation failed");
    Self { path }
  }

  /// Root of the tree.
  fn path(&self) -> &Path {
    &self.path
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.path);
  }
}

#[test]
fn reader_pages_through_every_entry() {
  const ENTRY_CNT: usize = 1200;
  let dir = TempDir::new("paged");
  let mut expect_li = Vec::new();
  // Long names push the packed directory records well past one 32 KiB
  // `getdents64` batch, so the scan must span several pages.
  let pad = "p".repeat(72);
  for idx in 0..ENTRY_CNT {
    let name = format!("entry_{idx:04}_{pad}");
    fs::write(dir.path().join(&name), b"x").expect("regular file creation failed");
    expect_li.push(name.into_bytes());
  }

  let mut reader = BulkDirReader::open(dir.path()).expect("open the paged reader");
  let mut entry_li = Vec::new();
  let mut page_cnt = 0usize;
  while reader.next_page(&mut entry_li).expect("scan one page") {
    page_cnt += 1;
  }
  assert!(
    page_cnt >= 2,
    "the reader did not split the directory into multiple pages"
  );
  assert!(reader.is_done(), "the reader did not report EOF");
  assert!(!reader.next_page(&mut entry_li).expect("scan past EOF"));

  let mut got_li: Vec<Vec<u8>> = entry_li
    .iter()
    .map(|entry| entry.name.as_bytes().to_vec())
    .collect();
  got_li.sort();
  expect_li.sort();
  assert_eq!(got_li, expect_li);
}

#[test]
fn concurrent_churn_does_not_abort_scan() {
  const FILE_CNT: usize = 512;
  const CHURN_ROUND: usize = 12;
  let dir = TempDir::new("churn");
  let file_li: Vec<PathBuf> = (0..FILE_CNT)
    .map(|idx| dir.path().join(format!("churn_{idx:04}")))
    .collect();
  for path in &file_li {
    fs::write(path, b"x").expect("regular file creation failed");
  }

  let churn_li = file_li.clone();
  let handle = thread::spawn(move || {
    for _ in 0..CHURN_ROUND {
      for path in &churn_li {
        let _ = fs::remove_file(path);
      }
      for path in &churn_li {
        fs::write(path, b"x").expect("regular file recreation failed");
      }
    }
  });

  let mut scan_cnt = 0usize;
  while !handle.is_finished() && scan_cnt < 100 {
    let entry_li = read_dir_bulk(dir.path()).expect("bulk scan aborted during churn");
    assert!(
      entry_li
        .iter()
        .all(|entry| entry.name.as_bytes() != b"." && entry.name.as_bytes() != b".."),
      "the scan leaked a dot entry"
    );
    scan_cnt += 1;
  }
  handle.join().expect("the churn thread panicked");

  let final_li = read_dir_bulk(dir.path()).expect("final bulk scan failed");
  assert_eq!(final_li.len(), FILE_CNT);
}
