//! Shared temporary directory helper for consensus tests.

use std::{
  cell::Cell,
  env, fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

thread_local! {
  static TMP_SEQ: Cell<u64> = const { Cell::new(1) };
}

pub fn make_tmp_dir(tag: &str) -> PathBuf {
  let seq = TMP_SEQ.with(|c| {
    let v = c.get();
    c.set(v + 1);
    v
  });
  let ns = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb_cons_{tag}_{}_{ns}_{seq}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).unwrap();
  dir
}
