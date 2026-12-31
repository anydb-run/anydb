//! File-level watch filtering through `hio::watch::FileWatch` without `fs`.

#![cfg(all(feature = "watch", not(target_os = "none")))]

use std::{env, ffi::OsStr, fs, path::PathBuf, process, time::SystemTime};

use hio::{
  Runtime, current_driver,
  watch::{DirEvent, FileWatch, WatchFilter},
};

struct TempDir(PathBuf);

impl TempDir {
  fn new() -> Self {
    let nanos = SystemTime::now()
      .duration_since(SystemTime::UNIX_EPOCH)
      .map_or(0, |dur| dur.as_nanos());
    let path = env::temp_dir().join(format!("hio-file-watch-{}-{nanos}", process::id()));
    fs::create_dir_all(&path).expect("create temp dir");
    Self(path)
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[test]
fn file_watch_filters_target_without_fs_feature() {
  let root = TempDir::new();
  let target = root.0.join("target.txt");
  let sibling = root.0.join("sibling.txt");
  let rt = Runtime::new().expect("start hio runtime");
  rt.block_on(async {
    let watch =
      FileWatch::open(current_driver(), &target, WatchFilter::ALL).expect("open file watch");
    assert_eq!(watch.name(), OsStr::new("target.txt"));

    fs::write(&sibling, b"noise").expect("write sibling");
    fs::write(&target, b"hit").expect("write target");

    let mut event_li: Vec<DirEvent> = Vec::new();
    let cnt = watch.next(&mut event_li).await.expect("wait file event");
    assert!(cnt >= 1);
    assert!(
      event_li
        .iter()
        .all(|ev| ev.name.is_empty() || ev.name.as_bytes() == b"target.txt"),
      "sibling-only events must be filtered out: {event_li:?}"
    );
    watch.close().expect("close file watch");
  });
}
