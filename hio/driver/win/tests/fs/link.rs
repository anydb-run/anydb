//! Symbolic-link resolution tests.

use hio_trait::FsExtDriver;

use super::*;

#[test]
fn symlink_relative_directory_target() {
  let dir = TempDir::new("symlink_relative_dir");
  let root = dir.path();
  let nested = root.join("nested");
  let target_dir = nested.join("target_dir");
  fs::create_dir_all(&target_dir).expect("create the nested tree");
  fs::write(target_dir.join("probe.txt"), b"ok").expect("write the target marker file");
  let link = nested.join("link_dir");
  let driver = new_driver();
  if block_on(
    &driver,
    driver.fs_symlink(vp(Path::new("target_dir")), vp(&link)),
  )
  .is_err()
  {
    // Creating a symbolic link needs Developer Mode or the
    // create-symbolic-link privilege, so the check stays best effort.
    return;
  }
  assert!(
    fs::symlink_metadata(&link)
      .expect("lstat the link")
      .file_type()
      .is_symlink(),
    "created entry must be a symbolic link"
  );
  assert!(
    fs::metadata(&link).expect("stat the link").is_dir(),
    "a relative directory target must create a directory link"
  );
  assert_eq!(
    fs::read(link.join("probe.txt")).expect("read file through relative directory link"),
    b"ok"
  );
  let stored = block_on(&driver, driver.fs_read_link(vp(&link))).expect("read link target");
  assert_eq!(
    stored.to_path_buf(),
    Path::new("target_dir"),
    "relative target must stay relative in the reparse point"
  );
}

#[test]
fn symlink_relative_file_target() {
  let dir = TempDir::new("symlink_relative_file");
  let root = dir.path();
  let nested = root.join("nested");
  fs::create_dir_all(&nested).expect("create the nested tree");
  fs::write(nested.join("target.txt"), b"file-ok").expect("write the target file");
  let link = nested.join("link.txt");
  let driver = new_driver();
  if block_on(
    &driver,
    driver.fs_symlink(vp(Path::new("target.txt")), vp(&link)),
  )
  .is_err()
  {
    // Creating a symbolic link needs Developer Mode or the
    // create-symbolic-link privilege, so the check stays best effort.
    return;
  }
  assert!(
    fs::metadata(&link).expect("stat the link").is_file(),
    "a relative file target must create a file link"
  );
  assert_eq!(
    fs::read(&link).expect("read through relative file link"),
    b"file-ok"
  );
}

#[test]
fn symlink_absolute_directory_target() {
  let dir = TempDir::new("symlink_absolute_dir");
  let root = dir.path();
  let abs_target = root.join("abs_target_dir");
  let nested = root.join("nested");
  fs::create_dir_all(&abs_target).expect("create the absolute target directory");
  fs::create_dir_all(&nested).expect("create the nested holder directory");
  fs::write(abs_target.join("probe.txt"), b"abs-ok").expect("write the target marker file");
  let link = nested.join("abs_link_dir");
  let driver = new_driver();
  if block_on(&driver, driver.fs_symlink(vp(&abs_target), vp(&link))).is_err() {
    // Creating a symbolic link needs Developer Mode or the
    // create-symbolic-link privilege, so the check stays best effort.
    return;
  }
  assert!(
    fs::metadata(&link).expect("stat the link").is_dir(),
    "an absolute directory target must create a directory link"
  );
  assert_eq!(
    fs::read(link.join("probe.txt")).expect("read file through absolute directory link"),
    b"abs-ok"
  );
  let stored = block_on(&driver, driver.fs_read_link(vp(&link))).expect("read link target");
  assert_eq!(
    stored.to_path_buf(),
    abs_target,
    "an absolute target must stay untouched in the reparse point"
  );
}
