use std::{
  env, fs,
  path::{Path, PathBuf},
  process,
  rc::Rc,
};

use hio_buf::AlignedBuf;
use hio_fs::{
  File, OpenOpt, create_dir_all, metadata, read, read_dir, remove_dir, remove_file, rename,
  sync_dir,
};
#[cfg(target_os = "linux")]
use hio_linux::LinuxPlatform as OsPlatform;
#[cfg(target_os = "macos")]
use hio_mac::MacPlatform as OsPlatform;
use hio_trait::{Advise, DriverCfg, ErrorKind as HioTraitErrorKind, IoDriver, Platform};
#[cfg(target_os = "windows")]
use hio_win::WinPlatform as OsPlatform;

use super::os_driver::block_on_os;

/// Driver of the operating system under test.
type OsDriver = <OsPlatform as Platform>::Driver;

/// Bytes of the aligned payload written to an unbuffered file.
const DIRECT_LEN: usize = 4096;

/// Length the truncation check extends the file to.
const EXTEND_LEN: u64 = 8192;

/// Tree removed when the test that owns it ends.
struct TempDir {
  /// Root of the tree.
  path: PathBuf,
}

impl TempDir {
  /// Creates one empty tree named after `tag`.
  fn new(tag: &str) -> Self {
    let path = env::temp_dir().join(format!("hio_fs_{tag}_{}", process::id()));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).expect("create the temporary directory");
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

/// Creates one driver of the operating system under test.
fn new_driver() -> Rc<OsDriver> {
  OsPlatform::new_driver(&DriverCfg::new())
    .expect("create the operating-system driver")
    .0
}

#[test]
fn real_file_lifecycle() {
  let driver = new_driver();
  let dir = TempDir::new("file_lifecycle");
  let nested = dir.path().join("a").join("b");
  block_on_os(&driver, create_dir_all(&*driver, &nested)).expect("create the tree");
  block_on_os(&driver, sync_dir(&*driver, dir.path())).expect("flush the parent entry");
  assert!(
    block_on_os(&driver, metadata(&*driver, &nested))
      .expect("stat")
      .is_dir
  );

  let path = nested.join("payload.bin");
  let direct_opt = OpenOpt::new(Rc::clone(&driver))
    .read(true)
    .write(true)
    .create(true)
    .truncate(true)
    .direct(true);
  let mut direct_file: Option<File<OsDriver>> = None;
  match block_on_os(&driver, direct_opt.open(&path)) {
    Ok(file) => {
      assert!(
        file.driver().cap().direct_io,
        "a backend that opens unbuffered must claim support"
      );
      direct_file = Some(file);
    }
    Err(err) => assert!(
      matches!(
        err.kind(),
        HioTraitErrorKind::Unsupported | HioTraitErrorKind::InvalidInput
      ),
      "an unbuffered open may only fail as unsupported or invalid input, got {err}"
    ),
  }
  let writer = match direct_file.take() {
    Some(file) => file,
    None => block_on_os(
      &driver,
      OpenOpt::new(Rc::clone(&driver))
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(&path),
    )
    .expect("open the file through the page cache"),
  };

  let mut payload = AlignedBuf::with_zeroed(DIRECT_LEN);
  for (idx, slot) in payload.as_mut_slice().iter_mut().enumerate() {
    *slot = (idx as u8).wrapping_mul(11);
  }
  let expect = payload.as_slice().to_vec();
  let (res, _buf) = block_on_os(&driver, writer.write_all_at(payload, 0));
  res.expect("store the aligned payload");
  block_on_os(&driver, writer.allocate(0, 2 * DIRECT_LEN as u64)).expect("reserve storage");
  block_on_os(
    &driver,
    writer.advise(0, DIRECT_LEN as u64, Advise::Sequential),
  )
  .expect("hint");
  block_on_os(&driver, writer.sync_all()).expect("flush through the device");
  block_on_os(&driver, writer.set_len(EXTEND_LEN)).expect("extend the file");
  assert_eq!(
    block_on_os(&driver, writer.stat()).expect("stat").size,
    EXTEND_LEN
  );
  block_on_os(&driver, writer.close()).expect("close the writer");

  let stored = block_on_os(&driver, read(&driver, &path)).expect("read the whole file");
  assert_eq!(&stored[..DIRECT_LEN], expect.as_slice());
  assert_eq!(
    &stored[DIRECT_LEN..],
    vec![0u8; EXTEND_LEN as usize - DIRECT_LEN].as_slice(),
    "the extended range must read back as zeros"
  );

  let reader = block_on_os(
    &driver,
    OpenOpt::new(Rc::clone(&driver)).read(true).open(&path),
  )
  .expect("reopen file for stat+read");
  let (stat, whole) =
    block_on_os(&driver, reader.read_to_end_with_stat(0, 4096)).expect("read_to_end_with_stat");
  assert_eq!(stat.size, EXTEND_LEN);
  assert_eq!(whole, stored);
  block_on_os(&driver, reader.close()).expect("close reader");

  let moved = nested.join("moved.bin");
  block_on_os(&driver, rename(&*driver, &path, &moved)).expect("rename the file");
  let entry_li = block_on_os(&driver, read_dir(&*driver, &nested)).expect("list the directory");
  assert!(
    entry_li
      .iter()
      .any(|entry| entry.name_str() == Some("moved.bin")),
    "the listing must hold the renamed file"
  );
  block_on_os(&driver, remove_file(&*driver, &moved)).expect("remove the file");
  block_on_os(&driver, remove_dir(&*driver, &nested)).expect("remove the leaf directory");
  block_on_os(
    &driver,
    remove_dir(&*driver, nested.parent().expect("parent")),
  )
  .expect("remove the middle");
}
