//! Pure in-memory hierarchical file system with inodes, links and range locks.

use std::{
  cell::RefCell,
  io,
  path::{Path, PathBuf},
  rc::{Rc, Weak},
};

use hio_trait::{Advise, IoResult, OpenOpt, TXT_FOREIGN_FILE, VolumeInfo, foreign_handle};
use ihash::{HashMap, HashMapExt};

use crate::{
  driver::{MockDriver, MockInner},
  error::err,
};

mod file;
mod tree;

/// Normalized path of the file-system root.
pub(super) const ROOT: &[u8] = b"/";
/// Type bits of a simulated regular file.
pub(super) const MODE_FILE_TYPE: u32 = 0o100_000;
/// Permission mask a caller may apply when creating a regular file.
pub(super) const MODE_PERM_MASK: u32 = 0o7777;
/// File mode mask for simulated directories.
pub(super) const MODE_DIR: u32 = 0o040_755;
/// File mode mask for simulated symbolic links.
pub(super) const MODE_SYMLINK: u32 = 0o120_777;

/// A missing entry.
pub(super) const TXT_NOT_FOUND: &str = "entry not found";
/// A path component that should be a directory is a file.
pub(super) const TXT_NOT_DIR: &str = "path component is not a directory";
/// A directory was used where a file was expected.
pub(super) const TXT_IS_DIR: &str = "path is a directory";
/// A directory operation found a non-empty directory.
pub(super) const TXT_NOT_EMPTY: &str = "directory is not empty";
/// Unbuffered access was requested but the backend refuses it.
pub(super) const TXT_NO_DIRECT: &str = "unbuffered access unsupported";
/// Offset or length does not fit the address space.
pub(crate) const TXT_TOO_LARGE: &str = "file range does not fit the address space";
/// Access mode was not granted at open time.
pub(super) const TXT_ACCESS_UNGRANTED: &str = "access mode not granted at open time";
/// A rename would move a directory below itself.
pub(super) const TXT_BAD_RENAME: &str = "cannot move a directory below itself";
/// Target path is not a symbolic link.
pub(super) const TXT_NOT_SYMLINK: &str = "entry is not a symbolic link";
/// A symbolic link chain ran past the single resolved level.
pub(super) const TXT_LINK_CHAIN: &str = "symbolic link chain is deeper than one level";

/// Normalizes a path to an absolute slash-separated form.
///
/// The bytes are processed raw: a real backend accepts any `OsStr`, so the
/// mock neither requires UTF-8 nor rewrites a file name. On Windows both
/// slashes are separators, exactly as the real backend treats them, because
/// `Path::join` emits `\` there.
pub(crate) fn normalize(path: &Path) -> IoResult<Vec<u8>> {
  normalize_raw(path.as_os_str().as_encoded_bytes())
}

/// Whether `byte` separates path components on this host.
#[inline]
const fn is_sep(byte: u8) -> bool {
  byte == b'/' || (cfg!(windows) && byte == b'\\')
}

/// Normalizes raw path bytes to an absolute slash-separated form.
pub(super) fn normalize_raw(raw: &[u8]) -> IoResult<Vec<u8>> {
  let mut seg_li: Vec<&[u8]> = Vec::new();
  for seg in raw.split(|&byte| is_sep(byte)) {
    match seg {
      b"" | b"." => {}
      b".." => {
        seg_li.pop();
      }
      other => seg_li.push(other),
    }
  }
  if seg_li.is_empty() {
    return Ok(ROOT.to_vec());
  }
  let mut out = Vec::with_capacity(raw.len() + 1);
  for seg in seg_li {
    out.push(b'/');
    out.extend_from_slice(seg);
  }
  Ok(out)
}

/// Parent directory of a normalized path.
pub(super) fn parent_of(path: &[u8]) -> &[u8] {
  match path.iter().rposition(|&byte| byte == b'/') {
    None | Some(0) => ROOT,
    Some(idx) => &path[..idx],
  }
}

/// Content and POSIX metadata of one simulated regular file inode.
#[derive(Default)]
pub(super) struct MockInode {
  pub(super) data: Vec<u8>,
  pub(super) birthtime_ns: i64,
  pub(super) mtime_ns: i64,
  pub(super) atime_ns: i64,
  pub(super) ctime_ns: i64,
  pub(super) mode: u32,
  pub(super) nlink: u64,
  /// Open handles referencing this inode; the last close frees it once unlinked.
  pub(super) open_cnt: u64,
}

impl MockInode {
  pub(super) fn new(now_ns: i64, mode: u32) -> Self {
    Self {
      data: Vec::new(),
      birthtime_ns: now_ns,
      mtime_ns: now_ns,
      atime_ns: now_ns,
      ctime_ns: now_ns,
      mode,
      nlink: 1,
      open_cnt: 0,
    }
  }
}

/// Directory or symbolic-link node metadata.
#[derive(Clone)]
pub(super) struct MetaStamp {
  pub(super) ino: u64,
  pub(super) birthtime_ns: i64,
  pub(super) mtime_ns: i64,
  pub(super) atime_ns: i64,
  pub(super) ctime_ns: i64,
}

impl MetaStamp {
  pub(super) fn new(ino: u64, now_ns: i64) -> Self {
    Self {
      ino,
      birthtime_ns: now_ns,
      mtime_ns: now_ns,
      atime_ns: now_ns,
      ctime_ns: now_ns,
    }
  }
}

/// One node of the in-memory tree.
pub(super) enum MockNode {
  File(u64),
  Dir(MetaStamp),
  Symlink { meta: MetaStamp, target: PathBuf },
}

impl MockNode {
  #[inline]
  pub(super) fn is_dir(&self) -> bool {
    matches!(self, Self::Dir(_))
  }
}

/// Active byte-range advisory lock held by an open handle.
#[derive(Clone, Copy)]
pub(super) struct ByteLock {
  pub(super) file_id: u64,
  pub(super) start: u64,
  pub(super) end: u64,
  pub(super) exclusive: bool,
}

/// One open file handle.
pub(super) struct MockHandle {
  pub(super) ino: u64,
  pub(super) opt: OpenOpt,
  pub(super) sync_cnt: u64,
  pub(super) advise_li: Vec<(u64, u64, Advise)>,
}

/// File handle returned by [`hio_trait::FsDriver::file_open`].
#[derive(Debug)]
pub struct MockFile {
  id: u64,
  // Keep the allocation identity, without keeping a discarded driver alive.
  owner: Weak<RefCell<MockInner>>,
}

impl MockFile {
  pub(crate) fn new(driver: &MockDriver, id: u64) -> Self {
    Self {
      id,
      owner: Rc::downgrade(driver.inner()),
    }
  }

  /// Only the owner may submit operations using this local slot.
  #[inline]
  pub(crate) fn id_for(&self, driver: &MockDriver) -> IoResult<u64> {
    if self.owner.as_ptr() == Rc::as_ptr(driver.inner()) {
      Ok(self.id)
    } else {
      Err(foreign_handle(TXT_FOREIGN_FILE))
    }
  }

  pub(crate) fn close(mut self, driver: &MockDriver) -> IoResult<()> {
    // A foreign close consumes the handle too. Leave the real owner for Drop.
    let id = self.id_for(driver)?;
    self.owner = Weak::new();
    driver.inner().borrow_mut().fs.file_close(id)
  }
}

impl Drop for MockFile {
  fn drop(&mut self) {
    if let Some(owner) = self.owner.upgrade() {
      let _ = owner.borrow_mut().fs.file_close(self.id);
    }
  }
}

/// In-memory file system with deterministic directory ordering, links and locks.
pub(crate) struct MockFs {
  pub(super) next_ino: u64,
  pub(super) next_raw: u64,
  pub(super) node_map: HashMap<Vec<u8>, MockNode>,
  pub(super) inode_map: HashMap<u64, MockInode>,
  pub(super) handle_li: Vec<Option<MockHandle>>,
  /// Ids freed by `file_close`, reused by the next `push_handle`.
  pub(super) vacant_handle_li: Vec<u64>,
  pub(super) raw_map: HashMap<u64, u64>,
  pub(super) lock_map: HashMap<u64, Vec<ByteLock>>,
  pub(super) now_ns: i64,
  pub(super) direct_io: bool,
  pub(super) birth_time_supported: bool,
  pub(super) vol_info: VolumeInfo,
}

impl MockFs {
  /// Creates a file system holding only the root directory.
  pub(crate) fn new() -> Self {
    let mut node_map = HashMap::new();
    node_map.insert(ROOT.to_vec(), MockNode::Dir(MetaStamp::new(2, 0)));
    Self {
      next_ino: 3,
      next_raw: 100,
      node_map,
      inode_map: HashMap::new(),
      handle_li: Vec::new(),
      vacant_handle_li: Vec::new(),
      raw_map: HashMap::new(),
      lock_map: HashMap::new(),
      now_ns: 0,
      direct_io: false,
      birth_time_supported: true,
      vol_info: VolumeInfo {
        case_insensitive: false,
        block_size: 4096,
        total_byte: 1024 * 1024 * 1024,
        avail_byte: 512 * 1024 * 1024,
      },
    }
  }

  pub(super) fn alloc_ino(&mut self) -> u64 {
    let ino = self.next_ino;
    self.next_ino = self.next_ino.wrapping_add(1).max(3);
    ino
  }

  /// Updates the time stamped on files written after this call.
  #[inline]
  pub(crate) fn set_now_ns(&mut self, now_ns: u64) {
    self.now_ns = i64::try_from(now_ns).unwrap_or(i64::MAX);
  }

  /// Selects whether [`OpenOpt::direct`] is honoured.
  #[inline]
  pub(crate) fn set_direct_io(&mut self, enabled: bool) {
    self.direct_io = enabled;
  }

  /// Whether [`OpenOpt::direct`] is honoured.
  #[inline]
  pub(crate) fn direct_io_enabled(&self) -> bool {
    self.direct_io
  }

  /// Controls whether simulated stats expose `birthtime_ns`.
  #[inline]
  pub(crate) fn set_birth_time_supported(&mut self, supported: bool) {
    self.birth_time_supported = supported;
  }

  /// Replaces simulated volume capability info returned by `fs_volume_info`.
  #[inline]
  pub(crate) fn set_volume_info(&mut self, info: VolumeInfo) {
    self.vol_info = info;
  }

  /// Returns simulated volume capability info.
  #[inline]
  pub(crate) fn volume_info(&self) -> VolumeInfo {
    self.vol_info
  }

  /// Resolves an open handle.
  pub(super) fn handle(&self, id: u64) -> IoResult<&MockHandle> {
    self
      .handle_li
      .get(id as usize)
      .and_then(Option::as_ref)
      .ok_or_else(|| err(io::ErrorKind::NotFound, TXT_NOT_FOUND))
  }

  /// Resolves an open handle for mutation.
  pub(super) fn handle_mut(&mut self, id: u64) -> IoResult<&mut MockHandle> {
    self
      .handle_li
      .get_mut(id as usize)
      .and_then(Option::as_mut)
      .ok_or_else(|| err(io::ErrorKind::NotFound, TXT_NOT_FOUND))
  }

  /// Rejects a parent that is missing or not a directory.
  pub(super) fn ensure_parent(&self, path: &[u8]) -> IoResult<()> {
    match self.node_map.get(parent_of(path)) {
      Some(MockNode::Dir(_)) => Ok(()),
      Some(_) => Err(err(io::ErrorKind::NotADirectory, TXT_NOT_DIR)),
      None => Err(err(io::ErrorKind::NotFound, TXT_NOT_FOUND)),
    }
  }

  pub(super) fn push_handle(&mut self, ino: u64, opt: OpenOpt) -> u64 {
    if let Some(inode) = self.inode_map.get_mut(&ino) {
      inode.open_cnt += 1;
    }
    let handle = MockHandle {
      ino,
      opt,
      sync_cnt: 0,
      advise_li: Vec::new(),
    };
    match self.vacant_handle_li.pop() {
      Some(id) => {
        self.handle_li[id as usize] = Some(handle);
        id
      }
      None => {
        let id = self.handle_li.len() as u64;
        self.handle_li.push(Some(handle));
        id
      }
    }
  }
}
