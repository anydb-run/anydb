//! Namespace operations: stats, directories, links, rename and listing.

use std::{io, path::Path};

use hio_trait::{BulkDirEntry, DirEntry, FileStat, IoError, IoResult, PathOwned};

use super::{
  MODE_DIR, MODE_SYMLINK, MetaStamp, MockFs, MockNode, ROOT, TXT_BAD_RENAME, TXT_IS_DIR,
  TXT_NOT_DIR, TXT_NOT_EMPTY, TXT_NOT_FOUND, TXT_NOT_SYMLINK, normalize,
};
use crate::error::err;

impl MockFs {
  fn stat_node(&self, node: &MockNode) -> IoResult<FileStat> {
    match node {
      MockNode::File(ino) => {
        let inode = self
          .inode_map
          .get(ino)
          .ok_or_else(|| err(io::ErrorKind::NotFound, TXT_NOT_FOUND))?;
        Ok(FileStat {
          size: inode.data.len() as u64,
          is_file: true,
          is_dir: false,
          mtime_ns: inode.mtime_ns,
          birthtime_ns: self.birth_time_supported.then_some(inode.birthtime_ns),
          atime_ns: inode.atime_ns,
          ctime_ns: inode.ctime_ns,
          ino: *ino,
          mode: inode.mode,
          nlink: inode.nlink,
        })
      }
      MockNode::Dir(meta) => Ok(FileStat {
        size: 0,
        is_file: false,
        is_dir: true,
        mtime_ns: meta.mtime_ns,
        birthtime_ns: self.birth_time_supported.then_some(meta.birthtime_ns),
        atime_ns: meta.atime_ns,
        ctime_ns: meta.ctime_ns,
        ino: meta.ino,
        mode: MODE_DIR,
        nlink: 2,
      }),
      MockNode::Symlink { meta, target } => Ok(FileStat {
        size: target.as_os_str().len() as u64,
        is_file: false,
        is_dir: false,
        mtime_ns: meta.mtime_ns,
        birthtime_ns: self.birth_time_supported.then_some(meta.birthtime_ns),
        atime_ns: meta.atime_ns,
        ctime_ns: meta.ctime_ns,
        ino: meta.ino,
        mode: MODE_SYMLINK,
        nlink: 1,
      }),
    }
  }

  /// Metadata of a path.
  pub(crate) fn fs_stat(&self, path: &Path) -> IoResult<FileStat> {
    let path = normalize(path)?;
    let node = self
      .node_map
      .get(&path)
      .ok_or_else(|| err(io::ErrorKind::NotFound, TXT_NOT_FOUND))?;
    self.stat_node(node)
  }

  /// Creates one directory.
  pub(crate) fn fs_mkdir(&mut self, path: &Path) -> IoResult<()> {
    let path = normalize(path)?;
    if self.node_map.contains_key(&path) {
      return Err(IoError::from(io::Error::from(io::ErrorKind::AlreadyExists)));
    }
    self.ensure_parent(&path)?;
    let ino = self.alloc_ino();
    self
      .node_map
      .insert(path, MockNode::Dir(MetaStamp::new(ino, self.now_ns)));
    Ok(())
  }

  /// Creates a directory together with every missing parent.
  pub(crate) fn fs_mkdir_all(&mut self, path: &Path) -> IoResult<()> {
    let path = normalize(path)?;
    if path.as_slice() == ROOT {
      return Ok(());
    }
    let mut cur: Vec<u8> = Vec::new();
    for seg in path
      .split(|&byte| byte == b'/')
      .filter(|seg| !seg.is_empty())
    {
      cur.push(b'/');
      cur.extend_from_slice(seg);
      match self.node_map.get(&cur) {
        Some(MockNode::Dir(_)) => {}
        Some(_) => return Err(err(io::ErrorKind::NotADirectory, TXT_NOT_DIR)),
        None => {
          let ino = self.alloc_ino();
          self
            .node_map
            .insert(cur.clone(), MockNode::Dir(MetaStamp::new(ino, self.now_ns)));
        }
      }
    }
    Ok(())
  }

  /// Removes one file or symlink.
  pub(crate) fn fs_unlink(&mut self, path: &Path) -> IoResult<()> {
    let path = normalize(path)?;
    match self.node_map.get(&path) {
      Some(MockNode::File(ino)) => {
        let ino = *ino;
        self.node_map.remove(&path);
        self.drop_file_link(ino);
        Ok(())
      }
      Some(MockNode::Symlink { .. }) => {
        self.node_map.remove(&path);
        Ok(())
      }
      Some(MockNode::Dir(_)) => Err(err(io::ErrorKind::IsADirectory, TXT_IS_DIR)),
      None => Err(err(io::ErrorKind::NotFound, TXT_NOT_FOUND)),
    }
  }

  /// Drops one directory link to `ino`.
  ///
  /// POSIX keeps the inode and its data alive while any handle still refers to
  /// it, so the entry is freed only once both `nlink` and `open_cnt` reach zero.
  pub(super) fn drop_file_link(&mut self, ino: u64) {
    let Some(inode) = self.inode_map.get_mut(&ino) else {
      return;
    };
    inode.nlink = inode.nlink.saturating_sub(1);
    if inode.nlink == 0 && inode.open_cnt == 0 {
      self.inode_map.remove(&ino);
    }
  }

  /// Removes one empty directory.
  pub(crate) fn fs_rmdir(&mut self, path: &Path) -> IoResult<()> {
    let path = normalize(path)?;
    if path.as_slice() == ROOT {
      return Err(IoError::from(io::Error::from(io::ErrorKind::InvalidInput)));
    }
    match self.node_map.get(&path) {
      Some(MockNode::Dir(_)) => {}
      Some(_) => return Err(err(io::ErrorKind::NotADirectory, TXT_NOT_DIR)),
      None => return Err(err(io::ErrorKind::NotFound, TXT_NOT_FOUND)),
    }
    if !self.is_empty_dir(&path) {
      return Err(err(io::ErrorKind::DirectoryNotEmpty, TXT_NOT_EMPTY));
    }
    self.node_map.remove(&path);
    Ok(())
  }

  /// Whether a directory holds no child.
  fn is_empty_dir(&self, path: &[u8]) -> bool {
    let mut prefix = path.to_vec();
    prefix.push(b'/');
    !self.node_map.keys().any(|key| key.starts_with(&prefix))
  }

  /// Renames a file or a directory subtree.
  pub(crate) fn fs_rename(&mut self, src: &Path, dst: &Path) -> IoResult<()> {
    let src = normalize(src)?;
    let dst = normalize(dst)?;
    if src == ROOT || dst == ROOT {
      return Err(IoError::from(io::Error::from(io::ErrorKind::InvalidInput)));
    }
    let mut src_prefix = src.clone();
    src_prefix.push(b'/');
    if dst.starts_with(&src_prefix) {
      return Err(err(io::ErrorKind::InvalidInput, TXT_BAD_RENAME));
    }
    let Some(source) = self.node_map.get(&src) else {
      return Err(err(io::ErrorKind::NotFound, TXT_NOT_FOUND));
    };
    if src == dst {
      return Ok(());
    }
    if let Some(target) = self.node_map.get(&dst) {
      match (source, target) {
        // Distinct names for one inode must retain both directory entries.
        (MockNode::File(a), MockNode::File(b)) if a == b => return Ok(()),
        (MockNode::Dir(_), MockNode::Dir(_)) => {
          if !self.is_empty_dir(&dst) {
            return Err(err(io::ErrorKind::DirectoryNotEmpty, TXT_NOT_EMPTY));
          }
        }
        (MockNode::Dir(_), _) => return Err(err(io::ErrorKind::NotADirectory, TXT_NOT_DIR)),
        (_, MockNode::Dir(_)) => return Err(err(io::ErrorKind::IsADirectory, TXT_IS_DIR)),
        (_, MockNode::File(ino)) => self.drop_file_link(*ino),
        (_, MockNode::Symlink { .. }) => {}
      }
    } else {
      self.ensure_parent(&dst)?;
    }
    let move_li: Vec<Vec<u8>> = self
      .node_map
      .keys()
      .filter(|key| key.as_slice() == src.as_slice() || key.starts_with(&src_prefix))
      .cloned()
      .collect();
    for old in move_li {
      let Some(node) = self.node_map.remove(&old) else {
        continue;
      };
      let mut new = dst.clone();
      new.extend_from_slice(&old[src.len()..]);
      self.node_map.insert(new, node);
    }
    Ok(())
  }

  /// Flushes a directory entry.
  pub(crate) fn fs_sync_dir(&self, path: &Path) -> IoResult<()> {
    let path = normalize(path)?;
    match self.node_map.get(&path) {
      Some(MockNode::Dir(_)) => Ok(()),
      Some(_) => Err(err(io::ErrorKind::NotADirectory, TXT_NOT_DIR)),
      None => Err(err(io::ErrorKind::NotFound, TXT_NOT_FOUND)),
    }
  }

  /// Reads target path of a symbolic link.
  pub(crate) fn fs_read_link(&self, path: &Path) -> IoResult<PathOwned> {
    let path = normalize(path)?;
    match self.node_map.get(&path) {
      Some(MockNode::Symlink { target, .. }) => Ok(PathOwned::from(target.as_os_str())),
      Some(_) => Err(err(io::ErrorKind::InvalidInput, TXT_NOT_SYMLINK)),
      None => Err(err(io::ErrorKind::NotFound, TXT_NOT_FOUND)),
    }
  }

  /// Creates a symbolic link at `dst` pointing to `src`.
  pub(crate) fn fs_symlink(&mut self, src: &Path, dst: &Path) -> IoResult<()> {
    let dst = normalize(dst)?;
    if self.node_map.contains_key(&dst) {
      return Err(IoError::from(io::Error::from(io::ErrorKind::AlreadyExists)));
    }
    self.ensure_parent(&dst)?;
    let ino = self.alloc_ino();
    self.node_map.insert(
      dst,
      MockNode::Symlink {
        meta: MetaStamp::new(ino, self.now_ns),
        target: src.to_path_buf(),
      },
    );
    Ok(())
  }

  /// Creates a hard link at `dst` referencing regular file `src`.
  pub(crate) fn fs_hard_link(&mut self, src: &Path, dst: &Path) -> IoResult<()> {
    let src = normalize(src)?;
    let dst = normalize(dst)?;
    if self.node_map.contains_key(&dst) {
      return Err(IoError::from(io::Error::from(io::ErrorKind::AlreadyExists)));
    }
    let Some(node) = self.node_map.get(&src) else {
      return Err(err(io::ErrorKind::NotFound, TXT_NOT_FOUND));
    };
    let ino = match node {
      MockNode::File(ino) => *ino,
      MockNode::Dir(_) => return Err(err(io::ErrorKind::PermissionDenied, TXT_IS_DIR)),
      MockNode::Symlink { .. } => {
        return Err(err(io::ErrorKind::InvalidInput, TXT_NOT_SYMLINK));
      }
    };
    self.ensure_parent(&dst)?;
    if let Some(inode) = self.inode_map.get_mut(&ino) {
      inode.nlink += 1;
      inode.ctime_ns = self.now_ns;
    }
    self.node_map.insert(dst, MockNode::File(ino));
    Ok(())
  }

  /// Updates `atime_ns` and `mtime_ns` on `path` without following a symlink.
  pub(crate) fn fs_set_time(
    &mut self,
    path: &Path,
    atime_ns: Option<i64>,
    mtime_ns: Option<i64>,
  ) -> IoResult<()> {
    let path = normalize(path)?;
    match self.node_map.get_mut(&path) {
      Some(MockNode::File(ino)) => {
        let ino = *ino;
        let inode = self
          .inode_map
          .get_mut(&ino)
          .ok_or_else(|| err(io::ErrorKind::NotFound, TXT_NOT_FOUND))?;
        if let Some(at) = atime_ns {
          inode.atime_ns = at;
        }
        if let Some(mt) = mtime_ns {
          inode.mtime_ns = mt;
        }
        Ok(())
      }
      Some(MockNode::Dir(meta) | MockNode::Symlink { meta, .. }) => {
        if let Some(at) = atime_ns {
          meta.atime_ns = at;
        }
        if let Some(mt) = mtime_ns {
          meta.mtime_ns = mt;
        }
        Ok(())
      }
      None => Err(err(io::ErrorKind::NotFound, TXT_NOT_FOUND)),
    }
  }

  /// Lists the direct children of a directory in name order.
  pub(crate) fn fs_read_dir(&self, path: &Path) -> IoResult<Vec<DirEntry>> {
    let bulk_li = self.fs_read_dir_bulk(path)?;
    Ok(
      bulk_li
        .into_iter()
        .map(|entry| DirEntry {
          name: entry.name,
          is_file: entry.is_file,
          is_dir: entry.is_dir,
        })
        .collect(),
    )
  }

  /// Single-pass simulated bulk listing returning [`BulkDirEntry`] sorted by name.
  pub(crate) fn fs_read_dir_bulk(&self, path: &Path) -> IoResult<Vec<BulkDirEntry>> {
    let path = normalize(path)?;
    match self.node_map.get(&path) {
      Some(MockNode::Dir(_)) => {}
      Some(_) => return Err(err(io::ErrorKind::NotADirectory, TXT_NOT_DIR)),
      None => return Err(err(io::ErrorKind::NotFound, TXT_NOT_FOUND)),
    }
    let prefix = if path.as_slice() == ROOT {
      ROOT.to_vec()
    } else {
      let mut prefix = path.clone();
      prefix.push(b'/');
      prefix
    };
    let mut entry_li: Vec<BulkDirEntry> = Vec::new();
    for (key, node) in &self.node_map {
      if !key.starts_with(&prefix) {
        continue;
      }
      let rest = &key[prefix.len()..];
      if rest.is_empty() || rest.contains(&b'/') {
        continue;
      }
      let st = self.stat_node(node)?;
      entry_li.push(BulkDirEntry {
        name: PathOwned::from(rest),
        size: st.size,
        mtime_ns: st.mtime_ns,
        birthtime_ns: st.birthtime_ns,
        ino: st.ino,
        mode: st.mode,
        is_file: st.is_file,
        is_dir: st.is_dir,
        is_symlink: matches!(node, MockNode::Symlink { .. }),
      });
    }
    // Compare the encoded bytes: `PathOwned` derefs to `Path` only on Unix, so
    // the byte order keeps the sort identical on every backend.
    entry_li.sort_unstable_by(|a, b| a.name.as_bytes().cmp(b.name.as_bytes()));
    Ok(entry_li)
  }
}
