//! File system scenarios over one shared data file.
//!
//! The scenes cover the sequential 1 MiB sweep, the 4 KiB random read pattern
//! from the hot page cache, the sequential write sweep, the open-close churn
//! and the vectored write batch. Each library runs its idiomatic file type,
//! and `hio_fs` fills the hio seat with one extra 4 KiB direct I/O scene.

use std::{
  env::{temp_dir, var_os},
  fs,
  io::{Read as _, Write},
  path::{Path, PathBuf},
  process::id,
  slice::from_raw_parts_mut,
  sync::OnceLock,
};

use fastrand::Rng;
use fs::File;

#[cfg(feature = "bench-compio")]
use crate::lib_meta::META_COMPIO;
#[cfg(feature = "bench-smol")]
use crate::lib_meta::META_SMOL;
#[cfg(feature = "bench-tokio")]
use crate::lib_meta::META_TOKIO_CT;
use crate::{Registry, RowMeta, lib_meta::META_STD};

mod std_fs;

/// Shared implementation of the buffered async file scenes.
#[cfg(any(feature = "bench-tokio", feature = "bench-smol"))]
mod async_fs;
#[cfg(feature = "bench-tokio")]
mod tokio_fs;

#[cfg(feature = "bench-compio")]
mod compio_fs;
mod hio_fs;
#[cfg(feature = "bench-smol")]
mod smol_fs;

/// Size of the shared data file, in bytes.
pub(crate) const FILE_BYTE: u64 = 64 << 20;
/// Chunk size of the sequential scenes, in bytes.
pub(crate) const CHUNK: usize = 1 << 20;
/// Chunk size of the random read scene, in bytes.
pub(crate) const RAND: usize = 4096;
/// Offset entries of the random read pattern.
pub(crate) const RAND_CNT: usize = 4096;
/// Segment byte length of each piece in `fs/writev_batch`.
pub(crate) const VEC_SEG_LEN: usize = 4096;
/// Number of segments per batch in `fs/writev_batch`.
pub(crate) const VEC_SEG_CNT: usize = 4;
/// Total payload bytes written per iteration in `fs/writev_batch`.
pub(crate) const VEC_BATCH_BYTES: u64 = (VEC_SEG_LEN * VEC_SEG_CNT) as u64;

/// Bounded rolling offset for `fs/writev_batch` across iterations.
#[inline]
pub(crate) fn rolling_vec_off(idx: u64) -> u64 {
  (idx % 256) * VEC_BATCH_BYTES
}

/// Environment override naming the directory Direct I/O is probed and run in.
pub(crate) const DIRECT_DIR_ENV: &str = "HIO_BENCH_DIRECT_DIR";
/// Bytes of the Direct I/O alignment probe, one page.
const DIRECT_PROBE_BYTE: usize = 4096;

/// Path of the shared data file, unique per process.
pub(crate) fn data_path() -> PathBuf {
  temp_dir().join(format!("hio_bench_fs_{}.bin", id()))
}

/// Path of the Direct I/O data file inside `dir`, unique per process.
fn direct_file_path(dir: &Path) -> PathBuf {
  dir.join(format!("hio_bench_fs_direct_{}.bin", id()))
}

/// Path of the Direct I/O data file, on the probed unbuffered directory.
pub(crate) fn direct_data_path() -> PathBuf {
  direct_file_path(direct_dir().expect("direct directory probed at registration"))
}

/// Directory the Direct I/O scenes may use, or `None` when the host rejects
/// aligned unbuffered I/O there.
///
/// The probe runs while the registry is assembled: a tmpfs answers `EINVAL` to
/// `O_DIRECT`, and a scene that silently fell back to buffered reads would be
/// mislabelled. The environment override is tried first, then the platform
/// temporary and persistent temporary directories.
pub(crate) fn direct_dir() -> Option<&'static Path> {
  static DIR: OnceLock<Option<PathBuf>> = OnceLock::new();
  DIR
    .get_or_init(|| {
      // An explicit override is exclusive: silently probing another directory
      // would mislabel where the direct rows ran.
      if let Some(dir) = var_os(DIRECT_DIR_ENV) {
        let dir = PathBuf::from(dir);
        return probe_direct(&dir).then_some(dir);
      }
      let candidate_li = [temp_dir(), PathBuf::from("/var/tmp"), PathBuf::from(".")];
      candidate_li.into_iter().find(|dir| probe_direct(dir))
    })
    .as_deref()
}

/// Writes and reads one aligned page in `dir` through the unbuffered path.
fn probe_direct(dir: &Path) -> bool {
  if !dir.is_dir() {
    return false;
  }
  let path = dir.join(format!("hio_bench_direct_probe_{}.bin", id()));
  if fs::write(&path, [0_u8; DIRECT_PROBE_BYTE]).is_err() {
    return false;
  }
  let ok = probe_read(&path);
  let _ = fs::remove_file(&path);
  ok
}

/// Reads the probe file through the platform unbuffered path.
fn probe_read(path: &Path) -> bool {
  #[cfg(any(target_os = "linux", target_os = "macos"))]
  {
    #[cfg(target_os = "linux")]
    use std::os::unix::fs::OpenOptionsExt;
    let mut opt = fs::OpenOptions::new();
    opt.read(true);
    #[cfg(target_os = "linux")]
    opt.custom_flags(libc::O_DIRECT);
    let Ok(mut file) = opt.open(path) else {
      return false;
    };
    #[cfg(target_os = "macos")]
    {
      use std::os::fd::AsRawFd;
      // SAFETY: the descriptor is open for the lifetime of `file`.
      if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_NOCACHE, 1) } < 0 {
        return false;
      }
    }
    // `O_DIRECT` also demands an aligned buffer, offset and length.
    let mut raw = vec![0_u8; DIRECT_PROBE_BYTE * 2];
    let base = raw.as_mut_ptr() as usize;
    let skip = (DIRECT_PROBE_BYTE - base % DIRECT_PROBE_BYTE) % DIRECT_PROBE_BYTE;
    // SAFETY: `skip + DIRECT_PROBE_BYTE <= 2 * DIRECT_PROBE_BYTE` and the
    // allocation stays alive for the whole read.
    let buf = unsafe { from_raw_parts_mut(raw.as_mut_ptr().add(skip), DIRECT_PROBE_BYTE) };
    file.read_exact(buf).is_ok()
  }
  #[cfg(target_os = "windows")]
  {
    use std::os::windows::fs::OpenOptionsExt;
    // FILE_FLAG_NO_BUFFERING, the flag hio_fs passes on this platform.
    const FILE_FLAG_NO_BUFFERING: u32 = 0x2000_0000;
    let Ok(mut file) = fs::OpenOptions::new()
      .read(true)
      .custom_flags(FILE_FLAG_NO_BUFFERING)
      .open(path)
    else {
      return false;
    };
    let mut raw = vec![0_u8; DIRECT_PROBE_BYTE * 2];
    let base = raw.as_mut_ptr() as usize;
    let skip = (DIRECT_PROBE_BYTE - base % DIRECT_PROBE_BYTE) % DIRECT_PROBE_BYTE;
    // SAFETY: the aligned window stays inside the live allocation.
    let buf = unsafe { from_raw_parts_mut(raw.as_mut_ptr().add(skip), DIRECT_PROBE_BYTE) };
    file.read_exact(buf).is_ok()
  }
  #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
  {
    let _ = path;
    false
  }
}

/// Writes the shared data file once per process.
pub(crate) fn ensure_data() {
  let path = data_path();
  if path.exists() {
    return;
  }
  let mut f = File::create(&path).unwrap();
  let block = vec![0x6b_u8; CHUNK];
  for _ in 0..FILE_BYTE / CHUNK as u64 {
    f.write_all(&block).unwrap();
  }
}

/// Deterministic random read pattern over the data file.
pub(crate) fn offset_li() -> Vec<u64> {
  let mut rng = Rng::with_seed(0x5eed);
  let limit = FILE_BYTE - RAND as u64;
  (0..RAND_CNT)
    .map(|_| (rng.u64(0..limit) / RAND as u64) * RAND as u64)
    .collect()
}

/// Writes the Direct I/O data file once per process.
pub(crate) fn ensure_direct_data() {
  let path = direct_data_path();
  if path.exists() {
    return;
  }
  let mut f = File::create(&path).expect("create direct data");
  let block = vec![0x6b_u8; CHUNK];
  for _ in 0..FILE_BYTE / CHUNK as u64 {
    f.write_all(&block).expect("fill direct data");
  }
}

/// Removes the shared data files this process created.
///
/// Both files live for the whole run, far longer than any single case, so the
/// case-level [`TempFile`] guard cannot own them. The runner holds this guard
/// instead and removes them when the run ends, including on unwinding.
pub(crate) struct DataGuard;

impl Drop for DataGuard {
  fn drop(&mut self) {
    let _ = fs::remove_file(data_path());
    if let Some(dir) = direct_dir() {
      let _ = fs::remove_file(direct_file_path(dir));
    }
  }
}

/// Removes one temporary file when its case drops.
pub(crate) struct TempFile(pub PathBuf);

impl Drop for TempFile {
  fn drop(&mut self) {
    let _ = fs::remove_file(&self.0);
  }
}

/// Writes the shared write target away before a fresh batch.
pub(crate) fn reset_write_target(path: &Path) {
  let _ = fs::remove_file(path);
}

/// Registers every file scene of the available runtimes.
pub fn reg(reg: &mut Registry) {
  reg.set_meta(META_STD);
  std_fs::reg(reg);
  #[cfg(feature = "bench-tokio")]
  {
    reg.set_meta(META_TOKIO_CT);
    tokio_fs::reg(reg);
  }
  #[cfg(feature = "bench-smol")]
  {
    reg.set_meta(META_SMOL);
    smol_fs::reg(reg);
  }
  // The `hio` file seats select `io_uring` or `epoll` inside the runtime, so
  // they stay available on any Linux kernel. The direct row stamps its own
  // `direct` flag inside `hio_fs::reg`.
  reg.set_available(true);
  hio_fs::reg(reg);
  // `compio` requires `io_uring`; older kernels register it as unavailable so
  // the registry still builds.
  reg.uring_group(|reg| {
    #[cfg(feature = "bench-compio")]
    {
      reg.set_meta(META_COMPIO);
      compio_fs::reg(reg);
    }
  });
  reg.set_meta(RowMeta::default());
}
