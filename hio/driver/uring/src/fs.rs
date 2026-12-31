#![cfg(all(target_os = "linux", feature = "fs"))]

//! Linux `io_uring` file-system primitives.
//!
//! Every operation is one completion-based entry: open, positional read and
//! write, flush, truncate, preallocate, advise, stat and the directory calls.
//! A positional transfer never touches the shared file offset, so many reads
//! and writes of one descriptor stay independent. A kernel too old for
//! `IORING_OP_FTRUNCATE` hands the fallback `ftruncate` to the disk worker, and
//! a directory flush chains an asynchronous open with an asynchronous fsync
//! while the opened descriptor travels inside the owner token, so a cancelled
//! flush never closes a descriptor the kernel still writes to.
//!
//! Files are opened unbuffered when the caller asks for [`OpenOpt::direct`];
//! the kernel then rejects a misaligned buffer or offset with `EINVAL`, which
//! reaches the caller unchanged instead of being hidden behind a copy.

use std::{
  cell::{Cell, RefCell},
  ffi::CString,
  future::Future,
  io,
  mem::{MaybeUninit, replace},
  os::{
    fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
    unix::ffi::OsStrExt,
  },
  path::Path,
  ptr,
  rc::{Rc, Weak},
  time::{Duration, Instant},
};

use hio_posix::{
  err::{invalid_input, range_error, retry_eintr},
  fs::{
    MAX_OFF, MkdirHost, TXT_PATH_NUL, mkdir_all_with, open_flag, path_to_cstring, read_dir_entry_li,
  },
};
use hio_slab::SlotKey;
use hio_trait::{
  Advise, BufResult, DirEntry, FileStat, FsDriver, IoBuf, IoBufMut, IoError, IoResult,
  IoSliceMutRaw, IoSliceRaw, OpenOpt, PathView, SyncMode, TXT_FILE_CLOSED, TXT_FOREIGN_FILE,
};

use crate::{
  cancel::{
    BoxRawGuard, BufRawGuard, CTX_BYTE_CNT, CloseOp, OpFuture, UringOp, complete_recv,
    complete_send, res_ok,
  },
  fixedfd::{NO_FIXED_IDX, decode_fixed_idx, defer_fixed_release},
  scratch::{PATH_BUF_LEN, PooledPath},
  uring::{
    DriverInner, UringDriver,
    abi::{
      IORING_FSYNC_DATASYNC, STATX_BASIC_MASK, STATX_BTIME, Sqe, Statx, StatxTimestamp, op_code,
    },
  },
};

/// Shared descriptor and fixed-table index an asynchronous file operation addresses.
type FileTarget = (Rc<OwnedFd>, Option<u32>);

pub use file::UringFile;
#[cfg(feature = "test-support")]
#[doc(hidden)]
pub use file::{__NOWAIT_RETRY_MAX, __Nowait, __ftruncate_blocking, __nowait_refusal};
pub(crate) use file::{FAST_IOV_CNT, WriteMode};
use hio_posix::MAX_RW_LEN;

mod driver;
mod file;
mod op;
