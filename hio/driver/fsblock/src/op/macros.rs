//! Forwarding macros for the readiness backends.

/// Declares the thin file handle a readiness backend exposes around [`crate::BlockFile`].
///
/// Both `epoll` and `kqueue` wrap the same shared handle, forward the same
/// accessors and print the same debug view, so one expansion keeps the two
/// copies from drifting. The loop owner names the cell the handle belongs to.
#[macro_export]
macro_rules! impl_fsblock_file {
  ($file:ident, $owner:ty) => {
    /// File handle adopted by one loop.
    pub struct $file($crate::BlockFile<$owner>);

    impl $file {
      /// Raw descriptor, or `-1` once the handle was closed.
      #[inline]
      pub fn raw_fd(&self) -> ::std::os::fd::RawFd {
        $crate::BlockFile::raw_fd(&self.0)
      }

      /// Wraps a handle already adopted by this loop.
      #[inline]
      pub(crate) fn from_block(block: $crate::BlockFile<$owner>) -> Self {
        Self(block)
      }

      /// Unwraps the shared handle behind this file.
      #[inline]
      pub(crate) fn into_block(self) -> $crate::BlockFile<$owner> {
        self.0
      }

      /// Borrows the shared handle behind this file.
      #[inline]
      pub(crate) fn inner_block(&self) -> &$crate::BlockFile<$owner> {
        &self.0
      }
    }

    impl ::std::os::fd::AsRawFd for $file {
      #[inline]
      fn as_raw_fd(&self) -> ::std::os::fd::RawFd {
        $crate::BlockFile::raw_fd(&self.0)
      }
    }

    impl ::std::fmt::Debug for $file {
      fn fmt(&self, f: &mut ::std::fmt::Formatter<'_>) -> ::std::fmt::Result {
        f.debug_struct(::core::stringify!($file))
          .field("fd", &self.raw_fd())
          .finish()
      }
    }
  };
}

/// Implements [`hio_trait::FsExtDriver`] for one blocking-file backend driver.
///
/// The readiness backends differ only in the driver type and the public file
/// handle they return, so one declarative expansion keeps the forwarded
/// contract from drifting between them.
#[macro_export]
macro_rules! fs_ext_driver_impl {
  ($driver:ty, $file:ty) => {
    impl ::hio_trait::FsExtDriver for $driver {
      type RawHandle = ::core::ffi::c_int;

      unsafe fn file_from_raw(&self, raw: Self::RawHandle) -> ::hio_trait::IoResult<Self::File> {
        // SAFETY: the caller transferred exclusive ownership of the validated
        // open descriptor, and `op::file_from_raw` takes that ownership over.
        unsafe { $crate::op::file_from_raw(self, raw) }.map(<$file>::from_block)
      }

      fn file_readv_at<'a, B: ::hio_trait::IoVecBufMut>(
        &'a self,
        file: &'a Self::File,
        buf: B,
        off: u64,
      ) -> impl ::core::future::Future<Output = ::hio_trait::BufResult<usize, B>> + use<'a, B> {
        $crate::op::file_readv_at(self, file.inner_block(), buf, off)
      }

      fn file_writev_at<'a, B: ::hio_trait::IoVecBuf>(
        &'a self,
        file: &'a Self::File,
        buf: B,
        off: u64,
      ) -> impl ::core::future::Future<Output = ::hio_trait::BufResult<usize, B>> + use<'a, B> {
        $crate::op::file_writev_at(self, file.inner_block(), buf, off)
      }

      fn file_try_lock_range<'a>(
        &'a self,
        file: &'a Self::File,
        off: u64,
        len: u64,
        exclusive: bool,
      ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<bool>> + use<'a> {
        $crate::op::file_try_lock_range(self, file.inner_block(), off, len, exclusive)
      }

      fn file_unlock_range<'a>(
        &'a self,
        file: &'a Self::File,
        off: u64,
        len: u64,
      ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<()>> + use<'a> {
        $crate::op::file_unlock_range(self, file.inner_block(), off, len)
      }

      fn fs_read_link<'a, 'b>(
        &'a self,
        path: ::hio_trait::PathView<'b>,
      ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<::hio_trait::PathOwned>>
      + use<'a, 'b> {
        $crate::op::fs_read_link(self, path)
      }

      fn fs_symlink<'a, 'b, 'c>(
        &'a self,
        src: ::hio_trait::PathView<'b>,
        dst: ::hio_trait::PathView<'c>,
      ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<()>> + use<'a, 'b, 'c> {
        $crate::op::fs_symlink(self, src, dst)
      }

      fn fs_hard_link<'a, 'b, 'c>(
        &'a self,
        src: ::hio_trait::PathView<'b>,
        dst: ::hio_trait::PathView<'c>,
      ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<()>> + use<'a, 'b, 'c> {
        $crate::op::fs_hard_link(self, src, dst)
      }

      fn fs_set_time<'a, 'b>(
        &'a self,
        path: ::hio_trait::PathView<'b>,
        atime_ns: Option<i64>,
        mtime_ns: Option<i64>,
      ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<()>> + use<'a, 'b> {
        $crate::op::fs_set_time(self, path, atime_ns, mtime_ns)
      }
    }
  };
}

/// Implements [`hio_trait::FsDriver`] for one blocking-file backend driver.
///
/// The readiness backends differ only in the driver type and the public file
/// handle they wrap, so one declarative expansion keeps the forwarded contract
/// from drifting between them, exactly like [`fs_ext_driver_impl`].
///
/// Backends whose platform exposes extra device primitives append them after
/// the file handle, each wrapped in a brace block, so the shared engine stays
/// free of Linux or Darwin ioctls.
#[macro_export]
macro_rules! fs_driver_impl {
  ($driver:ty, $file:ty, block = ($block_fn:path, $sector_fn:path, $discard_fn:path)) => {
    impl $driver {
      /// Queries the usable capacity of `file` in bytes on the disk worker.
      pub async fn block_size_byte(&self, file: &$file) -> ::hio_trait::IoResult<u64> {
        $crate::op::block_size_byte(self, <$file>::inner_block(file), $block_fn).await
      }

      /// Queries the logical sector size of `file` in bytes on the disk worker.
      pub async fn logical_sector_byte(&self, file: &$file) -> ::hio_trait::IoResult<u32> {
        $crate::op::logical_sector_byte(self, <$file>::inner_block(file), $sector_fn).await
      }

      /// Discards `[offset, offset + len)` of `file` on the disk worker.
      pub async fn discard_range(
        &self,
        file: &$file,
        offset: u64,
        len: u64,
      ) -> ::hio_trait::IoResult<()> {
        $crate::op::discard_range(self, <$file>::inner_block(file), offset, len, $discard_fn).await
      }
    }

    $crate::fs_driver_impl!(
      $driver,
      $file,
      {
        fn file_block_size_byte<'a>(
          &'a self,
          file: &'a Self::File,
        ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<u64>> + use<'a> {
          $crate::op::block_size_byte(self, <$file>::inner_block(file), $block_fn)
        }
      },
      {
        fn file_logical_sector_byte<'a>(
          &'a self,
          file: &'a Self::File,
        ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<u32>> + use<'a> {
          $crate::op::logical_sector_byte(self, <$file>::inner_block(file), $sector_fn)
        }
      },
      {
        fn file_discard_range<'a>(
          &'a self,
          file: &'a Self::File,
          offset: u64,
          len: u64,
        ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<()>> + use<'a> {
          $crate::op::discard_range(self, <$file>::inner_block(file), offset, len, $discard_fn)
        }
      }
    );
  };
  ($driver:ty, $file:ty $(, { $($extra:tt)* })*) => {
    impl ::hio_trait::FsDriver for $driver {
      type File = $file;

      fn file_open<'a, 'b>(
        &'a self,
        path: ::hio_trait::PathView<'b>,
        opt: ::hio_trait::OpenOpt,
      ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<Self::File>> + use<'a, 'b>
      {
        let opened = $crate::op::file_open(self, path, opt);
        async move { opened.await.map(<$file>::from_block) }
      }

      fn file_read_at<'a, B: ::hio_trait::IoBufMut>(
        &'a self,
        file: &'a Self::File,
        buf: B,
        off: u64,
      ) -> impl ::core::future::Future<Output = ::hio_trait::BufResult<usize, B>> + use<'a, B> {
        $crate::op::file_read_at(self, file.inner_block(), buf, off)
      }

      fn file_write_at<'a, B: ::hio_trait::IoBuf>(
        &'a self,
        file: &'a Self::File,
        buf: B,
        off: u64,
      ) -> impl ::core::future::Future<Output = ::hio_trait::BufResult<usize, B>> + use<'a, B> {
        $crate::op::file_write_at(self, file.inner_block(), buf, off)
      }

      fn file_sync<'a>(
        &'a self,
        file: &'a Self::File,
        mode: ::hio_trait::SyncMode,
      ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<()>> + use<'a> {
        $crate::op::file_sync(self, file.inner_block(), mode)
      }

      fn file_set_len<'a>(
        &'a self,
        file: &'a Self::File,
        len: u64,
      ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<()>> + use<'a> {
        $crate::op::file_set_len(self, file.inner_block(), len)
      }

      fn file_alloc<'a>(
        &'a self,
        file: &'a Self::File,
        off: u64,
        len: u64,
      ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<()>> + use<'a> {
        $crate::op::file_alloc(self, file.inner_block(), off, len)
      }

      fn file_advise<'a>(
        &'a self,
        file: &'a Self::File,
        off: u64,
        len: u64,
        mode: ::hio_trait::Advise,
      ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<()>> + use<'a> {
        $crate::op::file_advise(self, file.inner_block(), off, len, mode)
      }

      fn file_stat<'a>(
        &'a self,
        file: &'a Self::File,
      ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<::hio_trait::FileStat>> + use<'a>
      {
        $crate::op::file_stat(self, file.inner_block())
      }

      fn file_close<'a>(
        &'a self,
        file: Self::File,
      ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<()>> + use<'a> {
        $crate::op::file_close(self, file.into_block())
      }

      fn fs_stat<'a, 'b>(
        &'a self,
        path: ::hio_trait::PathView<'b>,
      ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<::hio_trait::FileStat>>
      + use<'a, 'b> {
        $crate::op::fs_stat(self, path)
      }

      fn fs_mkdir<'a, 'b>(
        &'a self,
        path: ::hio_trait::PathView<'b>,
      ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<()>> + use<'a, 'b> {
        $crate::op::fs_mkdir(self, path)
      }

      fn fs_mkdir_all<'a, 'b>(
        &'a self,
        path: ::hio_trait::PathView<'b>,
      ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<()>> + use<'a, 'b> {
        $crate::op::fs_mkdir_all(self, path)
      }

      fn fs_unlink<'a, 'b>(
        &'a self,
        path: ::hio_trait::PathView<'b>,
      ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<()>> + use<'a, 'b> {
        $crate::op::fs_unlink(self, path)
      }

      fn fs_rmdir<'a, 'b>(
        &'a self,
        path: ::hio_trait::PathView<'b>,
      ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<()>> + use<'a, 'b> {
        $crate::op::fs_rmdir(self, path)
      }

      fn fs_rename<'a, 'b, 'c>(
        &'a self,
        src: ::hio_trait::PathView<'b>,
        dst: ::hio_trait::PathView<'c>,
      ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<()>> + use<'a, 'b, 'c> {
        $crate::op::fs_rename(self, src, dst)
      }

      fn fs_sync_dir<'a, 'b>(
        &'a self,
        path: ::hio_trait::PathView<'b>,
      ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<()>> + use<'a, 'b> {
        $crate::op::fs_sync_dir(self, path)
      }

      fn fs_read_dir<'a, 'b>(
        &'a self,
        path: ::hio_trait::PathView<'b>,
      ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<::std::vec::Vec<::hio_trait::DirEntry>>>
      + use<'a, 'b> {
        $crate::op::fs_read_dir(self, path)
      }

      $( $( $extra )* )*
    }
  };
}
