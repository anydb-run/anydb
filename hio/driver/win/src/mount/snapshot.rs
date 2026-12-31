//! Drive-volume snapshot.

use std::{ffi::OsString, io, os::windows::ffi::OsStringExt, ptr};

use hio_trait::{
  IoError, IoResult, MountEvent, MountEventKind, PathOwned, VolumeInfo, sort_mount_li,
};
use windows_sys::Win32::{
  Foundation::{ERROR_BAD_NETPATH, ERROR_NO_MEDIA_IN_DRIVE, ERROR_NOT_CONNECTED, ERROR_NOT_READY},
  Storage::FileSystem::{
    GetDiskFreeSpaceExW, GetDriveTypeW, GetLogicalDriveStringsW, GetVolumeInformationW,
  },
  System::{
    SystemServices::FILE_CASE_SENSITIVE_SEARCH,
    WindowsProgramming::{DRIVE_NO_ROOT_DIR, DRIVE_UNKNOWN},
  },
};

use crate::handle::block_size_byte;

/// Attempts allowed while the logical drive list keeps growing under the scan.
const DRIVE_ENUM_TRY_CNT: usize = 4;
/// Wide units reserved for a filesystem type name.
///
/// The longest name the volume manager reports stays far below this bound, so a
/// long IFS name still leaves room for its terminating NUL and the diff never
/// compares a name the kernel truncated.
const FS_NAME_WIDE_LEN: usize = 64;
/// Enumerates the NUL-terminated root path of every logical drive.
fn logical_drive_root_li() -> IoResult<Vec<Vec<u16>>> {
  // SAFETY: a null buffer with a zero length only asks for the required size.
  let mut size = unsafe { GetLogicalDriveStringsW(0, ptr::null_mut()) };
  if size == 0 {
    return Err(IoError::from(io::Error::last_os_error()));
  }
  // A drive can appear between the sizing call and the fill call, in which case
  // the fill reports the larger size it now needs instead of writing. Retry a
  // bounded number of times so a churning device list cannot spin here.
  let mut try_cnt = 0usize;
  let buf = loop {
    let mut buf = vec![0u16; size as usize];
    // SAFETY: `buf` holds exactly the unit count the previous call asked for,
    // so the kernel writes at most that many units.
    let got = unsafe { GetLogicalDriveStringsW(size, buf.as_mut_ptr()) };
    if got == 0 {
      return Err(IoError::from(io::Error::last_os_error()));
    }
    if got < size {
      // A successful call reports the copied length without the final
      // terminator.
      buf.truncate(got as usize);
      break buf;
    }
    try_cnt += 1;
    if try_cnt >= DRIVE_ENUM_TRY_CNT {
      return Err(IoError::from(io::Error::other(
        "the logical drive list kept growing during enumeration",
      )));
    }
    size = got;
  };
  let mut root_li = Vec::new();
  let mut start = 0usize;
  for end in 0..=buf.len() {
    if end < buf.len() && buf[end] != 0 {
      continue;
    }
    if end > start {
      let mut root = buf[start..end].to_vec();
      root.push(0);
      root_li.push(root);
    }
    start = end + 1;
  }
  Ok(root_li)
}

/// Reports whether a failed volume query means the drive has no volume.
///
/// An empty removable drive and a disconnected network share refuse the probe
/// with one of these codes. Only such a drive drops out of the snapshot; any
/// other failure aborts the scan instead of faking an unmount.
pub(super) fn volume_absent(err: &io::Error) -> bool {
  let Some(code) = err.raw_os_error() else {
    return false;
  };
  matches!(
    code as u32,
    ERROR_NOT_READY | ERROR_NO_MEDIA_IN_DRIVE | ERROR_BAD_NETPATH | ERROR_NOT_CONNECTED
  )
}

/// Builds the mount event of one drive root, or skips a drive without a volume.
fn mount_event_wide(root: &[u16]) -> IoResult<Option<MountEvent>> {
  // SAFETY: `root` is NUL-terminated and the call only inspects the path.
  let drive_type = unsafe { GetDriveTypeW(root.as_ptr()) };
  if drive_type == DRIVE_UNKNOWN || drive_type == DRIVE_NO_ROOT_DIR {
    return Ok(None);
  }
  let mut fs_name = [0u16; FS_NAME_WIDE_LEN];
  let mut vol_flag = 0u32;
  // SAFETY: `root` is NUL-terminated, the volume-name, serial and component
  // outputs are optional and null, `vol_flag` is writable, and `fs_name` owns
  // the unit count passed for it.
  let info_ok = unsafe {
    GetVolumeInformationW(
      root.as_ptr(),
      ptr::null_mut(),
      0,
      ptr::null_mut(),
      ptr::null_mut(),
      &raw mut vol_flag,
      fs_name.as_mut_ptr(),
      FS_NAME_WIDE_LEN as u32,
    )
  };
  if info_ok == 0 {
    let err = io::Error::last_os_error();
    return if volume_absent(&err) {
      Ok(None)
    } else {
      Err(IoError::from(err))
    };
  }
  let mut avail_byte = 0u64;
  let mut total_byte = 0u64;
  let mut free_byte = 0u64;
  // SAFETY: `root` is NUL-terminated, and every out-parameter is one writable
  // `u64` for the duration of the call.
  let space_ok = unsafe {
    GetDiskFreeSpaceExW(
      root.as_ptr(),
      &raw mut avail_byte,
      &raw mut total_byte,
      &raw mut free_byte,
    )
  };
  if space_ok == 0 {
    let err = io::Error::last_os_error();
    return if volume_absent(&err) {
      Ok(None)
    } else {
      Err(IoError::from(err))
    };
  }
  let fs_len = fs_name
    .iter()
    .position(|&unit| unit == 0)
    .unwrap_or(FS_NAME_WIDE_LEN);
  // The enumeration stores one trailing NUL per root; the contract path drops it.
  let path_len = root.len().saturating_sub(1);
  let mount_point = PathOwned::from(OsString::from_wide(&root[..path_len]).as_os_str());
  Ok(Some(MountEvent {
    kind: MountEventKind::Mounted,
    mount_point,
    fs_type: String::from_utf16_lossy(&fs_name[..fs_len]),
    vol_info: VolumeInfo {
      case_insensitive: vol_flag & FILE_CASE_SENSITIVE_SEARCH == 0,
      block_size: block_size_byte(root)?,
      total_byte,
      avail_byte,
    },
  }))
}

/// Captures the currently mounted drive volumes, sorted by mount-point bytes.
pub(super) fn snapshot_mount_li() -> IoResult<Vec<MountEvent>> {
  let root_li = logical_drive_root_li()?;
  let mut out_li = Vec::with_capacity(root_li.len());
  for root in root_li {
    if let Some(event) = mount_event_wide(&root)? {
      out_li.push(event);
    }
  }
  sort_mount_li(&mut out_li);
  Ok(out_li)
}
