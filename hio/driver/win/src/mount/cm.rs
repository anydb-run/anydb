//! Configuration-manager volume notification.

use core::{ffi::c_void, mem::size_of};
#[cfg(feature = "test-support")]
use std::{cell::Cell, rc::Rc};
use std::{
  io,
  ptr::{self, null_mut, without_provenance_mut},
  sync::{
    Arc, OnceLock,
    atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering},
  },
};

use hio_trait::{IoError, IoResult};
use windows_sys::{
  Win32::{
    Foundation::{HANDLE, HMODULE},
    System::{
      IO::PostQueuedCompletionStatus,
      LibraryLoader::{LOAD_LIBRARY_SEARCH_SYSTEM32, LoadLibraryExW},
    },
  },
  core::GUID,
  s, w,
};

use crate::{error::sym, key::MOUNT_NOTIFY_KEY};

const TXT_NO_CM: &str = "cfgmgr32.dll exposes no configuration manager notification call";

/// `CONFIGRET` value reporting success.
const CR_SUCCESS: u32 = 0;
/// `CM_NOTIFY_FILTER_TYPE` selecting a device-interface class filter.
pub(super) const CM_NOTIFY_FILTER_TYPE_DEVICEINTERFACE: i32 = 0;
/// Wide units of the device-instance arm of the filter union.
const CM_INSTANCE_ID_WIDE_LEN: usize = 200;
/// Bytes of the Windows SDK `CM_NOTIFY_FILTER` record.
pub(super) const CM_NOTIFY_FILTER_BYTE: usize = 16 + CM_INSTANCE_ID_WIDE_LEN * 2;

/// `GUID_DEVINTERFACE_VOLUME` (`53F5630D-B6BF-11D0-94F2-00A0C91EFB8B`).
const GUID_DEVINTERFACE_VOLUME: GUID = GUID::from_u128(0x53F5_630D_B6BF_11D0_94F2_00A0_C91E_FB8B);

/// Configuration-manager notification handle.
type HcmNotification = *mut c_void;

/// Callback the configuration manager runs for every matching interface change.
type CmNotifyCallback =
  unsafe extern "system" fn(HcmNotification, *const c_void, i32, *const c_void, u32) -> u32;

/// Registers one notification filter and returns its handle.
type CmRegisterFn = unsafe extern "system" fn(
  *const CmNotifyFilter,
  *const c_void,
  CmNotifyCallback,
  *mut HcmNotification,
) -> u32;

/// Removes one notification registration.
type CmUnregisterFn = unsafe extern "system" fn(HcmNotification) -> u32;

/// Device-interface arm of the configuration-manager filter union.
#[repr(C)]
#[derive(Clone, Copy)]
struct CmDeviceInterfaceFilter {
  /// Interface class the registration follows.
  class_guid: GUID,
}

/// Payload of [`CmNotifyFilter`], sized like the Windows SDK union.
#[repr(C)]
#[derive(Clone, Copy)]
union CmFilterTarget {
  /// Device-interface class filter.
  device_interface: CmDeviceInterfaceFilter,
  /// Device-handle filter, unused by the volume watch.
  device_handle: HANDLE,
  /// Device-instance filter, unused by the volume watch.
  instance_id: [u16; CM_INSTANCE_ID_WIDE_LEN],
}

/// Device-interface registration filter (`CM_NOTIFY_FILTER`).
///
/// The SDK declares this record for every filter kind at once, so the union
/// keeps the device-instance arm's extent even though only the device-interface
/// arm is filled here. The configuration manager validates `cb_size`, so the
/// whole record has to be passed unchanged.
#[repr(C)]
#[derive(Clone, Copy)]
pub(super) struct CmNotifyFilter {
  /// Size of this record, as the configuration manager validates it.
  pub(super) cb_size: u32,
  /// Reserved filter flags.
  flag: u32,
  /// Kind of filter selected by [`Self::target`].
  pub(super) filter_type: i32,
  /// Reserved field.
  reserved: u32,
  /// Filter payload selected by [`Self::filter_type`].
  target: CmFilterTarget,
}

// The filter is handed to the configuration manager by pointer, so its byte
// count must stay the one the Windows SDK validates.
const _: () = assert!(size_of::<CmNotifyFilter>() == CM_NOTIFY_FILTER_BYTE);

impl CmNotifyFilter {
  /// Builds a filter that follows volume device interfaces.
  pub(super) fn volume_interface() -> Self {
    Self {
      cb_size: size_of::<Self>() as u32,
      flag: 0,
      filter_type: CM_NOTIFY_FILTER_TYPE_DEVICEINTERFACE,
      reserved: 0,
      target: CmFilterTarget {
        device_interface: CmDeviceInterfaceFilter {
          class_guid: GUID_DEVINTERFACE_VOLUME,
        },
      },
    }
  }
}

/// `cfgmgr32.dll` entry points used by the mount watch.
struct CmApi {
  /// Registers one notification filter.
  register: CmRegisterFn,
  /// Removes one notification registration.
  unregister: CmUnregisterFn,
}

impl CmApi {
  /// Loads `cfgmgr32.dll` from the system directory and resolves both calls.
  fn load() -> Option<Self> {
    let name = w!("cfgmgr32.dll");
    // SAFETY: `name` is a NUL-terminated wide literal naming a system DLL, no
    // file is supplied, and the search is restricted to the system directory.
    let module: HMODULE = unsafe { LoadLibraryExW(name, null_mut(), LOAD_LIBRARY_SEARCH_SYSTEM32) };
    if module.is_null() {
      return None;
    }
    // SAFETY: `cfgmgr32.dll` exports both calls with exactly the signatures
    // above, and the module stays loaded for the whole process.
    unsafe {
      Some(Self {
        register: sym(module, s!("CM_Register_Notification"))?,
        unregister: sym(module, s!("CM_Unregister_Notification"))?,
      })
    }
  }
}

/// Process-wide configuration-manager entry points.
static CM_API: OnceLock<Option<CmApi>> = OnceLock::new();

/// Process-wide configuration-manager entry points.
#[inline]
fn cm_api() -> Option<&'static CmApi> {
  CM_API.get_or_init(CmApi::load).as_ref()
}

/// State the system-thread callback may touch.
///
/// It carries no loop state: the callback only counts and posts, so the loop
/// stays the sole owner of every watch handle and snapshot.
pub(super) struct MountNotifyCtx {
  /// Raw completion port the callback posts into.
  iocp: usize,
  /// Set once the registration is being removed, so late callbacks stop posting.
  closed: AtomicBool,
  /// Records the completion port accepted.
  pub(super) post_cnt: AtomicU64,
  /// Records the completion port refused, which the loop reports as overflow.
  pub(super) lost_cnt: AtomicU64,
}

/// One live volume-interface registration.
pub(super) struct MountNotify {
  /// Handle returned by `CM_Register_Notification`.
  handle: HcmNotification,
  /// State shared with the callback.
  pub(super) ctx: Arc<MountNotifyCtx>,
  /// Registrations this loop unregistered, observable by a test-support probe.
  #[cfg(feature = "test-support")]
  unregister_cnt: Rc<Cell<u64>>,
}

impl MountNotify {
  /// Registers the volume-interface notification of one loop.
  pub(super) fn open(
    iocp: HANDLE,
    #[cfg(feature = "test-support")] unregister_cnt: Rc<Cell<u64>>,
  ) -> IoResult<Self> {
    let Some(api) = cm_api() else {
      return Err(IoError::from(io::Error::new(
        io::ErrorKind::Unsupported,
        TXT_NO_CM,
      )));
    };
    let ctx = Arc::new(MountNotifyCtx {
      iocp: iocp.addr(),
      closed: AtomicBool::new(false),
      post_cnt: AtomicU64::new(0),
      lost_cnt: AtomicU64::new(0),
    });
    let filter = CmNotifyFilter::volume_interface();
    let mut handle: HcmNotification = ptr::null_mut();
    let ctx_ptr = Arc::as_ptr(&ctx).cast::<c_void>();
    // SAFETY: `filter` is a fully initialized `CM_NOTIFY_FILTER` for the volume
    // interface class and outlives the call; `ctx_ptr` addresses a strong count
    // this struct keeps alive until unregistration; `handle` is a writable
    // out-parameter; and the callback has the documented signature.
    let code = unsafe {
      (api.register)(
        &raw const filter,
        ctx_ptr,
        mount_notify_callback,
        &raw mut handle,
      )
    };
    if code != CR_SUCCESS || handle.is_null() {
      return Err(IoError::from(io::Error::other(format!(
        "CM_Register_Notification failed with CONFIGRET {code}"
      ))));
    }
    Ok(Self {
      handle,
      ctx,
      #[cfg(feature = "test-support")]
      unregister_cnt,
    })
  }
}

impl Drop for MountNotify {
  fn drop(&mut self) {
    // The flag keeps a callback that is about to run from posting into a port
    // whose loop is already gone. `CM_Unregister_Notification` then waits for
    // every callback already running, so the context cannot outlive them.
    self.ctx.closed.store(true, AtomicOrdering::Release);
    if let Some(api) = cm_api() {
      // SAFETY: `handle` is the registration this struct owns, it is dropped
      // exactly once, and the call only removes that registration.
      unsafe { (api.unregister)(self.handle) };
    }
    #[cfg(feature = "test-support")]
    self.unregister_cnt.set(self.unregister_cnt.get() + 1);
  }
}

/// Posts one completion record for every volume interface change.
///
/// The configuration manager runs this on a system thread. It only touches the
/// shared atomics and the completion port, so the loop thread remains the sole
/// owner of the watch table.
///
/// # Safety
///
/// The configuration manager calls this from its own notification thread, which
/// is the only caller. `context` must be the `Arc::as_ptr` handed to
/// `CM_Register_Notification`, and that registration must keep one strong count
/// alive until `CM_Unregister_Notification` returns. The temporary increment
/// below additionally keeps the context alive for a callback that races with
/// the removal, and unregistration waits for every callback already running
/// before it returns, so the `Arc::from_raw` below never outlives the
/// allocation. The body only touches the shared atomics and the completion
/// port, so it re-enters no loop and never unwinds across the FFI boundary.
unsafe extern "system" fn mount_notify_callback(
  _notify: HcmNotification,
  context: *const c_void,
  _action: i32,
  _event: *const c_void,
  _event_byte: u32,
) -> u32 {
  if context.is_null() {
    return 0;
  }
  // SAFETY: `context` is the `Arc::as_ptr` handed to `CM_Register_Notification`
  // and the registration keeps one strong count until it is unregistered. The
  // temporary increment also keeps the context alive for this callback if the
  // removal races with it.
  unsafe { Arc::increment_strong_count(context.cast::<MountNotifyCtx>()) };
  // SAFETY: the strong count was just incremented for this callback.
  let ctx = unsafe { Arc::from_raw(context.cast::<MountNotifyCtx>()) };
  if !ctx.closed.load(AtomicOrdering::Acquire) {
    // The reservation is published before the record can be harvested, so the
    // loop always observes its own post counted in `post_cnt`.
    ctx.post_cnt.fetch_add(1, AtomicOrdering::Release);
    // SAFETY: the port stays open while the registration is live, and the
    // record carries neither an overlapped pointer nor a payload the kernel
    // could retain.
    let ok = unsafe {
      PostQueuedCompletionStatus(
        without_provenance_mut(ctx.iocp),
        0,
        MOUNT_NOTIFY_KEY,
        ptr::null(),
      )
    };
    if ok == 0 {
      // The record never reached the port. Take the reservation back so the
      // next accepted post is not mistaken for a backlog, and report the drop
      // as a lost notification instead.
      ctx.post_cnt.fetch_sub(1, AtomicOrdering::Release);
      ctx.lost_cnt.fetch_add(1, AtomicOrdering::Release);
    }
  }
  0
}
