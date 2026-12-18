//! Scheduling classes that keep foreground OLTP work ahead of background work.
//!
//! One `hio` core multiplexes point reads, lock checks, commits, GC, CDC and
//! bulk scans. The weighted fair queue separates them into scheduling groups:
//! [`OLTP_GROUP`] carries foreground requests, while [`BACKGROUND_GROUP`]
//! carries maintenance work. Installing the default shares gives the
//! foreground group a larger slice, so a bulk scan or a CDC catch-up cannot
//! starve a statement that is waiting on a point lookup.

use core::num::NonZeroU32;

use anydb_base::cpu::{current_org, org_sched_group};
use hio::rt::tuning::{DEFAULT_SHARE, SchedGroup, try_group_share, try_set_group_share};

/// Raw identifier of the foreground OLTP scheduling group.
const OLTP_GROUP_ID: u8 = 1;
/// Raw identifier of the background scheduling group.
const BACKGROUND_GROUP_ID: u8 = 2;

/// Foreground group carrying point reads, lock checks and commits.
pub const OLTP_GROUP: SchedGroup = match SchedGroup::from_raw(OLTP_GROUP_ID) {
  Some(group) => group,
  None => SchedGroup::DEFAULT,
};

/// Background group carrying GC, CDC and bulk scans.
pub const BACKGROUND_GROUP: SchedGroup = match SchedGroup::from_raw(BACKGROUND_GROUP_ID) {
  Some(group) => group,
  None => SchedGroup::DEFAULT,
};

/// Fair share installed for [`OLTP_GROUP`] on a fresh core.
///
/// The literal is non-zero, so the fallback is unreachable; keeping it in a
/// `match` makes the constant panic-free instead of carrying an `unwrap`.
const OLTP_SHARE: NonZeroU32 = match NonZeroU32::new(4_000) {
  Some(share) => share,
  None => NonZeroU32::MIN,
};
/// Fair share installed for [`BACKGROUND_GROUP`] on a fresh core.
const BACKGROUND_SHARE: NonZeroU32 = match NonZeroU32::new(1_000) {
  Some(share) => share,
  None => NonZeroU32::MIN,
};

/// Weight class of one storage operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchedClass {
  /// Foreground OLTP work.
  Oltp,
  /// Background GC, CDC or bulk work.
  Background,
}

impl SchedClass {
  /// Scheduling group carrying this class.
  ///
  /// Foreground work of an authenticated organization uses that organization's
  /// WFQ group when one is assigned, so extra connections inside the same
  /// organization share one group instead of multiplying its foreground share.
  /// Background maintenance always stays in its separate group.
  #[inline]
  pub fn group(self) -> SchedGroup {
    match self {
      Self::Oltp => current_org()
        .and_then(org_sched_group)
        .unwrap_or(OLTP_GROUP),
      Self::Background => BACKGROUND_GROUP,
    }
  }
}

impl Default for SchedClass {
  #[inline]
  fn default() -> Self {
    Self::Oltp
  }
}

/// Installs the default foreground weight when the core still has the default
/// share, leaving an already tuned core untouched.
///
/// Returns `false` when no `hio` executor is entered on this thread.
pub fn install_default_share() -> bool {
  let Ok(oltp_share) = try_group_share(OLTP_GROUP) else {
    return false;
  };
  let Ok(background_share) = try_group_share(BACKGROUND_GROUP) else {
    return false;
  };
  if oltp_share == DEFAULT_SHARE {
    let _ = try_set_group_share(OLTP_GROUP, OLTP_SHARE);
  }
  if background_share == DEFAULT_SHARE {
    let _ = try_set_group_share(BACKGROUND_GROUP, BACKGROUND_SHARE);
  }
  true
}
