//! Weighted fair queueing group constants shared by server tasks.
//!
//! Group identifiers and default shares mirror `anydb_grpc::sched` without
//! pulling gRPC into `anydb_net`:
//! - `0`: `SchedGroup::DEFAULT` (root tasks)
//! - `1`: [`OLTP_GROUP`] (`4_000`) for foreground client connections and accept loops
//! - `2`: [`BACKGROUND_GROUP`] (`1_000`) for cancel pumps and maintenance work
//! - `3..=7`: reserved for per-organization WFQ groups in `anydb_base::cpu::org`

use core::num::NonZeroU32;

use hio::rt::tuning::{DEFAULT_SHARE, SchedGroup, try_group_share, try_set_group_share};

/// Raw identifier of the foreground OLTP scheduling group.
const OLTP_GROUP_ID: u8 = 1;
/// Raw identifier of the background maintenance scheduling group.
const BACKGROUND_GROUP_ID: u8 = 2;

/// Foreground group carrying accepted and resumed client session tasks.
pub(super) const OLTP_GROUP: SchedGroup = match SchedGroup::from_raw(OLTP_GROUP_ID) {
  Some(group) => group,
  None => SchedGroup::DEFAULT,
};

/// Background group carrying cancel-pump and maintenance tasks.
pub(super) const BACKGROUND_GROUP: SchedGroup = match SchedGroup::from_raw(BACKGROUND_GROUP_ID) {
  Some(group) => group,
  None => SchedGroup::DEFAULT,
};

/// Fair share installed for [`OLTP_GROUP`] on a fresh core.
const OLTP_SHARE: NonZeroU32 = match NonZeroU32::new(4_000) {
  Some(share) => share,
  None => NonZeroU32::MIN,
};
/// Fair share installed for [`BACKGROUND_GROUP`] on a fresh core.
const BACKGROUND_SHARE: NonZeroU32 = match NonZeroU32::new(1_000) {
  Some(share) => share,
  None => NonZeroU32::MIN,
};

/// Installs the default foreground and background shares when the current core
/// still holds [`DEFAULT_SHARE`], leaving an already tuned core untouched.
///
/// Returns `false` when no `hio` executor is entered on this thread.
pub(super) fn install_default_share() -> bool {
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
