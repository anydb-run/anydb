//! Weighted fair queueing group constants shared by daemon tasks.
//!
//! Group identifiers keep foreground OLTP traffic on `SchedGroup::DEFAULT` (`0`)
//! so pure OLTP cores stay on the lock-free L1 ready queue without entering WFQ
//! accounting (`non_default_mask == 0`):
//! - `0`: [`OLTP_GROUP`] (`SchedGroup::DEFAULT`, `1_000`) for foreground listener drivers
//! - `1`: [`BACKGROUND_GROUP`] (`250`) for `infra_tick`, lease renewal, stat
//!   reporting and maintenance loops (4:1 ratio)
//! - `3..=7`: reserved for per-organization WFQ groups in `anydb_base::cpu::org`

use core::num::NonZeroU32;

use hio::rt::tuning::{DEFAULT_SHARE, SchedGroup, try_group_share, try_set_group_share};

/// Raw identifier of the background maintenance scheduling group.
const BACKGROUND_GROUP_ID: u8 = 1;

/// Foreground group carrying listener and SQL serving tasks.
///
/// Uses `SchedGroup::DEFAULT` (`0`) so pure OLTP cores skip WFQ clock sampling
/// and stay on the fast L1 circular ready queue.
pub(crate) const OLTP_GROUP: SchedGroup = SchedGroup::DEFAULT;

/// Background group carrying `infra_tick`, lease renewal, stats and recovery loops.
pub(crate) const BACKGROUND_GROUP: SchedGroup = match SchedGroup::from_raw(BACKGROUND_GROUP_ID) {
  Some(group) => group,
  None => SchedGroup::DEFAULT,
};

/// Fair share installed for [`BACKGROUND_GROUP`] on a fresh core (1:4 vs `DEFAULT_SHARE`).
const BACKGROUND_SHARE: NonZeroU32 = match NonZeroU32::new(250) {
  Some(share) => share,
  None => NonZeroU32::MIN,
};

/// Installs the default background share when the current core still holds
/// [`DEFAULT_SHARE`], leaving an already tuned core untouched.
///
/// Returns `false` when no `hio` executor is entered on this thread.
pub(crate) fn install_default_share() -> bool {
  let Ok(background_share) = try_group_share(BACKGROUND_GROUP) else {
    return false;
  };
  if background_share == DEFAULT_SHARE {
    let _ = try_set_group_share(BACKGROUND_GROUP, BACKGROUND_SHARE);
  }
  true
}
