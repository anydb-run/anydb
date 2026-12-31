//! Single-core concurrent quorum racing and per-key async FIFO serialization.

use anydb_spi_obj::ObjErr;
pub(crate) use hio_ctrl::{INLINE_RACE_SLOTS, RaceBudgetOutcome, race_slice, race_slice_budget};
pub(crate) use hio_sync::KeyGate;

pub(crate) const INLINE_QUORUM_SLOTS: usize = INLINE_RACE_SLOTS;

/// Retains the highest `StaleEpoch` observed across quorum responses.
pub(crate) fn pick_higher_stale(current: Option<ObjErr>, incoming: ObjErr) -> Option<ObjErr> {
  match (current, incoming) {
    (
      Some(ObjErr::StaleEpoch {
        expected: cur_exp,
        actual: cur_act,
      }),
      ObjErr::StaleEpoch {
        expected: new_exp,
        actual: new_act,
      },
    ) => {
      if new_exp > cur_exp {
        Some(ObjErr::StaleEpoch {
          expected: new_exp,
          actual: new_act,
        })
      } else {
        Some(ObjErr::StaleEpoch {
          expected: cur_exp,
          actual: cur_act,
        })
      }
    }
    (Some(err @ ObjErr::StaleEpoch { .. }), _) => Some(err),
    (_, err) => Some(err),
  }
}
