//! Same-runtime async channel scenes: every implementation drives an
//! identical tokio current-thread runtime with one producer and one consumer
//! task, isolating the async channel data path from scheduler differences.
//!
//! The scene reuses the `rt` matrix's generic spsc case, so a channel is
//! described once and both matrices instantiate it without duplicating the
//! endpoint adapters.

#[cfg(all(feature = "bench-hiochan", feature = "bench-tokio"))]
use super::rt::HioSpsc;
use super::rt::SpscCase;
#[cfg(feature = "bench-chan")]
use super::rt::{AsyncChannelChan, CfSpscChan, FlumeChan, KanalChan};
#[cfg(all(feature = "bench-hiochan", feature = "bench-tokio"))]
use crate::lib_meta::META_HIO_CHAN_RT;
#[cfg(feature = "bench-chan")]
use crate::lib_meta::{META_ASYNC_CHANNEL, META_CROSSFIRE_CHAN, META_FLUME_CHAN, META_KANAL};
use crate::{Registry, RowMeta, base::Work, rt::tokio_rt::TokioCt};

/// Capacity of the async comparison channels.
const BOUND: usize = 100;
/// Scene id shared by every async channel implementation.
const SCENE: &str = "chan/async_spsc_b100";

/// Registers the async channel scenes.
pub(crate) fn reg(reg: &mut Registry) {
  #[cfg(feature = "bench-chan")]
  {
    reg.set_meta(META_CROSSFIRE_CHAN);
    reg.sync(SCENE, Work::Msg, vec![("bound", BOUND as u64)], || {
      SpscCase::<TokioCt, CfSpscChan>::new(TokioCt::real())
    });
    reg.set_meta(META_FLUME_CHAN);
    reg.sync(SCENE, Work::Msg, vec![("bound", BOUND as u64)], || {
      SpscCase::<TokioCt, FlumeChan>::new(TokioCt::real())
    });
    reg.set_meta(META_ASYNC_CHANNEL);
    reg.sync(SCENE, Work::Msg, vec![("bound", BOUND as u64)], || {
      SpscCase::<TokioCt, AsyncChannelChan>::new(TokioCt::real())
    });
    reg.set_meta(META_KANAL);
    reg.sync(SCENE, Work::Msg, vec![("bound", BOUND as u64)], || {
      SpscCase::<TokioCt, KanalChan>::new(TokioCt::real())
    });
  }
  #[cfg(all(feature = "bench-hiochan", feature = "bench-tokio"))]
  {
    // The async endpoints run on the shared tokio runtime here, so no hio
    // scheduler is below them.
    reg.set_meta(META_HIO_CHAN_RT);
    reg.sync(SCENE, Work::Msg, vec![("bound", BOUND as u64)], || {
      SpscCase::<TokioCt, HioSpsc>::new(TokioCt::real())
    });
  }
  reg.set_meta(RowMeta::default());
}
