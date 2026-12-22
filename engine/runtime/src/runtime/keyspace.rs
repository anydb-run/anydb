//! Five-view API v2 keyspace set shared by the cluster runtime.
//!
//! Every deployment owns one `<prefix>_sys` control plane and up to four
//! `<prefix>_<engine>` data planes. The set resolves only the slots the build
//! enables, keeps one backend per view and rejects a cross-slot transaction by
//! construction: each backend is bound to exactly one keyspace.

use core::array;

use anydb_base::{EngineKind, KeyspaceCodec, KeyspaceId, KeyspaceLayout, KeyspaceSlot};
use anydb_kv_spi::KvStore;

use crate::error::{Error, Result};

/// Number of engines the API v2 slot grid addresses.
const ENGINE_CNT: usize = EngineKind::ALL.len();
/// Slot count: the control plane plus every engine data plane.
const SLOT_CNT: usize = ENGINE_CNT + 1;

/// Codec and backend of one resolved keyspace view.
#[derive(Clone)]
struct KeyspaceView<B> {
  codec: KeyspaceCodec,
  backend: B,
}

/// Resolved keyspace views of one compute node.
#[derive(Clone)]
pub struct CoreKeyspaceSet<B: KvStore> {
  layout: KeyspaceLayout,
  sys: KeyspaceView<B>,
  engine_li: [Option<KeyspaceView<B>>; ENGINE_CNT],
}

impl<B: KvStore> CoreKeyspaceSet<B> {
  /// Builds a set from views a caller already resolved.
  ///
  /// The caller owns keyspace resolution and supplies one backend per enabled
  /// slot, so the runtime never probes for a simulator or transport.
  ///
  /// # Errors
  ///
  /// Returns a configuration failure when the control-plane view is missing.
  pub fn from_view_li(
    layout: KeyspaceLayout,
    view_li: impl IntoIterator<Item = (KeyspaceSlot, KeyspaceCodec, B)>,
  ) -> Result<Self> {
    let mut slot_view_li: [Option<KeyspaceView<B>>; SLOT_CNT] = array::from_fn(|_| None);
    for (slot, codec, backend) in view_li {
      slot_view_li[slot_index(slot)] = Some(KeyspaceView { codec, backend });
    }
    Self::assemble(layout, slot_view_li)
  }

  /// Moves the resolved views into the final set.
  fn assemble(layout: KeyspaceLayout, mut view_li: [Option<KeyspaceView<B>>; SLOT_CNT]) -> Result<Self> {
    let mut iter = view_li.iter_mut();
    let sys = iter.next().and_then(Option::take).ok_or_else(missing_sys)?;
    let mut engine_li: [Option<KeyspaceView<B>>; ENGINE_CNT] = array::from_fn(|_| None);
    for (dst, src) in engine_li.iter_mut().zip(iter) {
      *dst = src.take();
    }
    Ok(Self {
      layout,
      sys,
      engine_li,
    })
  }

  /// Configured keyspace prefix layout.
  #[inline]
  pub fn layout(&self) -> &KeyspaceLayout {
    &self.layout
  }

  /// Control-plane backend (`<prefix>_sys`).
  #[inline]
  pub fn sys(&self) -> &B {
    &self.sys.backend
  }

  /// Control-plane codec of `<prefix>_sys`.
  #[inline]
  pub fn sys_codec(&self) -> &KeyspaceCodec {
    &self.sys.codec
  }

  /// Backend of one engine data plane, when that engine is enabled.
  #[inline]
  pub fn engine(&self, engine: EngineKind) -> Option<&B> {
    self.engine_li[engine as usize]
      .as_ref()
      .map(|view| &view.backend)
  }

  /// Codec of one engine data plane, when that engine is enabled.
  #[inline]
  pub fn engine_codec(&self, engine: EngineKind) -> Option<&KeyspaceCodec> {
    self.engine_li[engine as usize]
      .as_ref()
      .map(|view| &view.codec)
  }

  /// Codec bound to `slot`.
  #[inline]
  pub fn codec(&self, slot: KeyspaceSlot) -> Option<&KeyspaceCodec> {
    match slot {
      KeyspaceSlot::Sys => Some(&self.sys.codec),
      KeyspaceSlot::Engine(engine) => self
        .engine_li
        .get(engine as usize)
        .and_then(Option::as_ref)
        .map(|view| &view.codec),
    }
  }

  /// Keyspace identifier bound to `slot`.
  #[inline]
  pub fn keyspace_id(&self, slot: KeyspaceSlot) -> Option<KeyspaceId> {
    self.codec(slot).map(|codec| codec.id())
  }

  /// Engine kinds whose data plane was resolved.
  pub fn enabled_engine_li(&self) -> impl Iterator<Item = EngineKind> + '_ {
    EngineKind::ALL
      .into_iter()
      .filter(|engine| self.engine_li[*engine as usize].is_some())
  }
}

/// Slots resolved for one enabled engine list: the control plane first.
pub fn slot_li(enabled_li: &[EngineKind]) -> Vec<KeyspaceSlot> {
  let mut out = Vec::with_capacity(enabled_li.len().saturating_add(1));
  out.push(KeyspaceSlot::Sys);
  for &engine in enabled_li {
    if !out.contains(&KeyspaceSlot::Engine(engine)) {
      out.push(KeyspaceSlot::Engine(engine));
    }
  }
  out
}

/// Dense index of a slot inside the view array.
#[inline]
const fn slot_index(slot: KeyspaceSlot) -> usize {
  match slot {
    KeyspaceSlot::Sys => 0,
    KeyspaceSlot::Engine(engine) => engine as usize + 1,
  }
}

/// Error raised when the mandatory control plane never resolved.
fn missing_sys() -> Error {
  Error::config("the control keyspace was not resolved")
}
