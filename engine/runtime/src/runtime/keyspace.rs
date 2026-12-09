//! Five-view API v2 keyspace set shared by the cluster runtime.
//!
//! Every deployment owns one `<prefix>_sys` control plane and up to four
//! `<prefix>_<engine>` data planes. The set resolves only the slots the build
//! enables, keeps one backend per view and rejects a cross-slot transaction by
//! construction: each backend is bound to exactly one keyspace.

use core::array;
use std::rc::Rc;

use anydb_base::{EngineKind, KeyspaceId, KeyspaceLayout, KeyspaceSlot, RootScope};
use anydb_grpc::{GrpcCompression as WireCompression, GrpcCompressionCfg as WireCompressionCfg};
use anydb_kv::{
  KeyspaceCodec, KvBackend, KvClient, PdClient, TiKvTransport, connect_transport, resolve_keyspace,
  resolve_keyspace_layout,
};
#[cfg(feature = "mock")]
use anydb_kv::{MockCluster, MockTiKvClient};

use crate::{
  config::{AnyDbConfig, GrpcCompression},
  error::{Error, Result},
};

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
///
/// The backend defaults to [`KvBackend`] so the current callers keep their
/// syntax; every accessor already works for any [`KvClient`].
pub struct CoreKeyspaceSet<B: KvClient = KvBackend> {
  layout: KeyspaceLayout,
  sys: KeyspaceView<B>,
  engine_li: [Option<KeyspaceView<B>>; ENGINE_CNT],
  transport: Option<TiKvTransport>,
  #[cfg(feature = "mock")]
  cluster: Option<MockCluster>,
}

impl<B: KvClient> CoreKeyspaceSet<B> {
  /// Builds a set from views a caller already resolved.
  ///
  /// This is the pure injection seam: the caller owns keyspace resolution and
  /// supplies one backend per enabled slot, so the runtime never probes the
  /// storage enum for a simulator or a transport.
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
    Self::assemble(layout, slot_view_li, None)
  }

  /// Moves the resolved views into the final set.
  fn assemble(
    layout: KeyspaceLayout,
    mut view_li: [Option<KeyspaceView<B>>; SLOT_CNT],
    transport: Option<TiKvTransport>,
  ) -> Result<Self> {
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
      transport,
      #[cfg(feature = "mock")]
      cluster: None,
    })
  }

  /// Configured keyspace prefix.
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

  /// Shared real transport, when the set targets a cluster.
  #[inline]
  pub fn transport(&self) -> Option<&TiKvTransport> {
    self.transport.as_ref()
  }

  /// Attaches the shared real transport of an injected cluster.
  ///
  /// A purely injected set loses the transport that `connect_real` would have
  /// installed unless the caller forwards it here, so routing still reaches
  /// the real regions instead of falling back to per-client probes.
  #[must_use]
  pub fn with_transport(mut self, transport: TiKvTransport) -> Self {
    self.transport = Some(transport);
    self
  }

  /// Mock cluster behind the set, when it is simulator-backed.
  #[cfg(feature = "mock")]
  #[inline]
  pub fn mock_cluster(&self) -> Option<&MockCluster> {
    self.cluster.as_ref()
  }
}

impl CoreKeyspaceSet<KvBackend> {
  /// Resolves the configured slots against one real PD/TiKV cluster.
  ///
  /// # Errors
  ///
  /// Returns an invalid prefix, a PD keyspace lookup, a transport connection or
  /// a configuration failure.
  pub(crate) async fn connect_real(
    cfg: &AnyDbConfig,
    enabled_li: &[EngineKind],
    pd: &Rc<PdClient>,
  ) -> Result<Self> {
    let layout = KeyspaceLayout::new(cfg.keyspace_prefix())
      .map_err(|err| Error::Config(format!("invalid keyspace prefix: {err}")))?;
    let transport = connect_transport(Rc::clone(pd), compression_cfg(cfg))
      .await
      .map_err(Error::Kv)?;
    let mut view_li: [Option<KeyspaceView<KvBackend>>; SLOT_CNT] = array::from_fn(|_| None);
    match cfg.keyspace_id {
      Some(id) => {
        let codec = resolve_keyspace(&**pd, &RootScope::Id(id), cfg.auto_create_keyspace)
          .await
          .map_err(Error::Kv)?;
        fill_single(&transport, &mut view_li, codec, enabled_li);
      }
      None => {
        let resolved = resolve_keyspace_layout(
          &**pd,
          &layout,
          &slot_li(enabled_li),
          cfg.auto_create_keyspace,
        )
        .await
        .map_err(Error::Kv)?;
        for (slot, codec) in resolved {
          transport.register_keyspace(slot, codec.clone());
          let client = transport.client_for_slot_with(slot, codec.clone());
          view_li[slot_index(slot)] = Some(KeyspaceView {
            codec,
            backend: KvBackend::TiKv(client),
          });
        }
      }
    }
    Self::assemble(layout, view_li, Some(transport))
  }

  /// Resolves the configured slots against one deterministic mock cluster.
  ///
  /// The mock resolves through the same [`resolve_keyspace_layout`] and
  /// [`resolve_keyspace`] paths as PD, so a disabled or archived keyspace is
  /// rejected instead of being silently re-created under a fresh identifier.
  ///
  /// # Errors
  ///
  /// Returns an invalid prefix, a disabled or missing keyspace, or a
  /// configuration failure.
  #[cfg(feature = "mock")]
  pub(crate) async fn new_mock(
    cfg: &AnyDbConfig,
    enabled_li: &[EngineKind],
    cluster: MockCluster,
  ) -> Result<Self> {
    let layout = KeyspaceLayout::new(cfg.keyspace_prefix())
      .map_err(|err| Error::Config(format!("invalid keyspace prefix: {err}")))?;
    let mut view_li: [Option<KeyspaceView<KvBackend>>; SLOT_CNT] = array::from_fn(|_| None);
    match cfg.keyspace_id {
      Some(id) => {
        let codec = resolve_keyspace(&cluster, &RootScope::Id(id), cfg.auto_create_keyspace)
          .await
          .map_err(Error::Kv)?;
        fill_single_mock(&cluster, &mut view_li, codec, enabled_li);
      }
      None => {
        let resolved = cluster
          .resolve_layout(&layout, &slot_li(enabled_li), cfg.auto_create_keyspace)
          .await
          .map_err(Error::Kv)?;
        for (slot, codec) in resolved {
          let backend = KvBackend::Mock(MockTiKvClient::new(cluster.clone(), codec.clone()));
          view_li[slot_index(slot)] = Some(KeyspaceView { codec, backend });
        }
      }
    }
    let mut set = Self::assemble(layout, view_li, None)?;
    set.cluster = Some(cluster);
    Ok(set)
  }
}

/// Slots resolved for one enabled engine list: the control plane first.
fn slot_li(enabled_li: &[EngineKind]) -> Vec<KeyspaceSlot> {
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

/// Fills every enabled slot with the same real single-keyspace view.
fn fill_single(
  transport: &TiKvTransport,
  view_li: &mut [Option<KeyspaceView<KvBackend>>; SLOT_CNT],
  codec: KeyspaceCodec,
  enabled_li: &[EngineKind],
) {
  for slot in slot_li(enabled_li) {
    transport.register_keyspace(slot, codec.clone());
    let client = transport.client_for_slot_with(slot, codec.clone());
    view_li[slot_index(slot)] = Some(KeyspaceView {
      codec: codec.clone(),
      backend: KvBackend::TiKv(client),
    });
  }
}

/// Fills every enabled slot with the same mock single-keyspace view.
#[cfg(feature = "mock")]
fn fill_single_mock(
  cluster: &MockCluster,
  view_li: &mut [Option<KeyspaceView<KvBackend>>; SLOT_CNT],
  codec: KeyspaceCodec,
  enabled_li: &[EngineKind],
) {
  for slot in slot_li(enabled_li) {
    view_li[slot_index(slot)] = Some(KeyspaceView {
      codec: codec.clone(),
      backend: KvBackend::Mock(MockTiKvClient::new(cluster.clone(), codec.clone())),
    });
  }
}

/// Error raised when the mandatory control plane never resolved.
fn missing_sys() -> Error {
  Error::Config(String::from("the control keyspace was not resolved"))
}

/// Maps the configuration compression policy onto the wire type.
pub fn compression_cfg(cfg: &AnyDbConfig) -> WireCompressionCfg {
  WireCompressionCfg {
    outbound: match cfg.grpc_compression.mode {
      GrpcCompression::None => WireCompression::None,
      GrpcCompression::Gzip => WireCompression::gzip(
        cfg.grpc_compression.gzip_level,
        cfg.grpc_compression.compress_min_byte,
      ),
    },
    max_decode_byte_cnt: cfg.grpc_compression.max_decode_byte,
    accept_encoding: cfg.grpc_compression.accept_encoding,
  }
}
