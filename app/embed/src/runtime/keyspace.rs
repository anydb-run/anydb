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
#[cfg(feature = "mock")]
use anydb_kv::KvResult;
use anydb_kv::{
  KeyspaceCodec, KvBackend, PdClient, TiKvTransport, connect_transport, resolve_keyspace,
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
struct KeyspaceView {
  codec: KeyspaceCodec,
  backend: KvBackend,
}

/// Resolved keyspace views of one compute node.
pub struct CoreKeyspaceSet {
  layout: KeyspaceLayout,
  sys: KeyspaceView,
  engine_li: [Option<KeyspaceView>; ENGINE_CNT],
  transport: Option<TiKvTransport>,
  #[cfg(feature = "mock")]
  cluster: Option<MockCluster>,
}

impl CoreKeyspaceSet {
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
    let mut views: [Option<KeyspaceView>; SLOT_CNT] = array::from_fn(|_| None);
    match cfg.keyspace_id {
      Some(id) => {
        let codec = resolve_keyspace(&**pd, &RootScope::Id(id), cfg.auto_create_keyspace)
          .await
          .map_err(Error::Kv)?;
        fill_single(&transport, &mut views, codec, enabled_li);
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
          views[slot_index(slot)] = Some(KeyspaceView {
            codec,
            backend: KvBackend::TiKv(client),
          });
        }
      }
    }
    #[cfg(feature = "mock")]
    {
      Self::assemble(layout, views, Some(transport), None)
    }
    #[cfg(not(feature = "mock"))]
    {
      Self::assemble(layout, views, Some(transport))
    }
  }

  /// Resolves the configured slots against one deterministic mock cluster.
  ///
  /// # Errors
  ///
  /// Returns an invalid prefix, a missing keyspace or a configuration failure.
  #[cfg(feature = "mock")]
  pub(crate) fn new_mock(
    cfg: &AnyDbConfig,
    enabled_li: &[EngineKind],
    cluster: MockCluster,
  ) -> Result<Self> {
    let layout = KeyspaceLayout::new(cfg.keyspace_prefix())
      .map_err(|err| Error::Config(format!("invalid keyspace prefix: {err}")))?;
    let mut views: [Option<KeyspaceView>; SLOT_CNT] = array::from_fn(|_| None);
    match cfg.keyspace_id {
      Some(id) => {
        let codec = KeyspaceCodec::new(id, cfg.keyspace_prefix());
        fill_single_mock(&cluster, &mut views, codec, enabled_li);
      }
      None => {
        for slot in slot_li(enabled_li) {
          let name = layout.name_for(slot);
          let codec = mock_codec(&cluster, name.as_str(), cfg.auto_create_keyspace)?;
          let backend = KvBackend::Mock(MockTiKvClient::new(cluster.clone(), codec.clone()));
          views[slot_index(slot)] = Some(KeyspaceView { codec, backend });
        }
      }
    }
    Self::assemble(layout, views, None, Some(cluster))
  }

  /// Moves the resolved views into the final set.
  fn assemble(
    layout: KeyspaceLayout,
    mut views: [Option<KeyspaceView>; SLOT_CNT],
    transport: Option<TiKvTransport>,
    #[cfg(feature = "mock")] cluster: Option<MockCluster>,
  ) -> Result<Self> {
    let mut iter = views.iter_mut();
    let sys = iter.next().and_then(Option::take).ok_or_else(missing_sys)?;
    let mut engine_li: [Option<KeyspaceView>; ENGINE_CNT] = array::from_fn(|_| None);
    for (dst, src) in engine_li.iter_mut().zip(iter) {
      *dst = src.take();
    }
    Ok(Self {
      layout,
      sys,
      engine_li,
      transport,
      #[cfg(feature = "mock")]
      cluster,
    })
  }

  /// Configured keyspace prefix.
  #[inline]
  pub fn layout(&self) -> &KeyspaceLayout {
    &self.layout
  }

  /// Control-plane backend (`<prefix>_sys`).
  #[inline]
  pub fn sys(&self) -> &KvBackend {
    &self.sys.backend
  }

  /// Control-plane codec of `<prefix>_sys`.
  #[inline]
  pub fn sys_codec(&self) -> &KeyspaceCodec {
    &self.sys.codec
  }

  /// Backend of one engine data plane, when that engine is enabled.
  #[inline]
  pub fn engine(&self, engine: EngineKind) -> Option<&KvBackend> {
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

  /// Mock cluster behind the set, when it is simulator-backed.
  #[cfg(feature = "mock")]
  #[inline]
  pub fn mock_cluster(&self) -> Option<&MockCluster> {
    self.cluster.as_ref()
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
  views: &mut [Option<KeyspaceView>; SLOT_CNT],
  codec: KeyspaceCodec,
  enabled_li: &[EngineKind],
) {
  for slot in slot_li(enabled_li) {
    transport.register_keyspace(slot, codec.clone());
    let client = transport.client_for_slot_with(slot, codec.clone());
    views[slot_index(slot)] = Some(KeyspaceView {
      codec: codec.clone(),
      backend: KvBackend::TiKv(client),
    });
  }
}

/// Fills every enabled slot with the same mock single-keyspace view.
#[cfg(feature = "mock")]
fn fill_single_mock(
  cluster: &MockCluster,
  views: &mut [Option<KeyspaceView>; SLOT_CNT],
  codec: KeyspaceCodec,
  enabled_li: &[EngineKind],
) {
  for slot in slot_li(enabled_li) {
    views[slot_index(slot)] = Some(KeyspaceView {
      codec: codec.clone(),
      backend: KvBackend::Mock(MockTiKvClient::new(cluster.clone(), codec.clone())),
    });
  }
}

/// Error raised when the mandatory control plane never resolved.
fn missing_sys() -> Error {
  Error::Config(String::from("the control keyspace was not resolved"))
}

/// Resolves one mock keyspace, creating it when auto-creation is enabled.
#[cfg(feature = "mock")]
fn mock_codec(cluster: &MockCluster, name: &str, auto_create: bool) -> Result<KeyspaceCodec> {
  mock_codec_result(cluster, name, auto_create).map_err(Error::Kv)
}

#[cfg(feature = "mock")]
fn mock_codec_result(
  cluster: &MockCluster,
  name: &str,
  auto_create: bool,
) -> KvResult<KeyspaceCodec> {
  match cluster.codec(name) {
    Ok(codec) => Ok(codec),
    Err(_) if auto_create => {
      cluster.add_keyspace(name);
      cluster.codec(name)
    }
    Err(err) => Err(err),
  }
}

/// Maps the configuration compression policy onto the wire type.
fn compression_cfg(cfg: &AnyDbConfig) -> WireCompressionCfg {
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
