//! Per-core `!Send` adapters bridging `anydb_net` to `anydb_spi_net`.

use core::{cell::Cell, marker::PhantomData};
use std::rc::Rc;

use anydb_spi_net::{
  CoreHook as SpiCoreHook, FrameCodec as SpiCodec, NetErr, NetResult, TlsReloadWatcher,
  TlsSnapshot,
};
use hio_conn::{FRAME_HEAD_MAX, TlsSource};
use hio_sync::{
  Gate, GateCloseFut, GateGuardOwned,
  watch::{self, WatchTx},
};

use crate::{error::Error, framed::FrameCodec, shutdown::Shutdown, tls::TlsAcceptorSlot};

impl From<Error> for NetErr {
  fn from(err: Error) -> Self {
    match err {
      Error::Tls(tls) => Self::Tls(tls.to_string().into()),
      Error::Cert(cert) => Self::Tls(cert.to_string().into()),
      Error::FrameTooLarge { len, .. } => Self::FrameTooLarge {
        byte_len: u32::try_from(len).unwrap_or(u32::MAX),
      },
      Error::FrameLength { .. } | Error::IdleWouldBlock | Error::NotTcp => {
        Self::Protocol(err.to_string().into())
      }
      Error::UnexpectedEof => Self::Closed,
      Error::IdleTimeout => Self::TimedOut,
      Error::Cancelled => Self::Aborted,
      Error::Io(io) => Self::Io(io.to_string().into()),
      Error::Signal(sig) => Self::Internal(sig.to_string().into()),
      Error::Base(base) => Self::Internal(base.to_string().into()),
      Error::State(msg) => Self::Internal(msg.into()),
    }
  }
}

fn snapshot_alpn_li(slot: &TlsAcceptorSlot) -> Box<[Box<str>]> {
  slot
    .alpn_li()
    .iter()
    .map(|raw| String::from_utf8_lossy(raw).into_owned().into_boxed_str())
    .collect()
}

/// Per-core `!Send` adapter pairing a [`TlsAcceptorSlot`] with a watch channel
/// to implement [`TlsReloadWatcher`].
pub struct TlsReloadAdapter {
  /// Underlying TLS acceptor slot updated on reload or install.
  slot: TlsAcceptorSlot,
  /// Single-core watch channel carrying the latest versioned TLS snapshot.
  tx: WatchTx<Option<TlsSnapshot>>,
  /// Last published monotonic snapshot version.
  ver: Cell<u64>,
}

impl TlsReloadAdapter {
  /// Creates an adapter with no snapshot published yet.
  #[must_use]
  pub fn new(slot: TlsAcceptorSlot) -> Self {
    let (tx, _rx) = watch::channel(None);
    Self {
      slot,
      tx,
      ver: Cell::new(0),
    }
  }

  /// Creates an adapter seeded with an initial snapshot at version `1`.
  #[must_use]
  pub fn with_initial(slot: TlsAcceptorSlot, cert_der: impl Into<Box<[u8]>>) -> Self {
    let snapshot = TlsSnapshot {
      ver: 1,
      cert_der: cert_der.into(),
      alpn_li: snapshot_alpn_li(&slot),
    };
    let (tx, _rx) = watch::channel(Some(snapshot));
    Self {
      slot,
      tx,
      ver: Cell::new(1),
    }
  }

  /// Borrows the underlying [`TlsAcceptorSlot`].
  #[inline]
  #[must_use]
  pub const fn slot(&self) -> &TlsAcceptorSlot {
    &self.slot
  }

  /// Publishes a new monotonic snapshot for the slot's current ALPN list.
  ///
  /// # Errors
  ///
  /// Returns [`NetErr::Closed`] if the watcher has already been closed.
  pub fn publish_snapshot(&self, cert_der: impl Into<Box<[u8]>>) -> NetResult<u64> {
    let next_ver = self.ver.get().saturating_add(1);
    let snapshot = TlsSnapshot {
      ver: next_ver,
      cert_der: cert_der.into(),
      alpn_li: snapshot_alpn_li(&self.slot),
    };
    self.tx.send(Some(snapshot))?;
    self.ver.set(next_ver);
    Ok(next_ver)
  }

  /// Re-reads the underlying slot's certificate source and publishes a new snapshot.
  ///
  /// # Errors
  ///
  /// Returns a mapped TLS reload error or [`NetErr::Closed`].
  pub fn reload_and_publish(&self, cert_der: impl Into<Box<[u8]>>) -> NetResult<u64> {
    self.slot.reload()?;
    self.publish_snapshot(cert_der)
  }

  /// Installs new material into the underlying slot and publishes a new snapshot.
  ///
  /// # Errors
  ///
  /// Returns a mapped TLS install error or [`NetErr::Closed`].
  pub fn install_and_publish(
    &self,
    source: TlsSource,
    cert_der: impl Into<Box<[u8]>>,
  ) -> NetResult<u64> {
    self.slot.install(source)?;
    self.publish_snapshot(cert_der)
  }

  /// Installs DER certificate and PKCS#8 key material and publishes the matching snapshot.
  ///
  /// # Errors
  ///
  /// Returns a mapped TLS install error or [`NetErr::Closed`].
  pub fn install_der(&self, cert_der: Vec<u8>, key_der: Vec<u8>) -> NetResult<u64> {
    let snap_cert = cert_der.clone().into_boxed_slice();
    self.slot.install(TlsSource::der(cert_der, key_der))?;
    self.publish_snapshot(snap_cert)
  }

  /// Closes the watch channel so future waits without a newer snapshot return [`NetErr::Closed`].
  #[inline]
  pub fn close(&self) {
    self.tx.close();
  }
}

impl TlsReloadWatcher for TlsReloadAdapter {
  fn current(&self) -> Option<TlsSnapshot> {
    self.tx.borrow().clone()
  }

  async fn wait_changed(&self, after_ver: u64) -> NetResult<TlsSnapshot> {
    let mut rx = self.tx.subscribe();
    loop {
      {
        let guard = rx.borrow_and_update();
        if let Some(snapshot) = guard.as_ref()
          && snapshot.ver > after_ver
        {
          return Ok(snapshot.clone());
        }
      }
      rx.changed().await?;
    }
  }
}

/// Owned frame value produced and consumed by [`SpiFrameCodec`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawFrame {
  /// Protocol tag byte carried by the frame header.
  pub tag: u8,
  /// Frame payload bytes following the header.
  pub body: Box<[u8]>,
}

/// Per-core `!Send` adapter bridging [`FrameCodec`] to [`anydb_spi_net::FrameCodec`].
pub struct SpiFrameCodec<C> {
  /// Maximum accepted total wire frame length including header bytes.
  max_frame: usize,
  /// `!Send` + `!Sync` zero-sized codec marker.
  _codec: PhantomData<Rc<C>>,
}

impl<C> SpiFrameCodec<C> {
  /// Creates an adapter enforcing `max_frame` bytes per wire frame (header included).
  #[inline]
  #[must_use]
  pub const fn new(max_frame: usize) -> Self {
    Self {
      max_frame,
      _codec: PhantomData,
    }
  }

  /// Maximum total wire frame length currently enforced.
  #[inline]
  #[must_use]
  pub const fn max_frame(&self) -> usize {
    self.max_frame
  }

  /// Updates the maximum total wire frame length enforced on encode and decode.
  #[inline]
  pub fn set_max_frame(&mut self, max_frame: usize) {
    self.max_frame = max_frame;
  }
}

impl<C: FrameCodec> SpiCodec for SpiFrameCodec<C> {
  type Frame = RawFrame;

  fn decode_frame(&mut self, src: &mut Vec<u8>) -> NetResult<Option<Self::Frame>> {
    if C::HEAD_LEN > FRAME_HEAD_MAX {
      return Err(NetErr::Protocol("frame head exceeds maximum width".into()));
    }
    if src.len() < C::HEAD_LEN {
      return Ok(None);
    }
    let head = C::parse(&src[..C::HEAD_LEN], self.max_frame)?;
    if head.body_at < C::HEAD_LEN || head.total < head.body_at || head.total > self.max_frame {
      return Err(NetErr::Protocol("invalid frame header bounds".into()));
    }
    if src.len() < head.total {
      return Ok(None);
    }
    let body = Box::from(&src[head.body_at..head.total]);
    let _ = src.drain(..head.total);
    Ok(Some(RawFrame {
      tag: head.tag,
      body,
    }))
  }

  fn encode_frame(&mut self, frame: &Self::Frame, dst: &mut Vec<u8>) -> NetResult<()> {
    if C::HEAD_LEN > FRAME_HEAD_MAX {
      return Err(NetErr::Protocol("frame head exceeds maximum width".into()));
    }
    let total = C::HEAD_LEN
      .checked_add(frame.body.len())
      .ok_or(NetErr::FrameTooLarge {
        byte_len: u32::MAX,
      })?;
    if total > self.max_frame {
      return Err(NetErr::FrameTooLarge {
        byte_len: u32::try_from(total).unwrap_or(u32::MAX),
      });
    }
    let mut head = [0_u8; FRAME_HEAD_MAX];
    C::encode(frame.tag, frame.body.len(), &mut head);
    dst.reserve(total);
    dst.extend_from_slice(&head[..C::HEAD_LEN]);
    dst.extend_from_slice(&frame.body);
    Ok(())
  }
}

/// Per-core `!Send` lifecycle adapter backed by [`Gate`] and an optional [`Shutdown`] latch.
///
/// Bound to a fixed `core_id` at construction so admission and drain never fall back
/// to a synthetic shard identifier.
pub struct CoreHookAdapter {
  /// Admission gate closing on drain and tracking active connections.
  gate: Rc<Gate>,
  /// Optional graceful-shutdown latch triggered when drain starts.
  stop: Option<Shutdown>,
  /// Fixed shard identifier bound at construction.
  core_id: usize,
}

impl CoreHookAdapter {
  /// Creates an open adapter bound to `core_id` without an attached [`Shutdown`] latch.
  #[must_use]
  pub fn new(core_id: usize) -> Self {
    Self {
      gate: Rc::new(Gate::new()),
      stop: None,
      core_id,
    }
  }

  /// Creates an adapter bound to `core_id` and wired to trigger `stop` on drain.
  #[must_use]
  pub fn with_shutdown(core_id: usize, stop: Shutdown) -> Self {
    Self {
      gate: Rc::new(Gate::new()),
      stop: Some(stop),
      core_id,
    }
  }

  /// Borrows the underlying admission [`Gate`].
  #[inline]
  #[must_use]
  pub const fn gate(&self) -> &Rc<Gate> {
    &self.gate
  }

  /// Number of admitted connections still holding a gate guard.
  #[inline]
  #[must_use]
  pub fn active_cnt(&self) -> usize {
    self.gate.active_cnt()
  }

  /// Whether draining has started and new admissions are rejected.
  #[inline]
  #[must_use]
  pub fn is_draining(&self) -> bool {
    self.gate.is_closed()
  }

  /// Fixed shard identifier bound to this adapter.
  #[inline]
  #[must_use]
  pub const fn core_id(&self) -> usize {
    self.core_id
  }

  /// Closes the gate and waits until every admitted connection finishes.
  #[inline]
  pub fn drain(&self) -> GateCloseFut<'_> {
    self.gate.close()
  }
}

impl SpiCoreHook for CoreHookAdapter {
  type Lease = GateGuardOwned;

  fn on_core_enter(&self, _core_id: usize) {}

  fn on_conn_accept(&self, _core_id: usize, _conn_id: u64) -> NetResult<Self::Lease> {
    Ok(self.gate.enter_owned()?)
  }

  fn on_conn_close(&self, _core_id: usize, _conn_id: u64) {}

  fn on_drain_start(&self, _core_id: usize) {
    if let Some(stop) = &self.stop {
      stop.trigger();
    }
    drop(self.gate.close());
  }
}
