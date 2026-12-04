//! Three-tier PostgreSQL idle connection storage over [`anydb_net::IdleConnPool`].

use core::{result::Result as StdResult, str::from_utf8, time::Duration};
use std::{net::SocketAddr, rc::Rc, time::Instant};

use anydb_engine_spi::{DehydratedOverlay, IdleSessionSpi};
use anydb_net::{
  Error as NetCoreError, IdleConnPool, IdleParkReq, IdleResume, IdleSlot, IdleSweep,
  IdleTake as NetIdleTake, IdleTls, ResumedConn, unix_now_ms,
};
pub use anydb_net::{IdleTlsMode, IdleWake};
use anydb_pg_net::{IdleState, StreamCfg};
use anydb_pg_spi::{GucDelta, GucSetting, SessionAuth};
use hio::{idle::IdleEvent, sync::AbortToken, tls::TlsState};
use hio_buf::BufPool;
use hipstr::LocalHipStr;
use ihash::HashMap;

use crate::{
  cancel::CancelSecret,
  error::{Error, Result},
  query::{PrepEntry, PrepTable},
};

/// Initial capacity when encoding a non-empty PostgreSQL session overlay.
const DEEP_MIN_LEN: usize = 256;
/// Serialized overlay flag: section present.
const SECTION_PRESENT: u8 = 1;

/// Copied session overlay recovered from an idle connection.
pub type Overlay = (Option<Box<GucDelta>>, Option<Box<PrepTable>>);

/// Inline idle slot alias preserved for crate-level documentation and callers.
pub type IdleConn = IdleSlot<PgIdleSession>;

/// PostgreSQL session state parked inside [`IdleConnPool`].
pub struct PgIdleSession {
  /// Backend process id.
  pub pid: u32,
  /// Cancellation generation used by the stateless key derivation.
  pub conn_epoch: u64,
  /// Negotiated frontend protocol version.
  pub proto_ver: u32,
  /// Whether the connection accepts replication commands.
  pub replication: bool,
  /// Cancellation secret derived for this connection generation.
  pub secret: CancelSecret,
  /// Immutable authentication facts.
  pub auth: Box<SessionAuth>,
  /// Copy-on-write GUC overlay.
  pub guc: Option<Box<GucDelta>>,
  /// Prepared statement table.
  pub prep: Option<Box<PrepTable>>,
  /// Peer address.
  pub peer: Option<SocketAddr>,
  /// Index into [`IdleStore::cfg_li`].
  pub cfg_idx: u16,
  /// Per-core buffer pool.
  pub pool: Rc<BufPool>,
  /// Coarse Unix millisecond deadline for `idle_session_timeout`, or `0` if unlimited.
  pub idle_deadline_ms: u64,
}

impl IdleSessionSpi for PgIdleSession {
  #[inline]
  fn can_dehydrate(&self) -> bool {
    true
  }

  #[inline]
  fn idle_deadline_ms(&self) -> u64 {
    self.idle_deadline_ms
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    let has_guc = self
      .guc
      .as_deref()
      .is_some_and(|guc| !guc.setting_li.is_empty());
    let has_prep = self.prep.as_deref().is_some_and(|prep| !prep.is_empty());
    if !has_guc && !has_prep {
      self.guc = None;
      self.prep = None;
      return None;
    }
    let mut payload = Vec::with_capacity(DEEP_MIN_LEN);
    encode_guc(&mut payload, self.guc.as_deref());
    encode_prep(&mut payload, self.prep.as_deref());
    self.guc = None;
    self.prep = None;
    Some(DehydratedOverlay {
      epoch: self.conn_epoch,
      payload,
    })
  }

  fn rehydrate_overlay(&mut self, overlay: DehydratedOverlay) -> StdResult<(), anydb_base::Error> {
    let (guc, prep) = decode_overlay(&overlay.payload);
    self.guc = guc;
    self.prep = prep;
    Ok(())
  }
}

/// Metadata recovered from one parked connection.
pub struct IdleMeta {
  /// Backend process id.
  pub pid: u32,
  /// Cancellation generation used by the stateless key derivation.
  pub conn_epoch: u64,
  /// Negotiated frontend protocol version.
  pub proto_ver: u32,
  /// Whether the connection accepts replication commands.
  pub replication: bool,
  /// Cancellation secret.
  pub secret: CancelSecret,
  /// Abort broadcast observed while parked.
  pub abort: AbortToken,
  /// Immutable authentication facts.
  pub auth: Box<SessionAuth>,
  /// GUC overlay, `None` when the session never changed a parameter.
  pub guc: Option<Box<GucDelta>>,
  /// Prepared statements to reparse after rehydration.
  pub prep: Option<Box<PrepTable>>,
  /// Peer address.
  pub peer: Option<SocketAddr>,
}

/// Result of taking one connection out of the idle set.
pub enum IdleTake {
  /// The connection is ready to run again.
  Resumed(Box<ResumedIdle>),
  /// The peer hung up; the core loop releases the slot of `pid`.
  Closed(u32),
}

/// A connection taken back out of the idle set.
pub struct ResumedIdle {
  /// Transport and userspace TLS state.
  pub state: IdleState,
  /// Session metadata.
  pub meta: IdleMeta,
}

/// Result of resolving one readiness event.
#[derive(Default)]
pub struct ResumeOutcome {
  /// Connection ready to run again, or a peer that hung up.
  pub take: Option<IdleTake>,
  /// Pid whose slot must be released although no connection is returned.
  pub lost_pid: Option<u32>,
  /// First unpark failure; the slot of `lost_pid` is released first.
  pub err: Option<Error>,
}

/// Everything removed by one sweep.
#[derive(Default)]
pub struct SweepOutcome {
  /// Connections whose `idle_session_timeout` expired.
  pub resumed_li: Vec<ResumedIdle>,
  /// Pids removed by the sweep whose slot must still be released.
  pub lost_pid_li: Vec<u32>,
  /// First cold-page or unpark failure; every other item is still processed.
  pub first_err: Option<Error>,
}

/// Everything needed to park one session.
pub struct ParkPart {
  /// Dehydrated transport.
  pub state: IdleState,
  /// TLS mode of the drained stream.
  pub tls_mode: IdleTlsMode,
  /// Userspace TLS state, if any.
  pub tls: Option<Box<TlsState>>,
  /// Backend process id.
  pub pid: u32,
  /// Cancellation generation used by the stateless key derivation.
  pub conn_epoch: u64,
  /// Negotiated frontend protocol version.
  pub proto_ver: u32,
  /// Whether the connection accepts replication commands.
  pub replication: bool,
  /// Cancellation secret.
  pub secret: CancelSecret,
  /// Immutable authentication facts.
  pub auth: Box<SessionAuth>,
  /// Copy-on-write GUC overlay.
  pub guc: Option<Box<GucDelta>>,
  /// Prepared statement table.
  pub prep: Option<Box<PrepTable>>,
  /// Peer address.
  pub peer: Option<SocketAddr>,
  /// Absolute idle-session deadline.
  pub idle_deadline: Option<Instant>,
  /// Moment the overlay moves into a cold arena.
  pub deep_at: Instant,
}

/// Idle connection table of one core backed by [`IdleConnPool`].
pub struct IdleStore {
  /// Generic three-tier idle pool.
  pool: IdleConnPool<PgIdleSession>,
  /// Interned stream configurations indexed by [`PgIdleSession::cfg_idx`].
  cfg_li: Vec<StreamCfg>,
  /// Monotonic baseline paired with `epoch_unix_ms`.
  epoch_instant: Instant,
  /// Coarse Unix millisecond baseline corresponding to `epoch_instant`.
  epoch_unix_ms: u64,
}

impl IdleStore {
  /// Creates an empty table over the calling core.
  ///
  /// # Errors
  ///
  /// Returns the driver failure of the idle set.
  pub fn new(sweep: Duration, batch: usize) -> Result<Self> {
    let pool = IdleConnPool::new(sweep, batch).map_err(from_net_err)?;
    Ok(Self {
      pool,
      cfg_li: Vec::new(),
      epoch_instant: Instant::now(),
      epoch_unix_ms: unix_now_ms().max(1_000_000),
    })
  }

  /// Interns a stream configuration and returns its compact index.
  fn intern_cfg(&mut self, cfg: StreamCfg) -> u16 {
    if let Some(idx) = self.cfg_li.iter().position(|existing| *existing == cfg)
      && let Ok(slot) = u16::try_from(idx)
    {
      return slot;
    }
    let idx = self.cfg_li.len();
    self.cfg_li.push(cfg);
    u16::try_from(idx).unwrap_or(0)
  }

  /// Converts a monotonic `Instant` into a non-zero coarse Unix millisecond timestamp.
  fn to_unix_ms(&self, instant: Instant) -> u64 {
    if instant >= self.epoch_instant {
      let delta_ms = u64::try_from(instant.duration_since(self.epoch_instant).as_millis())
        .unwrap_or(u64::MAX / 2);
      self.epoch_unix_ms.saturating_add(delta_ms).max(1)
    } else {
      let delta_ms = u64::try_from(self.epoch_instant.duration_since(instant).as_millis())
        .unwrap_or(u64::MAX / 2);
      self.epoch_unix_ms.saturating_sub(delta_ms).max(1)
    }
  }

  /// Parks one dehydrated connection.
  ///
  /// # Errors
  ///
  /// Returns the parking failure; the connection is closed instead of being
  /// left half-registered.
  pub fn park(&mut self, park_part: ParkPart, abort: AbortToken) -> Result<()> {
    let ParkPart {
      state,
      tls_mode,
      tls,
      pid,
      conn_epoch,
      proto_ver,
      replication,
      secret,
      auth,
      guc,
      prep,
      peer,
      idle_deadline,
      deep_at,
    } = park_part;
    let IdleState { io, cfg, pool, .. } = state;
    let cfg_idx = self.intern_cfg(cfg);
    let idle_deadline_ms = idle_deadline.map_or(0, |deadline| self.to_unix_ms(deadline));
    let deep_at_ms = self.to_unix_ms(deep_at);
    let req = IdleParkReq {
      id: u64::from(pid),
      io,
      tls: IdleTls::from_parts(tls_mode, tls.map(|state| *state)),
      abort,
      session: PgIdleSession {
        pid,
        conn_epoch,
        proto_ver,
        replication,
        secret,
        auth,
        guc,
        prep,
        peer,
        cfg_idx,
        pool,
        idle_deadline_ms,
      },
      deep_at_ms,
    };
    self.pool.park(req).map_err(from_net_err)
  }

  /// Waits for readiness or the sweep interval.
  ///
  /// # Errors
  ///
  /// Returns the driver failure of the batch wait.
  pub async fn next_event(&mut self) -> Result<IdleWake> {
    self.pool.next_event().await.map_err(from_net_err)
  }

  /// Resolves one readiness event into a rehydrated connection.
  pub fn resume_event(&mut self, event: IdleEvent) -> ResumeOutcome {
    let outcome = self.pool.resume_event(event);
    self.map_resume(outcome)
  }

  /// Sweeps idle deadlines and deep-idle thresholds.
  pub fn sweep(&mut self, now: Instant) -> SweepOutcome {
    let now_ms = self.to_unix_ms(now);
    let sweep = self.pool.sweep(now_ms);
    self.map_sweep(sweep)
  }

  /// Removes and rehydrates every parked connection.
  pub fn drain_all(&mut self) -> SweepOutcome {
    let sweep = self.pool.drain_all();
    self.map_sweep(sweep)
  }

  /// Number of parked connections.
  #[inline]
  pub fn len(&self) -> usize {
    self.pool.len()
  }

  /// Whether no connection is parked.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.pool.is_empty()
  }

  /// Releases empty slab and wake pages after a burst of disconnections.
  #[inline]
  pub fn reclaim_idle(&mut self) -> usize {
    self.pool.reclaim_idle()
  }

  /// Consumes the shared 1 Hz reclaim tick and releases idle pages when due.
  #[inline]
  pub fn reclaim_tick(&mut self) -> usize {
    self.pool.reclaim_tick()
  }

  /// Converts a generic [`ResumedConn`] into a PostgreSQL [`ResumedIdle`].
  fn map_resumed(&self, resumed: ResumedConn<PgIdleSession>) -> ResumedIdle {
    let cfg = self
      .cfg_li
      .get(usize::from(resumed.session.cfg_idx))
      .copied()
      .unwrap_or_default();
    let state = IdleState {
      io: resumed.io,
      tls: resumed.tls.into_state(),
      cfg,
      pool: resumed.session.pool,
    };
    let meta = IdleMeta {
      pid: resumed.session.pid,
      conn_epoch: resumed.session.conn_epoch,
      proto_ver: resumed.session.proto_ver,
      replication: resumed.session.replication,
      secret: resumed.session.secret,
      abort: resumed.abort,
      auth: resumed.session.auth,
      guc: resumed.session.guc,
      prep: resumed.session.prep,
      peer: resumed.session.peer,
    };
    ResumedIdle { state, meta }
  }

  /// Converts a generic [`IdleResume`] into a [`ResumeOutcome`].
  fn map_resume(&self, outcome: IdleResume<PgIdleSession>) -> ResumeOutcome {
    let take = outcome.take.map(|take| match take {
      NetIdleTake::Resumed(resumed) => IdleTake::Resumed(Box::new(self.map_resumed(*resumed))),
      NetIdleTake::Closed(id) => IdleTake::Closed(u32::try_from(id).unwrap_or(0)),
    });
    ResumeOutcome {
      take,
      lost_pid: outcome.lost_id.map(|id| u32::try_from(id).unwrap_or(0)),
      err: outcome.err.map(from_net_err),
    }
  }

  /// Converts a generic [`IdleSweep`] into a [`SweepOutcome`].
  fn map_sweep(&self, sweep: IdleSweep<PgIdleSession>) -> SweepOutcome {
    let resumed_li = sweep
      .resumed_li
      .into_iter()
      .map(|resumed| self.map_resumed(resumed))
      .collect();
    let lost_pid_li = sweep
      .lost_id_li
      .into_iter()
      .map(|id| u32::try_from(id).unwrap_or(0))
      .collect();
    SweepOutcome {
      resumed_li,
      lost_pid_li,
      first_err: sweep.first_err.map(from_net_err),
    }
  }
}

/// Converts an `anydb_net::Error` into `anydb_pg_server::Error`.
#[inline]
fn from_net_err(err: NetCoreError) -> Error {
  Error::Net(err.into())
}

/// Appends the GUC overlay section.
fn encode_guc(out: &mut Vec<u8>, guc: Option<&GucDelta>) {
  match guc {
    Some(guc) if !guc.setting_li.is_empty() => {
      out.push(SECTION_PRESENT);
      push_u32(out, guc.setting_li.len() as u32);
      for setting in &guc.setting_li {
        push_str(out, &setting.key);
        push_str(out, &setting.val);
      }
    }
    _ => out.push(0),
  }
}

/// Appends the prepared statement section.
fn encode_prep(out: &mut Vec<u8>, prep: Option<&PrepTable>) {
  match prep {
    Some(prep) if !prep.is_empty() => {
      out.push(SECTION_PRESENT);
      push_u32(out, prep.len() as u32);
      for (name, entry) in prep {
        push_str(out, name.as_str());
        push_str(out, &entry.sql);
        push_u32(out, entry.param_oid_li.len() as u32);
        for oid in &entry.param_oid_li {
          push_u32(out, *oid);
        }
      }
    }
    _ => out.push(0),
  }
}

/// Appends a length-prefixed byte string.
fn push_str(out: &mut Vec<u8>, value: &str) {
  push_u32(out, value.len() as u32);
  out.extend_from_slice(value.as_bytes());
}

/// Appends a big-endian `u32`.
fn push_u32(out: &mut Vec<u8>, value: u32) {
  out.extend_from_slice(&value.to_be_bytes());
}

/// Decodes both overlay sections; malformed input yields empty overlays.
fn decode_overlay(raw: &[u8]) -> Overlay {
  let mut cur = Cur { raw, pos: 0 };
  let guc = cur.guc();
  let prep = cur.prep();
  (guc, prep)
}

/// Bounds checked overlay cursor.
struct Cur<'a> {
  /// Serialized bytes.
  raw: &'a [u8],
  /// Read offset.
  pos: usize,
}

impl<'a> Cur<'a> {
  /// Reads one byte.
  fn u8(&mut self) -> Option<u8> {
    let value = *self.raw.get(self.pos)?;
    self.pos += 1;
    Some(value)
  }

  /// Reads one big-endian `u32`.
  fn u32(&mut self) -> Option<u32> {
    let raw = self.raw.get(self.pos..self.pos + 4)?;
    self.pos += 4;
    Some(u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]))
  }

  /// Reads one length-prefixed UTF-8 string.
  fn string(&mut self) -> Option<LocalHipStr<'static>> {
    let len = self.u32()? as usize;
    let raw = self.raw.get(self.pos..self.pos + len)?;
    self.pos += len;
    let text = from_utf8(raw).ok()?;
    Some(LocalHipStr::from(text.to_owned()))
  }

  /// Reads the GUC section.
  fn guc(&mut self) -> Option<Box<GucDelta>> {
    if self.u8()? == 0 {
      return None;
    }
    let cnt = self.u32()? as usize;
    if cnt > self.raw.len() {
      return None;
    }
    let mut delta = GucDelta {
      setting_li: Vec::with_capacity(cnt.min(self.raw.len())),
    };
    for _ in 0..cnt {
      let key = self.string()?;
      let val = self.string()?;
      delta.setting_li.push(GucSetting {
        key: key.to_string(),
        val: val.to_string(),
      });
    }
    Some(Box::new(delta))
  }

  /// Reads the prepared statement section.
  fn prep(&mut self) -> Option<Box<PrepTable>> {
    if self.u8()? == 0 {
      return None;
    }
    let cnt = self.u32()? as usize;
    if cnt > self.raw.len() {
      return None;
    }
    let mut table: PrepTable = HashMap::default();
    for _ in 0..cnt {
      let name = self.string()?;
      let sql = self.string()?;
      let oid_cnt = self.u32()? as usize;
      if oid_cnt > self.raw.len() {
        return None;
      }
      let mut param_oid_li = Vec::with_capacity(oid_cnt.min(self.raw.len()));
      for _ in 0..oid_cnt {
        param_oid_li.push(self.u32()?);
      }
      table.insert(
        name,
        PrepEntry {
          sql: sql.to_string(),
          param_oid_li,
        },
      );
    }
    Some(Box::new(table))
  }
}
