//! Compact PostgreSQL session state parked inside the shared idle pool.

use core::str::from_utf8;
use std::{net::SocketAddr, rc::Rc};

use anydb_base::Oid;
use anydb_engine_spi::{DehydratedOverlay, IdleSessionSpi, SessionIdentity};
use anydb_pg_net::StreamCfg;
use anydb_pg_proto::{GucDelta, GucSetting};
use hio_buf::BufPool;
use hipstr::LocalHipStr;
use ihash::HashMap;

use crate::{
  cancel::CancelSecret,
  query::{PrepEntry, PrepTable},
};

/// Initial capacity when encoding a non-empty PostgreSQL session overlay.
pub const OVERLAY_INITIAL_CAPACITY: usize = 256;
/// Serialized overlay flag: section present.
const SECTION_PRESENT: u8 = 1;
/// Smallest encoded width of one GUC setting: two `u32` length prefixes.
const GUC_MIN_WIDTH: usize = 8;
/// Smallest encoded width of one prepared entry: name/sql lengths and OID count.
const PREP_MIN_WIDTH: usize = 12;

/// Copied session overlay recovered from an idle connection.
pub type Overlay = (Option<Box<GucDelta>>, Option<Box<PrepTable>>);

/// PostgreSQL session state parked inside [`anydb_net::IdleConnPool`].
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
  /// Immutable authentication facts shared by every rehydration.
  pub auth: Rc<SessionIdentity>,
  /// Copy-on-write GUC overlay.
  pub guc: Option<Box<GucDelta>>,
  /// Prepared statement table.
  pub prep: Option<Box<PrepTable>>,
  /// Peer address.
  pub peer: Option<SocketAddr>,
  /// Channel tuning needed to rebuild the framing layer.
  pub cfg: StreamCfg,
  /// Per-core buffer pool the rebuilt channel leases from.
  pub pool: Rc<BufPool>,
  /// Coarse Unix millisecond deadline for `idle_session_timeout`, or `0` if unlimited.
  pub idle_deadline_ms: u64,
  /// Resolved `idle_session_timeout` used to re-arm after an inline heartbeat.
  pub idle_timeout_ms: u64,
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
    let mut payload = Vec::with_capacity(OVERLAY_INITIAL_CAPACITY);
    if !encode_guc(&mut payload, self.guc.as_deref())
      || !encode_prep(&mut payload, self.prep.as_deref())
    {
      // An overlay larger than a `u32` length field is not representable; keep
      // the live state instead of silently truncating it.
      return None;
    }
    self.guc = None;
    self.prep = None;
    Some(DehydratedOverlay {
      epoch: self.conn_epoch,
      payload: payload.into_boxed_slice(),
    })
  }

  fn rehydrate_overlay(&mut self, _epoch: u64, payload: &[u8]) -> Result<(), anydb_base::Error> {
    let (guc, prep) =
      decode_overlay(payload).map_err(|_| anydb_base::Error::Codec("corrupt idle overlay"))?;
    self.guc = guc;
    self.prep = prep;
    Ok(())
  }
}

/// Appends the GUC overlay section; `false` when a length overflows `u32`.
fn encode_guc(out: &mut Vec<u8>, guc: Option<&GucDelta>) -> bool {
  match guc {
    Some(guc) if !guc.setting_li.is_empty() => {
      out.push(SECTION_PRESENT);
      let Ok(cnt) = u32::try_from(guc.setting_li.len()) else {
        return false;
      };
      push_u32(out, cnt);
      for setting in &guc.setting_li {
        if !push_str(out, setting.key.as_str()) || !push_str(out, setting.val.as_str()) {
          return false;
        }
      }
    }
    _ => out.push(0),
  }
  true
}

/// Appends the prepared statement section.
fn encode_prep(out: &mut Vec<u8>, prep: Option<&PrepTable>) -> bool {
  match prep {
    Some(prep) if !prep.is_empty() => {
      out.push(SECTION_PRESENT);
      let Ok(cnt) = u32::try_from(prep.len()) else {
        return false;
      };
      push_u32(out, cnt);
      for (name, entry) in prep {
        if !push_str(out, name.as_str()) || !push_str(out, &entry.sql) {
          return false;
        }
        let Ok(oid_cnt) = u32::try_from(entry.param_oid_li.len()) else {
          return false;
        };
        push_u32(out, oid_cnt);
        for oid in &entry.param_oid_li {
          push_u32(out, oid.get());
        }
      }
    }
    _ => out.push(0),
  }
  true
}

/// Appends a length-prefixed byte string; `false` when the length overflows.
fn push_str(out: &mut Vec<u8>, value: &str) -> bool {
  let Ok(len) = u32::try_from(value.len()) else {
    return false;
  };
  push_u32(out, len);
  out.extend_from_slice(value.as_bytes());
  true
}

/// Appends a big-endian `u32`.
fn push_u32(out: &mut Vec<u8>, value: u32) {
  out.extend_from_slice(&value.to_be_bytes());
}

/// Decodes both overlay sections; malformed input is an error, never silent.
fn decode_overlay(raw: &[u8]) -> Result<Overlay, ()> {
  let mut cur = Cur { raw, pos: 0 };
  let guc = cur.guc()?;
  let prep = cur.prep()?;
  if cur.pos != raw.len() {
    return Err(());
  }
  Ok((guc, prep))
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

  /// Reads one big-endian `u32` using checked arithmetic.
  fn u32(&mut self) -> Option<u32> {
    let end = self.pos.checked_add(4)?;
    let raw = self.raw.get(self.pos..end)?;
    self.pos = end;
    Some(u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]))
  }

  /// Borrows one length-prefixed UTF-8 string without copying.
  fn string(&mut self) -> Option<&'a str> {
    let len = usize::try_from(self.u32()?).ok()?;
    let end = self.pos.checked_add(len)?;
    let raw = self.raw.get(self.pos..end)?;
    self.pos = end;
    from_utf8(raw).ok()
  }

  /// Reads the GUC section.
  fn guc(&mut self) -> Result<Option<Box<GucDelta>>, ()> {
    if self.u8().ok_or(())? == 0 {
      return Ok(None);
    }
    let cnt = usize::try_from(self.u32().ok_or(())?).map_err(|_| ())?;
    if cnt > self.raw.len().saturating_sub(self.pos) / GUC_MIN_WIDTH {
      return Err(());
    }
    let mut setting_li = Vec::with_capacity(cnt);
    for _ in 0..cnt {
      let key = self.string().ok_or(())?;
      let val = self.string().ok_or(())?;
      setting_li.push(GucSetting {
        key: LocalHipStr::from(key.to_owned()),
        val: LocalHipStr::from(val.to_owned()),
      });
    }
    Ok(Some(Box::new(GucDelta { setting_li })))
  }

  /// Reads the prepared statement section.
  fn prep(&mut self) -> Result<Option<Box<PrepTable>>, ()> {
    if self.u8().ok_or(())? == 0 {
      return Ok(None);
    }
    let cnt = usize::try_from(self.u32().ok_or(())?).map_err(|_| ())?;
    if cnt > self.raw.len().saturating_sub(self.pos) / PREP_MIN_WIDTH {
      return Err(());
    }
    let mut table: PrepTable = HashMap::default();
    for _ in 0..cnt {
      let name = self.string().ok_or(())?;
      let sql = self.string().ok_or(())?;
      let oid_cnt = usize::try_from(self.u32().ok_or(())?).map_err(|_| ())?;
      if oid_cnt > self.raw.len().saturating_sub(self.pos) / 4 {
        return Err(());
      }
      let mut param_oid_li = Vec::with_capacity(oid_cnt);
      for _ in 0..oid_cnt {
        param_oid_li.push(Oid::new(self.u32().ok_or(())?));
      }
      table.insert(
        LocalHipStr::from(name.to_owned()),
        PrepEntry {
          sql: sql.to_owned(),
          param_oid_li,
        },
      );
    }
    Ok(Some(Box::new(table)))
  }
}
