//! Compact PostgreSQL session state parked inside the shared idle pool.

use core::str::from_utf8;
use std::{net::SocketAddr, rc::Rc};

use anydb_engine_spi::{DehydratedOverlay, IdleSessionSpi};
use anydb_net::IdleSlot;
use anydb_pg_net::StreamCfg;
use anydb_pg_spi::{GucDelta, GucSetting, SessionAuth};
use hio_buf::BufPool;
use hipstr::LocalHipStr;
use ihash::HashMap;

use crate::{
  cancel::CancelSecret,
  query::{PrepEntry, PrepTable},
};

/// Initial capacity when encoding a non-empty PostgreSQL session overlay.
///
/// The encoder starts from one page-sized scratch block and shrinks the result
/// to its encoded length before the overlay is parked.
pub const OVERLAY_INITIAL_CAPACITY: usize = 256;
/// Serialized overlay flag: section present.
const SECTION_PRESENT: u8 = 1;

/// Copied session overlay recovered from an idle connection.
pub type Overlay = (Option<Box<GucDelta>>, Option<Box<PrepTable>>);

/// Inline idle slot alias preserved for crate-level documentation and callers.
pub type IdleConn = IdleSlot<PgIdleSession>;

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
  /// Immutable authentication facts.
  pub auth: Box<SessionAuth>,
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
    encode_guc(&mut payload, self.guc.as_deref());
    encode_prep(&mut payload, self.prep.as_deref());
    // A typical session overlay encodes to a few dozen bytes. Drop the
    // scratch capacity so a million parked connections retain only the bytes
    // they actually use instead of one page each.
    payload.shrink_to_fit();
    self.guc = None;
    self.prep = None;
    Some(DehydratedOverlay {
      epoch: self.conn_epoch,
      payload,
    })
  }

  fn rehydrate_overlay(&mut self, overlay: DehydratedOverlay) -> Result<(), anydb_base::Error> {
    let (guc, prep) = decode_overlay(&overlay.payload);
    self.guc = guc;
    self.prep = prep;
    Ok(())
  }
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
