//! Dehydration overlay of one MariaDB session.
//!
//! The overlay packs the mutable session state into a compact byte frame that
//! the idle pool stores in place of the live session, so a parked connection
//! keeps autocommit, timeouts, variables and prepared statements.

use anydb_kv::KvClient;
use anydb_mariadb_sysview::{CHARSET_SPEC_LI, COLLATION_SPEC_LI};
use anydb_net::{OverlayReader, OverlayWriter};
use anydb_sql_dialect::{MariaDbSqlMode, TxnSetting};
use ihash::{HashMap, HashMapExt};

use super::{MAX_USERLAND_OVERLAY_BYTE, OVERLAY_INITIAL_CAPACITY, Prepared, TIME_ZONE_LI, store};
use crate::error::{Error, Result};

impl<B: KvClient> super::MariaDbSession<B> {
  /// Encodes the mutable part of the session into a compact overlay.
  ///
  /// Returns `None` when the encoded form would exceed
  /// [`MAX_USERLAND_OVERLAY_BYTE`], so the caller keeps the live state instead
  /// of losing prepared statements.
  #[must_use]
  pub fn encode_overlay(&self) -> Option<Box<[u8]>> {
    let mut out = OverlayWriter::with_capacity(OVERLAY_INITIAL_CAPACITY)
      .u8(u8::from(self.autocommit()))
      .u64(store::var_u64(&self.var, "max_execution_time"))
      .u16(store::sql_mode(&self.var).bits())
      .u8(store::isolation_code(store::txn_isolation(&self.var)))
      .u8(index_of(store::time_zone_index(store::var_str(
        &self.var,
        "time_zone",
      ))))
      .u8(index_of(store::charset_index(store::var_str(
        &self.var,
        "character_set_client",
      ))))
      .u8(index_of(store::charset_index(store::var_str(
        &self.var,
        "character_set_connection",
      ))))
      .u8(index_of(store::charset_index(store::var_str(
        &self.var,
        "character_set_results",
      ))))
      .u8(index_of(store::collation_index(store::var_str(
        &self.var,
        "collation_connection",
      ))))
      .u8(index_of(store::collation_index(store::var_str(
        &self.var,
        "collation_server",
      ))))
      .u32(store::var_u32(&self.var, "interactive_timeout"))
      .u32(store::var_u32(&self.var, "wait_timeout"))
      .u32(store::var_u32(&self.var, "net_write_timeout"))
      .u32(store::var_u32(&self.var, "net_read_timeout"))
      .u32(store::var_u32(&self.var, "max_allowed_packet"))
      .u8(u8::from(store::var_bool(&self.var, "sql_auto_is_null")))
      .u8(store::var_u8(&self.var, "lower_case_table_names"));
    let init_connect = store::var_str(&self.var, "init_connect");
    out = out.str(init_connect).ok()?;
    out = out.u64(self.last_insert_id);
    // Reserve the four-byte prepared-statement count before writing it, so a
    // payload that would end exactly at the limit still fits.
    if out.len().checked_add(4)? > MAX_USERLAND_OVERLAY_BYTE {
      return None;
    }
    let cnt = u32::try_from(self.prep.len()).ok()?;
    out = out.u32(cnt);
    for (id, entry) in &self.prep {
      out = out.u32(*id).u16(entry.param_cnt);
      out = out.slice(&entry.param_type).ok()?;
      out = out.slice(&entry.sql).ok()?;
      if out.len() > MAX_USERLAND_OVERLAY_BYTE {
        return None;
      }
    }
    if out.len() > MAX_USERLAND_OVERLAY_BYTE {
      return None;
    }
    Some(out.finish().payload)
  }

  /// Restores an overlay produced by [`Self::encode_overlay`].
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] for a truncated or trailing payload.
  pub fn restore_overlay(&mut self, payload: &[u8]) -> Result<()> {
    let mut cur = OverlayReader::new(payload);
    let autocommit = decode(cur.u8())? != 0;
    let max_execution_time = decode(cur.u64())?;
    let sql_mode = decode(cur.u16())?;
    let isolation = store::isolation_from(decode(cur.u8())?);
    let time_zone = overlay_index(
      decode(cur.u8())?,
      TIME_ZONE_LI.len(),
      "session time zone index",
    )?;
    let charset_client = overlay_index(
      decode(cur.u8())?,
      CHARSET_SPEC_LI.len(),
      "session charset index",
    )?;
    let charset_connection = overlay_index(
      decode(cur.u8())?,
      CHARSET_SPEC_LI.len(),
      "session charset index",
    )?;
    let charset_results = overlay_index(
      decode(cur.u8())?,
      CHARSET_SPEC_LI.len(),
      "session charset index",
    )?;
    let collation_connection = overlay_index(
      decode(cur.u8())?,
      COLLATION_SPEC_LI.len(),
      "session collation index",
    )?;
    let collation_server = overlay_index(
      decode(cur.u8())?,
      COLLATION_SPEC_LI.len(),
      "session collation index",
    )?;
    let interactive_timeout = decode(cur.u32())?;
    let wait_timeout = decode(cur.u32())?;
    let net_write_timeout = decode(cur.u32())?;
    let net_read_timeout = decode(cur.u32())?;
    let max_allowed_packet = decode(cur.u32())?;
    let sql_auto_is_null = decode(cur.u8())? != 0;
    let lower_case_table_names = decode(cur.u8())?;
    let init_connect = decode(cur.str())?.to_owned();
    let last_insert_id = decode(cur.u64())?;
    let cnt = usize::try_from(decode(cur.u32())?)
      .map_err(|_| Error::Protocol("prepared statement count is too large"))?;
    let mut prep = HashMap::with_capacity(cnt);
    let mut max_id = 0_u32;
    for _ in 0..cnt {
      let id = decode(cur.u32())?;
      let param_cnt = decode(cur.u16())?;
      let param_type = decode(cur.slice())?.to_vec();
      let sql = decode(cur.slice())?.to_vec();
      prep.insert(
        id,
        Prepared {
          sql,
          param_cnt,
          param_type,
        },
      );
      max_id = max_id.max(id);
    }
    if !cur.is_empty() {
      return Err(Error::Protocol("trailing session overlay bytes"));
    }
    let mut var = store::default_store(self.identity.tenant_id, self.identity.db_id);
    var.set_session("autocommit", autocommit);
    var.set_session("max_execution_time", max_execution_time as i64);
    var.set_sql_mode(MariaDbSqlMode::from_bits(sql_mode));
    var.set_txn_default(TxnSetting::new().with_isolation(isolation));
    var.set_session("time_zone", store::time_zone_text(time_zone));
    var.set_session("character_set_client", store::charset_text(charset_client));
    var.set_session(
      "character_set_connection",
      store::charset_text(charset_connection),
    );
    var.set_session(
      "character_set_results",
      store::charset_text(charset_results),
    );
    var.set_session(
      "collation_connection",
      store::collation_text(collation_connection),
    );
    var.set_session("collation_server", store::collation_text(collation_server));
    var.set_session("interactive_timeout", i64::from(interactive_timeout));
    var.set_session("wait_timeout", i64::from(wait_timeout));
    var.set_session("net_write_timeout", i64::from(net_write_timeout));
    var.set_session("net_read_timeout", i64::from(net_read_timeout));
    var.set_session("max_allowed_packet", i64::from(max_allowed_packet));
    var.set_session("sql_auto_is_null", sql_auto_is_null);
    var.set_session("lower_case_table_names", i64::from(lower_case_table_names));
    var.set_session("init_connect", init_connect);
    self.var = var;
    self.prep = prep;
    self.next_stmt = self.next_stmt.max(max_id.saturating_add(1));
    self.last_insert_id = last_insert_id;
    self.recompute_timeout();
    Ok(())
  }
}

/// Encodes one optional overlay index, mapping a missing entry to zero.
fn index_of(index: Option<u8>) -> u8 {
  index.unwrap_or(0)
}

/// Maps one shared wire failure onto the overlay protocol diagnostic.
fn decode<T>(result: anydb_net::Result<T>) -> Result<T> {
  result.map_err(|_| Error::Protocol("truncated session overlay"))
}

/// Validates one overlay index against its constant table.
fn overlay_index(value: u8, len: usize, name: &'static str) -> Result<u8> {
  if usize::from(value) < len {
    Ok(value)
  } else {
    Err(Error::Protocol(name))
  }
}
