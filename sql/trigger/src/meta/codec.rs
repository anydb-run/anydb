use anydb_spi_type::{KeyspaceId, RowKeyAad, row_frame_crc32};
use anyframe::{FrameSpec, decode_frame, encode_frame};

use super::*;

/// Magic header of the canonical `TGM3` [`TriggerMeta`] value layout.
pub(super) const TRIGGER_META_MAGIC: &[u8; 4] = b"TGM3";
/// Monotonic format version of `TGM3` trigger metadata payloads.
pub(super) const TRIGGER_META_FORMAT_VER: u16 = 3;
const AAD_TAG_LEN: usize = 4;
const MAX_TRIGGER_META_BYTES: usize = 4 * 1024 * 1024;
/// Maximum update columns accepted for a single trigger definition.
pub(super) const MAX_TRIGGER_COLS: usize = 1_024;
/// Maximum static trigger function arguments accepted for a single trigger definition.
pub(super) const MAX_TRIGGER_ARGS: usize = 256;

fn trigger_aad_crc(
  payload: &[u8],
  tag_pos: usize,
  keyspace_id: KeyspaceId,
  table_id: u64,
  oid: u64,
) -> anydb_catalog::Result<u32> {
  let mut aad_key = [0_u8; 16];
  aad_key[..8].copy_from_slice(&table_id.to_le_bytes());
  aad_key[8..].copy_from_slice(&oid.to_le_bytes());
  row_frame_crc32(payload, tag_pos, RowKeyAad::new(keyspace_id, &aad_key))
    .map_err(|_| CatalogError::CorruptValue)
}

impl TriggerMeta {
  /// Encodes one trigger descriptor into its canonical `TGM3` catalog payload
  /// framed with `AnyFrame v1` and bound to `(KeyspaceId::DEFAULT, 0, self.oid)` AAD.
  ///
  /// # Errors
  ///
  /// Returns the catalog wire failure of a value above the length bound.
  pub fn encode(&self) -> anydb_catalog::Result<Vec<u8>> {
    self.encode_for(KeyspaceId::DEFAULT, 0)
  }

  /// Encodes one trigger descriptor into `TGM3` framed with `AnyFrame v1`
  /// and bound to `(keyspace_id, table_id, self.oid)` AAD.
  ///
  /// # Errors
  ///
  /// Returns [`CatalogError::CorruptValue`] if a value exceeds the wire bound.
  pub fn encode_for(
    &self,
    keyspace_id: KeyspaceId,
    table_id: u64,
  ) -> anydb_catalog::Result<Vec<u8>> {
    let mut w = Writer::with_capacity(64);
    w.u64(self.oid);
    w.text(self.name.as_str())?;
    w.u8(self.timing as u8);
    w.u8(self.level as u8);
    w.u8(self.event_set.bits());
    w.u8(match self.enable {
      Enable::Origin => 0,
      Enable::Replica => 1,
      Enable::Always => 2,
      Enable::Disabled => 3,
    });
    if self.update_col_li.len() > MAX_TRIGGER_COLS {
      return Err(CatalogError::CorruptValue);
    }
    w.u32(u32::try_from(self.update_col_li.len()).map_err(|_| CatalogError::CorruptValue)?);
    for col_id in &self.update_col_li {
      w.u32(col_id.get());
    }
    write_opt_text(&mut w, self.when_expr.as_deref())?;
    w.text(self.function.as_str())?;
    if self.arg_li.len() > MAX_TRIGGER_ARGS {
      return Err(CatalogError::CorruptValue);
    }
    w.u32(u32::try_from(self.arg_li.len()).map_err(|_| CatalogError::CorruptValue)?);
    for arg in &self.arg_li {
      w.text(arg.as_str())?;
    }
    write_opt_text(&mut w, self.transition.old.as_deref())?;
    write_opt_text(&mut w, self.transition.new.as_deref())?;
    w.bool(self.is_constraint);
    w.bool(self.deferrable);
    w.bool(self.initially_deferred);
    match self.constr_rel_id {
      Some(rel_id) => {
        w.u8(1);
        w.u64(rel_id.get());
      }
      None => w.u8(0),
    }
    let mut payload = w.buf;
    let tag_pos = payload.len();
    payload.resize(tag_pos.saturating_add(AAD_TAG_LEN), 0);
    let aad_crc = trigger_aad_crc(&payload, tag_pos, keyspace_id, table_id, self.oid)?;
    payload[tag_pos..].copy_from_slice(&aad_crc.to_le_bytes());
    encode_frame(
      FrameSpec::raw(*TRIGGER_META_MAGIC, TRIGGER_META_FORMAT_VER),
      &payload,
    )
    .map_err(|_| CatalogError::CorruptValue)
  }

  /// Decodes one `TGM3` catalog payload written by [`Self::encode`].
  ///
  /// # Errors
  ///
  /// Returns [`CatalogError::CorruptValue`] for a bad header, CRC mismatch,
  /// unknown `incompat_flags`, invalid enum tag, truncated field, or trailing bytes.
  pub fn decode(raw: &[u8]) -> anydb_catalog::Result<Self> {
    Self::decode_inner(raw, KeyspaceId::DEFAULT, 0)
  }

  /// Decodes one `TGM3` catalog payload written by [`Self::encode_for`],
  /// rejecting frames moved across `(keyspace_id, expected_table_id)`.
  ///
  /// # Errors
  ///
  /// Returns [`CatalogError::CorruptValue`] on frame, AAD, or field corruption.
  pub fn decode_for(
    raw: &[u8],
    keyspace_id: KeyspaceId,
    expected_table_id: u64,
  ) -> anydb_catalog::Result<Self> {
    Self::decode_inner(raw, keyspace_id, expected_table_id)
  }

  fn decode_inner(
    raw: &[u8],
    keyspace_id: KeyspaceId,
    expected_table_id: u64,
  ) -> anydb_catalog::Result<Self> {
    let frame = decode_frame(raw, Some(*TRIGGER_META_MAGIC), 0, MAX_TRIGGER_META_BYTES)
      .map_err(|_| CatalogError::CorruptValue)?;
    if frame.hdr.format_ver != TRIGGER_META_FORMAT_VER {
      return Err(CatalogError::CorruptValue);
    }
    let tag_pos = frame
      .payload
      .len()
      .checked_sub(AAD_TAG_LEN)
      .ok_or(CatalogError::CorruptValue)?;
    let (body, tag_bytes) = frame
      .payload
      .split_at_checked(tag_pos)
      .ok_or(CatalogError::CorruptValue)?;
    let stored_aad_crc = u32::from_le_bytes(
      tag_bytes
        .try_into()
        .map_err(|_| CatalogError::CorruptValue)?,
    );
    let mut r = Reader::new(body);
    let oid = r.u64()?;
    let actual_aad_crc =
      trigger_aad_crc(frame.payload, tag_pos, keyspace_id, expected_table_id, oid)?;
    if actual_aad_crc != stored_aad_crc {
      return Err(CatalogError::CorruptValue);
    }
    let name = r.text()?;
    let timing = match r.u8()? {
      0 => Timing::Before,
      1 => Timing::After,
      2 => Timing::InsteadOf,
      _ => return Err(CatalogError::CorruptValue),
    };
    let level = match r.u8()? {
      0 => Level::Statement,
      1 => Level::Row,
      _ => return Err(CatalogError::CorruptValue),
    };
    let event_bits = r.u8()?;
    if event_bits & !0x0f != 0 {
      return Err(CatalogError::CorruptValue);
    }
    let event_set = Event::ALL
      .into_iter()
      .filter(|event| event_bits & (1 << (*event as u8)) != 0)
      .collect();
    let enable = match r.u8()? {
      0 => Enable::Origin,
      1 => Enable::Replica,
      2 => Enable::Always,
      3 => Enable::Disabled,
      _ => return Err(CatalogError::CorruptValue),
    };
    let col_cnt = usize::try_from(r.u32()?).map_err(|_| CatalogError::CorruptValue)?;
    if col_cnt > MAX_TRIGGER_COLS {
      return Err(CatalogError::CorruptValue);
    }
    let mut update_col_li = Vec::with_capacity(col_cnt.min(64));
    for _ in 0..col_cnt {
      update_col_li.push(ColId::new(r.u32()?));
    }
    let when_expr = read_opt_text(&mut r)?;
    let function = r.text()?;
    let arg_cnt = usize::try_from(r.u32()?).map_err(|_| CatalogError::CorruptValue)?;
    if arg_cnt > MAX_TRIGGER_ARGS {
      return Err(CatalogError::CorruptValue);
    }
    let mut arg_li = Vec::with_capacity(arg_cnt.min(64));
    for _ in 0..arg_cnt {
      arg_li.push(r.text()?);
    }
    let transition = TransitionName {
      old: read_opt_text(&mut r)?,
      new: read_opt_text(&mut r)?,
    };
    let is_constraint = r.bool()?;
    let deferrable = r.bool()?;
    let initially_deferred = r.bool()?;
    let constr_rel_id = match r.u8()? {
      0 => None,
      1 => Some(TableId::new(r.u64()?)),
      _ => return Err(CatalogError::CorruptValue),
    };
    if !r.is_empty() {
      return Err(CatalogError::CorruptValue);
    }
    Ok(Self {
      oid,
      name,
      timing,
      level,
      event_set,
      update_col_li,
      when_expr,
      function,
      arg_li,
      enable,
      transition,
      is_constraint,
      deferrable,
      initially_deferred,
      constr_rel_id,
    })
  }
}

impl EventSet {
  /// Raw event bitmap used by the catalog value layout.
  #[must_use]
  pub const fn bits(self) -> u8 {
    self.0
  }
}

/// Appends one optional string field.
fn write_opt_text(w: &mut Writer, value: Option<&str>) -> anydb_catalog::Result<()> {
  match value {
    Some(text) => {
      w.u8(1);
      w.text(text)?;
      Ok(())
    }
    None => {
      w.u8(0);
      Ok(())
    }
  }
}

/// Reads one optional string field.
fn read_opt_text(r: &mut Reader<'_>) -> anydb_catalog::Result<Option<LocalHipStr<'static>>> {
  match r.u8()? {
    0 => Ok(None),
    1 => Ok(Some(r.text()?)),
    _ => Err(CatalogError::CorruptValue),
  }
}
