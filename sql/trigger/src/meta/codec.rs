use super::*;

/// Magic header of the canonical [`TriggerMeta`] value layout.
pub(super) const TRIGGER_META_MAGIC: &[u8; 4] = b"TGM2";
/// Maximum update columns accepted for a single trigger definition.
pub(super) const MAX_TRIGGER_COLS: usize = 1_024;
/// Maximum static trigger function arguments accepted for a single trigger definition.
pub(super) const MAX_TRIGGER_ARGS: usize = 256;

impl TriggerMeta {
  /// Encodes one trigger descriptor into its canonical catalog payload.
  ///
  /// The fixed-width head and every variable-length field share one layout, so
  /// the catalog row and the runtime dispatch set decode through the same code.
  ///
  /// # Errors
  ///
  /// Returns the catalog wire failure of a value above the length bound.
  pub fn encode(&self) -> anydb_catalog::Result<Vec<u8>> {
    let mut w = Writer::new(TRIGGER_META_MAGIC);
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
    Ok(w.buf)
  }

  /// Decodes one catalog payload written by [`Self::encode`].
  ///
  /// # Errors
  ///
  /// Returns [`CatalogError::CorruptValue`] for a bad header, an invalid enum
  /// tag, a truncated field or trailing bytes.
  pub fn decode(raw: &[u8]) -> anydb_catalog::Result<Self> {
    let Some(body) = raw.strip_prefix(TRIGGER_META_MAGIC.as_slice()) else {
      return Err(CatalogError::CorruptValue);
    };
    let mut r = Reader::new(body);
    let oid = r.u64()?;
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
