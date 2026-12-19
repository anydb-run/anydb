#[derive(Debug, Clone, Default)]
enum DistinctKind {
  #[default]
  Empty,
  Int(HashSet<i64>),
  Text(HashSet<LocalHipStr<'static>>),
  General(HashSet<SmallVec<[u8; 32]>>),
}

/// Type-specialized distinct-value filter for aggregate inputs.
#[derive(Debug, Clone, Default)]
pub(crate) struct DistinctSet {
  has_null: bool,
  /// Incrementally maintained retained-byte estimate.
  byte: usize,
  kind: DistinctKind,
}

impl DistinctSet {
  fn insert(&mut self, value: &OwnedDatum, key_buf: &mut SmallVec<[u8; 32]>) -> Result<bool> {
    if value.is_null() {
      if self.has_null {
        return Ok(false);
      }
      self.has_null = true;
      self.byte = self.byte.saturating_add(1);
      return Ok(true);
    }
    if matches!(self.kind, DistinctKind::Empty) {
      self.kind = if exact_i64(value).is_some() {
        DistinctKind::Int(HashSet::default())
      } else if matches!(value, OwnedDatum::Text(_)) {
        DistinctKind::Text(HashSet::default())
      } else {
        DistinctKind::General(HashSet::default())
      };
    }
    match &mut self.kind {
      DistinctKind::Int(set) => {
        if let Some(int_val) = exact_i64(value) {
          if set.insert(int_val) {
            self.byte = self
              .byte
              .saturating_add(size_of::<i64>().saturating_add(8));
            return Ok(true);
          }
          return Ok(false);
        }
      }
      DistinctKind::Text(set) => {
        if let OwnedDatum::Text(text) = value {
          if set.contains(text.as_str()) {
            return Ok(false);
          }
          let added = text.len().saturating_add(size_of::<LocalHipStr<'static>>() + 8);
          let inserted = set.insert(text.clone());
          self.byte = self.byte.saturating_add(added);
          return Ok(inserted);
        }
      }
      DistinctKind::General(set) => {
        encode_row_key_into_small(from_ref(value), &[0], key_buf)?;
        if set.contains(key_buf.as_slice()) {
          return Ok(false);
        }
        let added = key_buf
          .len()
          .saturating_add(size_of::<SmallVec<[u8; 32]>>() + 8);
        let inserted = set.insert(key_buf.clone());
        self.byte = self.byte.saturating_add(added);
        return Ok(inserted);
      }
      DistinctKind::Empty => {}
    }
    self.upgrade_to_general(key_buf)?;
    if let DistinctKind::General(set) = &mut self.kind {
      encode_row_key_into_small(from_ref(value), &[0], key_buf)?;
      if set.contains(key_buf.as_slice()) {
        return Ok(false);
      }
      let added = key_buf
        .len()
        .saturating_add(size_of::<SmallVec<[u8; 32]>>() + 8);
      let inserted = set.insert(key_buf.clone());
      self.byte = self.byte.saturating_add(added);
      return Ok(inserted);
    }
    Ok(false)
  }

  /// Inserts one borrowed aggregate value, avoiding an owning copy when a
  /// direct column can be read from the batch lane.
  fn insert_datum(
    &mut self,
    value: &Datum<'_>,
    key_buf: &mut SmallVec<[u8; 32]>,
  ) -> Result<bool> {
    if value.is_null() {
      if self.has_null {
        return Ok(false);
      }
      self.has_null = true;
      self.byte = self.byte.saturating_add(1);
      return Ok(true);
    }
    if matches!(self.kind, DistinctKind::Empty) {
      self.kind = if datum_i64(value).is_some() {
        DistinctKind::Int(HashSet::default())
      } else if matches!(value, Datum::Text(_)) {
        DistinctKind::Text(HashSet::default())
      } else {
        DistinctKind::General(HashSet::default())
      };
    }
    match &mut self.kind {
      DistinctKind::Int(set) => {
        if let Some(int_val) = datum_i64(value) {
          if set.insert(int_val) {
            self.byte = self
              .byte
              .saturating_add(size_of::<i64>().saturating_add(8));
            return Ok(true);
          }
          return Ok(false);
        }
      }
      DistinctKind::Text(set) => {
        if let Datum::Text(text) = *value {
          if set.contains(text) {
            return Ok(false);
          }
          let added = text.len().saturating_add(size_of::<LocalHipStr<'static>>() + 8);
          let inserted = set.insert(LocalHipStr::from(text));
          self.byte = self.byte.saturating_add(added);
          return Ok(inserted);
        }
      }
      DistinctKind::General(set) => {
        let owned = value.into_owned();
        encode_row_key_into_small(from_ref(&owned), &[0], key_buf)?;
        if set.contains(key_buf.as_slice()) {
          return Ok(false);
        }
        let added = key_buf
          .len()
          .saturating_add(size_of::<SmallVec<[u8; 32]>>() + 8);
        let inserted = set.insert(key_buf.clone());
        self.byte = self.byte.saturating_add(added);
        return Ok(inserted);
      }
      DistinctKind::Empty => {}
    }
    let owned = value.into_owned();
    self.upgrade_to_general(key_buf)?;
    if let DistinctKind::General(set) = &mut self.kind {
      encode_row_key_into_small(from_ref(&owned), &[0], key_buf)?;
      if set.contains(key_buf.as_slice()) {
        return Ok(false);
      }
      let added = key_buf
        .len()
        .saturating_add(size_of::<SmallVec<[u8; 32]>>() + 8);
      let inserted = set.insert(key_buf.clone());
      self.byte = self.byte.saturating_add(added);
      return Ok(inserted);
    }
    Ok(false)
  }

  /// Inserts one `(key, value)` pair, used by `jsonb_object_agg(DISTINCT ...)`.
  fn insert_pair(
    &mut self,
    key: &OwnedDatum,
    value: &OwnedDatum,
    key_buf: &mut SmallVec<[u8; 32]>,
  ) -> Result<bool> {
    if matches!(self.kind, DistinctKind::Empty) {
      self.kind = DistinctKind::General(HashSet::default());
    }
    if let DistinctKind::General(set) = &mut self.kind {
      encode_row_key_into_small(&[key.clone(), value.clone()], &[0, 1], key_buf)?;
      if set.contains(key_buf.as_slice()) {
        return Ok(false);
      }
      let added = key_buf
        .len()
        .saturating_add(size_of::<SmallVec<[u8; 32]>>() + 8);
      let inserted = set.insert(key_buf.clone());
      self.byte = self.byte.saturating_add(added);
      return Ok(inserted);
    }
    self.upgrade_to_general(key_buf)?;
    if let DistinctKind::General(set) = &mut self.kind {
      encode_row_key_into_small(&[key.clone(), value.clone()], &[0, 1], key_buf)?;
      if set.contains(key_buf.as_slice()) {
        return Ok(false);
      }
      let added = key_buf
        .len()
        .saturating_add(size_of::<SmallVec<[u8; 32]>>() + 8);
      let inserted = set.insert(key_buf.clone());
      self.byte = self.byte.saturating_add(added);
      return Ok(inserted);
    }
    Ok(false)
  }

  fn upgrade_to_general(&mut self, key_buf: &mut SmallVec<[u8; 32]>) -> Result<()> {
    let prev = take(&mut self.kind);
    let mut general = HashSet::default();
    let mut byte = usize::from(self.has_null);
    match prev {
      DistinctKind::Int(set) => {
        general.reserve(set.len());
        for val in set {
          let datum = OwnedDatum::Int8(val);
          encode_row_key_into_small(from_ref(&datum), &[0], key_buf)?;
          byte = byte.saturating_add(
            key_buf
              .len()
              .saturating_add(size_of::<SmallVec<[u8; 32]>>() + 8),
          );
          general.insert(key_buf.clone());
        }
      }
      DistinctKind::Text(set) => {
        general.reserve(set.len());
        for text in set {
          let datum = OwnedDatum::Text(text);
          encode_row_key_into_small(from_ref(&datum), &[0], key_buf)?;
          byte = byte.saturating_add(
            key_buf
              .len()
              .saturating_add(size_of::<SmallVec<[u8; 32]>>() + 8),
          );
          general.insert(key_buf.clone());
        }
      }
      DistinctKind::General(set) => {
        self.kind = DistinctKind::General(set);
        return Ok(());
      }
      DistinctKind::Empty => {}
    }
    self.byte = byte;
    self.kind = DistinctKind::General(general);
    Ok(())
  }
}

#[inline]
fn exact_i64(value: &OwnedDatum) -> Option<i64> {
  match value {
    OwnedDatum::Int1(v) => Some(i64::from(*v)),
    OwnedDatum::Int2(v) => Some(i64::from(*v)),
    OwnedDatum::Int4(v) => Some(i64::from(*v)),
    OwnedDatum::Int8(v) => Some(*v),
    _ => None,
  }
}

/// Integer value of one borrowed datum.
#[inline]
fn datum_i64(value: &Datum<'_>) -> Option<i64> {
  match value {
    Datum::Int1(v) => Some(i64::from(*v)),
    Datum::Int2(v) => Some(i64::from(*v)),
    Datum::Int4(v) => Some(i64::from(*v)),
    Datum::Int8(v) => Some(*v),
    _ => None,
  }
}

impl DistinctSet {
  /// Bytes retained by the distinct set, including heap keys.
  const fn byte(&self) -> usize {
    self.byte
  }
}
