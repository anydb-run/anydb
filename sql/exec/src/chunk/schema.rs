//! Shared immutable column-type metadata for [`super::DataChunk`] and scan operators.

use core::ops::Deref;
use std::rc::Rc;

use anydb_spi_type::SqlType;

use super::{ColumnVec, DataChunk, DataRow};
use crate::error::{Error, Result};

/// Immutable output schema shared across batches without per-chunk `Vec::clone()`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct SharedColTy(Option<Rc<[SqlType]>>);

impl SharedColTy {
  /// Wraps an owned schema vector once at operator construction.
  pub(crate) fn from_vec(col_ty: Vec<SqlType>) -> Self {
    if col_ty.is_empty() {
      Self(None)
    } else {
      Self(Some(Rc::from(col_ty)))
    }
  }

  /// Borrows the declared column types.
  #[inline]
  pub(crate) fn as_slice(&self) -> &[SqlType] {
    self.0.as_deref().unwrap_or(&[])
  }

  /// Whether the schema declares zero columns.
  #[inline]
  pub(crate) const fn is_empty(&self) -> bool {
    self.0.is_none()
  }

  /// Copies the schema into a fresh `Vec<SqlType>` for cold conversion edges.
  pub(crate) fn to_vec(&self) -> Vec<SqlType> {
    self.as_slice().to_vec()
  }
}

/// Column-type storage inside [`super::DataChunk`].
#[derive(Debug, Clone, Default)]
pub(crate) enum ColTyBuf {
  #[default]
  Empty,
  Owned(Vec<SqlType>),
  Shared(Rc<[SqlType]>),
}

impl ColTyBuf {
  /// Stores a caller-owned schema vector without extra allocation.
  pub(crate) fn from_vec(col_ty: Vec<SqlType>) -> Self {
    if col_ty.is_empty() {
      Self::Empty
    } else {
      Self::Owned(col_ty)
    }
  }

  /// Borrows a [`SharedColTy`] via `Rc::clone` with zero heap allocation.
  pub(crate) fn from_shared(col_ty: &SharedColTy) -> Self {
    col_ty
      .0
      .as_ref()
      .map_or(Self::Empty, |rc| Self::Shared(Rc::clone(rc)))
  }

  /// Borrows the stored column types as a slice.
  #[inline]
  pub(crate) fn as_slice(&self) -> &[SqlType] {
    match self {
      Self::Empty => &[],
      Self::Owned(col_ty) => col_ty,
      Self::Shared(col_ty) => col_ty,
    }
  }

  /// Converts into an owned `Vec<SqlType>`, avoiding copies when already owned.
  pub(crate) fn into_vec(self) -> Vec<SqlType> {
    match self {
      Self::Empty => Vec::new(),
      Self::Owned(col_ty) => col_ty,
      Self::Shared(col_ty) => col_ty.to_vec(),
    }
  }
}

impl Deref for ColTyBuf {
  type Target = [SqlType];

  #[inline]
  fn deref(&self) -> &[SqlType] {
    self.as_slice()
  }
}

impl PartialEq for ColTyBuf {
  #[inline]
  fn eq(&self, other: &Self) -> bool {
    self.as_slice() == other.as_slice()
  }
}

impl DataChunk {
  /// Creates an empty batch from internal schema storage.
  pub(super) fn new_buf(col_ty: ColTyBuf) -> Self {
    let col_li = col_ty.iter().copied().map(ColumnVec::new).collect();
    Self {
      col_ty,
      col_li,
      row_cnt: 0,
      sel_row_li: None,
    }
  }

  /// Creates an empty batch whose lanes reserve `row_cnt` slots each.
  pub(super) fn with_lane_capacity_buf(col_ty: ColTyBuf, row_cnt: usize) -> Self {
    let col_li = col_ty
      .iter()
      .copied()
      .map(|ty| ColumnVec::with_capacity(ty, row_cnt))
      .collect();
    Self {
      col_ty,
      col_li,
      row_cnt: 0,
      sel_row_li: None,
    }
  }

  /// Creates an empty batch borrowing a shared schema without cloning.
  pub(crate) fn new_shared(col_ty: &SharedColTy) -> Self {
    Self::new_buf(ColTyBuf::from_shared(col_ty))
  }

  /// Creates an empty batch with pre-sized lanes borrowing a shared schema.
  pub(crate) fn with_lane_capacity_shared(col_ty: &SharedColTy, row_cnt: usize) -> Self {
    Self::with_lane_capacity_buf(ColTyBuf::from_shared(col_ty), row_cnt)
  }

  /// Creates a batch from owned rows while borrowing a shared schema.
  pub(crate) fn from_owned_row_li_shared(
    col_ty: &SharedColTy,
    row_li: Vec<DataRow>,
  ) -> Result<Self> {
    Self::from_owned_row_li_buf(ColTyBuf::from_shared(col_ty), row_li)
  }

  pub(super) fn from_owned_row_li_buf(col_ty: ColTyBuf, row_li: Vec<DataRow>) -> Result<Self> {
    if col_ty.is_empty() {
      return Self::with_row_cnt(Vec::new(), row_li.len());
    }
    let mut chunk = Self::with_lane_capacity_buf(col_ty, row_li.len());
    for row in &row_li {
      // `push_owned_li` publishes each row, so the batch row count is exact.
      chunk.push_owned_li(row)?;
    }
    Ok(chunk)
  }

  /// Replaces the declared schema using a shared schema without cloning.
  pub(crate) fn set_col_ty_shared(&mut self, col_ty: &SharedColTy) -> Result<()> {
    self.set_col_ty_buf(ColTyBuf::from_shared(col_ty))
  }

  pub(super) fn set_col_ty_buf(&mut self, col_ty: ColTyBuf) -> Result<()> {
    if col_ty.len() != self.col_li.len() {
      return Err(Error::RowWidth);
    }
    if let Some((col_idx, (lane, ty))) = self
      .col_li
      .iter()
      .zip(col_ty.as_slice())
      .enumerate()
      .find(|(_, (lane, ty))| lane.ty() != **ty)
    {
      let sel_len = self.sel_row_li.as_ref().map(Vec::len);
      return Err(Error::ChunkSchemaMismatch(
        format!(
          "set_col_ty: col={col_idx}, declared={ty:?}, actual={:?}, lane_len={}, row_cnt={}, sel={sel_len:?}",
          lane.ty(),
          lane.len(),
          self.row_cnt
        )
        .into_boxed_str(),
      ));
    }
    self.col_ty = col_ty;
    Ok(())
  }
}
