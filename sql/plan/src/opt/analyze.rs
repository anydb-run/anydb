//! Sampling parameters for local table and index statistics.

use core::num::{NonZeroU32, NonZeroUsize};

use anydb_base::ColId;

/// One local scan. An index id selects a leading prefix of its key columns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnalyzePlan {
  pub table_id: i64,
  pub index_id: Option<i64>,
  pub column_id_li: Vec<ColId>,
  pub sample_size: NonZeroU32,
  pub bucket_cnt: NonZeroUsize,
}

impl AnalyzePlan {
  pub fn column(table_id: i64, column_id_li: Vec<ColId>, sample_size: NonZeroU32) -> Self {
    Self {
      table_id,
      index_id: None,
      column_id_li,
      sample_size,
      bucket_cnt: NonZeroUsize::MIN.saturating_add(255),
    }
  }

  pub fn index(
    table_id: i64,
    index_id: i64,
    column_id_li: Vec<ColId>,
    sample_size: NonZeroU32,
  ) -> Self {
    Self {
      index_id: Some(index_id),
      ..Self::column(table_id, column_id_li, sample_size)
    }
  }
}
