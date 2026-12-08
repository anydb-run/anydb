//! Statement output buffers and portal row limits.

use super::*;

impl EmbedSqlSession {
  pub(super) fn reset_output(&mut self) {
    self.col_name_li.clear();
    self.col_ty_li.clear();
    self.col_tymod_li.clear();
    self.col_fmt_li.clear();
    self.out_row_li.clear();
    self.out_flat_buf.clear();
    self.out_flat_span_li.clear();
    self.out_flat_row_cnt = 0;
    self.out_flat_col_cnt = 0;
    self.out_suspended = false;
    self.out_tag.clear();
    self.out_copy = None;
    self.out_copy_in = None;
  }

  pub(super) fn apply_portal_limit(&mut self, max_row: usize) {
    if self.out_flat_col_cnt > 0 {
      if max_row == 0 || self.out_flat_row_cnt <= max_row {
        return;
      }
      self.out_flat_row_cnt = max_row;
      self
        .out_flat_span_li
        .truncate(max_row.saturating_mul(self.out_flat_col_cnt));
      self.out_suspended = true;
      return;
    }
    let total = self.out_row_li.len();
    if max_row == 0 || total <= max_row {
      return;
    }
    self.out_row_li.truncate(max_row);
    self.out_suspended = true;
  }

  pub(super) fn set_single_text_column(&mut self, name: &str, value: &str) {
    self.col_name_li = vec![name.to_owned()];
    self.col_ty_li = vec![SqlType::Text];
    self.col_tymod_li = vec![-1];
    self.col_fmt_li = vec![FormatCode::Text];
    self.out_row_li = vec![vec![Some(value.as_bytes().to_vec())]];
  }
}
