//! Hash and streamed aggregation, two-stage finalization and grouping sets.

use core::{
  cmp::Ordering,
  future::Future,
  mem::{replace, size_of, take},
  pin::Pin,
  slice::from_ref,
};
use std::collections::VecDeque;

use anydb_base::{
  Datum, MAX_SMALL_SCALE, OwnedDatum, SqlArray, SqlDecimal, SqlInterval, SqlType,
  jsonb_build_array, jsonb_build_object,
};
use anydb_kv::{KvClient, TiKvClient};
use anydb_plan::AggFunc;
use anydb_sql_dialect::SqlDialect;
use anydb_sql_ir::{NullOrder, SortDir};
use bigdecimal::{BigDecimal, RoundingMode, ToPrimitive, num_bigint::BigInt};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashSet};
use smallvec::SmallVec;
use zmij::Buffer as ZmijBuffer;

use crate::{
  checkpoint::try_sort_by_fallback,
  chunk::{DEFAULT_CHUNK_ROW_CNT, DataChunk, DataRow, ensure_work_mem},
  context::ExecContext,
  error::{Error, Result},
  eval::SysViewHostSpi,
  expr::{Predicate, ScalarExpr, as_bool, cmp_datum, datum_text},
  operator::{ExecutorMeta, PhysExec, encode_row_key_into_small, next_boxed},
  runtime_filter::exact_encode_datum_into,
  spill::{HioSpillDevice, RunFilterKind, SpillBackend, SpillManager},
};

include!("aggregate/state.rs");

include!("aggregate/table.rs");

include!("aggregate/finalize.rs");

include!("aggregate/distinct.rs");

include!("aggregate/partial.rs");

include!("aggregate/hash.rs");

include!("aggregate/spill_output.rs");

include!("aggregate/spill.rs");
#[cfg(test)]
mod tests {
  use std::collections::VecDeque;

  use anydb_base::{OwnedDatum, SqlType, TimeoutBudget};
  use anydb_plan::AggFunc;
  use anydb_sql_dialect::{NoSysView, PgDialect};
  use anydb_sql_ir::{NullOrder, SortDir};

  use super::*;

  fn int(value: i64) -> OwnedDatum {
    OwnedDatum::Int8(value)
  }

  fn tight_context() -> ExecContext<PgDialect, NoSysView> {
    ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty()).with_work_mem(1)
  }

  #[test]
  fn distinct_byte_tracks_insert_incrementally() -> Result<()> {
    let mut set = DistinctSet::default();
    let mut key_buf = SmallVec::<[u8; 32]>::new();
    let text = OwnedDatum::Text(LocalHipStr::from("abcdef"));
    let entry = size_of::<LocalHipStr<'static>>() + 6 + 8;
    assert!(set.insert(&text, &mut key_buf)?);
    assert_eq!(set.byte(), entry);
    assert!(!set.insert(&text, &mut key_buf)?);
    assert_eq!(set.byte(), entry);
    let other = OwnedDatum::Text(LocalHipStr::from("abcdefg"));
    assert!(set.insert(&other, &mut key_buf)?);
    assert_eq!(set.byte(), entry + size_of::<LocalHipStr<'static>>() + 7 + 8);
    Ok(())
  }

  #[test]
  fn percentile_and_ordered_aggregate_fall_back_in_place_under_tight_work_mem() -> Result<()> {
    let state = AggState::Percentile {
      fraction: Some(0.5),
      item_li: vec![int(30), int(10), int(40), int(20)],
    };
    let ctx = tight_context();
    let value = state.finalize_typed(
      AggFunc::PercentileCont,
      SqlType::Float8,
      &[],
      Some(SortDir::Asc),
      &ctx,
    )?;
    assert_eq!(value, OwnedDatum::Float8(25.0));

    let item_li: VecDeque<(OwnedDatum, Vec<OwnedDatum>)> = [3i64, 1, 4, 2]
      .into_iter()
      .map(|value| (int(value), vec![int(value)]))
      .collect();
    let order_li = [AggOrderKey {
      expr: ScalarExpr::Col(0),
      dir: SortDir::Desc,
      null_order: NullOrder::Last,
    }];
    let ordered = ordered_ref_li(&item_li, &order_li, &ctx)?;
    let value_li: Vec<i64> = ordered
      .iter()
      .filter_map(|(value, _)| match value {
        OwnedDatum::Int8(value) => Some(*value),
        _ => None,
      })
      .collect();
    assert_eq!(value_li, vec![4, 3, 2, 1]);
    Ok(())
  }

  #[test]
  fn sum_decimal_keeps_declared_scale_inline() {
    let mut sum = SumDecimal::from_small(0, 0);
    sum.push_small(1700, 2);
    sum.push_small(3600, 2);
    assert!(matches!(
      sum,
      SumDecimal::Inline {
        coef: 5300,
        scale: 2
      }
    ));
    assert_eq!(sum.to_sql_decimal().scale(), Some(2));
  }

  #[test]
  fn sum_decimal_aligns_mixed_scales_inline() {
    let mut sum = SumDecimal::from_small(12, 1);
    sum.push_small(3, 2);
    assert!(matches!(
      sum,
      SumDecimal::Inline {
        coef: 123,
        scale: 2
      }
    ));
  }

  #[test]
  fn sum_decimal_overflow_spills_to_exact_big_decimal() {
    let mut sum = SumDecimal::from_small(i128::MAX, 0);
    sum.push_int(1);
    assert!(matches!(sum, SumDecimal::Big(_)));
    assert_eq!(
      sum.to_big_decimal().to_string(),
      "170141183460469231731687303715884105728"
    );
  }

  #[test]
  fn sum_decimal_average_rounds_half_away_inline() {
    let sum = SumDecimal::from_small(53, 1);
    assert_eq!(
      sum
        .avg_scaled(4, 16)
        .and_then(|value| value.to_big_decimal()),
      Some(BigDecimal::new(BigInt::from(13250000000000000_i128), 16))
    );
    let negative = SumDecimal::from_small(-5, 0);
    assert_eq!(
      negative
        .avg_scaled(2, 0)
        .and_then(|value| value.to_big_decimal()),
      Some(BigDecimal::from(-3))
    );
    assert_eq!(
      SumDecimal::from_small(5, 0)
        .avg_scaled(2, 0)
        .and_then(|value| value.to_big_decimal()),
      Some(BigDecimal::from(3))
    );
  }
}
