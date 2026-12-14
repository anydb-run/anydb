//! MariaDB `sql_mode` policy bits and their expression semantics.
//!
//! Only the flags that change engine-neutral expression behaviour are
//! modelled. Session bookkeeping flags such as `NO_ENGINE_SUBSTITUTION` have no
//! effect on the shared planner or evaluator, so they stay out of the bitset.

use core::ops::BitOr;

use crate::policy::{DivByZeroMode, PushdownFeature};

/// A bitset of the MariaDB `sql_mode` flags that affect expression semantics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Hash)]
pub struct MariaDbSqlMode(u16);

impl MariaDbSqlMode {
  /// `STRICT_TRANS_TABLES`: strict validation for transactional tables.
  pub const STRICT_TRANS_TABLES: Self = Self(1 << 0);
  /// `STRICT_ALL_TABLES`: strict validation for every storage engine.
  pub const STRICT_ALL_TABLES: Self = Self(1 << 1);
  /// `NO_ZERO_DATE`: reject the zero date.
  pub const NO_ZERO_DATE: Self = Self(1 << 2);
  /// `NO_ZERO_IN_DATE`: reject zero month or day components.
  pub const NO_ZERO_IN_DATE: Self = Self(1 << 3);
  /// `ONLY_FULL_GROUP_BY`: require every selected column to be grouped.
  pub const ONLY_FULL_GROUP_BY: Self = Self(1 << 4);
  /// `PIPES_AS_CONCAT`: `||` concatenates instead of acting as logical `OR`.
  pub const PIPES_AS_CONCAT: Self = Self(1 << 5);
  /// `ANSI_QUOTES`: double quotes delimit identifiers, not strings.
  pub const ANSI_QUOTES: Self = Self(1 << 6);
  /// `NO_UNSIGNED_SUBTRACTION`: subtract unsigned values as signed numbers.
  pub const NO_UNSIGNED_SUBTRACTION: Self = Self(1 << 7);
  /// `ERROR_FOR_DIVISION_BY_ZERO`: raise an error instead of a warning.
  pub const ERROR_FOR_DIVISION_BY_ZERO: Self = Self(1 << 8);
  /// `PAD_CHAR_TO_FULL_LENGTH`: pad trailing spaces on `CHAR` retrieval.
  pub const PAD_CHAR_TO_FULL_LENGTH: Self = Self(1 << 9);

  /// No flag selected.
  pub const EMPTY: Self = Self(0);

  /// The strictness pair; either flag enables strict validation.
  pub const STRICT: Self = Self(Self::STRICT_TRANS_TABLES.0 | Self::STRICT_ALL_TABLES.0);

  /// MariaDB 13 default: strict transactional validation plus division warnings.
  pub const DEFAULT: Self = Self(Self::STRICT_TRANS_TABLES.0 | Self::ERROR_FOR_DIVISION_BY_ZERO.0);

  /// Every modelled flag in canonical display order.
  pub const NAME_LI: [(&'static str, Self); 10] = [
    ("STRICT_TRANS_TABLES", Self::STRICT_TRANS_TABLES),
    ("STRICT_ALL_TABLES", Self::STRICT_ALL_TABLES),
    ("NO_ZERO_DATE", Self::NO_ZERO_DATE),
    ("NO_ZERO_IN_DATE", Self::NO_ZERO_IN_DATE),
    ("ONLY_FULL_GROUP_BY", Self::ONLY_FULL_GROUP_BY),
    ("PIPES_AS_CONCAT", Self::PIPES_AS_CONCAT),
    ("ANSI_QUOTES", Self::ANSI_QUOTES),
    ("NO_UNSIGNED_SUBTRACTION", Self::NO_UNSIGNED_SUBTRACTION),
    (
      "ERROR_FOR_DIVISION_BY_ZERO",
      Self::ERROR_FOR_DIVISION_BY_ZERO,
    ),
    ("PAD_CHAR_TO_FULL_LENGTH", Self::PAD_CHAR_TO_FULL_LENGTH),
  ];

  /// Comma-separated canonical spelling of the selected flags.
  #[must_use]
  pub fn to_text(self) -> String {
    let mut out = String::new();
    for (name, flag) in Self::NAME_LI {
      if !self.contains(flag) {
        continue;
      }
      if !out.is_empty() {
        out.push(',');
      }
      out.push_str(name);
    }
    out
  }

  /// Raw bit pattern, useful for persistence and diagnostics.
  #[inline]
  pub const fn bits(self) -> u16 {
    self.0
  }

  /// Rebuilds a mode set from a persisted bit pattern.
  #[inline]
  pub const fn from_bits(bits: u16) -> Self {
    Self(bits)
  }

  /// Whether every bit of `other` is selected.
  #[inline]
  pub const fn contains(self, other: Self) -> bool {
    self.0 & other.0 == other.0
  }

  /// Union of two mode sets.
  #[inline]
  pub const fn union(self, other: Self) -> Self {
    Self(self.0 | other.0)
  }

  /// Whether either strict flag is selected.
  #[inline]
  pub const fn is_strict(self) -> bool {
    self.contains(Self::STRICT_TRANS_TABLES) || self.contains(Self::STRICT_ALL_TABLES)
  }

  /// Whether the zero date is rejected.
  #[inline]
  pub const fn no_zero_date(self) -> bool {
    self.contains(Self::NO_ZERO_DATE)
  }

  /// Whether a zero month or day component is rejected.
  #[inline]
  pub const fn no_zero_in_date(self) -> bool {
    self.contains(Self::NO_ZERO_IN_DATE)
  }

  /// Whether a selected column must also appear in `GROUP BY`.
  #[inline]
  pub const fn only_full_group_by(self) -> bool {
    self.contains(Self::ONLY_FULL_GROUP_BY)
  }

  /// Whether `||` is string concatenation rather than logical `OR`.
  #[inline]
  pub const fn pipes_as_concat(self) -> bool {
    self.contains(Self::PIPES_AS_CONCAT)
  }

  /// Whether double quotes delimit identifiers.
  #[inline]
  pub const fn ansi_quotes(self) -> bool {
    self.contains(Self::ANSI_QUOTES)
  }

  /// Whether unsigned subtraction is evaluated in the signed domain.
  #[inline]
  pub const fn no_unsigned_subtraction(self) -> bool {
    self.contains(Self::NO_UNSIGNED_SUBTRACTION)
  }

  /// Whether division by zero raises an error in strict mode.
  #[inline]
  pub const fn error_for_division_by_zero(self) -> bool {
    self.contains(Self::ERROR_FOR_DIVISION_BY_ZERO)
  }

  /// Whether `CHAR` values are padded to their declared full length.
  #[inline]
  pub const fn pad_char_to_full_length(self) -> bool {
    self.contains(Self::PAD_CHAR_TO_FULL_LENGTH)
  }

  /// Division-by-zero action for a data-change statement under this mode.
  ///
  /// `ERROR_FOR_DIVISION_BY_ZERO` only escalates the warning to an error while
  /// a strict flag is also active. Expression evaluation in a `SELECT` keeps
  /// the fixed `MariaDbDialect::DIV_BY_ZERO` policy and yields `NULL`.
  #[inline]
  pub const fn div_by_zero_mode(self) -> DivByZeroMode {
    if self.is_strict() && self.error_for_division_by_zero() {
      DivByZeroMode::Error
    } else {
      DivByZeroMode::NullWarning
    }
  }

  /// Whether TiKV may evaluate `feature` identically under this mode.
  ///
  /// The static [`crate::MariaDbDialect::tikv_pushdown_safe`] answer is the
  /// default-mode projection of this method.
  #[inline]
  pub const fn pushdown_safe(self, feature: PushdownFeature) -> bool {
    match feature {
      // TiKV `||` always concatenates; MariaDB only agrees under
      // `PIPES_AS_CONCAT`, otherwise `||` is logical `OR`.
      PushdownFeature::ConcatExpr => self.pipes_as_concat(),
      // TiKV treats division by zero as `NULL`; strict MariaDB with
      // `ERROR_FOR_DIVISION_BY_ZERO` reports `ER_DIVISION_BY_ZERO` instead.
      PushdownFeature::DivExpr => !(self.is_strict() && self.error_for_division_by_zero()),
      PushdownFeature::EmptyStringNull | PushdownFeature::UnsignedInt => true,
      // Integer `/` must produce an exact `DECIMAL`, case-insensitive `LIKE`
      // depends on the collation DFA and non-binary collations have no byte
      // order TiKV can reproduce.
      PushdownFeature::IntDiv
      | PushdownFeature::CaseInsensitiveLike
      | PushdownFeature::FloatOrderNaN
      | PushdownFeature::NonBinaryCollation => false,
    }
  }

  /// Parses a comma-separated `sql_mode` value, returning unmodelled names.
  ///
  /// The returned slice borrows from `raw`; callers surface unknown names as a
  /// warning instead of rejecting an otherwise valid session setting.
  pub fn parse(raw: &str) -> (Self, Vec<&str>) {
    let mut mode = Self::EMPTY;
    let mut unknown_li = Vec::new();
    for part in raw.split(',') {
      let name = part.trim();
      if name.is_empty() {
        continue;
      }
      match Self::from_name(name) {
        Some(flag) => mode = mode.union(flag),
        None => unknown_li.push(name),
      }
    }
    (mode, unknown_li)
  }

  /// Resolves one canonical `sql_mode` name.
  pub fn from_name(name: &str) -> Option<Self> {
    Some(match name.to_ascii_uppercase().as_str() {
      "STRICT_TRANS_TABLES" => Self::STRICT_TRANS_TABLES,
      "STRICT_ALL_TABLES" => Self::STRICT_ALL_TABLES,
      "NO_ZERO_DATE" => Self::NO_ZERO_DATE,
      "NO_ZERO_IN_DATE" => Self::NO_ZERO_IN_DATE,
      "ONLY_FULL_GROUP_BY" => Self::ONLY_FULL_GROUP_BY,
      "PIPES_AS_CONCAT" => Self::PIPES_AS_CONCAT,
      "ANSI_QUOTES" => Self::ANSI_QUOTES,
      "NO_UNSIGNED_SUBTRACTION" => Self::NO_UNSIGNED_SUBTRACTION,
      "ERROR_FOR_DIVISION_BY_ZERO" => Self::ERROR_FOR_DIVISION_BY_ZERO,
      "PAD_CHAR_TO_FULL_LENGTH" => Self::PAD_CHAR_TO_FULL_LENGTH,
      _ => return None,
    })
  }
}

impl BitOr for MariaDbSqlMode {
  type Output = Self;

  #[inline]
  fn bitor(self, rhs: Self) -> Self::Output {
    self.union(rhs)
  }
}
