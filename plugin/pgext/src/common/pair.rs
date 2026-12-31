//! Cross-width integer pair and cast declaration macros.

macro_rules! define_int_pair {
  (
    same $ty:ident, $raw:ident,
    $lt_fn:ident, $le_fn:ident, $eq_fn:ident, $ne_fn:ident, $ge_fn:ident, $gt_fn:ident, $cmp_fn:ident,
    $pl_fn:ident, $mi_fn:ident, $mul_fn:ident, $div_fn:ident, $mod_fn:ident,
    $and_fn:ident, $or_fn:ident, $xor_fn:ident
  ) => {
    define_int_cmp_ops!(
      $ty,
      $ty,
      $lt_fn,
      $le_fn,
      $eq_fn,
      $ne_fn,
      $ge_fn,
      $gt_fn,
      $cmp_fn,
      |left, right| left.get().cmp(&right.get())
    );
    define_int_arith_bit_ops!(
      $ty,
      $ty,
      $ty,
      $pl_fn,
      $mi_fn,
      $mul_fn,
      $div_fn,
      $mod_fn,
      $and_fn,
      $or_fn,
      $xor_fn,
      arith = |left, right| (left.get(), right.get()),
      bit = |left, right| (left.get(), right.get())
    );
  };
  (
    wide $lhs:ident, $rhs:ident => $out:ident, $out_raw:ident,
    $lt_fn:ident, $le_fn:ident, $eq_fn:ident, $ne_fn:ident, $ge_fn:ident, $gt_fn:ident, $cmp_fn:ident,
    $pl_fn:ident, $mi_fn:ident, $mul_fn:ident, $div_fn:ident, $mod_fn:ident,
    $and_fn:ident, $or_fn:ident, $xor_fn:ident
  ) => {
    define_int_cmp_ops!(
      $lhs,
      $rhs,
      $lt_fn,
      $le_fn,
      $eq_fn,
      $ne_fn,
      $ge_fn,
      $gt_fn,
      $cmp_fn,
      |left, right| {
        let lv = $crate::common::RawInt::raw(left) as $out_raw;
        let rv = $crate::common::RawInt::raw(right) as $out_raw;
        lv.cmp(&rv)
      }
    );
    define_int_arith_bit_ops!(
      $lhs,
      $rhs,
      $out,
      $pl_fn,
      $mi_fn,
      $mul_fn,
      $div_fn,
      $mod_fn,
      $and_fn,
      $or_fn,
      $xor_fn,
      arith = |left, right| (
        $crate::common::RawInt::raw(left) as $out_raw,
        $crate::common::RawInt::raw(right) as $out_raw
      ),
      bit = |left, right| (
        $crate::common::RawInt::raw(left) as $out_raw,
        $crate::common::RawInt::raw(right) as $out_raw
      )
    );
  };
  (
    mixed_i128 $lhs:ident, $rhs:ident => $out:ident,
    $lt_fn:ident, $le_fn:ident, $eq_fn:ident, $ne_fn:ident, $ge_fn:ident, $gt_fn:ident, $cmp_fn:ident,
    $pl_fn:ident, $mi_fn:ident, $mul_fn:ident, $div_fn:ident, $mod_fn:ident,
    $and_fn:ident, $or_fn:ident, $xor_fn:ident
  ) => {
    define_int_cmp_ops!(
      $lhs,
      $rhs,
      $lt_fn,
      $le_fn,
      $eq_fn,
      $ne_fn,
      $ge_fn,
      $gt_fn,
      $cmp_fn,
      |left, right| {
        let lv = $crate::common::RawInt::raw(left) as i128;
        let rv = $crate::common::RawInt::raw(right) as i128;
        lv.cmp(&rv)
      }
    );
    define_int_arith_bit_ops!(
      $lhs,
      $rhs,
      $out,
      $pl_fn,
      $mi_fn,
      $mul_fn,
      $div_fn,
      $mod_fn,
      $and_fn,
      $or_fn,
      $xor_fn,
      arith = |left, right| (
        $crate::common::RawInt::raw(left) as i128,
        $crate::common::RawInt::raw(right) as i128
      ),
      bit = |left, right| (
        $crate::common::RawInt::raw(left) as i128,
        $crate::common::RawInt::raw(right) as i128
      )
    );
  };
  (
    u128_l $lhs:ident, $rhs:ident => $out:ident,
    $lt_fn:ident, $le_fn:ident, $eq_fn:ident, $ne_fn:ident, $ge_fn:ident, $gt_fn:ident, $cmp_fn:ident,
    $pl_fn:ident, $mi_fn:ident, $mul_fn:ident, $div_fn:ident, $mod_fn:ident,
    $and_fn:ident, $or_fn:ident, $xor_fn:ident
  ) => {
    define_int_cmp_ops!(
      $lhs,
      $rhs,
      $lt_fn,
      $le_fn,
      $eq_fn,
      $ne_fn,
      $ge_fn,
      $gt_fn,
      $cmp_fn,
      |left, right| $crate::common::cmp_u128_i128(
        $crate::common::RawInt::raw(left),
        $crate::common::RawInt::raw(right) as i128,
      )
    );
    define_int_arith_bit_ops!(
      $lhs,
      $rhs,
      $out,
      $pl_fn,
      $mi_fn,
      $mul_fn,
      $div_fn,
      $mod_fn,
      $and_fn,
      $or_fn,
      $xor_fn,
      arith = |left, right| (
        $crate::common::RawInt::raw(left),
        $crate::common::try_cast::<i128, u128>($crate::common::RawInt::raw(right) as i128)
      ),
      bit = |left, right| (
        $crate::common::RawInt::raw(left),
        ($crate::common::RawInt::raw(right) as i128) as u128
      )
    );
  };
  (
    u128_r $lhs:ident, $rhs:ident => $out:ident,
    $lt_fn:ident, $le_fn:ident, $eq_fn:ident, $ne_fn:ident, $ge_fn:ident, $gt_fn:ident, $cmp_fn:ident,
    $pl_fn:ident, $mi_fn:ident, $mul_fn:ident, $div_fn:ident, $mod_fn:ident,
    $and_fn:ident, $or_fn:ident, $xor_fn:ident
  ) => {
    define_int_cmp_ops!(
      $lhs,
      $rhs,
      $lt_fn,
      $le_fn,
      $eq_fn,
      $ne_fn,
      $ge_fn,
      $gt_fn,
      $cmp_fn,
      |left, right| $crate::common::cmp_i128_u128(
        $crate::common::RawInt::raw(left) as i128,
        $crate::common::RawInt::raw(right),
      )
    );
    define_int_arith_bit_ops!(
      $lhs,
      $rhs,
      $out,
      $pl_fn,
      $mi_fn,
      $mul_fn,
      $div_fn,
      $mod_fn,
      $and_fn,
      $or_fn,
      $xor_fn,
      arith = |left, right| (
        $crate::common::try_cast::<i128, u128>($crate::common::RawInt::raw(left) as i128),
        $crate::common::RawInt::raw(right)
      ),
      bit = |left, right| (
        ($crate::common::RawInt::raw(left) as i128) as u128,
        $crate::common::RawInt::raw(right)
      )
    );
  };
}

macro_rules! define_int_cast {
  (implicit widen $name:ident, $from:ident => $to:ident) => {
    #[pgrx::pg_cast(implicit, immutable, strict, parallel_safe)]
    fn $name(value: $from) -> $to {
      <$to as $crate::common::RawInt>::from_raw(
        $crate::common::RawInt::raw(value) as <$to as $crate::common::RawInt>::Raw
      )
    }
  };
  (assignment checked $name:ident, $from:ident => $to:ident) => {
    #[pgrx::pg_cast(assignment, immutable, strict, parallel_safe)]
    fn $name(value: $from) -> $to {
      <$to as $crate::common::RawInt>::from_raw($crate::common::try_cast(
        $crate::common::RawInt::raw(value),
      ))
    }
  };
  (explicit checked $name:ident, $from:ident => $to:ident) => {
    #[pgrx::pg_cast(immutable, strict, parallel_safe)]
    fn $name(value: $from) -> $to {
      <$to as $crate::common::RawInt>::from_raw($crate::common::try_cast(
        $crate::common::RawInt::raw(value),
      ))
    }
  };
}
