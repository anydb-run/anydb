//! Checked integer SQL type and comparison declaration macros.

macro_rules! define_int_type {
  (
    mode = $pass:ident,
    sign = $sign:ident,
    ty = $ty:ident,
    core = $core:path,
    raw = $raw:ident,
    sql = $sql:literal,
    sum_ty = $sum_ty:ident,
    sum_raw = $sum_raw:ident,
    num_as = $num_as:ident,
    type_sql = $type_sql:literal,
    recv = $recv_fn:ident,
    send = $send_fn:ident,
    smaller = $smaller_fn:ident,
    larger = $larger_fn:ident,
    hash = $hash_fn:ident,
    neg = $neg_fn:ident,
    not = $not_fn:ident,
    shl = $shl_fn:ident,
    shr = $shr_fn:ident,
    sum = $sum_fn:ident,
    avg = $avg_fn:ident,
    to_f4 = $to_f4_fn:ident,
    to_f8 = $to_f8_fn:ident,
    to_num = $to_num_fn:ident,
    f4_to = $f4_to_fn:ident,
    f8_to = $f8_to_fn:ident $(,)?
  ) => {
    #[doc = concat!("PostgreSQL `", $sql, "` value.")]
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, PostgresType)]
    #[repr(transparent)]
    #[inoutfuncs]
    #[bikeshed_postgres_type_manually_impl_from_into_datum]
    #[pgrx(sql = $type_sql)]
    pub struct $ty(pub $core);

    impl $ty {
      /// Wraps a raw value.
      #[inline]
      pub const fn new(value: $raw) -> Self {
        Self(<$core>::new(value))
      }

      /// Returns the raw value.
      #[inline]
      pub const fn get(self) -> $raw {
        self.0.get()
      }

      /// Returns the shared core value.
      #[inline]
      pub const fn core(self) -> $core {
        self.0
      }

      /// Wraps a shared core value.
      #[inline]
      pub const fn from_core(value: $core) -> Self {
        Self(value)
      }
    }

    impl $crate::common::RawInt for $ty {
      type Raw = $raw;

      #[inline]
      fn raw(self) -> $raw {
        self.0.get()
      }

      #[inline]
      fn from_raw(raw: $raw) -> Self {
        Self(<$core>::new(raw))
      }
    }

    impl ::core::fmt::Display for $ty {
      #[inline]
      fn fmt(&self, f: &mut ::core::fmt::Formatter<'_>) -> ::core::fmt::Result {
        ::core::fmt::Display::fmt(&self.0, f)
      }
    }

    impl From<$raw> for $ty {
      #[inline]
      fn from(value: $raw) -> Self {
        Self(<$core>::new(value))
      }
    }

    impl From<$ty> for $raw {
      #[inline]
      fn from(value: $ty) -> Self {
        value.0.get()
      }
    }

    impl From<$core> for $ty {
      #[inline]
      fn from(value: $core) -> Self {
        Self(value)
      }
    }

    impl From<$ty> for $core {
      #[inline]
      fn from(value: $ty) -> Self {
        value.0
      }
    }

    impl ::pgrx::inoutfuncs::InOutFuncs for $ty {
      fn input(input: &::core::ffi::CStr) -> Self {
        match input.to_str() {
          Ok(text) => <$core as ::anydb_int::ExtInt>::parse_text(text)
            .map_or_else(|err| $crate::error::parse_input($sql, text, err), Self),
          Err(_) => {
            let text = input.to_string_lossy();
            <$core as ::anydb_int::ExtInt>::parse_text(text.as_ref())
              .map_or_else(|err| $crate::error::parse_input($sql, text.as_ref(), err), Self)
          }
        }
      }

      fn output(&self, buffer: &mut ::pgrx::stringinfo::StringInfo) {
        use ::core::fmt::Write as _;
        let _ = write!(buffer, "{self}");
      }
    }

    define_int_datum_abi!($pass $ty, $core, $raw);

    #[pgrx::pg_extern(immutable, strict, parallel_safe, sql = false)]
    pub fn $recv_fn(input: ::pgrx::datum::Internal) -> $ty {
      $ty::from_core($crate::common::recv_be::<$core>(input))
    }

    #[pgrx::pg_extern(immutable, strict, parallel_safe, sql = false)]
    pub fn $send_fn(value: $ty) -> Vec<u8> {
      $crate::common::send_be(value.core())
    }

    #[pgrx::pg_extern(immutable, strict, parallel_safe)]
    fn $smaller_fn(left: $ty, right: $ty) -> $ty {
      if left.get() < right.get() { left } else { right }
    }

    #[pgrx::pg_extern(immutable, strict, parallel_safe)]
    fn $larger_fn(left: $ty, right: $ty) -> $ty {
      if left.get() > right.get() { left } else { right }
    }

    #[pgrx::pg_extern(immutable, strict, parallel_safe)]
    fn $hash_fn(value: $ty) -> i32 {
      $crate::common::hash_u32(value.core())
    }

    define_int_neg!($sign $ty, $neg_fn);

    #[pgrx::pg_extern(immutable, strict, parallel_safe)]
    fn $not_fn(value: $ty) -> $ty {
      $ty::new(!value.get())
    }

    #[pgrx::pg_operator(immutable, parallel_safe, strict)]
    #[pgrx::opname(<<)]
    fn $shl_fn(value: $ty, shift: i32) -> $ty {
      $ty::from_core($crate::common::shl(value.core(), shift))
    }

    #[pgrx::pg_operator(immutable, parallel_safe, strict)]
    #[pgrx::opname(>>)]
    fn $shr_fn(value: $ty, shift: i32) -> $ty {
      $ty::from_core($crate::common::shr(value.core(), shift))
    }

    #[pgrx::pg_extern(immutable, parallel_safe)]
    fn $sum_fn(state: Option<$sum_ty>, value: Option<$ty>) -> Option<$sum_ty> {
      match (state, value) {
        (None, None) => None,
        (Some(state), None) => Some(state),
        (None, Some(value)) => Some($sum_ty::new(value.get() as $sum_raw)),
        (Some(state), Some(value)) => Some($sum_ty::new($crate::common::CheckedInt::add(
          state.get(),
          value.get() as $sum_raw,
        ))),
      }
    }

    #[pgrx::pg_extern(immutable, parallel_safe)]
    fn $avg_fn(
      state: Option<$crate::common::AvgState>,
      value: Option<$ty>,
    ) -> $crate::common::AvgState {
      let mut state = state.unwrap_or_default();
      if let Some(value) = value {
        state.push(AnyNumeric::from(value.get() as $num_as));
      }
      state
    }

    #[pgrx::pg_cast(implicit, immutable, strict, parallel_safe)]
    fn $to_f4_fn(value: $ty) -> f32 {
      value.get() as f32
    }

    #[pgrx::pg_cast(implicit, immutable, strict, parallel_safe)]
    fn $to_f8_fn(value: $ty) -> f64 {
      value.get() as f64
    }

    #[pgrx::pg_cast(implicit, immutable, strict, parallel_safe)]
    fn $to_num_fn(value: $ty) -> AnyNumeric {
      AnyNumeric::from(value.get() as $num_as)
    }

    #[pgrx::pg_cast(assignment, immutable, strict, parallel_safe)]
    fn $f4_to_fn(value: f32) -> $ty {
      $crate::common::from_f64::<$ty>(f64::from(value))
    }

    #[pgrx::pg_cast(assignment, immutable, strict, parallel_safe)]
    fn $f8_to_fn(value: f64) -> $ty {
      $crate::common::from_f64::<$ty>(value)
    }
  };
}

macro_rules! define_int_cmp_ops {
  (
    $lhs:ident, $rhs:ident,
    $lt_fn:ident, $le_fn:ident, $eq_fn:ident, $ne_fn:ident, $ge_fn:ident, $gt_fn:ident, $cmp_fn:ident,
    |$l:ident, $r:ident| $ord:expr
  ) => {
    #[pgrx::pg_operator(immutable, parallel_safe, strict)]
    #[pgrx::opname(<)]
    #[pgrx::negator(>=)]
    #[pgrx::commutator(>)]
    #[pgrx::restrict(scalarltsel)]
    #[pgrx::join(scalarltjoinsel)]
    fn $lt_fn($l: $lhs, $r: $rhs) -> bool {
      ($ord).is_lt()
    }

    #[pgrx::pg_operator(immutable, parallel_safe, strict)]
    #[pgrx::opname(<=)]
    #[pgrx::negator(>)]
    #[pgrx::commutator(>=)]
    #[pgrx::restrict(scalarltsel)]
    #[pgrx::join(scalarltjoinsel)]
    fn $le_fn($l: $lhs, $r: $rhs) -> bool {
      ($ord).is_le()
    }

    #[pgrx::pg_operator(immutable, parallel_safe, strict)]
    #[pgrx::opname(=)]
    #[pgrx::negator(<>)]
    #[pgrx::commutator(=)]
    #[pgrx::restrict(eqsel)]
    #[pgrx::join(eqjoinsel)]
    #[pgrx::hashes]
    #[pgrx::merges]
    fn $eq_fn($l: $lhs, $r: $rhs) -> bool {
      ($ord).is_eq()
    }

    #[pgrx::pg_operator(immutable, parallel_safe, strict)]
    #[pgrx::opname(<>)]
    #[pgrx::negator(=)]
    #[pgrx::commutator(<>)]
    #[pgrx::restrict(neqsel)]
    #[pgrx::join(neqjoinsel)]
    fn $ne_fn($l: $lhs, $r: $rhs) -> bool {
      ($ord).is_ne()
    }

    #[pgrx::pg_operator(immutable, parallel_safe, strict)]
    #[pgrx::opname(>=)]
    #[pgrx::negator(<)]
    #[pgrx::commutator(<=)]
    #[pgrx::restrict(scalargtsel)]
    #[pgrx::join(scalargtjoinsel)]
    fn $ge_fn($l: $lhs, $r: $rhs) -> bool {
      ($ord).is_ge()
    }

    #[pgrx::pg_operator(immutable, parallel_safe, strict)]
    #[pgrx::opname(>)]
    #[pgrx::negator(<=)]
    #[pgrx::commutator(<)]
    #[pgrx::restrict(scalargtsel)]
    #[pgrx::join(scalargtjoinsel)]
    fn $gt_fn($l: $lhs, $r: $rhs) -> bool {
      ($ord).is_gt()
    }

    #[pgrx::pg_extern(immutable, strict, parallel_safe)]
    fn $cmp_fn($l: $lhs, $r: $rhs) -> i32 {
      $crate::common::ord_i32($ord)
    }
  };
}

macro_rules! define_int_arith_bit_ops {
  (
    $lhs:ident, $rhs:ident, $out:ident,
    $pl_fn:ident, $mi_fn:ident, $mul_fn:ident, $div_fn:ident, $mod_fn:ident,
    $and_fn:ident, $or_fn:ident, $xor_fn:ident,
    arith = |$al:ident, $ar:ident| ($al_expr:expr, $ar_expr:expr),
    bit = |$bl:ident, $br:ident| ($bl_expr:expr, $br_expr:expr)
  ) => {
    #[pgrx::pg_operator(immutable, parallel_safe, strict)]
    #[pgrx::opname(+)]
    #[pgrx::commutator(+)]
    fn $pl_fn($al: $lhs, $ar: $rhs) -> $out {
      <$out as $crate::common::RawInt>::from_raw($crate::common::CheckedInt::add(
        $al_expr, $ar_expr,
      ))
    }

    #[pgrx::pg_operator(immutable, parallel_safe, strict)]
    #[pgrx::opname(-)]
    fn $mi_fn($al: $lhs, $ar: $rhs) -> $out {
      <$out as $crate::common::RawInt>::from_raw($crate::common::CheckedInt::sub(
        $al_expr, $ar_expr,
      ))
    }

    #[pgrx::pg_operator(immutable, parallel_safe, strict)]
    #[pgrx::opname(*)]
    #[pgrx::commutator(*)]
    fn $mul_fn($al: $lhs, $ar: $rhs) -> $out {
      <$out as $crate::common::RawInt>::from_raw($crate::common::CheckedInt::mul(
        $al_expr, $ar_expr,
      ))
    }

    #[pgrx::pg_operator(immutable, parallel_safe, strict)]
    #[pgrx::opname(/)]
    fn $div_fn($al: $lhs, $ar: $rhs) -> $out {
      <$out as $crate::common::RawInt>::from_raw($crate::common::CheckedInt::div(
        $al_expr, $ar_expr,
      ))
    }

    #[pgrx::pg_operator(immutable, parallel_safe, strict)]
    #[pgrx::opname(%)]
    fn $mod_fn($al: $lhs, $ar: $rhs) -> $out {
      <$out as $crate::common::RawInt>::from_raw($crate::common::CheckedInt::rem(
        $al_expr, $ar_expr,
      ))
    }

    #[pgrx::pg_operator(immutable, parallel_safe, strict)]
    #[pgrx::opname(&)]
    #[pgrx::commutator(&)]
    fn $and_fn($bl: $lhs, $br: $rhs) -> $out {
      <$out as $crate::common::RawInt>::from_raw($crate::common::CheckedInt::bit_and(
        $bl_expr, $br_expr,
      ))
    }

    #[pgrx::pg_operator(immutable, parallel_safe, strict)]
    #[pgrx::opname(|)]
    #[pgrx::commutator(|)]
    fn $or_fn($bl: $lhs, $br: $rhs) -> $out {
      <$out as $crate::common::RawInt>::from_raw($crate::common::CheckedInt::bit_or(
        $bl_expr, $br_expr,
      ))
    }

    #[pgrx::pg_operator(immutable, parallel_safe, strict)]
    #[pgrx::opname(#)]
    #[pgrx::commutator(#)]
    fn $xor_fn($bl: $lhs, $br: $rhs) -> $out {
      <$out as $crate::common::RawInt>::from_raw($crate::common::CheckedInt::bit_xor(
        $bl_expr, $br_expr,
      ))
    }
  };
}
