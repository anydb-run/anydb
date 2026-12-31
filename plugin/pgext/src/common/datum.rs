//! Integer datum ABI and negation declaration macros.

macro_rules! define_int_datum_abi {
  (value $ty:ident, $core:path, $raw:ident) => {
    impl ::pgrx::datum::IntoDatum for $ty {
      #[inline]
      fn into_datum(self) -> Option<::pgrx::pg_sys::Datum> {
        Some(::pgrx::pg_sys::Datum::from(self.get() as usize))
      }

      #[inline]
      fn type_oid() -> ::pgrx::pg_sys::Oid {
        ::pgrx::rust_regtypein::<Self>()
      }
    }

    impl ::pgrx::datum::FromDatum for $ty {
      #[inline]
      unsafe fn from_polymorphic_datum(
        datum: ::pgrx::pg_sys::Datum,
        is_null: bool,
        _typoid: ::pgrx::pg_sys::Oid,
      ) -> Option<Self> {
        if is_null {
          None
        } else {
          Some(Self(<$core>::new(datum.value() as $raw)))
        }
      }
    }

    // SAFETY: the datum holds the fixed-width by-value representation described
    // by `typlen` and `typbyval`, so no pointer is dereferenced.
    unsafe impl ::pgrx::datum::UnboxDatum for $ty {
      type As<'src> = Self;

      #[inline]
      unsafe fn unbox<'src>(datum: ::pgrx::datum::Datum<'src>) -> Self
      where
        Self: 'src,
      {
        Self(<$core>::new(datum.sans_lifetime().value() as $raw))
      }

      #[inline]
      fn can_unbox(typlen: i16, typbyval: bool) -> bool {
        i16::try_from(::core::mem::size_of::<$raw>()).is_ok_and(|len| len == typlen) && typbyval
      }
    }

    // SAFETY: `pg_extern` binds this argument to the SQL type created from
    // `$ty` with `typlen = size_of::<$raw>()` and `typbyval = true`.
    unsafe impl<'fcx> ::pgrx::callconv::ArgAbi<'fcx> for $ty {
      unsafe fn unbox_arg_unchecked(arg: ::pgrx::callconv::Arg<'_, 'fcx>) -> Self {
        let index = arg.index();
        // SAFETY: the caller checked that the argument is non-null.
        unsafe {
          arg
            .unbox_arg_using_from_datum()
            .unwrap_or_else(|| ::pgrx::error!("argument {index} must not be null"))
        }
      }
    }

    // SAFETY: `IntoDatum` returns the fixed-width by-value representation for
    // a non-null scalar; the call frame owns the returned datum.
    unsafe impl ::pgrx::callconv::BoxRet for $ty {
      unsafe fn box_into<'fcx>(
        self,
        fcinfo: &mut ::pgrx::callconv::FcInfo<'fcx>,
      ) -> ::pgrx::datum::Datum<'fcx> {
        // SAFETY: `into_datum` never returns `None` for a scalar.
        unsafe {
          fcinfo.return_raw_datum(
            ::pgrx::datum::IntoDatum::into_datum(self)
              .unwrap_or_else(|| ::pgrx::error!("a fixed-width scalar datum is never null")),
          )
        }
      }
    }
  };
  (ref $ty:ident, $core:path, $raw:ident) => {
    impl ::pgrx::datum::IntoDatum for $ty {
      #[inline]
      fn into_datum(self) -> Option<::pgrx::pg_sys::Datum> {
        Some($crate::common::write_fixed::<
          { $crate::common::WIDE_BYTE_LEN },
        >(&self.get().to_ne_bytes()))
      }

      #[inline]
      fn type_oid() -> ::pgrx::pg_sys::Oid {
        ::pgrx::rust_regtypein::<Self>()
      }
    }

    impl ::pgrx::datum::FromDatum for $ty {
      #[inline]
      unsafe fn from_polymorphic_datum(
        datum: ::pgrx::pg_sys::Datum,
        is_null: bool,
        _typoid: ::pgrx::pg_sys::Oid,
      ) -> Option<Self> {
        if is_null {
          None
        } else {
          Some(Self(<$core>::new($raw::from_ne_bytes(
            $crate::common::read_fixed::<{ $crate::common::WIDE_BYTE_LEN }>(datum),
          ))))
        }
      }
    }

    // SAFETY: the datum is a pointer to the type's sixteen fixed-length bytes.
    unsafe impl ::pgrx::datum::UnboxDatum for $ty {
      type As<'src> = Self;

      #[inline]
      unsafe fn unbox<'src>(datum: ::pgrx::datum::Datum<'src>) -> Self
      where
        Self: 'src,
      {
        let field =
          $crate::common::read_fixed::<{ $crate::common::WIDE_BYTE_LEN }>(datum.sans_lifetime());
        Self(<$core>::new($raw::from_ne_bytes(field)))
      }

      #[inline]
      fn can_unbox(typlen: i16, typbyval: bool) -> bool {
        i16::try_from($crate::common::WIDE_BYTE_LEN) == Ok(typlen) && !typbyval
      }
    }

    // SAFETY: `pg_extern` binds this argument to the SQL type created from
    // `$ty` with `typlen = 16` and `typbyval = false`.
    unsafe impl<'fcx> ::pgrx::callconv::ArgAbi<'fcx> for $ty {
      unsafe fn unbox_arg_unchecked(arg: ::pgrx::callconv::Arg<'_, 'fcx>) -> Self {
        let index = arg.index();
        // SAFETY: the caller checked that the argument is non-null.
        unsafe {
          arg
            .unbox_arg_using_from_datum()
            .unwrap_or_else(|| ::pgrx::error!("argument {index} must not be null"))
        }
      }
    }

    // SAFETY: `IntoDatum` allocates the fixed-length representation; the call
    // frame owns the returned datum.
    unsafe impl ::pgrx::callconv::BoxRet for $ty {
      unsafe fn box_into<'fcx>(
        self,
        fcinfo: &mut ::pgrx::callconv::FcInfo<'fcx>,
      ) -> ::pgrx::datum::Datum<'fcx> {
        // SAFETY: `into_datum` never returns `None` for a scalar.
        unsafe {
          fcinfo.return_raw_datum(
            ::pgrx::datum::IntoDatum::into_datum(self)
              .unwrap_or_else(|| ::pgrx::error!("a fixed-width scalar datum is never null")),
          )
        }
      }
    }
  };
}

macro_rules! define_fixed_datum_abi {
  ($ty:ident, $core:path, $bytes:literal) => {
    impl ::pgrx::datum::IntoDatum for $ty {
      #[inline]
      fn into_datum(self) -> Option<::pgrx::pg_sys::Datum> {
        Some($crate::common::write_fixed::<$bytes>(self.0.as_bytes()))
      }

      #[inline]
      fn type_oid() -> ::pgrx::pg_sys::Oid {
        ::pgrx::rust_regtypein::<Self>()
      }
    }

    impl ::pgrx::datum::FromDatum for $ty {
      #[inline]
      unsafe fn from_polymorphic_datum(
        datum: ::pgrx::pg_sys::Datum,
        is_null: bool,
        _typoid: ::pgrx::pg_sys::Oid,
      ) -> Option<Self> {
        if is_null {
          None
        } else {
          Some(Self(<$core>::new($crate::common::read_fixed::<$bytes>(
            datum,
          ))))
        }
      }
    }

    // SAFETY: the datum points at `$bytes` fixed-length initialized bytes.
    unsafe impl ::pgrx::datum::UnboxDatum for $ty {
      type As<'src> = Self;

      #[inline]
      unsafe fn unbox<'src>(datum: ::pgrx::datum::Datum<'src>) -> Self
      where
        Self: 'src,
      {
        Self(<$core>::new($crate::common::read_fixed::<$bytes>(
          datum.sans_lifetime(),
        )))
      }

      #[inline]
      fn can_unbox(typlen: i16, typbyval: bool) -> bool {
        typlen == $bytes && !typbyval
      }
    }

    // SAFETY: `pg_extern` binds this argument to the SQL type created from
    // `$ty` with `typlen = $bytes` and `typbyval = false`.
    unsafe impl<'fcx> ::pgrx::callconv::ArgAbi<'fcx> for $ty {
      unsafe fn unbox_arg_unchecked(arg: ::pgrx::callconv::Arg<'_, 'fcx>) -> Self {
        let index = arg.index();
        // SAFETY: the caller checked that the argument is non-null.
        unsafe {
          arg
            .unbox_arg_using_from_datum()
            .unwrap_or_else(|| ::pgrx::error!("argument {index} must not be null"))
        }
      }
    }

    // SAFETY: `IntoDatum` allocates the fixed-length representation; the call
    // frame owns the returned datum.
    unsafe impl ::pgrx::callconv::BoxRet for $ty {
      unsafe fn box_into<'fcx>(
        self,
        fcinfo: &mut ::pgrx::callconv::FcInfo<'fcx>,
      ) -> ::pgrx::datum::Datum<'fcx> {
        // SAFETY: `into_datum` never returns `None` for a scalar.
        unsafe {
          fcinfo.return_raw_datum(
            ::pgrx::datum::IntoDatum::into_datum(self)
              .unwrap_or_else(|| ::pgrx::error!("a fixed-width hash datum is never null")),
          )
        }
      }
    }
  };
}

macro_rules! define_int_neg {
  (signed $ty:ident, $neg_fn:ident) => {
    #[pgrx::pg_extern(immutable, strict, parallel_safe)]
    fn $neg_fn(value: $ty) -> $ty {
      $ty::new(
        value
          .get()
          .checked_neg()
          .unwrap_or_else(|| $crate::error::out_of_range()),
      )
    }
  };
  (unsigned $ty:ident, $neg_fn:ident) => {
    #[pgrx::pg_extern(immutable, strict, parallel_safe)]
    fn $neg_fn(value: $ty) -> $ty {
      if value.get() == 0 {
        $ty::new(0)
      } else {
        $crate::error::out_of_range()
      }
    }
  };
}
