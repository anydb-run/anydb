//! Polymorphic return-type inference for built-in and plugin functions.

use super::*;

/// Whether `ty` participates in PostgreSQL family-1 polymorphic resolution.
const fn is_family1_poly(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::AnyArray | SqlType::AnyCompatibleArray | SqlType::AnyElement | SqlType::AnyNonArray
  )
}

impl<C: CatalogView> Binder<'_, C> {
  /// Resolves the concrete return type of a polymorphic function call and
  /// coerces `unknown` polymorphic arguments to match.
  pub(super) fn resolve_polymorphic_ret(
    &mut self,
    arg_spec_li: &[SqlType],
    ret_ty: SqlType,
    arg_id_li: &mut [ExprId],
    keep_all_unknown: bool,
  ) -> Result<SqlType> {
    if arg_id_li.is_empty() || !arg_spec_li.iter().any(|ty| is_family1_poly(*ty)) {
      return Err(Error::Internal(
        "polymorphic function metadata missing polymorphic argument",
      ));
    }
    if keep_all_unknown {
      let first_ty = self.ty_of(arg_id_li[0]).sql_type;
      if first_ty != SqlType::Unknown {
        return Ok(first_ty);
      }
      return Ok(
        arg_id_li
          .iter()
          .map(|expr| self.ty_of(*expr).sql_type)
          .find(|ty| *ty != SqlType::Unknown)
          .unwrap_or(SqlType::Unknown),
      );
    }
    if !is_family1_poly(ret_ty) {
      return Err(Error::Internal(
        "unsupported polymorphic return type in resolution",
      ));
    }
    let family1_arg_cnt = arg_spec_li
      .iter()
      .filter(|ty| is_family1_poly(**ty))
      .count();
    let mut have_anynonarray = ret_ty == SqlType::AnyNonArray;
    let mut has_anyarray_param = false;
    let mut array_ty: Option<SqlType> = None;
    let mut elem_ty: Option<SqlType> = None;
    for (index, expr) in arg_id_li.iter().enumerate() {
      let decl = arg_spec_li
        .get(index)
        .or_else(|| arg_spec_li.last())
        .copied()
        .unwrap_or(SqlType::Unknown);
      let actual = self.ty_of(*expr).sql_type;
      if matches!(decl, SqlType::AnyArray | SqlType::AnyCompatibleArray) {
        has_anyarray_param = true;
        if matches!(actual, SqlType::AnyArray | SqlType::AnyCompatibleArray) {
          if family1_arg_cnt != 1
            || !matches!(ret_ty, SqlType::AnyArray | SqlType::AnyCompatibleArray)
          {
            return Err(Error::TypeMismatch(Box::new(
              anydb_plan::TypeMismatchError {
                from: actual.name(),
                to: decl.name(),
              },
            )));
          }
          array_ty = Some(actual);
        } else if actual != SqlType::Unknown {
          if let Some(prev) = array_ty
            && prev != actual
          {
            return Err(Error::TypeMismatch(Box::new(
              anydb_plan::TypeMismatchError {
                from: actual.name(),
                to: prev.name(),
              },
            )));
          }
          array_ty = Some(actual);
        }
      } else if matches!(decl, SqlType::AnyElement | SqlType::AnyNonArray) {
        if decl == SqlType::AnyNonArray {
          have_anynonarray = true;
        }
        if actual != SqlType::Unknown {
          if let Some(prev) = elem_ty
            && prev != actual
          {
            return Err(Error::TypeMismatch(Box::new(
              anydb_plan::TypeMismatchError {
                from: actual.name(),
                to: prev.name(),
              },
            )));
          }
          elem_ty = Some(actual);
        }
      }
    }
    if let (Some(arr), Some(elem)) = (array_ty, elem_ty) {
      let arr_elem = arr.array_element().ok_or_else(|| {
        Error::TypeMismatch(Box::new(anydb_plan::TypeMismatchError {
          from: arr.name(),
          to: SqlType::AnyArray.name(),
        }))
      })?;
      if arr_elem != elem {
        return Err(Error::TypeMismatch(Box::new(
          anydb_plan::TypeMismatchError {
            from: elem.name(),
            to: arr_elem.name(),
          },
        )));
      }
    }
    let derived_elem = elem_ty.or_else(|| array_ty.and_then(|arr| arr.array_element()));
    if have_anynonarray
      && let Some(elem) = derived_elem
      && (elem.is_array() || matches!(elem, SqlType::AnyArray | SqlType::AnyCompatibleArray))
    {
      return Err(Error::TypeMismatch(Box::new(
        anydb_plan::TypeMismatchError {
          from: elem.name(),
          to: SqlType::AnyNonArray.name(),
        },
      )));
    }
    if matches!(ret_ty, SqlType::AnyArray | SqlType::AnyCompatibleArray) {
      let resolved_arr = if let Some(arr) = array_ty {
        arr
      } else if let Some(elem) = elem_ty {
        if elem.is_array() || matches!(elem, SqlType::AnyArray | SqlType::AnyCompatibleArray) {
          return Err(Error::TypeMismatch(Box::new(
            anydb_plan::TypeMismatchError {
              from: elem.name(),
              to: ret_ty.name(),
            },
          )));
        }
        let arr = elem.array_of();
        if !arr.is_array() || arr.array_element() != Some(elem) {
          return Err(Error::TypeMismatch(Box::new(
            anydb_plan::TypeMismatchError {
              from: elem.name(),
              to: ret_ty.name(),
            },
          )));
        }
        arr
      } else {
        return Err(Error::TypeMismatch(Box::new(
          anydb_plan::TypeMismatchError {
            from: SqlType::Unknown.name(),
            to: ret_ty.name(),
          },
        )));
      };
      if !matches!(
        resolved_arr,
        SqlType::AnyArray | SqlType::AnyCompatibleArray
      ) {
        let elem = resolved_arr.array_element();
        for (index, expr) in arg_id_li.iter_mut().enumerate() {
          if self.ty_of(*expr).sql_type != SqlType::Unknown {
            continue;
          }
          let decl = arg_spec_li
            .get(index)
            .or_else(|| arg_spec_li.last())
            .copied()
            .unwrap_or(SqlType::Unknown);
          if matches!(decl, SqlType::AnyArray | SqlType::AnyCompatibleArray) {
            *expr = self.cast_expr(*expr, resolved_arr, CastContext::Implicit)?;
          } else if matches!(decl, SqlType::AnyElement | SqlType::AnyNonArray)
            && let Some(elem_target) = elem
          {
            *expr = self.cast_expr(*expr, elem_target, CastContext::Implicit)?;
          }
        }
      }
      return Ok(resolved_arr);
    }
    let resolved_elem = derived_elem.ok_or_else(|| {
      Error::TypeMismatch(Box::new(anydb_plan::TypeMismatchError {
        from: SqlType::Unknown.name(),
        to: ret_ty.name(),
      }))
    })?;
    let inferred_arr = if has_anyarray_param {
      if resolved_elem.is_array() {
        return Err(Error::TypeMismatch(Box::new(
          anydb_plan::TypeMismatchError {
            from: resolved_elem.name(),
            to: SqlType::AnyArray.name(),
          },
        )));
      }
      let arr = resolved_elem.array_of();
      if !arr.is_array() || arr.array_element() != Some(resolved_elem) {
        return Err(Error::TypeMismatch(Box::new(
          anydb_plan::TypeMismatchError {
            from: resolved_elem.name(),
            to: SqlType::AnyArray.name(),
          },
        )));
      }
      Some(arr)
    } else {
      None
    };
    for (index, expr) in arg_id_li.iter_mut().enumerate() {
      if self.ty_of(*expr).sql_type != SqlType::Unknown {
        continue;
      }
      let decl = arg_spec_li
        .get(index)
        .or_else(|| arg_spec_li.last())
        .copied()
        .unwrap_or(SqlType::Unknown);
      if matches!(decl, SqlType::AnyArray | SqlType::AnyCompatibleArray)
        && let Some(arr_target) = inferred_arr
      {
        *expr = self.cast_expr(*expr, arr_target, CastContext::Implicit)?;
      } else if matches!(decl, SqlType::AnyElement | SqlType::AnyNonArray) {
        *expr = self.cast_expr(*expr, resolved_elem, CastContext::Implicit)?;
      }
    }
    Ok(resolved_elem)
  }
}
