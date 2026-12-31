//! SQLSTATE mapping from the dependency-free integer core and the `vector`
//! type to PostgreSQL.

use anydb_int::ExtIntError;
use pgrx::{PgSqlErrorCode, ereport};
use vec_dist::Error as VecDistError;

#[cold]
#[inline(never)]
fn raise(code: PgSqlErrorCode, message: String) -> ! {
  ereport!(ERROR, code, message);
}

/// Raises `22003` for an arithmetic result outside the target range.
#[cold]
#[inline(never)]
pub fn out_of_range() -> ! {
  raise(
    PgSqlErrorCode::ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
    String::from("integer out of range"),
  )
}

/// Raises `22012` for a zero divisor.
#[cold]
#[inline(never)]
pub fn division_by_zero() -> ! {
  raise(
    PgSqlErrorCode::ERRCODE_DIVISION_BY_ZERO,
    String::from("division by zero"),
  )
}

/// Raises `22023` for a negative or oversized shift count.
#[cold]
#[inline(never)]
pub fn invalid_shift() -> ! {
  raise(
    PgSqlErrorCode::ERRCODE_INVALID_PARAMETER_VALUE,
    String::from("invalid shift count"),
  )
}

/// Raises `22P03` for a malformed binary input value.
#[cold]
#[inline(never)]
pub fn invalid_binary() -> ! {
  raise(
    PgSqlErrorCode::ERRCODE_INVALID_BINARY_REPRESENTATION,
    String::from("invalid binary representation"),
  )
}

/// Maps a text parse failure to the matching SQLSTATE.
#[cold]
#[inline(never)]
pub fn parse_input(type_name: &str, text: &str, err: ExtIntError) -> ! {
  match err {
    ExtIntError::InvalidInput => raise(
      PgSqlErrorCode::ERRCODE_INVALID_TEXT_REPRESENTATION,
      format!("invalid input syntax for type {type_name}: \"{text}\""),
    ),
    ExtIntError::OutOfRange => raise(
      PgSqlErrorCode::ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
      format!("value \"{text}\" is out of range for type {type_name}"),
    ),
    ExtIntError::DivisionByZero => division_by_zero(),
    ExtIntError::BufferTooSmall => invalid_binary(),
  }
}

/// Raises `22P02` for text that is not a valid `vector` literal.
#[cold]
#[inline(never)]
pub fn invalid_vector_text(text: &str) -> ! {
  raise(
    PgSqlErrorCode::ERRCODE_INVALID_TEXT_REPRESENTATION,
    format!("invalid input syntax for type vector: \"{text}\""),
  )
}

/// Raises `22000` for a vector value PostgreSQL cannot represent.
#[cold]
#[inline(never)]
fn data_exception(message: String) -> ! {
  raise(PgSqlErrorCode::ERRCODE_DATA_EXCEPTION, message)
}

/// Raises `22000` for an empty vector.
#[cold]
#[inline(never)]
pub fn vector_min_dim() -> ! {
  data_exception(String::from("vector must have at least 1 dimension"))
}

/// Raises `54000` for a vector wider than the pgvector limit.
#[cold]
#[inline(never)]
pub fn vector_max_dim(limit: usize) -> ! {
  raise(
    PgSqlErrorCode::ERRCODE_PROGRAM_LIMIT_EXCEEDED,
    format!("vector cannot have more than {limit} dimensions"),
  )
}

/// Raises `22000` for a vector kernel failure.
#[cold]
#[inline(never)]
pub fn vector_kernel(err: VecDistError) -> ! {
  data_exception(err.to_string())
}

/// Raises `22000` for a `NaN` element.
#[cold]
#[inline(never)]
pub fn vector_nan() -> ! {
  data_exception(String::from("NaN not allowed in vector"))
}

/// Raises `22000` for an infinite element.
#[cold]
#[inline(never)]
pub fn vector_infinite() -> ! {
  data_exception(String::from("infinite value not allowed in vector"))
}

/// Raises `22000` when two vectors differ in element count.
#[cold]
#[inline(never)]
pub fn vector_dim_mismatch(left: usize, right: usize) -> ! {
  data_exception(format!("different vector dimensions {left} and {right}"))
}

/// Raises `22000` for a non-zero pgvector reserved header field.
#[cold]
#[inline(never)]
pub fn vector_reserved(reserved: i16) -> ! {
  data_exception(format!("expected unused to be 0, not {reserved}"))
}

/// Raises `22000` for a multidimensional cast source.
#[cold]
#[inline(never)]
pub fn array_ndim() -> ! {
  data_exception(String::from("array must be 1-D"))
}

/// Raises `22P02` for text that is not a valid fixed-width hash literal.
#[cold]
#[inline(never)]
pub fn invalid_hash_text(type_name: &str, text: &str) -> ! {
  raise(
    PgSqlErrorCode::ERRCODE_INVALID_TEXT_REPRESENTATION,
    format!("invalid input syntax for type {type_name}: \"{text}\""),
  )
}

/// Raises `22023` when converting a byte slice of the wrong width into a fixed-width hash.
#[cold]
#[inline(never)]
pub fn invalid_hash_len(type_name: &str, expected: usize, actual: usize) -> ! {
  raise(
    PgSqlErrorCode::ERRCODE_INVALID_PARAMETER_VALUE,
    format!("invalid byte length for type {type_name}: expected {expected}, got {actual}"),
  )
}

/// Raises `22004` for a `real[]` cast source holding SQL NULL elements.
#[cold]
#[inline(never)]
pub fn array_null_element() -> ! {
  raise(
    PgSqlErrorCode::ERRCODE_NULL_VALUE_NOT_ALLOWED,
    String::from("array must not contain nulls"),
  )
}
