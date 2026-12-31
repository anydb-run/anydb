//! NestedText syntax layer: full semantic validation, streaming lexing, structure tree extraction and write-back.
//!
//! - [`check`]: single-pass full syntax validation plus the i18n bare CR restriction
//! - [`parse`]: full syntax parse into [`Value`], reused by the serde layer
//! - [`parse_tree`]: i18n subset tree (dict / string / string list), with exact line numbers
//! - [`scan`]: translatable value span scanning used by `i18n_fmt_nt`
//!
//! The recursive descent parser has a fixed nesting limit; exceeding it returns an actionable error so adversarial input cannot blow the calling thread's stack.
//!
//! Submodules are all private and expose a minimal public surface only through the `pub use` below (`consts` is a hidden bridge for `serde_nt`).

#[doc(hidden)]
pub mod consts;
mod error;
mod inline;
mod lex;
mod line;
mod parse;
mod scan;
mod seen;
mod tree;
mod value;
mod write;
mod ws;

use error::ERR_BARE_CR;
pub use error::{Result, SyntaxError};
pub use inline::parse as parse_inline;
#[doc(hidden)]
pub use lex::{Lexer, LineKind, Tok};
pub use line::{Line, line_iter};
#[doc(hidden)]
pub use line::{STEP, is_list_dict, split_nt_line_li};
#[doc(hidden)]
pub use parse::skip_value;
pub use parse::{parse, validate};
pub use scan::{Item, Kind, scan};
#[doc(hidden)]
pub use seen::{IndentState, Seen, SeenPool, check_trailing, err_prev};
pub use tree::{Entry, Node, parse_tree};
pub use value::Value;
pub use write::{push_indent, render_block, render_inline};
#[doc(hidden)]
pub use ws::has_edge_py_ws;

/// Maximum allowed nesting depth: the recursive descent parser's protection limit against adversarial deeply nested input,
/// returning an actionable error instead of blowing the calling thread's stack
pub(crate) const MAX_DEPTH: usize = 256;

/// Single-pass full syntax validation plus mid-line bare CR rejection
///
/// A bare CR means a line break in NestedText, but i18n's line-oriented write-back cannot align it, so it is explicitly rejected;
/// syntax errors take precedence, ensuring invalid input is not misreported as a "subset restriction".
pub fn check(src: &str) -> Result<()> {
  if let Some(line_no) = parse::validate_with_cr(src)? {
    return Err(SyntaxError::unsupported(line_no, ERR_BARE_CR));
  }
  Ok(())
}
