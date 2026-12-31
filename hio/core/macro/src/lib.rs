//! Zero-dependency procedural macros (`#[hio::main]` and `#[hio::test]`) for `hio`.

use std::str::FromStr;

use proc_macro::{Delimiter, Group, Ident, Literal, Punct, Spacing, Span, TokenStream, TokenTree};

mod parse;

use parse::{
  Delim, LexTok, ParseErr, SpacingKind, TokKind,
  attr::{AttrCfg, CoreSpec, ExecMode, parse_attr},
  item::{FnSpec, ParamKind, RetKind, parse_fn},
};

type MacroTok = LexTok<Span, TokenTree>;

/// Converts compiler [`TokenStream`] into [`MacroTok`] list while keeping exact raw tokens.
fn from_stream(stream: TokenStream) -> Vec<MacroTok> {
  stream
    .into_iter()
    .map(|tt| {
      let span = tt.span();
      let kind = match &tt {
        TokenTree::Ident(id) => TokKind::Ident(id.to_string()),
        TokenTree::Punct(p) => TokKind::Punct(
          p.as_char(),
          match p.spacing() {
            Spacing::Alone => SpacingKind::Alone,
            Spacing::Joint => SpacingKind::Joint,
          },
        ),
        TokenTree::Literal(lit) => TokKind::Lit(lit.to_string()),
        TokenTree::Group(g) => {
          let delim = match g.delimiter() {
            Delimiter::Parenthesis => Delim::Paren,
            Delimiter::Bracket => Delim::Bracket,
            Delimiter::Brace => Delim::Brace,
            Delimiter::None => Delim::None,
          };
          TokKind::Group(delim, from_stream(g.stream()))
        }
      };
      LexTok {
        kind,
        span,
        raw: Some(tt),
      }
    })
    .collect()
}

/// Appends preserved raw tokens back into a [`TokenStream`].
fn push_raw(out: &mut TokenStream, tok_li: Vec<MacroTok>) {
  for tok in tok_li {
    if let Some(raw) = tok.raw {
      out.extend([raw]);
    }
  }
}

/// Emits a `compile_error!("<msg>");` token sequence anchored at `err.span`.
fn emit_err(err: ParseErr<Span>) -> TokenStream {
  let span = err.span;
  let mut msg_tok = TokenTree::Literal(Literal::string(&err.msg));
  msg_tok.set_span(span);

  let mut arg_stream = TokenStream::new();
  arg_stream.extend([msg_tok]);

  let mut out = TokenStream::new();
  out.extend([
    mk_ident("compile_error", span),
    mk_punct('!', false, span),
    mk_group(Delimiter::Parenthesis, arg_stream, span),
    mk_punct(';', false, span),
  ]);
  out
}

#[inline]
fn mk_ident(name: &str, span: Span) -> TokenTree {
  let mut tt = TokenTree::Ident(match name.strip_prefix("r#") {
    Some(raw) => Ident::new_raw(raw, span),
    None => Ident::new(name, span),
  });
  tt.set_span(span);
  tt
}

#[inline]
fn mk_punct(ch: char, joint: bool, span: Span) -> TokenTree {
  let spacing = if joint {
    Spacing::Joint
  } else {
    Spacing::Alone
  };
  let mut tt = TokenTree::Punct(Punct::new(ch, spacing));
  tt.set_span(span);
  tt
}

#[inline]
fn mk_group(delim: Delimiter, inner: TokenStream, span: Span) -> TokenTree {
  let mut tt = TokenTree::Group(Group::new(delim, inner));
  tt.set_span(span);
  tt
}

/// Parses a static ASCII snippet with `FromStr` and assigns `span` to every produced token tree.
/// A malformed internal snippet emits a `compile_error!` at `span` instead of panicking.
fn emit_snippet(code: &str, span: Span) -> TokenStream {
  fn respan(stream: TokenStream, span: Span) -> TokenStream {
    let mut out = TokenStream::new();
    for tt in stream {
      let mut res = match tt {
        TokenTree::Group(g) => {
          TokenTree::Group(Group::new(g.delimiter(), respan(g.stream(), span)))
        }
        other => other,
      };
      res.set_span(span);
      out.extend([res]);
    }
    out
  }
  match TokenStream::from_str(code) {
    Ok(parsed) => respan(parsed, span),
    Err(err) => emit_err(ParseErr {
      span,
      msg: format!("internal hio macro snippet failed to parse: {err}"),
    }),
  }
}

/// Emits `use ::<krate>::rt::{...};` without emitting absolute paths inside call expressions.
fn emit_use_rt(out: &mut TokenStream, krate: &str, item_li: &[&str], span: Span) {
  let mut brace_inner = TokenStream::new();
  for (idx, item) in item_li.iter().enumerate() {
    if idx > 0 {
      brace_inner.extend([mk_punct(',', false, span)]);
    }
    brace_inner.extend([mk_ident(item, span)]);
  }
  out.extend([
    mk_ident("use", span),
    mk_punct(':', true, span),
    mk_punct(':', false, span),
    mk_ident(krate, span),
    mk_punct(':', true, span),
    mk_punct(':', false, span),
    mk_ident("rt", span),
    mk_punct(':', true, span),
    mk_punct(':', false, span),
    mk_group(Delimiter::Brace, brace_inner, span),
    mk_punct(';', false, span),
  ]);
}

/// Core count the `Default` [`CoreSpec`] realizes.
const DEFAULT_CORE_CNT: usize = 1;

/// Helper name in the facade that realizes a [`CoreSpec`].
fn core_helper_name(spec: CoreSpec) -> &'static str {
  match spec {
    CoreSpec::Default | CoreSpec::Count(_) => "__macro_core_cnt",
    CoreSpec::All => "__macro_core_all",
    CoreSpec::PerfCore => "__macro_core_perf",
  }
}

/// Emits `<core_helper>(...)` as a single-segment function call imported via `use`.
fn emit_core_spec(spec: CoreSpec, span: Span) -> TokenStream {
  let mut arg_ts = TokenStream::new();
  match spec {
    CoreSpec::Default => {
      arg_ts.extend([TokenTree::Literal(Literal::usize_unsuffixed(
        DEFAULT_CORE_CNT,
      ))]);
    }
    CoreSpec::Count(n) => {
      arg_ts.extend([TokenTree::Literal(Literal::usize_unsuffixed(n))]);
    }
    CoreSpec::All | CoreSpec::PerfCore => {}
  }
  let mut ts = TokenStream::new();
  ts.extend([
    mk_ident(core_helper_name(spec), span),
    mk_group(Delimiter::Parenthesis, arg_ts, span),
  ]);
  ts
}

/// Expands `#[hio::main(...)]` and `#[hio::test(...)]` into a synchronous entrypoint wrapper.
fn expand_entry(arg_ts: TokenStream, item: TokenStream, is_test: bool) -> TokenStream {
  let attr_name = if is_test {
    "#[hio::test]"
  } else {
    "#[hio::main]"
  };
  let cfg: AttrCfg = match parse_attr(&from_stream(arg_ts), is_test) {
    Ok(cfg) => cfg,
    Err(err) => return emit_err(err),
  };
  let spec: FnSpec<Span, TokenTree> =
    match parse_fn(&from_stream(item), attr_name, Span::call_site()) {
      Ok(spec) => spec,
      Err(err) => return emit_err(err),
    };

  let call_span = spec.name.span;
  let krate = cfg.crate_name.as_deref().unwrap_or("hio");
  let has_param = matches!(spec.param, ParamKind::One(_));

  let mut out = TokenStream::new();

  // Emit `#[test]` if requested and not already annotated by caller.
  if is_test && !spec.has_test_attr {
    let mut inner = TokenStream::new();
    inner.extend([mk_ident("test", call_span)]);
    out.extend([
      mk_punct('#', false, call_span),
      mk_group(Delimiter::Bracket, inner, call_span),
    ]);
  }
  for attr_tok_li in spec.attr_li {
    push_raw(&mut out, attr_tok_li);
  }
  push_raw(&mut out, spec.vis_li);

  // Outer synchronous wrapper signature: `[vis] fn <name>() [-> Ret] { ... }`
  out.extend([mk_ident("fn", call_span)]);
  push_raw(&mut out, vec![spec.name]);
  out.extend([mk_group(
    Delimiter::Parenthesis,
    TokenStream::new(),
    call_span,
  )]);

  let mut ret_ts = TokenStream::new();
  push_raw(&mut ret_ts, spec.ret_decl_li);
  out.extend(ret_ts.clone());

  // Build wrapper body block.
  let mut body_ts = TokenStream::new();

  if cfg.mock {
    emit_use_rt(
      &mut body_ts,
      krate,
      &[
        "__macro_mock_block_on",
        "__macro_mock_cfg",
        "__macro_mock_driver",
      ],
      call_span,
    );
  } else if cfg.mode == ExecMode::Master {
    emit_use_rt(&mut body_ts, krate, &["__macro_run_master"], call_span);
  } else {
    let core_helper = core_helper_name(cfg.core_spec);
    emit_use_rt(
      &mut body_ts,
      krate,
      &[core_helper, "__macro_run_each"],
      call_span,
    );
  }

  // Inner async function preserving parameter declaration, return type, and original body.
  body_ts.extend([
    mk_ident("async", call_span),
    mk_ident("fn", call_span),
    mk_ident("__hio_entry", call_span),
  ]);
  let mut inner_param_ts = TokenStream::new();
  if let ParamKind::One(param_tok_li) = spec.param {
    push_raw(&mut inner_param_ts, param_tok_li);
  }
  body_ts.extend([mk_group(Delimiter::Parenthesis, inner_param_ts, call_span)]);
  body_ts.extend(ret_ts);
  push_raw(&mut body_ts, vec![spec.body]);

  if cfg.mock {
    body_ts.extend(emit_snippet(
      "let (__driver, _wake) = __macro_mock_driver(&__macro_mock_cfg()).unwrap_or_else(|err| panic!(\"hio mock driver init failed: {err}\"));",
      call_span,
    ));
    let call = if has_param {
      "__macro_mock_block_on(__driver.clone(), __hio_entry(__driver))"
    } else {
      "__macro_mock_block_on(__driver, __hio_entry())"
    };
    body_ts.extend(emit_snippet(call, call_span));
  } else {
    let core_arg = match cfg.mode {
      ExecMode::Master => emit_snippet(
        if cfg.core_spec == CoreSpec::PerfCore {
          "true"
        } else {
          "false"
        },
        call_span,
      ),
      ExecMode::Each => emit_core_spec(cfg.core_spec, call_span),
    };
    let mut call_arg_ts = TokenStream::new();
    call_arg_ts.extend(core_arg);
    call_arg_ts.extend([mk_punct(',', false, call_span)]);
    let closure = if has_param {
      "__hio_entry"
    } else {
      "|_ctx| __hio_entry()"
    };
    call_arg_ts.extend(emit_snippet(closure, call_span));

    match cfg.mode {
      ExecMode::Master => {
        body_ts.extend([
          mk_ident("__macro_run_master", call_span),
          mk_group(Delimiter::Parenthesis, call_arg_ts, call_span),
        ]);
      }
      ExecMode::Each => {
        body_ts.extend([
          mk_ident("let", call_span),
          mk_ident("__res_li", call_span),
          mk_punct('=', false, call_span),
          mk_ident("__macro_run_each", call_span),
          mk_group(Delimiter::Parenthesis, call_arg_ts, call_span),
        ]);
        let closure_ts = emit_snippet("|err| panic!(\"hio::run_each failed: {err}\")", call_span);
        body_ts.extend([
          mk_punct('.', false, call_span),
          mk_ident("unwrap_or_else", call_span),
          mk_group(Delimiter::Parenthesis, closure_ts, call_span),
          mk_punct(';', false, call_span),
        ]);
        match spec.ret_kind {
          RetKind::Unit => {
            body_ts.extend(emit_snippet("let _ = __res_li;", call_span));
          }
          RetKind::Result => {
            body_ts.extend(emit_snippet(
              "let mut __iter = __res_li.into_iter(); let __first = __iter.next().expect(\"hio::run_each returned empty result list\")?; for __res in __iter { __res?; } Ok(__first)",
              call_span,
            ));
          }
          RetKind::Other => {
            body_ts.extend(emit_snippet(
              "__res_li.into_iter().next().expect(\"hio::run_each returned empty result list\")",
              call_span,
            ));
          }
        }
      }
    }
  }

  out.extend([mk_group(Delimiter::Brace, body_ts, call_span)]);
  out
}

/// Runs an `async fn main` (or custom async entrypoint) inside a configured `hio` runtime.
///
/// Supported attributes:
/// - `core_cnt = N | "all" | "p_core"`: only applies to `mode = "each"`; `master`
///   accepts only `"p_core"` for affinity.
/// - `mode = "master" | "each"`: `each` runs one future per core, returns the
///   first core's value, and propagates the first error from any core. Only a
///   literal `Result` path enables propagation; a `Result` alias is opaque.
/// - `crate = <ident>`: rename of the `hio` facade crate.
#[proc_macro_attribute]
pub fn main(arg_ts: TokenStream, item: TokenStream) -> TokenStream {
  expand_entry(arg_ts, item, false)
}

/// Runs an `async fn` unit or integration test inside a configured `hio` or `hio_mock` runtime.
///
/// Supported attributes:
/// - `core_cnt = N | "all" | "p_core"`: only applies to `mode = "each"`; `master`
///   accepts only `"p_core"` for affinity.
/// - `mode = "master" | "each"`: `each` returns the first core's value and
///   propagates the first error from any core. Only a literal `Result` path
///   enables propagation; a `Result` alias is opaque.
/// - `mock = true | false`: `true` (or bare `mock`) uses the deterministic mock
///   driver obtained through `rt::__macro_mock_driver` instead of the platform
///   runtime, so a renamed facade crate keeps the same lookup path.
/// - `crate = <ident>`: rename of the `hio` facade crate.
#[proc_macro_attribute]
pub fn test(arg_ts: TokenStream, item: TokenStream) -> TokenStream {
  expand_entry(arg_ts, item, true)
}
