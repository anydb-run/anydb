//! Parser unit tests in a normal test binary.
//!
//! The parser is deliberately independent of `proc_macro`, so including its
//! source here runs the same tests without the dynamic standard library that a
//! proc-macro unit-test target needs at startup.

#![expect(
  dead_code,
  reason = "the parser exposes items that only the macro expansion path reads"
)]

use core::str::from_utf8;

#[path = "../src/parse/mod.rs"]
mod parse;

use parse::{
  Delim, LexTok, SpacingKind, TokKind,
  attr::{AttrCfg, CoreSpec, ExecMode, parse_attr},
  item::{ParamKind, RetKind, classify_ret, parse_fn},
};

type TestTok = LexTok<usize, ()>;

/// Minimal Rust-subset tokenizer used solely to drive unit tests outside `proc_macro`.
fn lex(src: &str) -> Vec<TestTok> {
  fn parse_group(buf: &[u8], i: &mut usize, stop: Option<u8>) -> Vec<TestTok> {
    let mut out = Vec::new();
    while *i < buf.len() {
      while *i < buf.len() && buf[*i].is_ascii_whitespace() {
        *i += 1;
      }
      if *i >= buf.len() {
        break;
      }
      if Some(buf[*i]) == stop {
        *i += 1;
        break;
      }
      let start = *i;
      let ch = buf[*i];
      match ch {
        b'(' | b'[' | b'{' => {
          *i += 1;
          let (delim, end_ch) = match ch {
            b'(' => (Delim::Paren, b')'),
            b'[' => (Delim::Bracket, b']'),
            _ => (Delim::Brace, b'}'),
          };
          let inner = parse_group(buf, i, Some(end_ch));
          out.push(LexTok {
            kind: TokKind::Group(delim, inner),
            span: start,
            raw: None,
          });
        }
        b'"' => {
          *i += 1;
          while *i < buf.len() {
            if buf[*i] == b'\\' {
              *i += 2;
              continue;
            }
            if buf[*i] == b'"' {
              *i += 1;
              break;
            }
            *i += 1;
          }
          let lit = from_utf8(&buf[start..*i]).expect("utf8");
          out.push(LexTok {
            kind: TokKind::Lit(lit.to_owned()),
            span: start,
            raw: None,
          });
        }
        c if c.is_ascii_digit() => {
          while *i < buf.len() && (buf[*i].is_ascii_alphanumeric() || buf[*i] == b'_') {
            *i += 1;
          }
          let lit = from_utf8(&buf[start..*i]).expect("utf8");
          out.push(LexTok {
            kind: TokKind::Lit(lit.to_owned()),
            span: start,
            raw: None,
          });
        }
        c if c.is_ascii_alphabetic() || c == b'_' => {
          while *i < buf.len() && (buf[*i].is_ascii_alphanumeric() || buf[*i] == b'_') {
            *i += 1;
          }
          let id = from_utf8(&buf[start..*i]).expect("utf8");
          out.push(LexTok {
            kind: TokKind::Ident(id.to_owned()),
            span: start,
            raw: None,
          });
        }
        _ => {
          *i += 1;
          let next_punct = *i < buf.len()
            && !buf[*i].is_ascii_whitespace()
            && !buf[*i].is_ascii_alphanumeric()
            && !matches!(buf[*i], b'(' | b')' | b'[' | b']' | b'{' | b'}' | b'"');
          let spacing = if next_punct {
            SpacingKind::Joint
          } else {
            SpacingKind::Alone
          };
          out.push(LexTok {
            kind: TokKind::Punct(ch as char, spacing),
            span: start,
            raw: None,
          });
        }
      }
    }
    out
  }
  let mut i = 0;
  parse_group(src.as_bytes(), &mut i, None)
}

#[test]
fn parse_valid_attr_variant() {
  assert_eq!(
    parse_attr(&lex(""), false).expect("empty"),
    AttrCfg::default()
  );
  assert_eq!(
    parse_attr(&lex(r#"core_cnt = 4, mode = "each""#), false).expect("each 4"),
    AttrCfg {
      core_spec: CoreSpec::Count(4),
      mode: ExecMode::Each,
      mock: false,
      crate_name: None,
    }
  );
  assert_eq!(
    parse_attr(&lex(r#"core_cnt = "all", mode = "each""#), false).expect("all"),
    AttrCfg {
      core_spec: CoreSpec::All,
      mode: ExecMode::Each,
      mock: false,
      crate_name: None,
    }
  );
  assert_eq!(
    parse_attr(&lex(r#"core_cnt = "p_core", mode = "master""#), false).expect("p_core"),
    AttrCfg {
      core_spec: CoreSpec::PerfCore,
      mode: ExecMode::Master,
      mock: false,
      crate_name: None,
    }
  );
  assert_eq!(
    parse_attr(&lex("mock = true"), true).expect("mock test"),
    AttrCfg {
      core_spec: CoreSpec::Default,
      mode: ExecMode::Master,
      mock: true,
      crate_name: None,
    }
  );
  assert!(parse_attr(&lex("mock"), true).expect("bare mock").mock);
  assert_eq!(
    parse_attr(&lex(r#"mock = false, mode = "each", core_cnt = 2"#), true)
      .expect("explicit mock off")
      .core_spec,
    CoreSpec::Count(2)
  );
  assert_eq!(
    parse_attr(&lex("crate = hio_alt"), false)
      .expect("renamed crate")
      .crate_name
      .as_deref(),
    Some("hio_alt")
  );
  for (src, want) in [
    (r#"mode = "each", core_cnt = 4usize"#, CoreSpec::Count(4)),
    (r#"mode = "each", core_cnt = 0x4"#, CoreSpec::Count(4)),
    (r#"mode = "each", core_cnt = 0b100"#, CoreSpec::Count(4)),
    (r#"mode = "each", core_cnt = 1_000"#, CoreSpec::Count(1_000)),
  ] {
    assert_eq!(
      parse_attr(&lex(src), false)
        .expect("numeric core_cnt")
        .core_spec,
      want
    );
  }
}

#[test]
fn parse_invalid_attr_reports_exact_span() {
  let err = parse_attr(&lex("core_cnt = 0"), false).expect_err("zero core_cnt");
  assert!(err.msg.contains("greater than 0"));
  assert_eq!(err.span, 11);

  let err = parse_attr(&lex("mock = true"), false).expect_err("mock on main");
  assert!(err.msg.contains("only supported on `#[hio::test]`"));
  assert_eq!(err.span, 0);

  let err = parse_attr(&lex(r#"mock = true, mode = "each""#), true).expect_err("mock + each");
  assert!(err.msg.contains("cannot be combined"));

  let err = parse_attr(&lex("threads = 2"), true).expect_err("unknown attr");
  assert!(err.msg.contains("unknown attribute `threads`"));
  assert_eq!(err.span, 0);

  let err = parse_attr(&lex(r#"mode = "worker""#), false).expect_err("bad mode");
  assert!(err.msg.contains("invalid `mode`"));
  assert_eq!(err.span, 7);

  let err = parse_attr(&lex("core_cnt = 4"), false).expect_err("master count");
  assert!(err.msg.contains("only applies to `mode = \"each\"`"));
  assert_eq!(err.span, 0);
}

#[test]
fn parse_fn_preserves_signature_and_rejects_sync() {
  let ok = parse_fn(
    &lex("#[allow(unused)] pub async fn demo(_ctx: hio::CoreCtx) -> io::Result<()> { Ok(()) }"),
    "#[hio::main]",
    0,
  )
  .expect("valid async fn");
  assert_eq!(ok.attr_li.len(), 1);
  assert_eq!(ok.vis_li.len(), 1);
  assert!(matches!(ok.param, ParamKind::One(_)));
  assert_eq!(ok.ret_kind, RetKind::Result);

  let err = parse_fn(&lex("fn sync_main() {}"), "#[hio::main]", 0)
    .err()
    .expect("sync fn");
  assert!(err.msg.contains("requires the `async` keyword"));
  assert_eq!(err.span, 0);

  let err = parse_fn(&lex("async fn two(a: u8, b: u8) {}"), "#[hio::test]", 0)
    .err()
    .expect("two parameters are rejected");
  assert!(err.msg.contains("at most one"));
  assert_eq!(err.span, 20);

  let err = parse_fn::<usize, ()>(&[], "#[hio::main]", 7)
    .err()
    .expect("empty item");
  assert_eq!(err.span, 7);
}

#[test]
fn classify_ret_handles_leading_colon_and_parentheses() {
  for src in [
    "Result<(), E>",
    "Result::<(), E>",
    "::std::result::Result::<(), E>",
    "(Result::<Vec<usize>, Result<(), E>>)",
  ] {
    assert_eq!(classify_ret(&lex(src)), RetKind::Result, "{src}");
  }
  assert_eq!(
    classify_ret(&lex("::std::result::Result<(), E>")),
    RetKind::Result
  );
  assert_eq!(classify_ret(&lex("(Result<(), E>)")), RetKind::Result);
  assert_eq!(
    classify_ret(&lex("((Result<(), E>))")),
    RetKind::Result,
    "nested parentheses around one result type still classify as a result"
  );
  assert_eq!(
    classify_ret(&lex("Result<(), fn() -> ()>")),
    RetKind::Result,
    "a function-pointer arrow must not close the generic list"
  );
  assert_eq!(
    classify_ret(&lex("Result<(), Vec<u8>>")),
    RetKind::Result,
    "nested angle brackets must stay balanced"
  );
  assert_eq!(
    classify_ret(&lex("Result<(), Result<(), E>>")),
    RetKind::Result
  );
  assert_eq!(classify_ret(&lex("()")), RetKind::Unit);
  assert_eq!(classify_ret(&lex("usize")), RetKind::Other);
}

/// Only a whole `...::Result` path aggregates; a tuple whose first element is
/// a result, a one-element tuple, and an associated type projection do not.
#[test]
fn classify_ret_rejects_tuple_and_assoc_projection() {
  for src in [
    "(Result<(), E>, usize)",
    "(Result<(), E>,)",
    "(Result<(), E>, ())",
    "Result<A, B>::Assoc",
    "Result::<A, B>::Assoc",
    "(Result::<A, B>,)",
    "<Result<A, B> as Trait>::Assoc",
  ] {
    assert_eq!(classify_ret(&lex(src)), RetKind::Other, "{src}");
  }
  assert_eq!(classify_ret(&lex("Result<()>")), RetKind::Result);
}

#[test]
fn parse_raw_str_lit_rejects_suffix_inside_multibyte_char() {
  // A suffixed literal is one `Literal` token inside a proc-macro attribute;
  // its suffix may place the closing-quote offset inside a UTF-8 character.
  for raw in [r###"r#"each"#中"###, r#"r"all"中"#] {
    let tok_li: [TestTok; 3] = [
      LexTok {
        kind: TokKind::Ident("mode".to_owned()),
        span: 0,
        raw: None,
      },
      LexTok {
        kind: TokKind::Punct('=', SpacingKind::Alone),
        span: 5,
        raw: None,
      },
      LexTok {
        kind: TokKind::Lit(raw.to_owned()),
        span: 7,
        raw: None,
      },
    ];
    let err = parse_attr(&tok_li, false).expect_err("suffixed raw literal");
    assert!(err.msg.contains("string literal"));
    assert_eq!(err.span, 7);
  }
}
