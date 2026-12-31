//! Regression tests for AR102_02 and AR102_03 security and complexity invariants.

use iam_policy::{
  Decision, EvalContext, JsonVal, PolicyErr, PolicyLimits, compile, evaluate, parse_json,
};

struct EmptyCtx;

impl EvalContext for EmptyCtx {
  fn principal_candidates(&self) -> &[&str] {
    &[]
  }

  fn condition_value(&self, _key: &str) -> Option<&str> {
    None
  }
}

#[test]
fn rejects_case_folded_duplicate_condition_keys_while_allowing_cross_op_reuse()
-> Result<(), PolicyErr> {
  // Same key differing only in ASCII case within one operator must fail closed as DuplicateKey.
  let dup_deny = r#"{
    "Statement": [
      {
        "Effect": "Deny",
        "Principal": "*",
        "Action": "s3:*",
        "Resource": "*",
        "Condition": {
          "StringEquals": {
            "aws:PrincipalAccount": "1",
            "AWS:principalaccount": "2"
          }
        }
      }
    ]
  }"#;
  assert_eq!(
    compile(dup_deny, PolicyLimits::default()),
    Err(PolicyErr::DuplicateKey(String::from(
      "aws:principalaccount"
    )))
  );

  // Reusing the same key across distinct operators (e.g. StringLike + StringNotLike) remains valid.
  let cross_op = r#"{
    "Statement": [
      {
        "Sid": "CrossOpConditionReuse",
        "Effect": "Allow",
        "Principal": "*",
        "Action": "s3:ListBucket",
        "Resource": "arn:aws:s3:::b",
        "Condition": {
          "StringLike": { "S3:Prefix": "logs/*" },
          "StringNotLike": { "s3:prefix": "logs/secret/*" }
        }
      }
    ]
  }"#;
  let pol = compile(cross_op, PolicyLimits::default())?;
  assert!(pol.is_public());
  Ok(())
}

#[test]
fn rejects_unknown_statement_fields_empty_rules_and_whitespace_principals() -> Result<(), PolicyErr>
{
  for bad_doc in [
    // Unknown / misspelled statement fields must fail closed instead of stripping restrictions.
    r#"{"Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:*","Resource":"*","Condtion":{"StringEquals":{"k":"1"}}}]}"#,
    r#"{"Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:*","Resource":"*","NotCond":{"StringEquals":{"k":"1"}}}]}"#,
    r#"{"Statement":[{"Effect":"Allow","Principals":"*","Principal":"*","Action":"s3:*","Resource":"*"}]}"#,
    r#"{"Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:*","Resources":"*"}]}"#,
    // Principal object only accepts "AWS", never "*".
    r#"{"Statement":[{"Effect":"Allow","Principal":{"*":"123"},"Action":"s3:*","Resource":"*"}]}"#,
    r#"{"Statement":[{"Effect":"Allow","Principal":{"*":"*"},"Action":"s3:*","Resource":"*"}]}"#,
    // Leading/trailing whitespace in Principal entries must be rejected instead of trimmed.
    r#"{"Statement":[{"Effect":"Allow","Principal":" * ","Action":"s3:*","Resource":"*"}]}"#,
    r#"{"Statement":[{"Effect":"Allow","Principal":" 10 ","Action":"s3:*","Resource":"*"}]}"#,
    r#"{"Statement":[{"Effect":"Allow","Principal":{"AWS":" 10 "},"Action":"s3:*","Resource":"*"}]}"#,
    r#"{"Statement":[{"Effect":"Allow","Principal":{"AWS":"\t*"},"Action":"s3:*","Resource":"*"}]}"#,
    // Empty Action / NotAction / Resource / NotResource arrays must be rejected.
    r#"{"Statement":[{"Effect":"Allow","Principal":"*","Action":[],"Resource":"*"}]}"#,
    r#"{"Statement":[{"Effect":"Allow","Principal":"*","NotAction":[],"Resource":"*"}]}"#,
    r#"{"Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:*","Resource":[]}]}"#,
    r#"{"Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:*","NotResource":[]}]}"#,
    // Empty Condition object or operator body must be rejected.
    r#"{"Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:*","Resource":"*","Condition":{}}]}"#,
    r#"{"Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:*","Resource":"*","Condition":{"StringEquals":{}}}]}"#,
  ] {
    assert!(
      matches!(
        compile(bad_doc, PolicyLimits::default()),
        Err(PolicyErr::InvalidSchema(_))
      ),
      "expected InvalidSchema for {bad_doc:?}"
    );
  }

  // Optional "Sid" metadata remains accepted.
  let with_sid = r#"{"Version":"2012-10-17","Statement":[{"Sid":"AllowRead","Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"}]}"#;
  let pol = compile(with_sid, PolicyLimits::default())?;
  assert_eq!(
    evaluate(&pol, "s3:GetObject", "arn:aws:s3:::b/k", false, &EmptyCtx),
    Decision::ExplicitAllow
  );
  Ok(())
}

#[test]
fn collapses_consecutive_stars_bounds_wildcard_count_and_parses_long_strings_linearly()
-> Result<(), PolicyErr> {
  // Consecutive '*' runs collapse to one '*' and still count as a single wildcard segment.
  let many_stars = "*".repeat(100);
  let collapsed_doc = format!(
    r#"{{"Statement":[{{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/{many_stars}/a***b"}}]}}"#
  );
  let pol = compile(&collapsed_doc, PolicyLimits::default())?;
  assert_eq!(
    evaluate(
      &pol,
      "s3:GetObject",
      "arn:aws:s3:::b/dir/sub/axxxb",
      false,
      &EmptyCtx
    ),
    Decision::ExplicitAllow
  );
  assert_eq!(
    evaluate(
      &pol,
      "s3:GetObject",
      "arn:aws:s3:::b/dir/sub/axxxc",
      false,
      &EmptyCtx
    ),
    Decision::Default
  );

  // Over 32 distinct '*' segments must be rejected at compile time to bound backtracking.
  let too_many_segments = "*a".repeat(33);
  let bad_wild = format!(
    r#"{{"Statement":[{{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"{too_many_segments}"}}]}}"#
  );
  assert!(matches!(
    compile(&bad_wild, PolicyLimits::default()),
    Err(PolicyErr::InvalidSchema(_))
  ));

  // Large UTF-8 string near 20 KiB parses cleanly in linear time.
  let prefix = r#"{"Statement":[{"Sid":""#;
  let suffix = r#"","Effect":"Deny","Principal":"*","Action":"s3:*","Resource":"*"}]}"#;
  let fill_len = (20 * 1024 - prefix.len() - suffix.len()) / "中".len();
  let mut large_doc = String::with_capacity(20 * 1024);
  large_doc.push_str(prefix);
  for _ in 0..fill_len {
    large_doc.push('中');
  }
  large_doc.push_str(suffix);
  let large_pol = compile(&large_doc, PolicyLimits::default())?;
  assert_eq!(
    evaluate(
      &large_pol,
      "s3:GetObject",
      "arn:aws:s3:::b/k",
      false,
      &EmptyCtx
    ),
    Decision::ExplicitDeny
  );
  Ok(())
}

#[test]
fn parse_json_enforces_duplicate_keys_depth_bytes_controls_and_surrogates() -> Result<(), PolicyErr>
{
  let parsed = parse_json(
    r#"{"ok":true,"empty":null,"arr":[1,-2.5,"hi\uD83D\uDE00"]}"#,
    PolicyLimits::default(),
  )?;
  assert_eq!(
    parsed,
    JsonVal::Obj(vec![
      (String::from("ok"), JsonVal::Bool(true)),
      (String::from("empty"), JsonVal::Null),
      (
        String::from("arr"),
        JsonVal::Arr(vec![
          JsonVal::Num(String::from("1")),
          JsonVal::Num(String::from("-2.5")),
          JsonVal::Str(String::from("hi😀")),
        ]),
      ),
    ])
  );

  // Duplicate keys (both root and nested) are rejected.
  assert_eq!(
    parse_json(r#"{"a":1,"a":2}"#, PolicyLimits::default()),
    Err(PolicyErr::DuplicateKey(String::from("a")))
  );
  assert_eq!(
    parse_json(r#"{"outer":{"k":1,"k":true}}"#, PolicyLimits::default()),
    Err(PolicyErr::DuplicateKey(String::from("k")))
  );

  // Nesting depth limit is enforced for both objects and arrays.
  let lim = PolicyLimits {
    max_bytes: 1024,
    max_depth: 2,
  };
  assert!(parse_json(r#"{"a":[1]}"#, lim).is_ok());
  assert_eq!(
    parse_json(r#"{"a":[[1]]}"#, lim),
    Err(PolicyErr::DepthExceeded { max_depth: 2 })
  );
  assert_eq!(
    parse_json(r#"{"a":{"b":{}}}"#, lim),
    Err(PolicyErr::DepthExceeded { max_depth: 2 })
  );

  // Byte length limit is enforced.
  let small_lim = PolicyLimits {
    max_bytes: 4,
    max_depth: 8,
  };
  assert_eq!(
    parse_json(r#"{"a":1}"#, small_lim),
    Err(PolicyErr::TooLarge {
      len: 7,
      max_bytes: 4,
    })
  );

  // Unescaped control characters, unpaired UTF-16 surrogates, and trailing data are rejected.
  for bad in [
    "{\"a\":\"line1\nline2\"}",
    "{\"a\":\"tab\there\"}",
    "{\"a\":\"nul\x00here\"}",
    "{\"a\":\"\x1f\"}",
    r#"{"a":"\uD800"}"#,
    r#"{"a":"\uDC00"}"#,
    r#"{"a":"\uD800\u0041"}"#,
    r#"{"a":"\uD800abc"}"#,
    r#"{"a":"\u12"}"#,
    r#"{"a":1} trailing"#,
  ] {
    assert!(
      matches!(
        parse_json(bad, PolicyLimits::default()),
        Err(PolicyErr::JsonSyntax(_))
      ),
      "expected JsonSyntax for {bad:?}"
    );
  }
  Ok(())
}
