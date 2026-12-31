[![crates.io](https://img.shields.io/crates/v/iam_policy.svg)](https://crates.io/crates/iam_policy) [![docs.rs](https://img.shields.io/docsrs/iam_policy)](https://docs.rs/iam_policy) [![license](https://img.shields.io/badge/license-MulanPSL--2.0-blue.svg)](https://license.coscl.org/MulanPSL2)

# iam_policy

Zero-I/O AWS IAM and S3 bucket policy JSON compiler and evaluator.

- [Features](#features)
- [Usage](#usage)
- [API](#api)

## Features

- Strict JSON parser enforcing configurable `PolicyLimits` (`max_bytes`, `max_depth`), rejecting duplicate object keys via `ihash::HashSet`, unescaped control characters, invalid escapes, and trailing data
- Fail-closed statement compiler supporting `Sid`, `Effect` (`Allow` / `Deny`), `Principal` / `NotPrincipal`, `Action` / `NotAction`, `Resource` / `NotResource`, and `Condition` operators (`StringEquals`, `StringNotEquals`, `StringEqualsIgnoreCase`, `StringNotEqualsIgnoreCase`, `StringLike`, `StringNotLike`), rejecting unknown statement fields, empty arrays/conditions, and case-folded duplicate condition keys
- Wildcard matching (`*` and `?`) backed by `byte_wild::like_match_with` with ASCII case-folding on actions, literal escaping of non-IAM pattern characters (`%`, `_`, `\`, `[`), consecutive `*` collapsing, and a 32-segment `*` cap bounding worst-case matching at `O(|pattern| * |text|)`
- Static `EvalContext` evaluation trait with explicit-`Deny` precedence and optional `restrict_public` suppression of public `Allow` statements

## Usage

```rust
use iam_policy::{Decision, EvalContext, PolicyErr, PolicyLimits, compile, evaluate};

struct ReqCtx<'a> {
  principals: &'a [&'a str],
  username: Option<&'a str>,
  prefix: Option<&'a str>,
}

impl EvalContext for ReqCtx<'_> {
  fn principal_candidates(&self) -> &[&str] {
    self.principals
  }

  fn condition_value(&self, key: &str) -> Option<&str> {
    match key {
      "aws:username" => self.username,
      "s3:prefix" => self.prefix,
      _ => None,
    }
  }
}

fn main() -> Result<(), PolicyErr> {
  let doc = r#"{
    "Version": "2012-10-17",
    "Statement": [
      {
        "Effect": "Allow",
        "Principal": "*",
        "Action": "s3:GetObject",
        "Resource": "arn:aws:s3:::docs/public/*",
        "Condition": {
          "StringLike": { "s3:prefix": "public/*" }
        }
      },
      {
        "Effect": "Deny",
        "Principal": { "AWS": "arn:aws:iam::100:user/alice" },
        "Action": "s3:*",
        "Resource": "arn:aws:s3:::docs/public/secret/*"
      }
    ]
  }"#;

  let policy = compile(doc, PolicyLimits::default())?;
  assert!(policy.is_public());
  assert!(policy.needs_principal_detail());

  let alice = ReqCtx {
    principals: &["arn:aws:iam::100:user/alice", "alice"],
    username: Some("alice"),
    prefix: Some("public/guide.md"),
  };

  assert_eq!(
    evaluate(
      &policy,
      "s3:getobject",
      "arn:aws:s3:::docs/public/guide.md",
      false,
      &alice,
    ),
    Decision::ExplicitAllow
  );

  // Public Allow is suppressed when restrict_public is enabled.
  assert_eq!(
    evaluate(
      &policy,
      "s3:GetObject",
      "arn:aws:s3:::docs/public/guide.md",
      true,
      &alice,
    ),
    Decision::Default
  );

  // Explicit Deny overrides Allow regardless of restrict_public.
  assert_eq!(
    evaluate(
      &policy,
      "s3:GetObject",
      "arn:aws:s3:::docs/public/secret/key.txt",
      false,
      &alice,
    ),
    Decision::ExplicitDeny
  );

  Ok(())
}
```

## API

- `PolicyLimits`: bounded byte size and nesting depth settings (`Default`: `20 * 1024` bytes, depth `32`)
- `PolicyErr`: structured compile error (`TooLarge`, `DepthExceeded`, `JsonSyntax`, `DuplicateKey`, `InvalidSchema`, `UnsupportedCondition`, `UnsupportedConditionKey`)
- `CompiledPolicy`: compiled immutable policy exposing `is_public()`, `needs_principal_detail()`, `condition_keys()`, and `validate_condition_keys(...)`
- `EvalContext`: zero-`dyn` trait providing principal candidate slices and ASCII-lowercased condition key lookups
- `Decision`: `ExplicitDeny`, `ExplicitAllow`, `Default`
- `compile(json: &str, limits: PolicyLimits) -> Result<CompiledPolicy, PolicyErr>`
- `evaluate(policy: &CompiledPolicy, action: &str, resource: &str, restrict_public: bool, ctx: &impl EvalContext) -> Decision`
