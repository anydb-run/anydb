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
