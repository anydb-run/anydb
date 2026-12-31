//! S3 bucket policy adapter backed by `iam_policy`.

use core::str::from_utf8;

use anydb_spi_tenant::AuthSession;
use iam_policy::{Decision, EvalContext, PolicyErr, PolicyLimits, compile, evaluate};
use itoa::Buffer;

use crate::{
  bucket_cfg::PublicAccessBlockConfig,
  error::{S3ErrCode, S3Error, S3Result},
};

/// Authenticated or anonymous caller context threaded through bucket policy authorization.
#[derive(Clone, Copy)]
pub(crate) struct CallerSession<'a> {
  pub(crate) session: &'a AuthSession,
  pub(crate) is_anonymous: bool,
}

impl<'a> CallerSession<'a> {
  #[must_use]
  pub(crate) const fn signed(session: &'a AuthSession) -> Self {
    Self {
      session,
      is_anonymous: false,
    }
  }

  #[must_use]
  pub(crate) const fn anonymous(session: &'a AuthSession) -> Self {
    Self {
      session,
      is_anonymous: true,
    }
  }
}

/// Evaluation inputs for a single S3 authorization check.
pub(crate) struct PolicyEvalReq<'a> {
  pub(crate) tenant_id: u64,
  pub(crate) principal_id: u64,
  pub(crate) principal_name: Option<&'a str>,
  pub(crate) is_anonymous: bool,
  pub(crate) action: &'a str,
  pub(crate) bucket: &'a str,
  pub(crate) key: Option<&'a str>,
  pub(crate) prefix: Option<&'a str>,
}

/// Outcome of evaluating a bucket policy against a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PolicyDecision {
  ExplicitDeny,
  ExplicitAllow,
  Default,
}

/// Compiled bucket policy document backed by `iam_policy::CompiledPolicy`.
pub(crate) struct CompiledPolicy {
  inner: iam_policy::CompiledPolicy,
  pub(crate) is_public: bool,
  pub(crate) needs_principal_name: bool,
  needs_principal_detail: bool,
  uses_principal_acct: bool,
  uses_userid: bool,
}

enum StrBuf<const N: usize> {
  Stack { buf: [u8; N], len: usize },
  Heap(String),
}

impl<const N: usize> StrBuf<N> {
  fn from_parts(parts: &[&str]) -> Self {
    let total_len: usize = parts.iter().map(|s| s.len()).sum();
    if total_len <= N {
      let mut buf = [0_u8; N];
      let mut pos = 0;
      for part in parts {
        let bytes = part.as_bytes();
        buf[pos..pos + bytes.len()].copy_from_slice(bytes);
        pos += bytes.len();
      }
      Self::Stack { buf, len: pos }
    } else {
      let mut out = String::with_capacity(total_len);
      for part in parts {
        out.push_str(part);
      }
      Self::Heap(out)
    }
  }

  fn as_str(&self) -> &str {
    match self {
      Self::Stack { buf, len } => from_utf8(&buf[..*len]).unwrap_or(""),
      Self::Heap(s) => s.as_str(),
    }
  }
}

struct S3EvalCtx<'a> {
  candidates: &'a [&'a str],
  acct: &'a str,
  uid: &'a str,
  uname: Option<&'a str>,
  prefix: Option<&'a str>,
}

impl EvalContext for S3EvalCtx<'_> {
  fn principal_candidates(&self) -> &[&str] {
    self.candidates
  }

  fn condition_value(&self, key: &str) -> Option<&str> {
    match key {
      "aws:principalaccount" => Some(self.acct),
      "aws:userid" => Some(self.uid),
      "aws:username" => self.uname,
      "s3:prefix" => self.prefix,
      _ => None,
    }
  }
}

fn map_policy_err(err: PolicyErr) -> S3Error {
  S3Error::new(S3ErrCode::MalformedPolicy, err.to_string())
}

fn is_canonical_u64(raw: &str) -> bool {
  let bytes = raw.as_bytes();
  if bytes.is_empty() || bytes[0] == b'0' {
    return false;
  }
  raw.parse::<u64>().is_ok()
}

/// Compiles and validates a bucket policy JSON document via `iam_policy`.
pub(crate) fn compile_bucket_policy(text: &str) -> S3Result<CompiledPolicy> {
  let inner = compile(text, PolicyLimits::default()).map_err(map_policy_err)?;
  let mut uses_principal_acct = false;
  let mut uses_userid = false;
  let mut uses_username = false;
  inner
    .validate_condition_keys(|key| {
      match key {
        "aws:principalaccount" => uses_principal_acct = true,
        "aws:userid" => uses_userid = true,
        "aws:username" => uses_username = true,
        "s3:prefix" => {}
        _ => return false,
      }
      true
    })
    .map_err(map_policy_err)?;
  let is_public = inner.is_public();
  let needs_principal_detail = inner.needs_principal_detail();
  let needs_principal_name = needs_principal_detail || uses_username;
  Ok(CompiledPolicy {
    inner,
    is_public,
    needs_principal_name,
    needs_principal_detail,
    uses_principal_acct,
    uses_userid,
  })
}

/// Evaluates compiled bucket policy statements with explicit-Deny priority and `PublicAccessBlock`.
pub(crate) fn evaluate_bucket_policy(
  policy: &CompiledPolicy,
  pab: Option<PublicAccessBlockConfig>,
  req: &PolicyEvalReq<'_>,
) -> PolicyDecision {
  let target_arn = match req.key {
    Some(key) => StrBuf::<512>::from_parts(&["arn:aws:s3:::", req.bucket, "/", key]),
    None => StrBuf::<512>::from_parts(&["arn:aws:s3:::", req.bucket]),
  };

  let mut tid_buf = Buffer::new();
  let mut uid_buf = Buffer::new();

  let need_principal = !req.is_anonymous && policy.needs_principal_detail;
  let need_tid = !req.is_anonymous && (need_principal || policy.uses_principal_acct);
  let need_uid = !req.is_anonymous && (need_principal || policy.uses_userid);

  let tid_bare = if need_tid {
    tid_buf.format(req.tenant_id)
  } else {
    ""
  };
  let uid_str = if need_uid {
    uid_buf.format(req.principal_id)
  } else {
    ""
  };

  let root_arn =
    need_principal.then(|| StrBuf::<38>::from_parts(&["arn:aws:iam::", tid_bare, ":root"]));
  let tid_prefixed = need_principal.then(|| StrBuf::<27>::from_parts(&["tenant-", tid_bare]));
  let uid_arn = need_principal
    .then(|| StrBuf::<59>::from_parts(&["arn:aws:iam::", tid_bare, ":user/", uid_str]));
  // Keep canonical numeric user IDs separate from principal names (AR111_03).
  let uname_arn = if need_principal {
    req
      .principal_name
      .filter(|name| !is_canonical_u64(name))
      .map(|name| StrBuf::<128>::from_parts(&["arn:aws:iam::", tid_bare, ":user/", name]))
  } else {
    None
  };

  let mut candidate_buf = [""; 5];
  let candidates =
    if let (Some(root), Some(prefixed), Some(user)) = (&root_arn, &tid_prefixed, &uid_arn) {
      candidate_buf[0] = root.as_str();
      candidate_buf[1] = tid_bare;
      candidate_buf[2] = prefixed.as_str();
      candidate_buf[3] = user.as_str();
      let candidate_len = if let Some(ua) = &uname_arn {
        candidate_buf[4] = ua.as_str();
        5
      } else {
        4
      };
      &candidate_buf[..candidate_len]
    } else {
      &[][..]
    };

  let (acct, uid, uname) = if req.is_anonymous {
    // Anonymous callers match only wildcard `Principal: "*"` and carry no IAM principal context.
    ("", "", None)
  } else {
    (
      if policy.uses_principal_acct {
        tid_bare
      } else {
        ""
      },
      if policy.uses_userid { uid_str } else { "" },
      req.principal_name,
    )
  };

  let ctx = S3EvalCtx {
    candidates,
    acct,
    uid,
    uname,
    prefix: req.prefix,
  };

  let restrict_public = pab.is_some_and(|cfg| cfg.restrict_public_buckets);
  match evaluate(
    &policy.inner,
    req.action,
    target_arn.as_str(),
    restrict_public,
    &ctx,
  ) {
    Decision::ExplicitDeny => PolicyDecision::ExplicitDeny,
    Decision::ExplicitAllow => PolicyDecision::ExplicitAllow,
    Decision::Default => PolicyDecision::Default,
  }
}
