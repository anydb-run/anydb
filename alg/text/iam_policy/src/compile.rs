//! Policy AST compilation and static validation.

use core::slice;

use ihash::{HashSet, HashSetExt};

use crate::{
  error::PolicyErr,
  json::{JsonVal, PolicyLimits, parse_policy_json},
  wild::WildPattern,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Effect {
  Allow,
  Deny,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PrincipalRule {
  Wildcard,
  Match(Vec<String>),
  NotMatch(Vec<String>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PatternRule {
  Include(Vec<WildPattern>),
  Exclude(Vec<WildPattern>),
  None,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CondRule {
  Equals(Vec<String>),
  NotEquals(Vec<String>),
  EqualsIgnoreCase(Vec<String>),
  NotEqualsIgnoreCase(Vec<String>),
  Like(Vec<WildPattern>),
  NotLike(Vec<WildPattern>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CondEntry {
  pub(crate) key: String,
  pub(crate) rule: CondRule,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CompiledStatement {
  pub(crate) effect: Effect,
  pub(crate) is_public_principal: bool,
  pub(crate) principal: PrincipalRule,
  pub(crate) action: PatternRule,
  pub(crate) resource: PatternRule,
  pub(crate) conditions: Vec<CondEntry>,
}

/// Compiled, immutable IAM policy document ready for repeated zero-I/O evaluation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompiledPolicy {
  is_public: bool,
  needs_principal_detail: bool,
  statements: Vec<CompiledStatement>,
}

impl CompiledPolicy {
  /// Returns `true` if any `Allow` statement targets a wildcard (`*`) or `NotPrincipal`.
  #[must_use]
  pub const fn is_public(&self) -> bool {
    self.is_public
  }

  /// Returns `true` if evaluating this policy inspects principal identifiers beyond `*`.
  #[must_use]
  pub const fn needs_principal_detail(&self) -> bool {
    self.needs_principal_detail
  }

  /// Iterates over all ASCII-lowercased `Condition` keys referenced by this policy.
  pub fn condition_keys(&self) -> impl Iterator<Item = &str> {
    self
      .statements
      .iter()
      .flat_map(|stmt| stmt.conditions.iter().map(|entry| entry.key.as_str()))
  }

  /// Rejects any `Condition` key not accepted by `is_supported`.
  pub fn validate_condition_keys(
    &self,
    mut is_supported: impl FnMut(&str) -> bool,
  ) -> Result<(), PolicyErr> {
    for key in self.condition_keys() {
      if !is_supported(key) {
        return Err(PolicyErr::UnsupportedConditionKey(key.to_owned()));
      }
    }
    Ok(())
  }

  pub(crate) fn statements(&self) -> &[CompiledStatement] {
    &self.statements
  }
}

fn compile_patterns(val: &JsonVal) -> Result<Vec<WildPattern>, PolicyErr> {
  match val {
    JsonVal::Str(s) => Ok(vec![WildPattern::compile(s)?]),
    JsonVal::Arr(items) if !items.is_empty() => {
      let mut out = Vec::with_capacity(items.len());
      for item in items {
        let JsonVal::Str(s) = item else {
          return Err(PolicyErr::InvalidSchema(
            "pattern array must contain only strings",
          ));
        };
        out.push(WildPattern::compile(s)?);
      }
      Ok(out)
    }
    JsonVal::Arr(_) => Err(PolicyErr::InvalidSchema("pattern array cannot be empty")),
    _ => Err(PolicyErr::InvalidSchema(
      "pattern field must be a string or string array",
    )),
  }
}

fn parse_cond_scalars(val: &JsonVal) -> Result<Vec<String>, PolicyErr> {
  let scalar_str = |v: &JsonVal| -> Result<String, PolicyErr> {
    match v {
      JsonVal::Str(s) | JsonVal::Num(s) => Ok(s.clone()),
      JsonVal::Bool(b) => Ok(String::from(if *b { "true" } else { "false" })),
      _ => Err(PolicyErr::InvalidSchema(
        "Condition value must be a JSON scalar",
      )),
    }
  };
  match val {
    JsonVal::Arr(items) if !items.is_empty() => items.iter().map(scalar_str).collect(),
    JsonVal::Arr(_) => Err(PolicyErr::InvalidSchema(
      "Condition value array cannot be empty",
    )),
    other => Ok(vec![scalar_str(other)?]),
  }
}

fn parse_principal_rule(
  val: &JsonVal,
  negated: bool,
) -> Result<(PrincipalRule, bool, bool), PolicyErr> {
  let mut patterns = Vec::new();
  let mut has_wildcard = false;
  let mut needs_detail = false;

  let mut push_pattern = |raw: &str| -> Result<(), PolicyErr> {
    if raw.is_empty() || raw.trim() != raw {
      return Err(PolicyErr::InvalidSchema(
        "Principal entry cannot be empty or have leading/trailing whitespace",
      ));
    }
    if raw == "*" {
      if negated {
        return Err(PolicyErr::InvalidSchema(
          "NotPrincipal cannot contain wildcard '*'",
        ));
      }
      has_wildcard = true;
    } else if raw.bytes().any(|b| matches!(b, b'*' | b'?')) {
      return Err(PolicyErr::InvalidSchema(
        "Principal cannot contain wildcard patterns other than '*'",
      ));
    } else {
      needs_detail = true;
    }
    patterns.push(raw.to_owned());
    Ok(())
  };

  match val {
    JsonVal::Str(s) => push_pattern(s)?,
    JsonVal::Arr(items) => {
      for item in items {
        let JsonVal::Str(s) = item else {
          return Err(PolicyErr::InvalidSchema(
            "Principal array must contain only strings",
          ));
        };
        push_pattern(s)?;
      }
    }
    JsonVal::Obj(fields) => {
      for (k, v) in fields {
        if k != "AWS" {
          return Err(PolicyErr::InvalidSchema("Principal object key must be AWS"));
        }
        match v {
          JsonVal::Str(s) => push_pattern(s)?,
          JsonVal::Arr(items) => {
            for item in items {
              let JsonVal::Str(s) = item else {
                return Err(PolicyErr::InvalidSchema(
                  "Principal array must contain only strings",
                ));
              };
              push_pattern(s)?;
            }
          }
          _ => {
            return Err(PolicyErr::InvalidSchema(
              "Principal AWS field must be a string or string array",
            ));
          }
        }
      }
    }
    _ => {
      return Err(PolicyErr::InvalidSchema(
        "Principal must be a string, array, or object",
      ));
    }
  }

  if patterns.is_empty() {
    return Err(PolicyErr::InvalidSchema("Principal cannot be empty"));
  }

  if negated {
    Ok((PrincipalRule::NotMatch(patterns), true, true))
  } else if has_wildcard {
    Ok((PrincipalRule::Wildcard, true, false))
  } else {
    Ok((PrincipalRule::Match(patterns), false, needs_detail))
  }
}

fn parse_conditions(val: &JsonVal) -> Result<Vec<CondEntry>, PolicyErr> {
  #[derive(Clone, Copy)]
  enum OpKind {
    Eq,
    NotEq,
    EqCi,
    NotEqCi,
    Like,
    NotLike,
  }

  let JsonVal::Obj(ops) = val else {
    return Err(PolicyErr::InvalidSchema("Condition must be a JSON object"));
  };
  if ops.is_empty() {
    return Err(PolicyErr::InvalidSchema("Condition cannot be empty"));
  }
  let mut out = Vec::new();
  for (op_name, op_val) in ops {
    let kind = match op_name.as_str() {
      "StringEquals" => OpKind::Eq,
      "StringNotEquals" => OpKind::NotEq,
      "StringEqualsIgnoreCase" => OpKind::EqCi,
      "StringNotEqualsIgnoreCase" => OpKind::NotEqCi,
      "StringLike" => OpKind::Like,
      "StringNotLike" => OpKind::NotLike,
      _ => return Err(PolicyErr::UnsupportedCondition(op_name.clone())),
    };
    let JsonVal::Obj(kvs) = op_val else {
      return Err(PolicyErr::InvalidSchema(
        "Condition operator body must be a JSON object",
      ));
    };
    if kvs.is_empty() {
      return Err(PolicyErr::InvalidSchema(
        "Condition operator body cannot be empty",
      ));
    }
    let mut seen_keys = HashSet::new();
    for (cond_key, cond_val) in kvs {
      if cond_key.trim().is_empty() {
        return Err(PolicyErr::InvalidSchema("Condition key cannot be empty"));
      }
      let lowered = cond_key.to_ascii_lowercase();
      if !seen_keys.insert(lowered.clone()) {
        return Err(PolicyErr::DuplicateKey(lowered));
      }
      let values = parse_cond_scalars(cond_val)?;
      let rule = match kind {
        OpKind::Eq => CondRule::Equals(values),
        OpKind::NotEq => CondRule::NotEquals(values),
        OpKind::EqCi => CondRule::EqualsIgnoreCase(values),
        OpKind::NotEqCi => CondRule::NotEqualsIgnoreCase(values),
        OpKind::Like => CondRule::Like(
          values
            .iter()
            .map(|s| WildPattern::compile(s))
            .collect::<Result<Vec<_>, _>>()?,
        ),
        OpKind::NotLike => CondRule::NotLike(
          values
            .iter()
            .map(|s| WildPattern::compile(s))
            .collect::<Result<Vec<_>, _>>()?,
        ),
      };
      out.push(CondEntry { key: lowered, rule });
    }
  }
  Ok(out)
}

fn compile_statement(stmt: &JsonVal) -> Result<(CompiledStatement, bool), PolicyErr> {
  let JsonVal::Obj(fields) = stmt else {
    return Err(PolicyErr::InvalidSchema(
      "Statement entry must be a JSON object",
    ));
  };

  let mut effect = None;
  let mut principal = None;
  let mut action = None;
  let mut resource = None;
  let mut conditions = Vec::new();

  for (k, v) in fields {
    match k.as_str() {
      "Effect" => match v {
        JsonVal::Str(eff) if eff == "Allow" => effect = Some(Effect::Allow),
        JsonVal::Str(eff) if eff == "Deny" => effect = Some(Effect::Deny),
        _ => {
          return Err(PolicyErr::InvalidSchema(
            "Statement Effect must be Allow or Deny",
          ));
        }
      },
      "Principal" => {
        if principal.is_some() {
          return Err(PolicyErr::InvalidSchema(
            "statement cannot specify both Principal and NotPrincipal",
          ));
        }
        principal = Some(parse_principal_rule(v, false)?);
      }
      "NotPrincipal" => {
        if principal.is_some() {
          return Err(PolicyErr::InvalidSchema(
            "statement cannot specify both Principal and NotPrincipal",
          ));
        }
        principal = Some(parse_principal_rule(v, true)?);
      }
      "Action" => {
        if action.is_some() {
          return Err(PolicyErr::InvalidSchema(
            "statement cannot specify both Action and NotAction",
          ));
        }
        action = Some(PatternRule::Include(compile_patterns(v)?));
      }
      "NotAction" => {
        if action.is_some() {
          return Err(PolicyErr::InvalidSchema(
            "statement cannot specify both Action and NotAction",
          ));
        }
        action = Some(PatternRule::Exclude(compile_patterns(v)?));
      }
      "Resource" => {
        if resource.is_some() {
          return Err(PolicyErr::InvalidSchema(
            "statement cannot specify both Resource and NotResource",
          ));
        }
        resource = Some(PatternRule::Include(compile_patterns(v)?));
      }
      "NotResource" => {
        if resource.is_some() {
          return Err(PolicyErr::InvalidSchema(
            "statement cannot specify both Resource and NotResource",
          ));
        }
        resource = Some(PatternRule::Exclude(compile_patterns(v)?));
      }
      "Condition" => conditions = parse_conditions(v)?,
      "Sid" => {}
      _ => {
        return Err(PolicyErr::InvalidSchema(
          "unknown field in policy Statement",
        ));
      }
    }
  }

  let Some(effect) = effect else {
    return Err(PolicyErr::InvalidSchema("Statement missing Effect"));
  };
  let Some((principal, is_public_principal, needs_detail)) = principal else {
    return Err(PolicyErr::InvalidSchema("Statement missing Principal"));
  };
  let Some(action) = action else {
    return Err(PolicyErr::InvalidSchema("Statement missing Action"));
  };

  Ok((
    CompiledStatement {
      effect,
      is_public_principal,
      principal,
      action,
      resource: resource.unwrap_or(PatternRule::None),
      conditions,
    },
    needs_detail,
  ))
}

/// Strictly parses, validates, and compiles a policy JSON document within `limits`.
///
/// Callers enforcing domain-specific `Condition` keys should invoke
/// [`CompiledPolicy::validate_condition_keys`] before activating the policy so
/// unsupported condition keys fail closed.
pub fn compile(json: &str, limits: PolicyLimits) -> Result<CompiledPolicy, PolicyErr> {
  let root = parse_policy_json(json, limits)?;
  let JsonVal::Obj(fields) = root else {
    return Err(PolicyErr::InvalidSchema(
      "policy root must be a JSON object",
    ));
  };
  let Some((_, stmt_val)) = fields.iter().find(|(k, _)| k == "Statement") else {
    return Err(PolicyErr::InvalidSchema("policy missing Statement field"));
  };

  let stmt_li: &[JsonVal] = match stmt_val {
    JsonVal::Obj(_) => slice::from_ref(stmt_val),
    JsonVal::Arr(stmts) => stmts.as_slice(),
    _ => {
      return Err(PolicyErr::InvalidSchema(
        "policy Statement must be an object or array",
      ));
    }
  };

  let mut statements = Vec::with_capacity(stmt_li.len());
  let mut is_public = false;
  let mut needs_principal_detail = false;
  for stmt in stmt_li {
    let (compiled, needs_detail) = compile_statement(stmt)?;
    is_public |= compiled.effect == Effect::Allow && compiled.is_public_principal;
    needs_principal_detail |= needs_detail;
    statements.push(compiled);
  }

  Ok(CompiledPolicy {
    is_public,
    needs_principal_detail,
    statements,
  })
}
