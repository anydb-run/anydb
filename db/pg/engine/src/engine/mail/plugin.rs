//! Built-in `anydb_mail` `PgPlugin` exposing `anydb.mail_*` control-plane SQL functions.

use std::{borrow::Cow, rc::Rc};

use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginHost, PluginManifest, PluginResult,
  PluginSetBuf, PluginVolatility,
};
use anydb_spi_type::{Datum, OwnedDatum, SqlType};

use super::{
  BindModeArg, EngineMail, MailOp, MailResult, MatchKindArg, QuotaGroupArg, RouteActionArg,
};
use crate::engine::control_gate::{datum_i64, jsonb_result};

const MANIFEST: PluginManifest = PluginManifest {
  name: Cow::Borrowed("anydb_mail"),
  default_version: Cow::Borrowed("1.0"),
  comment: Cow::Borrowed("Multi-tenant cloud mail control plane"),
  relocatable: false,
  superuser: false,
  schema: Some(Cow::Borrowed("anydb")),
  require_li: Cow::Borrowed(&[]),
  module_pathname: Some(Cow::Borrowed("$libdir/anydb_mail")),
  feature_name: None,
};

const fn volatile_json(name: &'static str, arg_ty_li: &'static [SqlType]) -> SpiPluginFuncDef {
  SpiPluginFuncDef::static_scalar(name, arg_ty_li, SqlType::Jsonb)
    .with_volatility(PluginVolatility::Volatile)
    .with_strict(false)
}

/// All `anydb.mail_*` control-plane SQL function overloads.
pub(crate) const MAIL_FUNC_LI: &[SpiPluginFuncDef] = &[
  volatile_json("mail_enable", &[]),
  volatile_json("mail_enable", &[SqlType::Text]),
  volatile_json("mail_enable", &[SqlType::Int8, SqlType::Text]),
  volatile_json("mail_domain_bind", &[SqlType::Text]),
  volatile_json("mail_domain_bind", &[SqlType::Text, SqlType::Text]),
  volatile_json(
    "mail_domain_bind",
    &[SqlType::Text, SqlType::Text, SqlType::Text],
  ),
  volatile_json(
    "mail_domain_bind",
    &[SqlType::Text, SqlType::Text, SqlType::Int8],
  ),
  volatile_json(
    "mail_domain_bind",
    &[SqlType::Text, SqlType::Int4, SqlType::Int8],
  ),
  volatile_json("mail_domain_verify", &[SqlType::Text]),
  volatile_json("mail_domain_mode_set", &[SqlType::Text, SqlType::Text]),
  volatile_json("mail_domain_mode_set", &[SqlType::Text, SqlType::Int4]),
  volatile_json("mail_forward_dest_set", &[SqlType::Text]),
  volatile_json("mail_forward_dest_set", &[SqlType::Text, SqlType::Bool]),
  volatile_json("mail_forward_dest_verify", &[SqlType::Text, SqlType::Text]),
  volatile_json("mail_forward_dest_resend", &[SqlType::Text]),
  volatile_json("mail_forward_dest_rm", &[SqlType::Text]),
  volatile_json("mail_forward_dest_rm", &[SqlType::Text, SqlType::Bool]),
  volatile_json(
    "mail_route_set",
    &[
      SqlType::Text,
      SqlType::Int4,
      SqlType::Text,
      SqlType::Text,
      SqlType::Text,
      SqlType::Text,
    ],
  ),
  volatile_json(
    "mail_route_set",
    &[
      SqlType::Text,
      SqlType::Int4,
      SqlType::Int4,
      SqlType::Text,
      SqlType::Int4,
      SqlType::Text,
    ],
  ),
  volatile_json(
    "mail_quota_group_set",
    &[SqlType::Text, SqlType::Int4, SqlType::Int4, SqlType::Int4],
  ),
  volatile_json(
    "mail_quota_group_set",
    &[
      SqlType::Text,
      SqlType::Int4,
      SqlType::Int8,
      SqlType::Int4,
      SqlType::Int4,
    ],
  ),
  volatile_json(
    "mail_quota_group_set",
    &[
      SqlType::Text,
      SqlType::Int4,
      SqlType::Int8,
      SqlType::Int4,
      SqlType::Int4,
      SqlType::Int4,
    ],
  ),
  volatile_json("mail_quota_group_assign", &[SqlType::Text, SqlType::Text]),
  volatile_json(
    "mail_quota_group_assign",
    &[SqlType::Int4, SqlType::Int8, SqlType::Text],
  ),
  volatile_json(
    "mail_quota_group_assign",
    &[SqlType::Int4, SqlType::Int8, SqlType::Int8],
  ),
  volatile_json(
    "mail_account_set",
    &[
      SqlType::Text,
      SqlType::Text,
      SqlType::Text,
      SqlType::Bool,
      SqlType::Bool,
      SqlType::Bool,
    ],
  ),
  volatile_json("mail_dkim_ensure", &[SqlType::Text]),
  volatile_json("mail_dkim_ensure", &[SqlType::Text, SqlType::Bool]),
];

/// Declared parameter names for `anydb.mail_*` control-plane functions supporting named notation.
pub(crate) fn mail_func_arg_names(name: &str, arg_cnt: usize) -> Option<Vec<String>> {
  let slice: &[&str] = match (name.to_ascii_lowercase().as_str(), arg_cnt) {
    ("mail_enable", 1) => &["default_quota_group"],
    ("mail_enable", 2) => &["tenant_id", "default_quota_group"],
    ("mail_domain_bind", 1) => &["domain"],
    ("mail_domain_bind", 2) => &["domain", "mode"],
    ("mail_domain_bind", 3) => &["domain", "mode", "quota_group"],
    ("mail_domain_verify", 1) => &["domain"],
    ("mail_domain_mode_set", 2) => &["domain", "mode"],
    ("mail_forward_dest_set", 1) => &["email"],
    ("mail_forward_dest_set", 2) => &["email", "pre_verified"],
    ("mail_forward_dest_verify", 2) => &["email", "token"],
    ("mail_forward_dest_resend", 1) => &["email"],
    ("mail_forward_dest_rm", 1) => &["email"],
    ("mail_forward_dest_rm", 2) => &["email", "cascade"],
    ("mail_route_set", 6) => &[
      "domain",
      "priority",
      "match_kind",
      "pattern",
      "action",
      "target",
    ],
    ("mail_quota_group_set", 4) => &[
      "group_name",
      "daily_send_limit",
      "burst_per_min",
      "daily_forward_limit",
    ],
    ("mail_quota_group_set", 5) => &[
      "group_name",
      "daily_send_limit",
      "daily_send_byte_limit",
      "daily_forward_limit",
      "burst_per_min",
    ],
    ("mail_quota_group_set", 6) => &[
      "group_name",
      "daily_send_limit",
      "daily_send_byte_limit",
      "daily_forward_limit",
      "burst_per_min",
      "reset_tz_offset_min",
    ],
    ("mail_quota_group_assign", 2) => &["target", "quota_group"],
    ("mail_quota_group_assign", 3) => &["member_kind", "member_id", "quota_group"],
    ("mail_account_set", 6) => &[
      "domain",
      "local_part",
      "password",
      "send_enabled",
      "recv_enabled",
      "enabled",
    ],
    ("mail_dkim_ensure", 1) => &["domain"],
    ("mail_dkim_ensure", 2) => &["domain", "include_warmup"],
    _ => return None,
  };
  Some(slice.iter().map(|s| (*s).to_owned()).collect())
}

pub(crate) trait MailSqlBackend {
  fn eval_op(&self, op: MailOp) -> MailResult<String>;
}

impl<B: anydb_spi_kv::KvStore + Clone + 'static> MailSqlBackend for EngineMail<B> {
  fn eval_op(&self, op: MailOp) -> MailResult<String> {
    self.stage_or_replay(op)
  }
}

/// Built-in `anydb_mail` control-plane extension plugin.
#[derive(Clone)]
pub(crate) struct MailControlPlugin {
  backend: Rc<dyn MailSqlBackend>,
}

impl MailControlPlugin {
  pub(crate) fn from_backend<B: MailSqlBackend + 'static>(backend: B) -> Self {
    Self {
      backend: Rc::new(backend),
    }
  }

  fn dispatch(&self, op: MailOp) -> PluginResult<OwnedDatum> {
    jsonb_result(self.backend.eval_op(op), |err| (err.sqlstate, err.message))
  }
}

impl PgPlugin for MailControlPlugin {
  fn manifest(&self) -> &PluginManifest {
    &MANIFEST
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    MAIL_FUNC_LI
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    _host: &mut H,
  ) -> PluginResult<OwnedDatum> {
    let op = match name.to_ascii_lowercase().as_str() {
      "mail_enable" => parse_enable_service(arg_li)?,
      "mail_domain_bind" => parse_bind_domain(arg_li)?,
      "mail_domain_verify" => {
        if arg_li.len() != 1 {
          return Err(PluginErr::arity_mismatch(1, arg_li.len()));
        }
        MailOp::VerifyDomain {
          domain: req_text(arg_li[0], "domain")?,
        }
      }
      "mail_domain_mode_set" => {
        if arg_li.len() != 2 {
          return Err(PluginErr::arity_mismatch(2, arg_li.len()));
        }
        MailOp::SetDomainMode {
          domain: req_text(arg_li[0], "domain")?,
          mode: parse_bind_mode_arg(arg_li[1])?,
        }
      }
      "mail_forward_dest_set" => parse_add_forward_dest(arg_li)?,
      "mail_forward_dest_verify" => {
        if arg_li.len() != 2 {
          return Err(PluginErr::arity_mismatch(2, arg_li.len()));
        }
        MailOp::VerifyForwardDest {
          email: req_text(arg_li[0], "email")?,
          token: req_text(arg_li[1], "token")?,
        }
      }
      "mail_forward_dest_resend" => {
        if arg_li.len() != 1 {
          return Err(PluginErr::arity_mismatch(1, arg_li.len()));
        }
        MailOp::ResendForwardVerify {
          email: req_text(arg_li[0], "email")?,
        }
      }
      "mail_forward_dest_rm" => match arg_li {
        [email] => MailOp::RemoveForwardDest {
          email: req_text(*email, "email")?,
          cascade: false,
        },
        [email, cascade] => MailOp::RemoveForwardDest {
          email: req_text(*email, "email")?,
          cascade: opt_bool(*cascade, "cascade")?.unwrap_or(false),
        },
        _ => return Err(PluginErr::arity_mismatch(1, arg_li.len())),
      },
      "mail_route_set" => parse_set_route(arg_li)?,
      "mail_quota_group_set" => parse_upsert_quota_group(arg_li)?,
      "mail_quota_group_assign" => parse_assign_quota_group(arg_li)?,
      "mail_account_set" => parse_upsert_account(arg_li)?,
      "mail_dkim_ensure" => parse_ensure_dkim(arg_li)?,
      _ => {
        return Err(PluginErr::diag(
          "42883",
          format!("anydb function `{name}` is not implemented"),
        ));
      }
    };
    self.dispatch(op)
  }

  fn invoke_set<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
    _out: &mut PluginSetBuf,
  ) -> PluginResult<()> {
    Err(PluginErr::diag(
      "42883",
      format!("anydb function `{name}` is not set-returning"),
    ))
  }
}

fn invalid_param(msg: impl Into<Box<str>>) -> PluginErr {
  PluginErr::diag("22023", msg)
}

fn req_text(datum: Datum<'_>, label: &str) -> PluginResult<String> {
  match datum {
    Datum::Null => Err(invalid_param(format!("{label} cannot be NULL"))),
    Datum::Text(v) => Ok(v.to_owned()),
    _ => Err(invalid_param(format!("{label} must be text"))),
  }
}

fn opt_text(datum: Datum<'_>, label: &str) -> PluginResult<Option<String>> {
  match datum {
    Datum::Null => Ok(None),
    Datum::Text(v) => Ok(Some(v.to_owned())),
    _ => Err(invalid_param(format!("{label} must be text or NULL"))),
  }
}

fn opt_bool(datum: Datum<'_>, label: &str) -> PluginResult<Option<bool>> {
  match datum {
    Datum::Null => Ok(None),
    Datum::Bool(v) => Ok(Some(v)),
    _ => Err(invalid_param(format!("{label} must be boolean or NULL"))),
  }
}

fn req_bool(datum: Datum<'_>, label: &str) -> PluginResult<bool> {
  opt_bool(datum, label)?.ok_or_else(|| invalid_param(format!("{label} cannot be NULL")))
}

fn req_i32(datum: Datum<'_>, label: &str) -> PluginResult<i32> {
  let raw = datum_i64(datum).ok_or_else(|| invalid_param(format!("{label} must be integer")))?;
  i32::try_from(raw).map_err(|_| invalid_param(format!("{label} out of int4 range")))
}

fn req_i64(datum: Datum<'_>, label: &str) -> PluginResult<i64> {
  datum_i64(datum).ok_or_else(|| invalid_param(format!("{label} must be bigint")))
}

fn parse_enable_service(arg_li: &[Datum<'_>]) -> PluginResult<MailOp> {
  match arg_li {
    [] => Ok(MailOp::EnableService {
      target_tenant_id: None,
      default_quota_group: None,
    }),
    [group] => Ok(MailOp::EnableService {
      target_tenant_id: None,
      default_quota_group: opt_text(*group, "default_quota_group")?,
    }),
    [tid, group] => {
      let target_tenant_id = if tid.is_null() {
        None
      } else {
        let v = req_i64(*tid, "tenant_id")?;
        if v <= 0 {
          return Err(invalid_param("tenant_id must be positive"));
        }
        Some(v as u64)
      };
      Ok(MailOp::EnableService {
        target_tenant_id,
        default_quota_group: opt_text(*group, "default_quota_group")?,
      })
    }
    _ => Err(PluginErr::arity_mismatch(0, arg_li.len())),
  }
}

fn parse_bind_mode_arg(datum: Datum<'_>) -> PluginResult<BindModeArg> {
  match datum {
    Datum::Null => Ok(BindModeArg::Code(3)),
    Datum::Text(v) => Ok(BindModeArg::Text(v.to_owned())),
    other => {
      let code = req_i32(other, "mode")?;
      let byte = u8::try_from(code).map_err(|_| invalid_param("mode out of range"))?;
      Ok(BindModeArg::Code(byte))
    }
  }
}

fn parse_quota_group_arg(datum: Datum<'_>) -> PluginResult<QuotaGroupArg> {
  match datum {
    Datum::Null => Ok(QuotaGroupArg::None),
    Datum::Text(v) => {
      let t = v.trim();
      if t.is_empty() {
        Ok(QuotaGroupArg::None)
      } else if let Ok(id) = t.parse::<u64>() {
        if id == 0 {
          Ok(QuotaGroupArg::None)
        } else {
          Ok(QuotaGroupArg::ById(id))
        }
      } else {
        Ok(QuotaGroupArg::ByName(t.to_owned()))
      }
    }
    other => {
      let id = req_i64(other, "quota_group")?;
      if id <= 0 {
        Ok(QuotaGroupArg::None)
      } else {
        Ok(QuotaGroupArg::ById(id as u64))
      }
    }
  }
}

fn parse_bind_domain(arg_li: &[Datum<'_>]) -> PluginResult<MailOp> {
  match arg_li {
    [domain] => Ok(MailOp::BindDomain {
      domain: req_text(*domain, "domain")?,
      mode: BindModeArg::Code(3),
      quota_group: QuotaGroupArg::None,
    }),
    [domain, mode] => Ok(MailOp::BindDomain {
      domain: req_text(*domain, "domain")?,
      mode: parse_bind_mode_arg(*mode)?,
      quota_group: QuotaGroupArg::None,
    }),
    [domain, mode, quota_group] => Ok(MailOp::BindDomain {
      domain: req_text(*domain, "domain")?,
      mode: parse_bind_mode_arg(*mode)?,
      quota_group: parse_quota_group_arg(*quota_group)?,
    }),
    _ => Err(PluginErr::arity_mismatch(1, arg_li.len())),
  }
}

fn parse_add_forward_dest(arg_li: &[Datum<'_>]) -> PluginResult<MailOp> {
  match arg_li {
    [email] => Ok(MailOp::AddForwardDest {
      email: req_text(*email, "email")?,
      pre_verified: false,
    }),
    [email, pre_verified] => Ok(MailOp::AddForwardDest {
      email: req_text(*email, "email")?,
      pre_verified: opt_bool(*pre_verified, "pre_verified")?.unwrap_or(false),
    }),
    _ => Err(PluginErr::arity_mismatch(1, arg_li.len())),
  }
}

fn parse_set_route(arg_li: &[Datum<'_>]) -> PluginResult<MailOp> {
  if arg_li.len() != 6 {
    return Err(PluginErr::arity_mismatch(6, arg_li.len()));
  }
  let match_kind = match arg_li[2] {
    Datum::Text(v) => MatchKindArg::Text(v.to_owned()),
    other => MatchKindArg::Code(
      u8::try_from(req_i32(other, "match_kind")?)
        .map_err(|_| invalid_param("match_kind out of range"))?,
    ),
  };
  let action = match arg_li[4] {
    Datum::Text(v) => RouteActionArg::Text(v.to_owned()),
    other => RouteActionArg::Code(
      u8::try_from(req_i32(other, "action")?).map_err(|_| invalid_param("action out of range"))?,
    ),
  };
  Ok(MailOp::SetRoute {
    domain: req_text(arg_li[0], "domain")?,
    priority: req_i32(arg_li[1], "priority")?,
    match_kind,
    pattern: req_text(arg_li[3], "pattern")?,
    action,
    target: opt_text(arg_li[5], "target")?.unwrap_or_default(),
  })
}

fn parse_upsert_quota_group(arg_li: &[Datum<'_>]) -> PluginResult<MailOp> {
  match arg_li {
    [name, daily_send, burst, daily_fwd] => Ok(MailOp::UpsertQuotaGroup {
      group_name: req_text(*name, "group_name")?,
      daily_send_limit: req_i32(*daily_send, "daily_send_limit")?,
      daily_send_byte_limit: None,
      daily_forward_limit: req_i32(*daily_fwd, "daily_forward_limit")?,
      burst_per_min: req_i32(*burst, "burst_per_min")?,
      reset_tz_offset_min: 0,
    }),
    [name, daily_send, daily_bytes, daily_fwd, burst] => Ok(MailOp::UpsertQuotaGroup {
      group_name: req_text(*name, "group_name")?,
      daily_send_limit: req_i32(*daily_send, "daily_send_limit")?,
      daily_send_byte_limit: Some(req_i64(*daily_bytes, "daily_send_byte_limit")?),
      daily_forward_limit: req_i32(*daily_fwd, "daily_forward_limit")?,
      burst_per_min: req_i32(*burst, "burst_per_min")?,
      reset_tz_offset_min: 0,
    }),
    [name, daily_send, daily_bytes, daily_fwd, burst, tz] => Ok(MailOp::UpsertQuotaGroup {
      group_name: req_text(*name, "group_name")?,
      daily_send_limit: req_i32(*daily_send, "daily_send_limit")?,
      daily_send_byte_limit: Some(req_i64(*daily_bytes, "daily_send_byte_limit")?),
      daily_forward_limit: req_i32(*daily_fwd, "daily_forward_limit")?,
      burst_per_min: req_i32(*burst, "burst_per_min")?,
      reset_tz_offset_min: req_i32(*tz, "reset_tz_offset_min")?,
    }),
    _ => Err(PluginErr::arity_mismatch(4, arg_li.len())),
  }
}

fn parse_assign_quota_group(arg_li: &[Datum<'_>]) -> PluginResult<MailOp> {
  match arg_li {
    [target, group] => Ok(MailOp::AssignQuotaGroup {
      member_kind: None,
      member_id: None,
      domain_or_target: Some(req_text(*target, "target")?),
      quota_group: parse_quota_group_arg(*group)?,
    }),
    [kind, id, group] => Ok(MailOp::AssignQuotaGroup {
      member_kind: Some(req_i32(*kind, "member_kind")?),
      member_id: Some(req_i64(*id, "member_id")?),
      domain_or_target: None,
      quota_group: parse_quota_group_arg(*group)?,
    }),
    _ => Err(PluginErr::arity_mismatch(2, arg_li.len())),
  }
}

fn parse_upsert_account(arg_li: &[Datum<'_>]) -> PluginResult<MailOp> {
  if arg_li.len() != 6 {
    return Err(PluginErr::arity_mismatch(6, arg_li.len()));
  }
  Ok(MailOp::UpsertAccount {
    domain: req_text(arg_li[0], "domain")?,
    local_part: req_text(arg_li[1], "local_part")?,
    password: req_text(arg_li[2], "password")?,
    send_enabled: req_bool(arg_li[3], "send_enabled")?,
    recv_enabled: req_bool(arg_li[4], "recv_enabled")?,
    enabled: req_bool(arg_li[5], "enabled")?,
  })
}

fn parse_ensure_dkim(arg_li: &[Datum<'_>]) -> PluginResult<MailOp> {
  match arg_li {
    [domain] => Ok(MailOp::EnsureDkim {
      domain: req_text(*domain, "domain")?,
      include_warmup: false,
    }),
    [domain, include_warmup] => Ok(MailOp::EnsureDkim {
      domain: req_text(*domain, "domain")?,
      include_warmup: opt_bool(*include_warmup, "include_warmup")?.unwrap_or(false),
    }),
    _ => Err(PluginErr::arity_mismatch(1, arg_li.len())),
  }
}
