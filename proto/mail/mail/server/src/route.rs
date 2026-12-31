//! Route-rule evaluation for inbound RCPT TO policy.

use anydb_mail_core::{
  ACTION_DISCARD, ACTION_FORWARD, ACTION_MAILBOX, ACTION_REJECT, ACTION_WORKER, BIND_MODE_BOTH,
  BIND_MODE_RECV_ONLY, MailPlane, ROUTE_EXACT, ROUTE_PLUS_PREFIX, VERIFY_DEGRADED, VERIFY_VERIFIED,
  route_matches,
};
use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_type::TenantId;
use mail_auth_core::SrsCodec;
use smtp_codec::split_mailbox_norm;

use crate::{error::Result, util::lookup_global_domain};

/// Default SRS bounce acceptance window in UTC days (`ML21`).
pub const SRS_MAX_AGE_DAYS: u16 = 21;

/// Accepted recipient routing action.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RouteAction {
  /// Deliver into a local mailbox.
  Mailbox {
    /// Target account identifier.
    account_id: u64,
  },
  /// Forward to an external recipient (or verified SRS bounce reverse path).
  Forward {
    /// Target recipient address.
    target: String,
    /// Route rule identifier (`0` for SRS reverse-path forwarding).
    rule_id: u64,
  },
  /// Hand to a path-trigger worker.
  Worker {
    /// Worker action target path.
    target: String,
  },
  /// Silently drop the message without storing or generating a bounce (`ACTION_DISCARD`).
  Discard,
}

/// Per-recipient routing context threaded into delivery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MailRouteCtx {
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Owning domain identifier.
  pub domain_id: u64,
  /// Normalized domain name.
  pub domain_norm: String,
  /// Normalized local part.
  pub local_norm: String,
  /// Normalized full recipient address.
  pub recipient: String,
  /// Selected action.
  pub action: RouteAction,
}

/// Recipient decision used by direct API callers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RouteOutcome {
  /// Recipient accepted with its routing context.
  Accept(MailRouteCtx),
  /// Temporary failure.
  TempFail {
    /// SMTP status code.
    code: u16,
    /// Human-readable reason.
    msg: String,
  },
  /// Permanent rejection.
  PermFail {
    /// SMTP status code.
    code: u16,
    /// Human-readable reason.
    msg: String,
  },
}

/// Resolves and evaluates all route rules for one recipient address.
pub async fn evaluate_route<S: KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  tenant_id: TenantId,
  domain_id: u64,
  recipient: &str,
  now_ms: u64,
) -> Result<RouteOutcome> {
  evaluate_route_with_srs(plane, tenant_id, domain_id, recipient, None, now_ms).await
}

/// Resolves and evaluates route rules plus optional SRS bounce reversal for one recipient.
pub async fn evaluate_route_with_srs<S: KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  tenant_id: TenantId,
  domain_id: u64,
  recipient: &str,
  srs: Option<&SrsCodec>,
  now_ms: u64,
) -> Result<RouteOutcome> {
  let Some((local_norm, domain_norm)) = split_mailbox_norm(recipient) else {
    return Ok(RouteOutcome::PermFail {
      code: 550,
      msg: "5.1.1 malformed recipient".to_owned(),
    });
  };
  let Some(domain) = plane.get_domain(tenant_id, domain_id).await? else {
    return Ok(RouteOutcome::PermFail {
      code: 550,
      msg: "5.1.2 domain not found".to_owned(),
    });
  };
  if !domain.user_recv_enabled || !matches!(domain.bind_mode, BIND_MODE_RECV_ONLY | BIND_MODE_BOTH)
  {
    return Ok(RouteOutcome::PermFail {
      code: 550,
      msg: "5.1.2 domain receiving disabled".to_owned(),
    });
  }
  let check = plane.get_domain_check(tenant_id, domain_id).await?;
  if !check.is_some_and(|c| {
    c.recv_gate_ok && matches!(c.recv_verify_state, VERIFY_VERIFIED | VERIFY_DEGRADED)
  }) {
    return Ok(RouteOutcome::PermFail {
      code: 550,
      msg: "5.1.2 domain receiving gate closed".to_owned(),
    });
  }
  if domain.domain_norm != domain_norm {
    return Ok(RouteOutcome::PermFail {
      code: 550,
      msg: "5.1.2 relay denied".to_owned(),
    });
  }
  let normalized_recipient = format!("{local_norm}@{domain_norm}");
  if let Some(codec) = srs {
    let raw_addr = recipient
      .trim()
      .trim_start_matches('<')
      .trim_end_matches('>');
    match codec.reverse(raw_addr, now_ms / 1_000, SRS_MAX_AGE_DAYS) {
      Ok(Some(reversed_target)) => {
        return Ok(RouteOutcome::Accept(MailRouteCtx {
          tenant_id,
          domain_id,
          domain_norm,
          local_norm,
          recipient: normalized_recipient,
          action: RouteAction::Forward {
            target: reversed_target,
            rule_id: 0,
          },
        }));
      }
      Ok(None) => {}
      Err(_) => {
        return Ok(RouteOutcome::PermFail {
          code: 550,
          msg: "5.7.1 invalid or expired SRS address".to_owned(),
        });
      }
    }
  }
  let rules = plane.route_rules_of(tenant_id, domain_id).await?;
  for rule in rules {
    if !rule.enabled || !route_matches(rule.match_kind, &rule.match_pattern, &local_norm) {
      continue;
    }
    let action = match rule.action {
      ACTION_REJECT => {
        let msg = if rule.action_target.is_empty() {
          "5.7.1 rejected by policy".to_owned()
        } else {
          rule.action_target.clone()
        };
        return Ok(RouteOutcome::PermFail { code: 550, msg });
      }
      ACTION_DISCARD => RouteAction::Discard,
      ACTION_MAILBOX => {
        let Ok(account_id) = rule.action_target.trim().parse::<u64>() else {
          return Ok(RouteOutcome::PermFail {
            code: 550,
            msg: "5.1.1 invalid mailbox target".to_owned(),
          });
        };
        let Some(account) = plane.get_account(tenant_id, account_id).await? else {
          return Ok(RouteOutcome::PermFail {
            code: 550,
            msg: "5.1.1 no such mailbox".to_owned(),
          });
        };
        if !account.enabled || !account.recv_enabled {
          return Ok(RouteOutcome::PermFail {
            code: 550,
            msg: "5.1.1 mailbox disabled".to_owned(),
          });
        }
        RouteAction::Mailbox { account_id }
      }
      ACTION_FORWARD => {
        let target = rule.action_target.trim();
        if target.is_empty() {
          return Ok(RouteOutcome::PermFail {
            code: 550,
            msg: "5.1.1 empty forward target".to_owned(),
          });
        }
        if !plane.is_forward_dest_allowed(tenant_id, target).await? {
          return Ok(RouteOutcome::PermFail {
            code: 550,
            msg: "5.7.1 forward destination not verified".to_owned(),
          });
        }
        RouteAction::Forward {
          target: target.to_owned(),
          rule_id: rule.rule_id,
        }
      }
      ACTION_WORKER => RouteAction::Worker {
        target: rule.action_target.trim().to_owned(),
      },
      _ => {
        return Ok(RouteOutcome::PermFail {
          code: 550,
          msg: "5.1.1 unsupported route action".to_owned(),
        });
      }
    };
    return Ok(RouteOutcome::Accept(MailRouteCtx {
      tenant_id,
      domain_id,
      domain_norm,
      local_norm,
      recipient: normalized_recipient,
      action,
    }));
  }
  if let Some(account) = plane
    .account_by_local(tenant_id, domain_id, &local_norm)
    .await?
  {
    if account.enabled && account.recv_enabled {
      return Ok(RouteOutcome::Accept(MailRouteCtx {
        tenant_id,
        domain_id,
        domain_norm,
        local_norm,
        recipient: normalized_recipient,
        action: RouteAction::Mailbox {
          account_id: account.account_id,
        },
      }));
    }
    return Ok(RouteOutcome::PermFail {
      code: 550,
      msg: "5.1.1 mailbox disabled".to_owned(),
    });
  }
  Ok(RouteOutcome::PermFail {
    code: 550,
    msg: "5.1.1 no such mailbox".to_owned(),
  })
}

/// Resolves the verified tenant/domain owner of an arbitrary recipient address.
pub async fn resolve_recipient<S: KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  recipient: &str,
) -> Result<Option<(TenantId, u64, String, String)>> {
  let Some((local_norm, domain_norm)) = split_mailbox_norm(recipient) else {
    return Ok(None);
  };
  let Some((tenant_id, domain_id)) = lookup_global_domain(plane, &domain_norm).await? else {
    return Ok(None);
  };
  Ok(Some((tenant_id, domain_id, local_norm, domain_norm)))
}

/// Checks whether `sender` is authorized as an explicit `ACTION_MAILBOX` alias pointing
/// to `account_id` within `owner_tenant`'s verified domains (`ML12` extension checkpoint).
///
/// Only explicit exact or plus-prefix rules belonging to `owner_tenant` qualify;
/// catch-all rules and cross-tenant domains are strictly rejected.
pub(crate) async fn is_authorized_sender_alias<S: KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  owner_tenant: TenantId,
  account_id: u64,
  sender: &str,
) -> Result<bool> {
  let clean = sender.trim().trim_start_matches('<').trim_end_matches('>');
  let Some((resolved_tenant, domain_id, local_norm, _)) = resolve_recipient(plane, clean).await?
  else {
    return Ok(false);
  };
  if resolved_tenant != owner_tenant {
    return Ok(false);
  }
  let rules = plane.route_rules_of(owner_tenant, domain_id).await?;
  for rule in rules {
    if !rule.enabled || !matches!(rule.match_kind, ROUTE_EXACT | ROUTE_PLUS_PREFIX) {
      continue;
    }
    if route_matches(rule.match_kind, &rule.match_pattern, &local_norm) {
      return Ok(
        rule.action == ACTION_MAILBOX
          && rule.action_target.trim().parse::<u64>().ok() == Some(account_id),
      );
    }
  }
  Ok(false)
}
