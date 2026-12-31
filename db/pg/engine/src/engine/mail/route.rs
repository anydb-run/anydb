//! Mail domain routing rule management (`anydb.mail_route_set`).

use anydb_spi_kv::KvStore;
use anydb_spi_rel::{PutMode, RowBytes, ShardKey, ordkey::encode_u64_arr};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::TenantId;
use anydb_store::SqlTxn;
use ihash::{HashSet, HashSetExt};
use smtp_codec::{MAX_ROUTE_CYCLE_DEPTH, route_matches, split_mailbox_norm};

use super::{
  MailResult, MailSqlErr, MatchKindArg, RouteActionArg,
  forward_dest::normalize_forward_dest,
  json::JsonObjWriter,
  service::{ALLOC_ROUTE_RULE, SetRouteInput, SqlTxnMailService, map_rel, normalize_domain},
};
use crate::{
  engine::scan_prefix_in_shard,
  static_rel::{
    mail_schema::{
      MailDomainRow, MailForwardDestRow, MailRouteRuleRow, forward_dest_handle, get_by_handle,
      route_rule_handle, schema_required,
    },
    mail_views::{
      ACTION_DISCARD, ACTION_FORWARD, ACTION_MAILBOX, ACTION_REJECT, ACTION_WORKER,
      FWD_DEST_BOUNCED, FWD_DEST_EXPIRED, FWD_DEST_REVOKED, FWD_DEST_VERIFIED, ROUTE_CATCH_ALL,
      ROUTE_EXACT, ROUTE_PLUS_PREFIX,
    },
  },
};

struct RouteCycleCheck<'a> {
  tenant_id: TenantId,
  src_dom: &'a MailDomainRow,
  priority: u32,
  match_kind: u8,
  pattern_norm: &'a str,
  target_norm: &'a str,
}

fn parse_match_kind(arg: &MatchKindArg) -> MailResult<u8> {
  match arg {
    MatchKindArg::Code(c) if matches!(*c, ROUTE_EXACT | ROUTE_PLUS_PREFIX | ROUTE_CATCH_ALL) => {
      Ok(*c)
    }
    MatchKindArg::Text(raw) => match raw.trim().to_ascii_lowercase().as_str() {
      "exact" | "0" => Ok(ROUTE_EXACT),
      "plus_prefix" | "prefix" | "1" => Ok(ROUTE_PLUS_PREFIX),
      "catch_all" | "catchall" | "*" | "2" => Ok(ROUTE_CATCH_ALL),
      _ => Err(MailSqlErr::new("22023", "invalid route match_kind")),
    },
    _ => Err(MailSqlErr::new("22023", "invalid route match_kind")),
  }
}

fn parse_route_action(arg: &RouteActionArg) -> MailResult<u8> {
  match arg {
    RouteActionArg::Code(c)
      if matches!(
        *c,
        ACTION_MAILBOX | ACTION_FORWARD | ACTION_WORKER | ACTION_REJECT | ACTION_DISCARD
      ) =>
    {
      Ok(*c)
    }
    RouteActionArg::Text(raw) => match raw.trim().to_ascii_lowercase().as_str() {
      "mailbox" | "0" => Ok(ACTION_MAILBOX),
      "forward" | "1" => Ok(ACTION_FORWARD),
      "worker" | "2" => Ok(ACTION_WORKER),
      "reject" | "3" => Ok(ACTION_REJECT),
      "discard" | "4" => Ok(ACTION_DISCARD),
      _ => Err(MailSqlErr::new("22023", "invalid route action")),
    },
    _ => Err(MailSqlErr::new("22023", "invalid route action")),
  }
}

impl<B: KvStore + Clone + 'static> SqlTxnMailService<B> {
  async fn route_rules_of(
    &self,
    guard: &mut SqlTxn<B>,
    tenant_id: TenantId,
    domain_id: u64,
  ) -> MailResult<Vec<MailRouteRuleRow>> {
    let schema =
      schema_required(&self.rel_catalog, sys_table_id::MAIL_ROUTE_RULE).map_err(map_rel)?;
    let table = self
      .rel_catalog
      .table_handle(sys_table_id::MAIL_ROUTE_RULE)
      .map_err(map_rel)?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let domain_prefix = encode_u64_arr(domain_id);
    let rows = scan_prefix_in_shard(&table, guard, &shard, &domain_prefix)
      .await
      .map_err(map_rel)?;
    let mut rules = Vec::new();
    for (handle, val) in rows {
      let r = MailRouteRuleRow::decode(schema, &shard, &handle, &val).map_err(map_rel)?;
      if r.domain_id == domain_id {
        rules.push(r);
      }
    }
    rules.sort_unstable_by_key(|r| (r.priority, r.rule_id));
    Ok(rules)
  }

  async fn check_route_cycle_dfs(
    &self,
    guard: &mut SqlTxn<B>,
    req: &RouteCycleCheck<'_>,
  ) -> MailResult<()> {
    let Some((target_local, target_domain)) = split_mailbox_norm(req.target_norm) else {
      return Err(MailSqlErr::new("22023", "invalid forward target address"));
    };
    if target_domain == req.src_dom.domain_norm
      && route_matches(req.match_kind, req.pattern_norm, &target_local)
    {
      return Err(MailSqlErr::new(
        "55000",
        "forwarding route creates a direct routing cycle",
      ));
    }

    let mut stack: Vec<(String, String, usize)> = vec![(target_local, target_domain, 1)];
    let mut visited_nodes: HashSet<(u64, String)> = HashSet::new();

    while let Some((cur_local, cur_domain, depth)) = stack.pop() {
      if depth > MAX_ROUTE_CYCLE_DEPTH {
        return Err(MailSqlErr::new(
          "55000",
          "forwarding route exceeds maximum hop depth",
        ));
      }
      // Static cycle DFS stays strictly within `req.tenant_id`; external and
      // foreign-tenant domains terminate this branch so cross-shard reads never
      // probe another tenant's routing rules.
      let Some(next_dom) = self
        .resolve_domain_by_name(guard, req.tenant_id, &cur_domain)
        .await?
      else {
        continue;
      };
      let next_dom_id = next_dom.domain_id;
      if next_dom_id == req.src_dom.domain_id
        && route_matches(req.match_kind, req.pattern_norm, &cur_local)
      {
        return Err(MailSqlErr::new(
          "55000",
          "forwarding route creates a multi-hop routing cycle",
        ));
      }
      if !visited_nodes.insert((next_dom_id, cur_local.clone())) {
        return Err(MailSqlErr::new(
          "55000",
          "forwarding route enters an existing routing cycle",
        ));
      }

      let rules = self
        .route_rules_of(guard, req.tenant_id, next_dom_id)
        .await?;
      for rule in rules {
        if next_dom_id == req.src_dom.domain_id
          && rule.priority == req.priority
          && rule.match_kind == req.match_kind
          && rule.match_pattern == req.pattern_norm
        {
          continue;
        }
        if !rule.enabled || !route_matches(rule.match_kind, &rule.match_pattern, &cur_local) {
          continue;
        }
        if rule.action == ACTION_FORWARD
          && let Some((next_local, next_domain)) = split_mailbox_norm(&rule.action_target)
        {
          let next_depth = depth.saturating_add(1);
          if next_depth > MAX_ROUTE_CYCLE_DEPTH {
            return Err(MailSqlErr::new(
              "55000",
              "forwarding route exceeds maximum hop depth",
            ));
          }
          if next_domain == req.src_dom.domain_norm
            && route_matches(req.match_kind, req.pattern_norm, &next_local)
          {
            return Err(MailSqlErr::new(
              "55000",
              "forwarding route creates a multi-hop routing cycle",
            ));
          }
          stack.push((next_local, next_domain, next_depth));
        }
        break;
      }
    }
    Ok(())
  }

  pub(crate) async fn set_route(&self, req: &SetRouteInput<'_>) -> MailResult<String> {
    let mut guard = self.open_admin_txn().await?;
    let match_kind = parse_match_kind(&req.match_kind)?;
    let action = parse_route_action(&req.action)?;
    if req.priority < 0 {
      return Err(MailSqlErr::new(
        "22023",
        "route priority must be non-negative",
      ));
    }
    let priority = req.priority as u32;
    let tid = self.auth.tenant_id;

    let domain_norm = normalize_domain(req.domain)?;
    let Some(dom) = self
      .resolve_domain_by_name(&mut guard, tid, &domain_norm)
      .await?
    else {
      return Err(MailSqlErr::new(
        "22023",
        format!("mail domain \"{domain_norm}\" not found"),
      ));
    };

    let target_norm = if action == ACTION_FORWARD {
      let dest_norm = normalize_forward_dest(req.target)?;
      let dest_schema =
        schema_required(&self.rel_catalog, sys_table_id::MAIL_FORWARD_DEST).map_err(map_rel)?;
      let dest_tbl = self
        .rel_catalog
        .table_handle(sys_table_id::MAIL_FORWARD_DEST)
        .map_err(map_rel)?;
      let shard = ShardKey::from_u64(tid.get());
      let dhandle = forward_dest_handle(&dest_norm);
      let Some(dval) = get_by_handle(&dest_tbl, &mut guard, &shard, &dhandle)
        .await
        .map_err(map_rel)?
      else {
        return Err(MailSqlErr::new(
          "55000",
          format!("forward destination \"{dest_norm}\" is not registered"),
        ));
      };
      let dest =
        MailForwardDestRow::decode(dest_schema, &shard, &dhandle, &dval).map_err(map_rel)?;
      let allowed = !matches!(
        dest.verify_state,
        FWD_DEST_REVOKED | FWD_DEST_EXPIRED | FWD_DEST_BOUNCED
      ) && (dest.verify_state == FWD_DEST_VERIFIED || dest.admin_bypass);
      if !allowed {
        return Err(MailSqlErr::new(
          "55000",
          format!("forward destination \"{dest_norm}\" is not verified"),
        ));
      }
      dest_norm
    } else {
      req.target.trim().to_owned()
    };

    let pattern_norm = if match_kind == ROUTE_CATCH_ALL {
      let pat = req.pattern.trim();
      if matches!(pat, "" | "*" | "@") {
        String::from("*")
      } else {
        return Err(MailSqlErr::new(
          "22023",
          "catch_all route pattern must be empty, '*', or '@'",
        ));
      }
    } else {
      req.pattern.trim().to_ascii_lowercase()
    };

    if action == ACTION_FORWARD {
      self
        .check_route_cycle_dfs(
          &mut guard,
          &RouteCycleCheck {
            tenant_id: tid,
            src_dom: &dom,
            priority,
            match_kind,
            pattern_norm: &pattern_norm,
            target_norm: &target_norm,
          },
        )
        .await?;
    }

    let rule_schema =
      schema_required(&self.rel_catalog, sys_table_id::MAIL_ROUTE_RULE).map_err(map_rel)?;
    let mut rule_tbl = self
      .rel_catalog
      .table_handle(sys_table_id::MAIL_ROUTE_RULE)
      .map_err(map_rel)?;
    let shard = ShardKey::from_u64(tid.get());

    let existing_rule_id = self
      .route_rules_of(&mut guard, tid, dom.domain_id)
      .await?
      .into_iter()
      .find(|r| {
        r.priority == priority && r.match_kind == match_kind && r.match_pattern == pattern_norm
      })
      .map(|r| r.rule_id);
    let rule_id = match existing_rule_id {
      Some(id) => id,
      None => self.alloc_mail_id(&mut guard, ALLOC_ROUTE_RULE).await?,
    };
    let rule = MailRouteRuleRow {
      domain_id: dom.domain_id,
      priority,
      rule_id,
      tenant_id: tid.get(),
      match_kind,
      match_pattern: pattern_norm,
      action,
      action_target: target_norm,
      stop_on_match: true,
      enabled: true,
    };
    let handle = route_rule_handle(rule.domain_id, rule.priority, rule.rule_id);
    let enc = rule
      .encode(rule_schema, shard.as_slice(), handle.as_slice())
      .map_err(map_rel)?;
    rule_tbl
      .put_sql(
        &mut guard,
        &shard,
        RowBytes::new(handle.as_slice(), &enc),
        PutMode::Upsert,
      )
      .await
      .map_err(map_rel)?;

    let mut out = JsonObjWriter::new();
    out
      .field_num("rule_id", rule.rule_id)
      .field_num("domain_id", rule.domain_id)
      .field_num("priority", rule.priority)
      .field_num("match_kind", rule.match_kind)
      .field_str("match_pattern", &rule.match_pattern)
      .field_num("action", rule.action)
      .field_str("action_target", &rule.action_target)
      .field_bool("enabled", true);
    Ok(out.finish())
  }
}
