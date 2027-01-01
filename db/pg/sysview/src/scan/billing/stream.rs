use super::*;

impl<S: MetaSource> VirtualSysTableScan<'_, S> {
  /// Advances one streaming `pg_auth_members` scan with `O(R + M)` org indexing.
  pub(in crate::scan) fn step_auth_member(
    &self,
    mut cursor: AuthMemberCursor,
  ) -> (Option<Row>, State) {
    loop {
      let Some(&org) = cursor.org_li.get(cursor.org_index) else {
        return (None, State::Done);
      };
      if let Some(edge) = self.source.role_edge_li(org).get(cursor.index) {
        cursor.index += 1;
        if let Some(row) = auth_member_row(edge, self.lookup.oid) {
          return (Some(row), State::AuthMember(Box::new(cursor)));
        }
        continue;
      }
      cursor.org_index += 1;
      cursor.index = 0;
    }
  }

  /// Advances one streaming role or `pg_authid` scan using precomputed `org_li`.
  pub(in crate::scan) fn step_role(&self, mut cursor: RoleCursor) -> Result<(Option<Row>, State)> {
    while let Some(&org) = cursor.org_li.get(cursor.org_index) {
      if cursor.index == 0 && self.spec.name == "pg_group" {
        cursor.member_map.clear();
        for edge in self.source.role_edge_li(org) {
          if self.lookup.oid.is_none_or(|oid| oid == edge.role) {
            cursor
              .member_map
              .entry(edge.role)
              .or_default()
              .push(edge.member);
          }
        }
      }
      let point;
      let role = if let Some(oid) = self.lookup.oid {
        point = (cursor.index == 0)
          .then(|| self.source.role_by_oid(org, oid))
          .flatten();
        point.as_ref()
      } else {
        self.source.role_li(org).get(cursor.index)
      };
      if let Some(role) = role {
        cursor.index += 1;
        if let Some(row) = role_row_for(self.source, self.spec.name, role, &cursor.member_map)? {
          return Ok((Some(row), State::Role(Box::new(cursor))));
        }
        continue;
      }
      cursor.org_index += 1;
      cursor.index = 0;
    }
    Ok((None, State::Done))
  }

  /// Advances one streaming `pg_db_role_setting` scan using precomputed org lists.
  pub(in crate::scan) fn step_db_role_setting(
    &self,
    mut cursor: DbRoleSettingCursor,
  ) -> Result<(Option<Row>, State)> {
    if !cursor.in_roles {
      loop {
        let Some(&org) = cursor.db_org_li.get(cursor.org_index) else {
          cursor.in_roles = true;
          cursor.org_index = 0;
          cursor.index = 0;
          break;
        };
        if let Some(db) = self.source.database_at(org, cursor.index) {
          cursor.index += 1;
          if self.ctx.session.admits(org, db.db_id)
            && let Some(setting_li) = ceiling_setting_li(&db.timeout_ceiling)
          {
            let row = vec![
              datum::oid(db.pg_oid),
              datum::oid(0),
              composite_row::name_array(&setting_li)?,
            ];
            return Ok((Some(row), State::DbRoleSetting(Box::new(cursor))));
          }
          continue;
        }
        cursor.org_index += 1;
        cursor.index = 0;
      }
    }
    loop {
      let Some(&org) = cursor.role_org_li.get(cursor.org_index) else {
        return Ok((None, State::Done));
      };
      if let Some(role) = self.source.role_li(org).get(cursor.index) {
        if cursor.setting_index == 0 {
          cursor.setting_index = 1;
          if let Some(config) = role_global_config(self.source, role)? {
            let row = vec![datum::oid(0), datum::oid(role.pg_oid), config];
            return Ok((Some(row), State::DbRoleSetting(Box::new(cursor))));
          }
        }
        if let Some(config) = self.source.role_config(org, role.role_id) {
          while let Some((db_id, item_li)) = config.scope_li.get(cursor.setting_index - 1) {
            cursor.setting_index += 1;
            if self.ctx.session.admits(org, *db_id)
              && let Some(db) = self.source.database_by_id(org, *db_id)
            {
              let row = vec![
                datum::oid(db.pg_oid),
                datum::oid(role.pg_oid),
                composite_row::name_array(item_li)?,
              ];
              return Ok((Some(row), State::DbRoleSetting(Box::new(cursor))));
            }
          }
        }
        cursor.setting_index = 0;
        cursor.index += 1;
        continue;
      }
      cursor.org_index += 1;
      cursor.index = 0;
    }
  }

  /// Advances one streaming billing or usage view scan.
  pub(in crate::scan) fn step_billing(&self, mut cursor: BillingCursor) -> (Option<Row>, State) {
    match cursor.kind {
      BillingKind::OrgUsage => {
        let Some(&org) = cursor.org_li.get(cursor.scope_index) else {
          return (None, State::Done);
        };
        cursor.scope_index += 1;
        let row = org_usage_row(self.source, self.ctx, org);
        (Some(row), State::Billing(Box::new(cursor)))
      }
      BillingKind::DatabaseUsage | BillingKind::Current => {
        while let Some(pos) = self.scope_li.get(cursor.scope_index).copied() {
          cursor.scope_index += 1;
          if !self.ctx.session.admits(pos.org, pos.db) {
            continue;
          }
          let row = if matches!(cursor.kind, BillingKind::DatabaseUsage) {
            database_usage_row(self.source, self.ctx, pos)
          } else {
            current_row(self.ctx, pos)
          };
          return (Some(row), State::Billing(Box::new(cursor)));
        }
        (None, State::Done)
      }
      BillingKind::UsageHourly => {
        while let Some(bucket) = self.ctx.usage.bucket_li.get(cursor.index) {
          cursor.index += 1;
          if !cursor
            .scope_set
            .contains(&(bucket.org_id.get(), bucket.db_id.get()))
          {
            continue;
          }
          let row = hourly_row(bucket);
          return (Some(row), State::Billing(Box::new(cursor)));
        }
        (None, State::Done)
      }
      BillingKind::UsageDaily => (None, State::Done),
      BillingKind::UserUsage => {
        let session = &self.ctx.session;
        while let Some(summary) = self.ctx.usage.user_summary_li.get(cursor.index) {
          cursor.index += 1;
          if !session.admits(summary.org_id, session.db_id) {
            continue;
          }
          if !session.is_superuser
            && session.cap_mask.raw() != 0
            && summary.org_id != session.org_id
          {
            continue;
          }
          if session.is_db_scoped()
            && session
              .user_id
              .is_some_and(|user_id| user_id != summary.user_id)
          {
            continue;
          }
          let row = user_usage_row(summary, self.ctx.now_ts);
          return (Some(row), State::Billing(Box::new(cursor)));
        }
        (None, State::Done)
      }
    }
  }
}
